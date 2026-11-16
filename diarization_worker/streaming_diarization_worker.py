"""Streaming Diarization Worker — потоковая диаризация с накоплением спикеров по магазинам.

Сервис выполняет:
1. Подписку на Kafka topic audio_events
2. Поддерживает streaming session для каждого магазина (store_id)
3. Накопление спикеров за весь день по магазину
4. Вывод результата в структурированных логах
"""

import asyncio
import json
import logging
import os
import sys
import time
import uuid
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Dict, List, Optional, Set
from queue import Queue
from zoneinfo import ZoneInfo
from asyncio import Task

import asyncpg
import boto3
import numpy as np
from aiokafka import AIOKafkaConsumer
from botocore.config import Config
from tritonclient.grpc import InferenceServerClient, InferInput, InferRequestedOutput
from tritonclient.utils import np_to_triton_dtype

logger = logging.getLogger(__name__)

SAMPLE_RATE = 16000  # Hz
BYTES_PER_SAMPLE = 2  # INT16

# Минимальная длительность накопленного аудио для отправки в модель диаризации (мс)
# Короткие фрагменты накапливаются в буфере до достижения этого порога
MIN_AUDIO_DURATION_FOR_DIARIZATION_MS = 3000

# Partial finalization по VAD-сессиям (флаг VAD_SESSION_PARTIAL_FINALIZATION):
# длина аудио-чанка модели на модельном таймлайне (мс). Модель сшивает таймлайн
# равномерной сеткой (adjust_all_chunks_cumulative, chunk_duration = длина последнего
# запроса), поэтому ВСЕ аудио-запросы должны быть ровно этой длины; сигналы
# PARTIAL/FULL несут тишину той же длины (пустой чанк моделью пропускается и
# таймлайн не сдвигает).
MODEL_CHUNK_MS = 3000

# Максимальное время ожидания накопления аудио в буфере (сек)
# После этого времени буфер отправляется в модель даже если не достиг порога
BUFFER_TIMEOUT_SECONDS = 10

# Mapping for VAD mark types
MARK_TO_LABEL = {0: "None", 1: "Begin", 2: "End"}

# Moscow timezone (UTC+3)
MOSCOW_TZ = ZoneInfo('Europe/Moscow')


def hhmmss_to_unix_ms(date_str: str, time_str: str, tz: ZoneInfo = MOSCOW_TZ) -> int:
    """
    Convert date (YYYYmmdd) and time (HHMMSS) from session_id to Unix timestamp (ms).
    
    Args:
        date_str: Date in format YYYYmmdd (e.g., "20261020")
        time_str: Time in format HHMMSS (e.g., "100000")
        tz: Timezone (default: Europe/Moscow = UTC+3)
    
    Returns:
        Unix timestamp in milliseconds
    """
    year = int(date_str[0:4])
    month = int(date_str[4:6])
    day = int(date_str[6:8])
    hour = int(time_str[0:2])
    minute = int(time_str[2:4])
    second = int(time_str[4:6])
    
    dt = datetime(year, month, day, hour, minute, second, tzinfo=tz)
    return int(dt.timestamp() * 1000)


def parse_session_id(session_id: str) -> Dict[str, str]:
    """
    Parse session_id to extract date, time, store_id, seller_id.
    
    Format: YYYYmmdd-HHMMSS-STORE_ID-SELLER_ID-UUID
    
    Returns:
        Dictionary with date, time, store_id, seller_id, uuid
    """
    parts = session_id.split('-')
    if len(parts) >= 5:
        return {
            'date': parts[0],
            'time': parts[1],
            'store_id': parts[2],
            'seller_id': parts[3],
            'uuid': parts[4]
        }
    raise ValueError(f"Invalid session_id format: {session_id}")


def get_date_from_vad_session_id(vad_session_id: str) -> str:
    """
    Extract date (YYYY-MM-DD) from VAD session_id.
    
    Format: YYYYmmdd-HHMMSS-STORE_ID-SELLER_ID-UUID
    
    Returns:
        Date string in format YYYY-MM-DD
    """
    try:
        meta = parse_session_id(vad_session_id)
        date_str = meta['date']  # YYYYmmdd
        return f"{date_str[0:4]}-{date_str[4:6]}-{date_str[6:8]}"  # YYYY-MM-DD
    except (ValueError, KeyError):
        logger.warning("Failed to parse date from session_id %s, using current date", vad_session_id)
        return datetime.now(MOSCOW_TZ).strftime("%Y-%m-%d")


@dataclass
class ChunkInfo:
    """Информация о чанке аудио."""
    chunk_id: int
    s3_key: str
    size_bytes: int
    timestamp_ms: int  # Unix timestamp (ms) - время начала чанка
    duration_ms: int   # длительность чанка в ms


@dataclass
class VADSession:
    """VAD сессия с временными метками."""
    session_id: str
    start_ms: int      # Unix timestamp начала сессии (ms)
    end_ms: Optional[int] = None  # Unix timestamp конца сессии (ms)
    total_duration_ms: int = 0    # общая длительность аудио в сессии
    # Partial finalization (PF): границы сессии на МОДЕЛЬНОМ таймлайне (мс от начала
    # дневной sequence; модельное время = конкатенация аудио чанков модели по 3000 мс).
    # Сегменты PARTIAL-снапшота относятся к этой сессии точным соответствием
    # interval ∩ [model_start_ms, model_end_ms) (снапшот накопительный — по всем сессиям дня).
    model_start_ms: Optional[int] = None
    model_end_ms: Optional[int] = None
    audio_sent_ms: int = 0        # аудио сессии, отправленное модели (реальные мс, без padding)
    last_chunk_id: int = 0        # последний model chunk_id, отправленный за эту сессию
    status: str = "in_progress"   # in_progress | finalized | finalized_empty | finalized_full
                                 # | timeline_mismatch | identity_lost | error
    final_segments: List[dict] = field(default_factory=list)  # последние вырезанные
                                                              # сегменты (как в строке PG)
    epoch_base_ms: int = 0        # аудио сессии, отправленное ДО разрыва непрерывности
                                  # (сессия через эпоху: интервалы второй части
                                  # отсчитываются от начала сессии, не от начала эпохи)


@dataclass
class StoreSession:
    """Состояние streaming сессии для магазина."""
    store_id: str
    sequence_id: int  # Integer for Triton sequence batching
    current_date: str = None  # Дата сессии (YYYY-MM-DD)
    triton_client: Optional[InferenceServerClient] = None
    user_data: Optional[object] = None
    active: bool = True
    speaker_ids: Set[int] = field(default_factory=set)
    seller_ids: Set[str] = field(default_factory=set)  # Уникальные seller_ids для этого магазина
    total_chunks: int = 0
    last_activity: float = 0.0
    
    # Временная шкала для пересчёта относительного времени в абсолютное
    vad_sessions: List[VADSession] = field(default_factory=list)  # VAD сессии в порядке поступления
    cumulative_audio_ms: int = 0  # накопленная длительность аудио (без gaps)
    last_vad_end_ms: Optional[int] = None  # конец последней VAD сессии (Unix timestamp)
    
    # Результаты диаризации с абсолютным временем
    absolute_speaker_segments: List[dict] = field(default_factory=list)
    
    # Буфер для накопления аудио чанков перед отправкой в модель
    audio_buffer: List[tuple] = field(default_factory=list)  # List of (vad_session_id, chunk_id, audio_array, is_end)
    buffered_duration_ms: int = 0  # Общая длительность накопленного аудио в буфере
    last_buffer_send_time: float = 0  # Время последней отправки буфера
    
    # Global chunk_id counter for diarization_online model (stateful streaming)
    global_chunk_id: int = 0  # Sequential chunk_id for Triton diarization_online model

    # Time-based finalization flag (22:00)
    finalization_requested: bool = False  # Flag to prevent double finalization

    # Partial finalization по VAD-сессиям (PF)
    model_timeline_ms: int = 0    # прогнозируемая длина модельного таймлайна (мс) =
                                  # MODEL_CHUNK_MS x число отправленных аудио-чанков эпохи
    identity_epoch: int = 1       # эпоха непрерывности speaker ID: увеличивается при ПОТЕРЕ
                                  # состояния sequence (рестарт/обрыв стрима); ID из разных
                                  # эпох НЕ сравнимы (явный статус, а не молчаливое продолжение)
    daily_state_saved: bool = False  # строка daily_diarization_state создана для этой эпохи
    pf_initialized: bool = False     # эпоха PF начата (sequence с детерминированным
                                     # correlation_id создана, строка daily_state записана)
    pf_vad_sessions: Dict[str, VADSession] = field(default_factory=dict)  # id → запись
                                                                          # текущей эпохи
    pf_finalized_vad_sessions: Set[str] = field(default_factory=set)  # защита от replay
    pf_current_vad_session: Optional[str] = None  # VAD-сессия, чьё аудио в буфере
    pf_pg_degraded: bool = False       # PG недоступна: сохранение отложено, лечится
                                       # следующим PARTIAL/FULL (re-upsert всех сессий)
    pf_lost_vad_sessions: Set[str] = field(default_factory=set)  # id сессий, пострадавших
                                                                 # от identity_lost (живёт
                                                                 # СКОЛЬКО ЭПОХ — статус не
                                                                 # перезаписывается)
    pf_vad_epoch_base: Dict[str, int] = field(default_factory=dict)  # vad_id → мс аудио,
                                                                     # отправленные до разрыва
                                                                     # (для сессий через эпоху;
                                                                     # живёт сколько эпох)


def calculate_chunk_duration_ms(size_bytes: int) -> int:
    """Вычисляет длительность чанка в миллисекундах."""
    return size_bytes * 1000 // (SAMPLE_RATE * BYTES_PER_SAMPLE)


class StreamingContinuityLoss(Exception):
    """Потеря непрерывности streaming sequence (Triton): состояние утеряно,
    требуется новая эпоха (identity_epoch + 1) с явным статусом — НЕ молчаливое
    продолжение с теми же speaker ID."""


def relative_to_absolute_time(session: 'StoreSession', relative_ms: int) -> int:
    """
    Convert relative time (from concatenated audio without gaps) to absolute Unix timestamp.
    
    The diarization model receives concatenated audio from multiple VAD sessions without
    the silence gaps between them. This function maps the relative time back to the
    absolute timeline by finding which VAD session contains the given relative time.
    
    Args:
        session: StoreSession containing VAD sessions in chronological order
        relative_ms: Time relative to start of concatenated audio (no gaps)
    
    Returns:
        Absolute Unix timestamp in milliseconds
    
    Example:
        # VAD session 1: 10:00:00-10:00:02 (2 sec audio)
        # Gap: 3 sec silence
        # VAD session 2: 10:00:05-10:00:06 (1 sec audio)
        # 
        # Diarization model sees: 0-3 sec (concatenated, no gap)
        # relative_ms=2.5 maps to absolute time 10:00:05.5 (in second VAD session)
    """
    if not session.vad_sessions:
        logger.warning("No VAD sessions found for time conversion")
        return 0
    
    cumulative_ms = 0
    
    for vad_session in session.vad_sessions:
        session_duration = vad_session.total_duration_ms
        
        if relative_ms < cumulative_ms + session_duration:
            # relative_ms falls within this VAD session
            offset_in_session = relative_ms - cumulative_ms
            return vad_session.start_ms + offset_in_session
        
        cumulative_ms += session_duration
    
    # relative_ms is beyond all sessions (shouldn't happen in normal operation)
    # Return end of last session (use start_ms + total_duration_ms since end_ms may be None)
    last_vad = session.vad_sessions[-1] if session.vad_sessions else None
    if last_vad:
        return last_vad.start_ms + last_vad.total_duration_ms
    return 0


class StreamingDiarizationWorker:
    """Worker для потоковой диаризации с накоплением спикеров по магазинам."""

    def __init__(self):
        # S3 configuration
        self.s3_endpoint = os.getenv("S3_ENDPOINT_URL", "http://minio:9000")
        self.s3_key = os.getenv("S3_ACCESS_KEY_ID", "minioadmin")
        self.s3_secret = os.getenv("S3_SECRET_ACCESS_KEY", "minioadmin")
        self.s3_bucket = os.getenv("S3_BUCKET", "audio-sessions")

        # Kafka configuration
        self.kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092")
        self.kafka_topic = os.getenv("KAFKA_TOPIC", "audio_events")
        self.kafka_group = os.getenv("KAFKA_GROUP", "streaming-diarization-worker-v1")

        # Triton configuration
        self.triton_url = os.getenv("TRITON_URL", "server_triton-speech-segmentation:8001")
        self.model_name = os.getenv("TRITON_MODEL", "diarization_online")  # Use streaming model for proper stateful diarization

        # Partial finalization по границам VAD-сессий (isolated feature; production-поведение
        # без флага не меняется): PARTIAL на каждом VAD session end, JSONB на VAD-сессию в PG,
        # одна дневная sequence на магазин, FULL в 22:00.
        self.vad_session_pf_enabled = os.getenv("VAD_SESSION_PARTIAL_FINALIZATION", "False").strip().lower() == "true"
        self.vad_pf_db_ready = False  # заполняется в start(): таблицы daily_diarization_state / vad_session_diarization

        # Database configuration
        self.db_dsn = os.getenv("DATABASE_URL", "postgresql://speech:speech@postgres:5432/streaming_diarization")
        self.db_pool = None

        # Session management
        self.store_sessions: Dict[str, StoreSession] = {}
        self.session_locks: Dict[str, asyncio.Lock] = defaultdict(asyncio.Lock)

        # Per-store audio buffers (accumulate chunks per store)
        self.store_audio_buffers: Dict[str, List[tuple]] = defaultdict(list)

        # S3 client
        self.s3_client = boto3.client(
            's3',
            endpoint_url=self.s3_endpoint,
            aws_access_key_id=self.s3_key,
            aws_secret_access_key=self.s3_secret,
            config=Config(s3={'addressing_style': 'path'})
        )

        # Statistics
        self.stats = {
            'total_events': 0,
            'total_chunks_processed': 0,
            'total_speakers_detected': 0,
            'stores_active': 0
        }
        
        # Finalization scheduler
        self.finalization_task: Optional[Task] = None
        self.finalization_enabled = True

    async def get_s3_object(self, key: str) -> bytes:
        """Асинхронное чтение объекта из S3."""
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(
            None,
            lambda: self.s3_client.get_object(Bucket=self.s3_bucket, Key=key)['Body'].read()
        )

    def _get_store_id_from_session(self, session_id: str) -> str:
        """Извлекает store_id из session_id.
        
        Format: YYYYmmdd-HHMMSS-STORE_ID-SELLER_ID-UUID
        """
        try:
            parts = session_id.split('-')
            if len(parts) >= 4:
                return parts[2]  # store_id is the 3rd part
        except Exception:
            pass
        return "unknown"

    def _create_vad_marks(self, audio_duration_ms: int = 1000) -> bytes:
        """Создаёт vad_marks protobuf message для streaming.
        
        Args:
            audio_duration_ms: Duration of the audio in milliseconds
        """
        from diarization_protocol import output_pb2
        
        vad_marks = output_pb2.SpeakerSegment()
        
        # BEGIN mark at 0
        begin_mark = output_pb2.VoiceActivityMark()
        begin_mark.mark_type = output_pb2.VoiceActivityMark.VA_MARK_BEGIN
        begin_mark.offset_ms = 0
        
        # END mark at actual audio duration
        end_mark = output_pb2.VoiceActivityMark()
        end_mark.mark_type = output_pb2.VoiceActivityMark.VA_MARK_END
        end_mark.offset_ms = audio_duration_ms
        
        vad_marks.va_marks.extend([begin_mark, end_mark])
        
        return vad_marks.SerializeToString()

    class StreamingUserData:
        """Thread-safe container для responses с callback."""
        def __init__(self, worker: 'StreamingDiarizationWorker', store_id: str):
            self._completed_requests = Queue()
            self.worker = worker
            self.store_id = store_id
        
        def callback(self, result=None, error=None):
            """Callback для streaming responses."""
            if error:
                self._completed_requests.put(("error", error))
            else:
                self._completed_requests.put(("result", result))

    async def _update_timeline(self, store_id: str, vad_session_id: str, chunk_id: int,
                                timestamp_ms: int, duration_ms: int, is_end: bool):
        """
        Updates the timeline for store_id.
        
        Uses session_id to determine the actual start time of each VAD session,
        accounting for gaps between sessions.
        
        Args:
            store_id: store identifier
            vad_session_id: VAD session ID (contains date and time: YYYYmmdd-HHMMSS-...)
            chunk_id: chunk number within VAD session
            timestamp_ms: Unix timestamp from Kafka event (time of processing, not audio start)
            duration_ms: chunk duration in ms
            is_end: flag indicating end of VAD session
        """
        # Initialize StoreSession if it doesn't exist
        if store_id not in self.store_sessions:
            self.store_sessions[store_id] = StoreSession(
                store_id=store_id,
                sequence_id="",
                active=True
            )
        
        session = self.store_sessions[store_id]
        
        # Check if this chunk is the start of a new VAD session
        if chunk_id == 1:
            # New VAD session - extract start time from session_id
            try:
                meta = parse_session_id(vad_session_id)
                vad_start_ms = hhmmss_to_unix_ms(meta['date'], meta['time'])
                # Add seller_id to session's seller_ids set
                seller_id = meta.get('seller_id')
                if seller_id:
                    session.seller_ids.add(seller_id)
            except (ValueError, KeyError) as e:
                logger.warning(
                    "Failed to parse session_id %s: %s. Using timestamp_ms as fallback.",
                    vad_session_id, e
                )
                vad_start_ms = timestamp_ms
            
            vad_session = VADSession(
                session_id=vad_session_id,
                start_ms=vad_start_ms,
                total_duration_ms=duration_ms
            )
            session.vad_sessions.append(vad_session)
            
            # Log gap between VAD sessions
            if session.last_vad_end_ms is not None:
                gap_ms = vad_start_ms - session.last_vad_end_ms
                if gap_ms > 1000:  # Log gaps > 1 second
                    logger.info(
                        "Store %s: VAD session gap detected: %d ms (%.2f sec)",
                        store_id, gap_ms, gap_ms / 1000.0
                    )
            
            session.cumulative_audio_ms += duration_ms
            session.last_vad_end_ms = vad_start_ms + duration_ms
            
        else:
            # Continuation of existing VAD session
            if session.vad_sessions:
                last_vad = session.vad_sessions[-1]
                last_vad.total_duration_ms += duration_ms
        
        if is_end:
            # VAD session completed
            if session.vad_sessions:
                last_vad = session.vad_sessions[-1]
                last_vad.end_ms = last_vad.start_ms + last_vad.total_duration_ms
                logger.info(
                    "Store %s: VAD session %s completed (duration: %d ms, chunks: %d)",
                    store_id, vad_session_id,
                    last_vad.total_duration_ms,
                    chunk_id
                )

    async def _ensure_store_session(self, store_id: str):
        """Обеспечивает наличие активной сессии для магазина."""
        if store_id in self.store_sessions:
            session = self.store_sessions[store_id]
            if session.active and session.triton_client:
                return session
        
        # Create new Triton streaming session
        sequence_id = int(uuid.uuid4().int >> 32) & 0xFFFFFFFF
        
        # Thread-safe container for responses
        user_data = self.StreamingUserData(self, store_id)
        
        # Create Triton client
        client = InferenceServerClient(url=self.triton_url)
        
        # Start streaming
        client.start_stream(callback=user_data.callback)
        
        # Обновляем существующую StoreSession или создаём новую
        if store_id in self.store_sessions:
            session = self.store_sessions[store_id]
            session.triton_client = client
            session.sequence_id = sequence_id
            session.user_data = user_data
            session.active = True
            session.global_chunk_id = 0  # Reset global chunk_id for new sequence (diarization_online)
            # Preserve current_date if it exists
            if not session.current_date:
                session.current_date = datetime.now(MOSCOW_TZ).strftime("%Y-%m-%d")
        else:
            session = StoreSession(
                store_id=store_id,
                sequence_id=sequence_id,
                current_date=datetime.now(MOSCOW_TZ).strftime("%Y-%m-%d"),
                triton_client=client,
                user_data=user_data,
                active=True,
                speaker_ids=set(),
                total_chunks=0,
                last_activity=time.time(),
                global_chunk_id=0  # Initialize global chunk_id for diarization_online
            )
            self.store_sessions[store_id] = session
        
        logger.info("Created/Updated streaming session for store %s (sequence_id=%s, date=%s)", 
                   store_id, sequence_id, session.current_date)
        
        return session

    async def _recover_stream_session(self, session: StoreSession):
        """
        Recover a streaming session after 'stream is no longer in valid state' error.
        
        Args:
            session: StoreSession to recover
        """
        logger.info(
            "STREAM_RECOVERY_STARTED: Store %s date=%s sequence_id=%s",
            session.store_id, session.current_date, session.sequence_id
        )
        
        try:
            # Save current segments before recovery
            if session.absolute_speaker_segments:
                sellers_list = list(session.seller_ids) if session.seller_ids else None
                await self.save_diarization_result(session.store_id, session.absolute_speaker_segments, sellers_list)
                logger.info(
                    "STREAM_RECOVERY: Saved %d segments before recovery for store %s",
                    len(session.absolute_speaker_segments), session.store_id
                )
            
            # Close old client
            if session.triton_client:
                try:
                    session.triton_client.stop_stream()
                    session.triton_client.close()
                except Exception as e:
                    logger.warning("Failed to close old client: %s", e)
            
            # Create new sequence_id and client
            # int64 обязателен для tritonclient (str приводил к TypeError в
            # sequence_id-параметре) — формат как в _ensure_store_session
            new_sequence_id = int(uuid.uuid4().int >> 32) & 0xFFFFFFFF
            user_data = self.StreamingUserData(self, session.store_id)
            new_client = InferenceServerClient(url=self.triton_url)
            new_client.start_stream(callback=user_data.callback)
            
            # Update session
            session.triton_client = new_client
            session.sequence_id = new_sequence_id
            session.user_data = user_data
            session.active = True
            session.total_chunks = 0  # Reset chunk counter for new sequence
            session.global_chunk_id = 0  # Reset global chunk_id for new sequence (diarization_online)
            
            logger.info(
                "STREAM_RECOVERY_COMPLETED: Store %s date=%s new_sequence_id=%s",
                session.store_id, session.current_date, new_sequence_id
            )
            
            return True
            
        except Exception as e:
            logger.exception(
                "STREAM_RECOVERY_FAILED: Store %s date=%s error=%s",
                session.store_id, session.current_date, e
            )
            session.active = False
            return False

    # =================================================================
    # Partial finalization по VAD-сессиям (PF) — флаг VAD_SESSION_PARTIAL_FINALIZATION
    #
    # Протокол (детерминированный, доказанный экспериментом PARTIAL_FINALIZATION):
    #   * все аудио-запросы модели — ровно MODEL_CHUNK_MS (3000 мс, "ячейки");
    #     хвост VAD-сессии доводится тишиной до 3000 мс, vad_marks покрывают
    #     только реальное аудио (BEGIN 0, END actual_ms);
    #   * сигнал PARTIAL (конец VAD-сессии) — 3000 мс тишины с ПУСТЫМИ vad_marks
    #     + параметр partial_finalization=True: модель возвращает полный
    #     накопленный снапшот, состояние (embeddings, чанки, speaker refs,
    #     стабильные ID) СОХРАНЯЕТСЯ; пустой чанк моделью пропускается
    #     (adjust_all_chunks_cumulative: `if chunk:`) и таймлайн НЕ сдвигает;
    #   * FULL (конец дня) — та же тишина с sequence_end=True: финальный снапшот,
    #     состояние освобождается;
    #   * модельный таймлайн = равномерная сетка 3000 мс: ячейка k =
    #     [k*3000, (k+1)*3000) мс от начала эпохи (VAD_TYPE=0/audiogram:
    #     per-chunk VAD берётся из vad_marks запроса → сетка предсказуема);
    #   * атрибуция сегментов к VAD-сессиям — точное пересечение
    #     [start,end) ∩ [session.model_start_ms, session.model_end_ms),
    #     интервал в JSON — относительно начала VAD-сессии.
    # =================================================================

    @staticmethod
    def _pf_correlation_id(business_date: str, store_id: str, epoch: int) -> int:
        """Детерминированный correlation_id (== sequence_id) дневной sequence.

        Deterministic from (date, store, epoch): после рестарта worker'а новый
        epoch → новый id, состояние старой sequence в Triton утеряно и НЕ
        продолжается молчаливо (explicit continuity loss).
        """
        import hashlib
        h = hashlib.md5(f"{business_date}|{store_id}|{epoch}".encode("utf-8")).digest()
        return int.from_bytes(h[:8], "big", signed=False) & 0x7FFFFFFFFFFFFFFF

    async def _check_vad_pf_tables(self):
        """Проверка наличия таблиц PF в БД (флаг включён)."""
        try:
            async with self.db_pool.acquire() as conn:
                for table in ("daily_diarization_state", "vad_session_diarization"):
                    row = await conn.fetchrow(
                        "SELECT 1 FROM information_schema.tables "
                        "WHERE table_schema = 'public' AND table_name = $1", table
                    )
                    if row is None:
                        logger.error(
                            "PF_TABLES_MISSING: table %s not found — PF feature disabled at runtime",
                            table
                        )
                        self.vad_pf_db_ready = False
                        return
            self.vad_pf_db_ready = True
            logger.info("PF_TABLES_OK: daily_diarization_state + vad_session_diarization present")
        except Exception as e:
            logger.error("PF_TABLES_CHECK_FAILED: %s — PF feature disabled at runtime", e)
            self.vad_pf_db_ready = False

    async def _recover_daily_state_after_restart(self):
        """Восстановление после рестарта worker'а (§8 recovery).

        Состояние в-memory (буферы, модельный таймлайн, VAD-сессии эпохи) утеряно
        вместе с процессом; состояние sequence в Triton не может быть безопасно
        продолжено (неотправленный хвост текущей VAD-сессии невосстановим →
        модельный таймлайн перестанет совпадать со стеночным). Поэтому:
          * незавершённые VAD-сессии сегодняшнего дня + VAD-сессии дней с
            ЗАВЁШЕННЫМ (active) дневным статусом (stale sequence: крах до FULL)
            помечаются identity_lost (дни с finalized-статусом не трогаются);
          * identity_epoch ВСЕХ активных дневных sequence увеличивается (ID
            старого и нового поколения не сравнимы — это явный статус, а не
            молчаливое продолжение; иначе опоздавшее событие прошлого дня
            могло бы молчаливо продолжить старую deterministic sequence).
        Новая sequence стартует с первого события дня (эпоха +1).
        """
        today = datetime.now(MOSCOW_TZ).strftime("%Y-%m-%d")
        try:
            async with self.db_pool.acquire() as conn:
                lost = await conn.execute(
                    """
                    UPDATE vad_session_diarization v
                       SET status = 'identity_lost',
                           updated_at = NOW()
                     WHERE v.status IN ('in_progress', 'finalized')
                        AND (v.business_date = $1
                             OR EXISTS (
                                   SELECT 1 FROM daily_diarization_state d
                                    WHERE d.store_id = v.store_id
                                      AND d.business_date = v.business_date
                                      AND d.status = 'active'))
                    """,
                    today
                )
                epoch_bump = await conn.execute(
                    """
                    UPDATE daily_diarization_state
                       SET identity_epoch = identity_epoch + 1,
                           updated_at = NOW()
                     WHERE status = 'active'
                    """,
                )
                logger.info(
                    "PF:RECOVERY_AFTER_RESTART today=%s vad_sessions_marked=%s epoch_bumped=%s",
                    today, lost, epoch_bump
                )
        except Exception as e:
            logger.error("PF:RECOVERY_AFTER_RESTART_FAILED: %s", e)

    async def _pf_begin_epoch(self, session: StoreSession, reason: str):
        """Начало новой эпохи: новая sequence с детерминированным correlation_id.

        identity_epoch задаёт вызывающий (1 — первый старт дня; N+1 — после
        потери непрерывности), здесь только сбрасываем состояние эпохи.
        """
        session.model_timeline_ms = 0
        session.global_chunk_id = 0
        session.pf_vad_sessions = {}
        session.pf_finalized_vad_sessions = set()
        session.pf_current_vad_session = None
        session.absolute_speaker_segments = []
        session.speaker_ids = set()

        correlation_id = self._pf_correlation_id(
            session.current_date, session.store_id, session.identity_epoch
        )

        # Новая Triton-связь (старая закрывается вызывающим или здесь)
        if session.triton_client:
            try:
                session.triton_client.stop_stream()
                session.triton_client.close()
            except Exception as e:
                logger.warning("PF: close old triton client failed: %s", e)
        user_data = self.StreamingUserData(self, session.store_id)
        client = InferenceServerClient(url=self.triton_url)
        client.start_stream(callback=user_data.callback)
        session.triton_client = client
        session.user_data = user_data
        session.sequence_id = correlation_id
        session.active = True

        await self._pf_upsert_daily_state(session, status="active")
        session.pf_initialized = True
        session.daily_state_saved = True
        logger.info(
            "PF:EPOCH_STARTED store=%s date=%s epoch=%d correlation_id=%d reason=%s",
            session.store_id, session.current_date,
            session.identity_epoch, correlation_id, reason
        )

    async def _pf_ensure_epoch(self, session: StoreSession):
        """Ленивая инициализация эпохи при первом событии дня.

        Если для (store, date) уже есть строка daily_state (активная — после
        рестарта с увеличенным epoch, или из предыдущего процесса), продолжаем
        с ТЕКУЩЕЙ эпохой строки (worker не знал о ней); иначе эпоха 1.
        """
        if session.pf_initialized:
            return
        epoch = 1
        if self.vad_pf_db_ready:
            try:
                async with self.db_pool.acquire() as conn:
                    row = await conn.fetchrow(
                        """
                        SELECT identity_epoch, status FROM daily_diarization_state
                         WHERE store_id = $1 AND business_date = $2
                        """,
                        session.store_id, session.current_date
                    )
                    if row is not None:
                        epoch = int(row["identity_epoch"])
                        logger.info(
                            "PF:REUSE_EPOCH store=%s date=%s epoch=%d (row status=%s)",
                            session.store_id, session.current_date, epoch, row["status"]
                        )
            except Exception as e:
                logger.error("PF:REUSE_EPOCH_FAILED (starting epoch 1): %s", e)
                epoch = 1
        session.identity_epoch = epoch
        await self._pf_begin_epoch(session, reason="first_event")

    async def _pf_consume_response(
        self, session: StoreSession, timeout: float = 60.0
    ):
        """Ждёт ОДИН ответ Triton (paced-протокол: не более одного запроса в полёте).

        Возвращает распарсенный DiarisationResponse (может быть пустым) или None
        по таймауту. Ошибки стрима → ContinuityLoss (вызывающий решает).
        """
        from diarization_protocol import output_pb2

        # Paced-инвариант: в полёте ровно один запрос, поэтому первое сообщение
        # в очереди — ответ на него. Пустой финальный ответ (без payload) —
        # нормальный ответ аудио-ячейки → None.
        # Очередь заполняется gRPC-потребом (другой поток) → блокирующий get
        # выполняется в executor, чтобы не блокировать event loop.
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                msg_type, msg = await asyncio.to_thread(
                    session.user_data._completed_requests.get, timeout=0.5
                )
            except Exception:
                continue
            if msg_type == "error":
                raise StreamingContinuityLoss(f"inference error: {msg}")
            if msg is None:
                continue
            try:
                out = msg.as_numpy("DiarisationResponse")
            except Exception:
                return None  # пустой финальный ответ (аудио-ячейка)
            if out is None or out.size == 0:
                return None
            data = out.tolist()
            if isinstance(data, (list, tuple)):
                data = data[0]
            if not isinstance(data, (bytes, bytearray)):
                data = bytes(data)
            return output_pb2.DiarisationResponse.FromString(data)
        raise StreamingContinuityLoss(
            f"timeout {timeout}s waiting for triton response (store={session.store_id})"
        )

    @staticmethod
    def _pf_vad_start_ms(vad_session_id: str) -> int:
        """Абсолютное Unix ms начала VAD-сессии из id (YYYYmmdd-HHMMSS, UTC+3).

        Единая точка пересчёта — hhmmss_to_unix_ms(MOSCOW_TZ): без двойного
        смещения, согласовано с production-таймлайном (_update_timeline).
        """
        meta = parse_session_id(vad_session_id)
        return hhmmss_to_unix_ms(meta['date'], meta['time'])

    async def _pf_handle_event_chunk(
        self, session: StoreSession, vad_session_id: str, chunk_id: int,
        audio_array: np.ndarray, is_end: bool, duration_ms: int
    ):
        """PF-обработка чанка: буфер одной VAD-сессии, ячейки 3000 мс,
        PARTIAL на каждом VAD session end (§: PARTIAL на каждом VAD end)."""
        await self._pf_ensure_epoch(session)

        # Replay-защита: сессия уже финализирована — повторный is_end/чанк
        # игнорируется (идемпотентность, без повторной отправки аудио)
        if vad_session_id in session.pf_finalized_vad_sessions:
            logger.warning(
                "PF:REPLAY_IGNORED store=%s vad=%s chunk_id=%d is_end=%s",
                session.store_id, vad_session_id, chunk_id, is_end
            )
            return

        # Смена VAD-сессии: сначала доводим хвост предыдущей + PARTIAL для неё
        if (session.pf_current_vad_session is not None
                and vad_session_id != session.pf_current_vad_session):
            await self._pf_flush_buffer(session, send_partial=True)

        if session.pf_current_vad_session != vad_session_id:
            epoch_base = session.pf_vad_epoch_base.get(vad_session_id, 0)
            if epoch_base == 0 and self.vad_pf_db_ready:
                # Рестарт worker'а в середине сессии: база второй части — из
                # строки identity_lost (аудио первой части, отправленное модели)
                try:
                    async with self.db_pool.acquire() as conn:
                        row = await conn.fetchrow(
                            "SELECT audio_sent_ms FROM vad_session_diarization "
                            "WHERE vad_session_id = $1 AND status = 'identity_lost'",
                            vad_session_id
                        )
                        if row is not None and row["audio_sent_ms"]:
                            epoch_base = int(row["audio_sent_ms"])
                            session.pf_vad_epoch_base[vad_session_id] = epoch_base
                            logger.warning(
                                "PF:EPOCH_BASE_FROM_DB vad=%s base_ms=%d "
                                "(second part continues with wall-clock alignment)",
                                vad_session_id, epoch_base
                            )
                except Exception as e:
                    logger.warning(
                        "PF:EPOCH_BASE_LOOKUP_FAILED vad=%s: %s (base=0)",
                        vad_session_id, e
                    )
            vad_session = VADSession(
                session_id=vad_session_id,
                start_ms=self._pf_vad_start_ms(vad_session_id),
                epoch_base_ms=epoch_base,
            )
            session.pf_vad_sessions[vad_session_id] = vad_session
            session.pf_current_vad_session = vad_session_id
            logger.info(
                "PF:VAD_SESSION_STARTED store=%s vad=%s start_ms=%d epoch_base_ms=%d",
                session.store_id, vad_session_id, vad_session.start_ms, epoch_base
            )
        else:
            vad_session = session.pf_vad_sessions[vad_session_id]

        vad_session.total_duration_ms += duration_ms

        try:
            session.audio_buffer.append((vad_session_id, chunk_id, audio_array, is_end))
            session.buffered_duration_ms += duration_ms
            self.stats['total_chunks_processed'] += 1

            # Полные 3000-мс ячейки уходят в модель сразу (paced)
            samples_per_cell = MODEL_CHUNK_MS * SAMPLE_RATE // 1000
            if session.buffered_duration_ms >= MODEL_CHUNK_MS:
                audio = np.concatenate([c[2] for c in session.audio_buffer])
                n_full = audio.shape[0] // samples_per_cell
                for i in range(n_full):
                    cell = audio[i * samples_per_cell:(i + 1) * samples_per_cell]
                    await self._pf_send_model_cell(session, cell, MODEL_CHUNK_MS, vad_session)
                remainder = audio[n_full * samples_per_cell:]
                if remainder.size:
                    session.audio_buffer = [(vad_session_id, chunk_id, remainder, False)]
                    session.buffered_duration_ms = int(remainder.size * 1000 / SAMPLE_RATE)
                else:
                    session.audio_buffer = []
                    session.buffered_duration_ms = 0

            # Конец VAD-сессии: хвост ячейкой + PARTIAL (снапшот, сохранение,
            # состояние модели СОХРАНЯЕТСЯ)
            if is_end:
                logger.info(
                    "VAD_SESSION_END: Store %s vad_session=%s chunk_id=%d",
                    session.store_id, vad_session_id, chunk_id
                )
                await self._pf_flush_buffer(session, send_partial=True)
        except StreamingContinuityLoss as e:
            await self._pf_handle_continuity_loss(session, str(e))
            # Хвост буфера (неотправленное аудио) потерян вместе со старым
            # состоянием sequence — новая эпоха начинается с чистым таймлайном

    @staticmethod
    def _pf_build_vad_marks(actual_ms: int) -> bytes:
        """vad_marks ячейки: BEGIN 0 → END actual_ms (0 — пустые marks для сигнала)."""
        from diarization_protocol import output_pb2
        vad_marks = output_pb2.SpeakerSegment()
        if actual_ms > 0:
            begin_mark = output_pb2.VoiceActivityMark()
            begin_mark.mark_type = output_pb2.VoiceActivityMark.VA_MARK_BEGIN
            begin_mark.offset_ms = 0
            end_mark = output_pb2.VoiceActivityMark()
            end_mark.mark_type = output_pb2.VoiceActivityMark.VA_MARK_END
            end_mark.offset_ms = actual_ms
            vad_marks.va_marks.extend([begin_mark, end_mark])
        return vad_marks.SerializeToString()

    async def _pf_send_request(
        self,
        session: StoreSession,
        audio: np.ndarray,
        actual_ms: int,
        parameters: dict,
        sequence_end: bool,
        request_tag: str,
    ):
        """Отправляет ОДИН запрос модели (paced: ждёт ответ до возврата).

        audio: ровно MODEL_CHUNK_MS (48000 samples int16).
        Возвращает распарсенный ответ (может быть пустым) — для сигнала PARTIAL/FULL.
        """
        from diarization_protocol import output_pb2  # noqa: F401
        vad_marks = self._pf_build_vad_marks(actual_ms)
        vad_marks_np = np.array([[vad_marks]], dtype=object)
        input_np = audio.astype(np.int16).reshape(1, -1)
        chunk_id_np = np.array([[session.global_chunk_id]], dtype=np.uint16)

        inputs = [
            InferInput("input", input_np.shape, np_to_triton_dtype(input_np.dtype)),
            InferInput("vad_marks", vad_marks_np.shape, "BYTES"),
            InferInput("chunk_id", chunk_id_np.shape, np_to_triton_dtype(chunk_id_np.dtype)),
        ]
        inputs[0].set_data_from_numpy(input_np)
        inputs[1].set_data_from_numpy(vad_marks_np)
        inputs[2].set_data_from_numpy(chunk_id_np)

        outputs = [InferRequestedOutput("DiarisationResponse")]

        session.triton_client.async_stream_infer(
            self.model_name,
            inputs,
            request_id=f"{session.store_id}-{request_tag}-{session.global_chunk_id}",
            outputs=outputs,
            parameters=parameters,
            sequence_id=session.sequence_id,
            sequence_start=(session.global_chunk_id == 0),
            sequence_end=sequence_end,
            enable_empty_final_response=True
        )
        response = await self._pf_consume_response(session)
        session.global_chunk_id += 1
        return response

    async def _pf_send_model_cell(
        self, session: StoreSession, audio_cell: np.ndarray,
        actual_ms: int, vad_session: VADSession
    ):
        """Отправляет одну аудио-ячейку (3000 мс) и ведёт модельный таймлайн."""
        if vad_session.model_start_ms is None:
            vad_session.model_start_ms = session.model_timeline_ms

        parameters = {
            "sample_rate": "16000",
            "window_fs": "1.52",
            "period_fs": "0.7",
            "frame_shift": "10",
            "max_speaker": "20",
            "num_speaker": "0",
            "use_audiogram_vad": "True",
        }
        await self._pf_send_request(
            session, audio_cell, actual_ms, parameters,
            sequence_end=False, request_tag="cell"
        )

        session.model_timeline_ms += MODEL_CHUNK_MS
        session.total_chunks += 1
        session.last_activity = time.time()
        vad_session.model_end_ms = session.model_timeline_ms
        vad_session.audio_sent_ms += actual_ms
        vad_session.last_chunk_id = session.global_chunk_id - 1
        logger.debug(
            "PF:CELL_SENT store=%s vad=%s chunk_id=%d timeline=[%d,%d) actual_ms=%d",
            session.store_id, vad_session.session_id,
            session.global_chunk_id - 1,
            vad_session.model_start_ms, vad_session.model_end_ms, actual_ms
        )

    async def _pf_flush_buffer(self, session: StoreSession, send_partial: bool):
        """Сливает буфер одной VAD-сессии ячейками по 3000 мс (paced).

        Полные 3000 мс — ячейки целиком; хвост (0 < r < 3000 мс) доводится
        тишиной до 3000 мс, vad_marks покрывают только реальное аудио.
        Если send_partial — после ячеек отправляет PARTIAL-сигнал.
        """
        vad_session_id = session.pf_current_vad_session
        if not vad_session_id:
            return
        vad_session = session.pf_vad_sessions[vad_session_id]

        if session.audio_buffer:
            audio = np.concatenate([chunk[2] for chunk in session.audio_buffer])
            session.audio_buffer.clear()
            session.buffered_duration_ms = 0
            samples_per_cell = MODEL_CHUNK_MS * SAMPLE_RATE // 1000

            offset = 0
            while audio.shape[0] - offset >= samples_per_cell:
                cell = audio[offset:offset + samples_per_cell]
                offset += samples_per_cell
                await self._pf_send_model_cell(session, cell, MODEL_CHUNK_MS, vad_session)
            if audio.shape[0] - offset > 0:
                tail = audio[offset:]
                cell = np.zeros(samples_per_cell, dtype=np.int16)
                cell[:tail.shape[0]] = tail
                actual_ms = int(tail.shape[0] * 1000 / SAMPLE_RATE)
                await self._pf_send_model_cell(session, cell, actual_ms, vad_session)

        if send_partial:
            await self._pf_partial_finalization(session, vad_session)

    async def _pf_partial_finalization(self, session: StoreSession, vad_session: VADSession):
        """PARTIAL на границе VAD-сессии: тишина 3000 мс + partial_finalization=True.

        Модель возвращает полный накопленный снапшот (эпоха), состояние
        СОХРАНЯЕТСЯ. Сигнальный чанк пустой (нет marks) — модельный таймлайн
        не сдвигается.
        """
        silence = np.zeros(MODEL_CHUNK_MS * SAMPLE_RATE // 1000, dtype=np.int16)
        parameters = {
            "sample_rate": "16000",
            "window_fs": "1.52",
            "period_fs": "0.7",
            "frame_shift": "10",
            "max_speaker": "20",
            "num_speaker": "0",
            "use_audiogram_vad": "True",
            "partial_finalization": "True",
        }
        logger.info(
            "PF:PARTIAL_REQUEST store=%s vad=%s epoch=%d timeline_ms=%d",
            session.store_id, vad_session.session_id,
            session.identity_epoch, session.model_timeline_ms
        )
        response = await self._pf_send_request(
            session, silence, 0, parameters,
            sequence_end=False, request_tag="partial"
        )

        snapshot = self._pf_parse_snapshot(response)
        status = await self._pf_apply_snapshot(session, vad_session, snapshot)
        vad_session.status = status
        session.pf_finalized_vad_sessions.add(vad_session.session_id)
        session.pf_current_vad_session = None
        # Актуализация дневной строки (progress-маркер для recovery; без него
        # строка оставалась бы stale до FULL)
        await self._pf_upsert_daily_state(session, status="active")
        logger.info(
            "PF:PARTIAL_DONE store=%s vad=%s status=%s segments=%d timeline_ms=%d",
            session.store_id, vad_session.session_id, status,
            len(snapshot), session.model_timeline_ms
        )

    @staticmethod
    def _pf_parse_snapshot(response) -> List[tuple]:
        """DiarisationResponse → [(start_ms, end_ms, speaker_id)] на модельном таймлайне."""
        segments = []
        if response is None:
            return segments
        for seg in response.speaker_segment:
            if len(seg.va_marks) >= 2:
                segments.append((
                    int(seg.va_marks[0].offset_ms),
                    int(seg.va_marks[1].offset_ms),
                    int(seg.speaker_id),
                ))
        return segments

    def _pf_model_to_absolute(self, session: StoreSession, model_ms: int) -> int:
        """Модельное время эпохи (мс) → абсолютное Unix ms.

        absolute = vad_session_start_time + (model_ms − session.model_start_ms),
        где session — VAD-сессия, чья модельная область содержит model_ms
        (области эпохи непрерывны: каждая ячейка принадлежит ровно одной
        VAD-сессии).
        """
        sessions = sorted(
            session.pf_vad_sessions.values(),
            key=lambda v: v.model_start_ms if v.model_start_ms is not None else 0
        )
        for v in sessions:
            if v.model_start_ms is None:
                continue
            if v.model_start_ms <= model_ms < v.model_end_ms:
                return v.start_ms + (model_ms - v.model_start_ms)
        if sessions:
            last = sessions[-1]
            if last.model_start_ms is not None:
                return last.start_ms + (
                    (last.model_end_ms or 0) - last.model_start_ms
                ) + max(0, model_ms - (last.model_end_ms or 0))
        return 0

    async def _pf_upsert_vad_row(
        self, session: StoreSession, vad_session: VADSession,
        rel_segments: List[dict], status: str
    ):
        """Idempotent upsert строки VAD-сессии (PK vad_session_id)."""
        if not self.vad_pf_db_ready or self.db_pool is None:
            return
        segments_json = json.dumps(rel_segments, ensure_ascii=False)
        try:
            vad_start = datetime.fromtimestamp(vad_session.start_ms / 1000.0, tz=timezone.utc)
            async with self.db_pool.acquire() as conn:
                await conn.execute(
                    """
                    INSERT INTO vad_session_diarization
                        (vad_session_id, store_id, business_date, vad_start_time,
                         identity_epoch, epoch_base_ms, audio_sent_ms, last_chunk_id,
                         segments, status, model_version, processed_at, updated_at)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb, $10, $11, NOW(), NOW())
                    ON CONFLICT (vad_session_id) DO UPDATE
                    SET segments = EXCLUDED.segments,
                        status = EXCLUDED.status,
                        identity_epoch = EXCLUDED.identity_epoch,
                        epoch_base_ms = EXCLUDED.epoch_base_ms,
                        audio_sent_ms = EXCLUDED.audio_sent_ms,
                        last_chunk_id = EXCLUDED.last_chunk_id,
                        model_version = EXCLUDED.model_version,
                        processed_at = NOW(),
                        updated_at = NOW()
                    """,
                    vad_session.session_id,
                    session.store_id,
                    session.current_date,
                    vad_start,
                    session.identity_epoch,
                    vad_session.epoch_base_ms,
                    vad_session.epoch_base_ms + vad_session.audio_sent_ms,
                    vad_session.last_chunk_id,
                    segments_json,
                    status,
                    self.model_name
                )
            session.pf_pg_degraded = False
        except Exception as e:
            session.pf_pg_degraded = True
            logger.error(
                "PF:PG_SAVE_FAILED vad=%s status=%s segments=%d error=%s (will retry on next PARTIAL/FULL)",
                vad_session.session_id, status, len(rel_segments), e
            )

    async def _pf_upsert_daily_state(self, session: StoreSession, status: str = "active"):
        """Upsert строки дневной sequence (PK store_id + business_date).

        sent_audio_ms — РЕАЛЬНОЕ аудио эпохи (без padding-доводок до 3000 мс):
        сумма по VAD-сессиям (включая epoch_base у сессий через эпоху).
        """
        if not self.vad_pf_db_ready or self.db_pool is None:
            return
        sent_audio_ms = sum(
            v.epoch_base_ms + v.audio_sent_ms
            for v in session.pf_vad_sessions.values()
        )
        try:
            async with self.db_pool.acquire() as conn:
                await conn.execute(
                    """
                    INSERT INTO daily_diarization_state
                        (store_id, business_date, identity_epoch, triton_correlation_id,
                         status, last_global_chunk_id, sent_audio_ms, model_version, updated_at)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW())
                    ON CONFLICT (store_id, business_date) DO UPDATE
                    SET identity_epoch = EXCLUDED.identity_epoch,
                        triton_correlation_id = EXCLUDED.triton_correlation_id,
                        status = EXCLUDED.status,
                        last_global_chunk_id = EXCLUDED.last_global_chunk_id,
                        sent_audio_ms = EXCLUDED.sent_audio_ms,
                        model_version = EXCLUDED.model_version,
                        updated_at = NOW()
                    """,
                    session.store_id,
                    session.current_date,
                    session.identity_epoch,
                    session.sequence_id,
                    status,
                    session.global_chunk_id,
                    sent_audio_ms,
                    self.model_name
                )
        except Exception as e:
            logger.error("PF:DAILY_STATE_SAVE_FAILED store=%s: %s", session.store_id, e)

    async def _pf_apply_snapshot(
        self, session: StoreSession, current_vad: Optional[VADSession],
        snapshot: List[tuple]
    ) -> str:
        """Раскладывает накопленный снапшот по VAD-сессиям эпохи (re-upsert).

        Каждому сегменту [s,e) вырезают пересечение с [model_start, model_end)
        каждой VAD-сессии; интервал в строке — относительно начала VAD-сессии.
        Не потеряно/не продублировано/не «перетекло»: области сессий
        покрывают таймлайн без пересечений. Возвращает статус текущей сессии.
        """
        touched = {}
        for v in session.pf_vad_sessions.values():
            if v.model_start_ms is None or v.model_end_ms is None:
                continue
            # Границы вырезки — по РЕАЛЬНОМУ аудио сессии
            # [model_start, model_start + audio_sent_ms): padding-хвост
            # (доведение до 3000 мс) не входит в интервалы, даже если
            # merge_speaker_segments склеил сегмент через padding.
            audio_end_ms = v.model_start_ms + v.audio_sent_ms
            rel = []
            for s_ms, e_ms, spk in snapshot:
                lo = max(s_ms, v.model_start_ms)
                hi = min(e_ms, audio_end_ms)
                if hi > lo:
                    rel.append({
                        # + epoch_base_ms: сессия через эпоху — интервал от
                        # начала VAD-сессии (не от начала новой эпохи)
                        "interval": [
                            int(lo - v.model_start_ms + v.epoch_base_ms),
                            int(hi - v.model_start_ms + v.epoch_base_ms),
                        ],
                        "speaker_id": spk,
                    })
            if rel or v is current_vad:
                touched[v.session_id] = rel

        for sid, rel in touched.items():
            v = session.pf_vad_sessions[sid]
            if sid in session.pf_lost_vad_sessions:
                # identity_lost не перезаписывается: сегменты (если есть) — из
                # новой эпохи, статус фиксирует явную потерю непрерывности
                status = "identity_lost"
            elif v is current_vad:
                status = "finalized" if rel else "finalized_empty"
            else:
                status = "finalized"
            v.final_segments = rel  # кэш для дневного результата (один источник)
            await self._pf_upsert_vad_row(session, v, rel, status)

        # Актуализация дневного набора сегментов (для FULL-сохранения в
        # diarization_results) — из вырезанных сегментов сессий (клип по
        # реальному аудио; absolute = vad_start + interval).
        session.absolute_speaker_segments = []
        for v in session.pf_vad_sessions.values():
            for seg in v.final_segments:
                session.absolute_speaker_segments.append({
                    'speaker_id': seg['speaker_id'],
                    'absolute_start_ms': v.start_ms + seg['interval'][0],
                    'absolute_end_ms': v.start_ms + seg['interval'][1],
                    'relative_start_ms': seg['interval'][0],
                    'relative_end_ms': seg['interval'][1],
                })
        session.speaker_ids = {spk for _, _, spk in snapshot}

        if current_vad is None:
            return "ok"
        if current_vad.session_id in touched and touched[current_vad.session_id]:
            return "finalized"
        return "finalized_empty"

    async def _pf_handle_continuity_loss(self, session: StoreSession, reason: str):
        """§8: явная потеря непрерывности sequence (Triton). Новая эпоха."""
        logger.error(
            "PF:CONTINUITY_LOSS store=%s date=%s epoch=%d reason=%s",
            session.store_id, session.current_date, session.identity_epoch, reason
        )
        # Текущая (незавершённая) VAD-сессия помечается identity_lost;
        # запоминание в pf_lost_vad_sessions — статус выживет в новых эпохах.
        # epoch_base (аудио до разрыва) сохраняется, чтобы вторая часть той же
        # VAD-сессии в новой эпохе осталась согласована с абсолютным временем.
        cur_id = session.pf_current_vad_session
        if cur_id:
            session.pf_lost_vad_sessions.add(cur_id)
            if cur_id in session.pf_vad_sessions:
                v = session.pf_vad_sessions[cur_id]
                session.pf_vad_epoch_base[cur_id] = v.audio_sent_ms
                if v.status not in ("finalized", "finalized_empty", "finalized_full", "identity_lost"):
                    v.status = "identity_lost"
                    await self._pf_upsert_vad_row(session, v, [], "identity_lost")
        # Неотправленный хвост буфера невосстановим и НЕ попадает в новую эпоху
        # (иначе аудио одной VAD-сессии смешалось бы с другой на таймлайне)
        session.audio_buffer.clear()
        session.buffered_duration_ms = 0
        session.identity_epoch += 1
        await self._pf_begin_epoch(session, reason=f"continuity_loss:{reason}")

    async def _pf_finalize_day(self, session: StoreSession):
        """FULL финализация дня: финальный снапшот, все строки VAD-сессий,
        дневной результат, освобождение sequence (sequence_end=True)."""
        # День без аудио (эпоха не начиналась): sequence не создавалась —
        # нечего финализировать, только фиксируем статус дня
        if not session.pf_initialized:
            await self._pf_upsert_daily_state(session, status="finalized")
            session.finalization_requested = True
            session.active = False
            logger.info(
                "PF:FULL_DAY_EMPTY store=%s date=%s (no epoch, nothing to release)",
                session.store_id, session.current_date
            )
            return

        # Хвост буфера (текущая незавершённая VAD-сессия) — ячейками, PARTIAL не нужен
        if session.pf_current_vad_session:
            await self._pf_flush_buffer(session, send_partial=False)

        if session.global_chunk_id > 0:
            silence = np.zeros(MODEL_CHUNK_MS * SAMPLE_RATE // 1000, dtype=np.int16)
            parameters = {
                "sample_rate": "16000",
                "window_fs": "1.52",
                "period_fs": "0.7",
                "frame_shift": "10",
                "max_speaker": "20",
                "num_speaker": "0",
                "use_audiogram_vad": "True",
                "partial_finalization": "False",
            }
            logger.info(
                "PF:FULL_REQUEST store=%s date=%s epoch=%d chunks=%d timeline_ms=%d",
                session.store_id, session.current_date,
                session.identity_epoch, session.global_chunk_id,
                session.model_timeline_ms
            )
            response = await self._pf_send_request(
                session, silence, 0, parameters,
                sequence_end=True, request_tag="full"
            )
            snapshot = self._pf_parse_snapshot(response)
        else:
            snapshot = []

        # Все строки эпохи — финальный статус (лечит и упущенные PG-сохранения)
        # Границы вырезки — по реальному аудио сессии (см. _pf_apply_snapshot)
        for v in session.pf_vad_sessions.values():
            if v.model_start_ms is None or v.model_end_ms is None:
                continue
            audio_end_ms = v.model_start_ms + v.audio_sent_ms
            rel = []
            for s_ms, e_ms, spk in snapshot:
                lo = max(s_ms, v.model_start_ms)
                hi = min(e_ms, audio_end_ms)
                if hi > lo:
                    rel.append({
                        "interval": [
                            int(lo - v.model_start_ms + v.epoch_base_ms),
                            int(hi - v.model_start_ms + v.epoch_base_ms),
                        ],
                        "speaker_id": spk,
                    })
            if v.session_id in session.pf_lost_vad_sessions:
                status = "identity_lost"
            else:
                status = "finalized_full" if rel else "finalized_empty"
            v.final_segments = rel
            await self._pf_upsert_vad_row(session, v, rel, status)

        # Дневной результат — из ТЕХ ЖЕ вырезанных сегментов VAD-сессий
        # (один источник истины: absolute = vad_start_time + interval)
        daily_segments = []
        for v in session.pf_vad_sessions.values():
            for seg in v.final_segments:
                daily_segments.append({
                    'speaker_id': seg['speaker_id'],
                    'absolute_start_ms': v.start_ms + seg['interval'][0],
                    'absolute_end_ms': v.start_ms + seg['interval'][1],
                    'relative_start_ms': seg['interval'][0],
                    'relative_end_ms': seg['interval'][1],
                })
        session.absolute_speaker_segments = daily_segments
        if session.absolute_speaker_segments:
            sellers_list = list(session.seller_ids) if session.seller_ids else None
            await self.save_diarization_result(
                session.store_id, session.absolute_speaker_segments, sellers_list
            )
        await self._pf_upsert_daily_state(session, status="finalized")
        session.finalization_requested = True
        session.active = False
        logger.info(
            "PF:FULL_DAY_FINALIZED store=%s date=%s epoch=%d segments=%d vad_sessions=%d",
            session.store_id, session.current_date, session.identity_epoch,
            len(snapshot), len(session.pf_vad_sessions)
        )

    async def _send_buffered_audio_to_streaming(self, session: StoreSession):
        """Отправляет накопленное аудио из буфера в streaming сессию (diarization_online)."""
        if not session.audio_buffer:
            return
        
        # Concatenate all audio chunks in buffer
        concatenated_audio = np.concatenate([chunk[2] for chunk in session.audio_buffer])
        total_chunks_in_buffer = len(session.audio_buffer)
        
        # Для сквозной нумерации спикеров за день: sequence_end ТОЛЬКО при финализации в 22:00
        # Не использовать is_end из VAD-сессии
        is_end = False
        
        logger.info(
            "Store %s: Sending buffered audio to diarization_online (%d chunks, %d ms total, global_chunk_id=%d)",
            session.store_id, total_chunks_in_buffer, session.buffered_duration_ms, session.global_chunk_id
        )
        
        # Create vad_marks with actual audio duration
        audio_duration_ms = int(len(concatenated_audio) * 1000 / SAMPLE_RATE)
        vad_marks = self._create_vad_marks(audio_duration_ms)
        vad_marks_np = np.array([[vad_marks]], dtype=object)
        
        # Prepare input
        input_np = np.zeros((1, len(concatenated_audio)), dtype=np.int16)
        input_np[0][:len(concatenated_audio)] = concatenated_audio[:len(concatenated_audio)]
        
        # chunk_id for diarization_online model (global sequential counter)
        chunk_id_np = np.array([[session.global_chunk_id]], dtype=np.uint16)
        
        inputs = [
            InferInput("input", input_np.shape, np_to_triton_dtype(input_np.dtype)),
            InferInput("vad_marks", vad_marks_np.shape, "BYTES"),
            InferInput("chunk_id", chunk_id_np.shape, np_to_triton_dtype(chunk_id_np.dtype)),
        ]
        inputs[0].set_data_from_numpy(input_np)
        inputs[1].set_data_from_numpy(vad_marks_np)
        inputs[2].set_data_from_numpy(chunk_id_np)
        
        outputs = [InferRequestedOutput("DiarisationResponse")]
        
        parameters = {
            "sample_rate": "16000",
            "window_fs": "1.52",
            "period_fs": "0.7",
            "frame_shift": "10",
            "max_speaker": "20",
            "num_speaker": "0",
            "use_audiogram_vad": "True"  # Enable audiogram VAD for diarization_online
        }
        
        try:
            # Send async stream infer
            session.triton_client.async_stream_infer(
                self.model_name,
                inputs,
                request_id=f"{session.store_id}-buffered-{session.global_chunk_id}",
                outputs=outputs,
                parameters=parameters,
                sequence_id=session.sequence_id,
                sequence_start=(session.global_chunk_id == 0),
                sequence_end=is_end,
                enable_empty_final_response=True
            )
            
            session.total_chunks += total_chunks_in_buffer
            session.global_chunk_id += 1  # Increment global chunk_id for next batch
            session.last_activity = time.time()
            
        except Exception as e:
            # Check if this is a stream invalid state error
            error_msg = str(e)
            if "stream is no longer in valid state" in error_msg:
                logger.warning(
                    "STREAM_INVALID: Store %s date=%s error=%s. Attempting recovery...",
                    session.store_id, session.current_date, error_msg
                )
                
                # Try to recover the stream
                recovery_success = await self._recover_stream_session(session)
                
                if recovery_success:
                    # Retry sending the buffered audio with new session
                    logger.info(
                        "STREAM_RECOVERY_RETRY: Store %s re-sending %d chunks after recovery",
                        session.store_id, total_chunks_in_buffer
                    )
                    # Recursive call with exponential backoff could be added here
                    # For now, just retry once
                    session.triton_client.async_stream_infer(
                        self.model_name,
                        inputs,
                        request_id=f"{session.store_id}-buffered-retry-{session.total_chunks}",
                        outputs=outputs,
                        parameters=parameters,
                        sequence_id=session.sequence_id,
                        sequence_start=True,  # New sequence starts here
                        sequence_end=is_end,
                        enable_empty_final_response=True
                    )
                    session.total_chunks += total_chunks_in_buffer
                    session.last_activity = time.time()
                else:
                    logger.error(
                        "STREAM_RECOVERY_FAILED: Store %s date=%s. Session marked inactive.",
                        session.store_id, session.current_date
                    )
            else:
                # Re-raise other errors
                raise

    async def _send_chunk_to_streaming(self, session: StoreSession, audio_data: np.ndarray, chunk_id: int, is_end: bool):
        """Отправляет чанк в streaming сессию (legacy, kept for compatibility)."""
        vad_marks = self._create_vad_marks()
        vad_marks_np = np.array([[vad_marks]], dtype=object)
        
        # Prepare input
        input_np = np.zeros((1, len(audio_data)), dtype=np.int16)
        input_np[0][:len(audio_data)] = audio_data[:len(audio_data)]
        
        inputs = [
            InferInput("input", input_np.shape, np_to_triton_dtype(input_np.dtype)),
            InferInput("vad_marks", vad_marks_np.shape, "BYTES"),
        ]
        inputs[0].set_data_from_numpy(input_np)
        inputs[1].set_data_from_numpy(vad_marks_np)
        
        outputs = [InferRequestedOutput("DiarisationResponse")]
        
        parameters = {
            "sample_rate": "16000",
            "window_fs": "1.52",
            "period_fs": "0.7",
            "frame_shift": "10",
            "max_speaker": "20",
            "num_speaker": "0",
            "use_audiogram_vad": "False"
        }
        
        # Send async stream infer
        session.triton_client.async_stream_infer(
            self.model_name,
            inputs,
            request_id=f"{session.store_id}-{chunk_id}",
            outputs=outputs,
            parameters=parameters,
            sequence_id=session.sequence_id,
            sequence_start=(session.total_chunks == 0),
            sequence_end=is_end,
            enable_empty_final_response=True
        )
        
        session.total_chunks += 1
        session.last_activity = time.time()
        
        logger.debug("Sent chunk %d to store %s (total: %d, is_end: %s)", 
                     chunk_id, session.store_id, session.total_chunks, is_end)

    async def _check_for_responses(self, session: StoreSession, timeout: float = 1.0, is_partial_finalization: bool = False):
        """Проверяет наличие ответов от Triton (diarization_online).
        
        diarization_online returns results at sequence_end=True (full finalization)
        or at partial_finalization=True (partial finalization).
        
        Args:
            session: StoreSession to check responses for
            timeout: Timeout for getting responses
            is_partial_finalization: If True, append segments instead of clearing
        """
        if not session.user_data or not session.active:
            return
        
        try:
            while True:
                msg_type, msg = session.user_data._completed_requests.get(timeout=0.1)
                
                if msg_type == "error":
                    logger.error("Inference error for store %s: %s", session.store_id, msg)
                    continue
                
                elif msg_type == "result":
                    if msg is None:
                        continue
                    
                    try:
                        output_np = msg.as_numpy("DiarisationResponse")
                        if output_np is not None and output_np.size > 0:
                            # Parse response
                            diarization_bytes = output_np.tolist()
                            from diarization_protocol import output_pb2
                            diarization_result = output_pb2.DiarisationResponse.FromString(diarization_bytes)
                            
                            # Clear previous segments ONLY for full finalization
                            # For partial finalization, we append new segments
                            if not is_partial_finalization:
                                session.absolute_speaker_segments.clear()
                                session.speaker_ids.clear()
                                logger.debug("Store %s: Cleared segments for full finalization", session.store_id)
                            
                            # Process segments
                            new_speakers = []
                            for speaker_segment in diarization_result.speaker_segment:
                                if len(speaker_segment.va_marks) >= 2:
                                    speaker_id = speaker_segment.speaker_id
                                    relative_start_ms = speaker_segment.va_marks[0].offset_ms
                                    relative_end_ms = speaker_segment.va_marks[1].offset_ms
                                    
                                    # Convert to absolute time
                                    absolute_start_ms = relative_to_absolute_time(session, relative_start_ms)
                                    absolute_end_ms = relative_to_absolute_time(session, relative_end_ms)
                                    
                                    # Save segment with absolute time
                                    segment_data = {
                                        'speaker_id': speaker_id,
                                        'absolute_start_ms': absolute_start_ms,
                                        'absolute_end_ms': absolute_end_ms,
                                        'relative_start_ms': relative_start_ms,
                                        'relative_end_ms': relative_end_ms
                                    }
                                    session.absolute_speaker_segments.append(segment_data)
                                    
                                    log_msg = "PARTIAL Segment" if is_partial_finalization else "FINAL Segment"
                                    logger.debug(
                                        "Store %s: %s speaker=%d rel=%d-%d abs=%d-%d",
                                        session.store_id, log_msg, speaker_id,
                                        relative_start_ms, relative_end_ms,
                                        absolute_start_ms, absolute_end_ms
                                    )
                                    
                                    if speaker_id not in session.speaker_ids:
                                        session.speaker_ids.add(speaker_id)
                                        new_speakers.append(speaker_id)
                            
                            log_type = "PARTIAL" if is_partial_finalization else "FINAL"
                            logger.info(
                                "Store %s: Received %s diarization results: %d new segments, total=%d, speakers=%s",
                                session.store_id, log_type, len(new_speakers),
                                len(session.absolute_speaker_segments), sorted(session.speaker_ids)
                            )
                            
                            self.stats['total_speakers_detected'] += len(new_speakers)
                            
                            # Save segments to database
                            if session.absolute_speaker_segments:
                                sellers_list = list(session.seller_ids) if session.seller_ids else None
                                await self.save_diarization_result(session.store_id, session.absolute_speaker_segments, sellers_list)
                    
                    except Exception as e:
                        logger.debug("Failed to parse response: %s", e)
                        continue
                        
        except Exception:
            pass  # No more responses available

    async def _send_partial_finalization_request(self, session: StoreSession):
        """
        Отправляет partial finalization запрос (без sequence_end).
        
        Это позволяет получить результаты диаризации без удаления state.
        Speaker IDs сохраняются между partial finalization запросами.
        
        Args:
            session: StoreSession для partial finalization
        """
        logger.info(
            "PARTIAL_FINALIZATION_REQUEST: Store %s date=%s chunks=%d",
            session.store_id, session.current_date, session.total_chunks
        )
        
        if not session.buffer_audio.size:
            logger.warning("PARTIAL_FINALIZATION_EMPTY: No audio in buffer for %s", session.store_id)
            return
        
        audio_data = session.buffer_audio.copy()
        audio_duration_ms = len(audio_data) / SAMPLE_RATE * 1000
        
        vad_marks = self._create_vad_marks(int(audio_duration_ms))
        vad_marks_np = np.array([[vad_marks]], dtype=object)
        
        input_np = audio_data.reshape(1, -1)
        chunk_id_np = np.array([[session.global_chunk_id]], dtype=np.uint16)
        
        inputs = [
            InferInput("input", input_np.shape, np_to_triton_dtype(input_np.dtype)),
            InferInput("vad_marks", vad_marks_np.shape, "BYTES"),
            InferInput("chunk_id", chunk_id_np.shape, np_to_triton_dtype(chunk_id_np.dtype)),
        ]
        inputs[0].set_data_from_numpy(input_np)
        inputs[1].set_data_from_numpy(vad_marks_np)
        inputs[2].set_data_from_numpy(chunk_id_np)
        
        outputs = [InferRequestedOutput("DiarisationResponse")]
        
        parameters = {
            "sample_rate": "16000",
            "window_fs": "1.52",
            "period_fs": "0.7",
            "frame_shift": "10",
            "max_speaker": "20",
            "num_speaker": "0",
            "use_audiogram_vad": "True",
            "partial_finalization": "True"  # ← Partial finalization!
        }
        
        session.triton_client.async_stream_infer(
            self.model_name,
            inputs,
            request_id=f"{session.store_id}-partial-final-{session.global_chunk_id}",
            outputs=outputs,
            parameters=parameters,
            sequence_id=session.sequence_id,
            sequence_start=False,
            sequence_end=False,  # ← НЕ sequence_end!
            enable_empty_final_response=True
        )
        
        session.global_chunk_id += 1
        session.buffer_audio = np.array([])  # Очистить буфер
        
        # Ждём ответ (partial finalization mode)
        await self._check_for_responses(session, timeout=10.0, is_partial_finalization=True)

    async def _send_finalization_request(self, session: StoreSession):
        """
        Отправляет sequence_end=True для ПОЛНОЙ финализации сессии diarization_online.
        
        diarization_online returns results when sequence_end=True is sent.
        This method sends a minimal request to trigger FULL finalization (state is deleted).
        
        Args:
            session: StoreSession to finalize
        """
        logger.info(
            "FULL_FINALIZATION_REQUEST: Store %s date=%s chunks=%d",
            session.store_id, session.current_date, session.total_chunks
        )
        
        # Создаём минимальный запрос с sequence_end=True
        # Используем пустой или минимальный аудио чанк
        empty_audio = np.zeros(16000, dtype=np.int16)  # 1 секунда тишины
        
        audio_duration_ms = 1000
        vad_marks = self._create_vad_marks(audio_duration_ms)
        vad_marks_np = np.array([[vad_marks]], dtype=object)
        
        input_np = empty_audio.reshape(1, -1)
        chunk_id_np = np.array([[session.global_chunk_id]], dtype=np.uint16)
        
        inputs = [
            InferInput("input", input_np.shape, np_to_triton_dtype(input_np.dtype)),
            InferInput("vad_marks", vad_marks_np.shape, "BYTES"),
            InferInput("chunk_id", chunk_id_np.shape, np_to_triton_dtype(chunk_id_np.dtype)),
        ]
        inputs[0].set_data_from_numpy(input_np)
        inputs[1].set_data_from_numpy(vad_marks_np)
        inputs[2].set_data_from_numpy(chunk_id_np)
        
        outputs = [InferRequestedOutput("DiarisationResponse")]
        
        parameters = {
            "sample_rate": "16000",
            "window_fs": "1.52",
            "period_fs": "0.7",
            "frame_shift": "10",
            "max_speaker": "20",
            "num_speaker": "0",
            "use_audiogram_vad": "True",
            "partial_finalization": "False"  # ← Full finalization
        }
        
        # Отправляем финальный запрос с sequence_end=True
        session.triton_client.async_stream_infer(
            self.model_name,
            inputs,
            request_id=f"{session.store_id}-full-finalization",
            outputs=outputs,
            parameters=parameters,
            sequence_id=session.sequence_id,
            sequence_start=False,
            sequence_end=True,  # ← ПОЛНАЯ ФИНАЛИЗАЦИЯ
            enable_empty_final_response=True
        )
        
        session.global_chunk_id += 1
        
        # Ждём финальный ответ
        await self._check_for_responses(session, timeout=30.0)

    async def _finalize_daily_session(self, session: StoreSession):
        """
        Finalize a daily session and save results.
        
        Args:
            session: StoreSession to finalize
        """
        logger.info(
            "DAILY_SESSION_FINALIZING: Store %s date=%s chunks=%d segments=%d",
            session.store_id, session.current_date,
            session.total_chunks, len(session.absolute_speaker_segments)
        )

        if self.vad_session_pf_enabled:
            # PF: своя последовательность (снапшот → строки VAD-сессий → дневной
            # результат → sequence_end), production-путь ниже не используется
            await self._pf_finalize_day(session)
            if session.triton_client:
                try:
                    session.triton_client.stop_stream()
                    session.triton_client.close()
                except Exception as e:
                    logger.warning("PF: close triton client after FULL failed: %s", e)
            session.active = False
            logger.info(
                "DAILY_SESSION_FINALIZED: Store %s date=%s (PF)",
                session.store_id, session.current_date
            )
            return

        try:
            # Save all segments to database FIRST (before closing Triton session)
            if session.absolute_speaker_segments:
                session_id = f"{session.current_date}_{session.store_id}"
                sellers_list = list(session.seller_ids) if session.seller_ids else None
                
                await self.save_diarization_result(
                    session.store_id,
                    session.absolute_speaker_segments,
                    sellers_list
                )
            
            # Send finalization request to Triton
            if session.triton_client and session.active:
                await self._send_finalization_request(session)
            
            # Close Triton session
            if session.triton_client:
                session.triton_client.stop_stream()
                session.triton_client.close()
            
            session.active = False
            
            logger.info(
                "DAILY_SESSION_FINALIZED: Store %s date=%s segments=%d speakers=%d",
                session.store_id, session.current_date,
                len(session.absolute_speaker_segments), len(session.speaker_ids)
            )
            
        except Exception as e:
            logger.exception(
                "DAILY_SESSION_FINALIZATION_FAILED: Store %s date=%s error=%s",
                session.store_id, session.current_date, e
            )
            session.active = False
            raise

    async def _handle_daily_session_rollover(self, store_id: str, new_date: str) -> StoreSession:
        """
        Handle daily session rollover for a store.
        
        Args:
            store_id: Store identifier
            new_date: New date (YYYY-MM-DD)
        
        Returns:
            StoreSession for the date (existing or new)
        """
        current_session = self.store_sessions.get(store_id)
        
        if current_session and current_session.current_date != new_date:
            # Check if this is a new day (not a late chunk from previous day)
            if new_date > current_session.current_date:
                # Finalize old session
                logger.info(
                    "DAILY_SESSION_ROLLOVER: Store %s transitioning from %s to %s",
                    store_id, current_session.current_date, new_date
                )
                
                # Finalize old session if it has data
                if current_session.total_chunks > 0:
                    try:
                        await self._finalize_daily_session(current_session)
                    except Exception as e:
                        logger.error("Failed to finalize old session: %s", e)
                
                # Create new session for new date
                new_session = StoreSession(
                    store_id=store_id,
                    sequence_id=str(uuid.uuid4()),
                    current_date=new_date,
                    active=True,
                )
                self.store_sessions[store_id] = new_session
                
                # Ensure Triton session
                await self._ensure_store_session(store_id)
                
                logger.info(
                    "DAILY_SESSION_CREATED: Store %s date=%s sequence_id=%s",
                    store_id, new_date, new_session.sequence_id
                )
                
                return new_session
            elif new_date < current_session.current_date:
                # Late chunk from previous day - ignore with warning
                logger.warning(
                    "LATE_CHUNK_RECEIVED: Store %s chunk_date=%s current_date=%s ignoring",
                    store_id, new_date, current_session.current_date
                )
                return None
        
        # No rollover needed - reuse existing session
        if current_session:
            logger.debug("DAILY_SESSION_REUSED: Store %s date=%s", store_id, new_date)
            return current_session
        
        # First session for this store
        new_session = StoreSession(
            store_id=store_id,
            sequence_id=str(uuid.uuid4()),
            current_date=new_date,
            active=True,
        )
        self.store_sessions[store_id] = new_session
        await self._ensure_store_session(store_id)
        
        logger.info(
            "DAILY_SESSION_CREATED: Store %s date=%s sequence_id=%s",
            store_id, new_date, new_session.sequence_id
        )
        
        return new_session

    def _should_finalize_by_time(self, session: StoreSession) -> bool:
        """
        Проверяет, нужно ли финализировать сессию по времени (после 22:00).
        
        Returns:
            True если время >= 22:00 и финализация ещё не запрашивалась
        """
        if session.finalization_requested:
            return False
        
        now = datetime.now(MOSCOW_TZ)
        return now.hour >= 22

    async def _finalize_session_by_time(self, session: StoreSession) -> bool:
        """
        Финализирует сессию по времени (22:00).
        
        Args:
            session: StoreSession для финализации
        
        Returns:
            True если финализация выполнена успешно
        """
        if session.finalization_requested:
            logger.debug(
                "FINALIZATION_SKIPPED: Store %s already finalized",
                session.store_id
            )
            return False
        
        if session.total_chunks == 0:
            logger.warning(
                "FINALIZATION_EMPTY: Store %s has no chunks",
                session.store_id
            )
            return False
        
        # Устанавливаем флаг финализации
        session.finalization_requested = True
        
        logger.info(
            "FINALIZATION_BY_TIME: Store %s date=%s chunks=%d",
            session.store_id, session.current_date, session.total_chunks
        )
        
        # Отправляем последний чанк с sequence_end=True
        # Создаём пустой чанк для триггера финализации
        try:
            if self.vad_session_pf_enabled:
                # PF: финальный снапшот + все строки VAD-сессий + освобождение
                await self._pf_finalize_day(session)
                return True
            await self._send_finalization_request(session)
            return True
        except Exception as e:
            logger.error("FINALIZATION_FAILED: Store %s error=%s", session.store_id, e)
            session.finalization_requested = False  # Сбрасываем флаг при ошибке
            return False

    async def handle_event(self, event: dict):
        """Обработчик Kafka событий."""
        self.stats['total_events'] += 1
        
        # Filter by event type
        if event.get("type") != "audio_chunk_saved":
            return

        vad_session_id = event.get("session_id")
        timestamp_ms = event.get("timestamp_ms")  # ← Unix timestamp (абсолютное время)
        payload = event.get("payload", {})

        chunk_id = payload.get("chunk_id")
        s3_key = payload.get("s3_key")
        size_bytes = payload.get("size_bytes", 0)
        is_end = payload.get("is_end", False)

        if not vad_session_id or chunk_id is None or not s3_key or not timestamp_ms:
            logger.warning("Invalid event: missing required fields")
            return

        # Extract store_id
        store_id = self._get_store_id_from_session(vad_session_id)
        
        # Extract date from VAD session_id
        chunk_date = get_date_from_vad_session_id(vad_session_id)

        async with self.session_locks[store_id]:
            # Handle daily session rollover
            session = await self._handle_daily_session_rollover(store_id, chunk_date)
            
            # If session is None, it means this is a late chunk - ignore it
            if session is None:
                return
            
            # Проверка финализации по времени (22:00)
            if self._should_finalize_by_time(session):
                await self._finalize_session_by_time(session)
                # Создаём новую сессию для следующего дня
                session = await self._handle_daily_session_rollover(store_id, chunk_date)
            
            # Вычисляем длительность чанка
            duration_ms = calculate_chunk_duration_ms(size_bytes)
            
            # Обновляем временную шкалу для store_id
            await self._update_timeline(store_id, vad_session_id, chunk_id, timestamp_ms, duration_ms, is_end)
            
            # Download chunk
            wav_bytes = await self.get_s3_object(s3_key)
            
            # Parse WAV
            import io
            import wave
            with wave.open(io.BytesIO(wav_bytes), 'rb') as wf:
                pcm_data = wf.readframes(wf.getnframes())
            
            audio_array = np.frombuffer(pcm_data, dtype=np.int16)

            if self.vad_session_pf_enabled:
                # PF-протокол: буфер одной VAD-сессии, ячейки 3000 мс,
                # PARTIAL (снапшот + сохранение в PG) на каждом VAD session end
                await self._pf_handle_event_chunk(
                    session, vad_session_id, chunk_id, audio_array, is_end, duration_ms
                )
            else:
                # Production-путь (без флага) — не меняется
                # Add to buffer
                session.audio_buffer.append((vad_session_id, chunk_id, audio_array, is_end))
                session.buffered_duration_ms += duration_ms
                self.stats['total_chunks_processed'] += 1

                # Check if we have enough audio to send to model
                should_send = False
                if session.buffered_duration_ms >= MIN_AUDIO_DURATION_FOR_DIARIZATION_MS:
                    # Send when buffer reaches minimum duration
                    should_send = True
                elif time.time() - session.last_buffer_send_time > BUFFER_TIMEOUT_SECONDS:
                    # Send if buffer timeout exceeded (even if short)
                    should_send = True
                    logger.debug(
                        "Store %s: Buffer timeout exceeded (%.1f sec), sending %d ms of audio",
                        store_id, time.time() - session.last_buffer_send_time, session.buffered_duration_ms
                    )

                if should_send and session.audio_buffer:
                    # Send buffered audio to streaming
                    await self._send_buffered_audio_to_streaming(session)
                    # Clear buffer after sending
                    session.audio_buffer.clear()
                    session.buffered_duration_ms = 0
                    session.last_buffer_send_time = time.time()

                # Если VAD сессия закончилась — partial finalization
                if is_end:
                    logger.info(
                        "VAD_SESSION_END: Store %s vad_session=%s chunk_id=%d",
                        store_id, vad_session_id, chunk_id
                    )
                    # Partial finalization после каждой VAD сессии
                    await self._send_partial_finalization_request(session)

                # Check for responses periodically
                await self._check_for_responses(session)
            
            # Log every 100 chunks
            if self.stats['total_chunks_processed'] % 100 == 0:
                logger.info(
                    "Stats: events=%d chunks=%d speakers=%d stores=%d",
                    self.stats['total_events'],
                    self.stats['total_chunks_processed'],
                    self.stats['total_speakers_detected'],
                    len(self.store_sessions)
                )

    def _log_store_summary(self):
        """Логирование сводки по всем магазинам."""
        logger.info("\n" + "=" * 70)
        logger.info("STORE DIARIZATION SUMMARY")
        logger.info("=" * 70)
        
        for store_id, session in sorted(self.store_sessions.items()):
            if session.active and session.total_chunks > 0:
                logger.info(
                    "Store: %s | Chunks: %d | Speakers: %d | Speaker IDs: %s",
                    store_id, session.total_chunks, len(session.speaker_ids),
                    sorted(session.speaker_ids)
                )
        
        logger.info("-" * 70)
        logger.info(
            "Total: stores=%d chunks=%d speakers=%d",
            len(self.store_sessions),
            self.stats['total_chunks_processed'],
            self.stats['total_speakers_detected']
        )
        logger.info("=" * 70 + "\n")

    async def _schedule_daily_finalization(self):
        """
        Schedule daily finalization at 22:00 Moscow time.
        
        This method runs continuously and triggers finalization at 22:00 each day.
        """
        logger.info("DAILY_FINALIZATION_SCHEDULER_STARTED: Will finalize at 22:00 Moscow time")
        
        while self.finalization_enabled:
            try:
                now_moscow = datetime.now(MOSCOW_TZ)
                target_time = now_moscow.replace(hour=22, minute=0, second=0, microsecond=0)
                
                # If target time is in the past, schedule for tomorrow
                if target_time <= now_moscow:
                    from datetime import timedelta
                    target_time += timedelta(days=1)
                
                # Calculate wait time in seconds
                wait_seconds = (target_time - now_moscow).total_seconds()
                
                logger.info(
                    "DAILY_FINALIZATION_SCHEDULED: Next finalization at %s (in %.0f seconds)",
                    target_time.strftime("%Y-%m-%d %H:%M:%S %Z"), wait_seconds
                )
                
                # Wait until target time
                await asyncio.sleep(wait_seconds)
                
                # Trigger finalization
                await self._trigger_daily_finalization()
                
            except Exception as e:
                logger.exception("DAILY_FINALIZATION_SCHEDULER_ERROR: %s", e)
                # Wait 1 minute before retrying
                await asyncio.sleep(60)

    async def _trigger_daily_finalization(self):
        """
        Trigger finalization of all active daily sessions.
        
        This is called by the scheduler at 22:00 Moscow time.
        """
        logger.info("DAILY_FINALIZATION_STARTED: Triggering finalization for all active sessions")
        
        now_moscow = datetime.now(MOSCOW_TZ)
        target_date = now_moscow.strftime("%Y-%m-%d")
        
        # Get all active sessions
        active_sessions = [
            (store_id, session) 
            for store_id, session in self.store_sessions.items() 
            if session.active and session.total_chunks > 0
        ]
        
        logger.info(
            "DAILY_FINALIZATION_STORE_COUNT: Found %d active sessions to finalize",
            len(active_sessions)
        )
        
        # Finalize each session independently
        failed_count = 0
        success_count = 0
        
        for store_id, session in active_sessions:
            try:
                async with self.session_locks[store_id]:
                    logger.info(
                        "DAILY_FINALIZATION_STORE_STARTED: Store %s date=%s session_id=%s chunks=%d segments=%d",
                        store_id, session.current_date,
                        f"{session.current_date}_{store_id}",
                        session.total_chunks, len(session.absolute_speaker_segments)
                    )
                    
                    start_time = time.time()
                    
                    # Finalize the session
                    await self._finalize_daily_session(session)
                    
                    duration = time.time() - start_time
                    
                    logger.info(
                        "DAILY_FINALIZATION_STORE_COMPLETED: Store %s date=%s segments=%d speakers=%d duration=%.2fs",
                        store_id, session.current_date,
                        len(session.absolute_speaker_segments), len(session.speaker_ids), duration
                    )
                    
                    success_count += 1
                    
            except Exception as e:
                logger.exception(
                    "DAILY_FINALIZATION_STORE_FAILED: Store %s date=%s error=%s",
                    store_id, session.current_date, e
                )
                failed_count += 1
        
        logger.info(
            "DAILY_FINALIZATION_COMPLETED: Success=%d Failed=%d Total=%d",
            success_count, failed_count, len(active_sessions)
        )

    async def start(self):
        """Initialize database pool."""
        self.db_pool = await asyncpg.create_pool(self.db_dsn)

        # PF: проверка наличия таблиц (если флаг включён). Без таблиц фича отключается
        # в рантайме — production-поведение сохраняется, данные не теряются.
        if self.vad_session_pf_enabled:
            await self._check_vad_pf_tables()
            # Восстановление после рестарта worker'а в середине дня: состояние Triton
            # sequence утеряно вместе с процессом — новые эпохи; незавершённые
            # VAD-сессии помечаем identity_lost (явная потеря непрерывности, а не
            # молчаливое продолжение с теми же ID).
            if self.vad_pf_db_ready:
                await self._recover_daily_state_after_restart()
        logger.info("Database pool initialized for streaming diarization")

    async def stop(self):
        """Close database pool."""
        if self.db_pool:
            await self.db_pool.close()
            logger.info("Database pool closed")

    async def save_diarization_result(self, store_id: str, segments: List[dict], sellers: List[str] = None):
        """
        Save diarization result to database with absolute timestamps.
        
        Args:
            store_id: Store identifier
            segments: List of speaker segments with absolute timestamps
            sellers: List of seller_ids active during this session
        """
        if not self.db_pool:
            logger.warning("Database pool not initialized, skipping save")
            return
        
        try:
            # Get current_date from session
            session = self.store_sessions.get(store_id)
            if session and session.current_date:
                date_str = session.current_date
            else:
                date_str = datetime.now(MOSCOW_TZ).strftime("%Y-%m-%d")
            
            # Generate session_id: YYYY-MM-DD_STORE_ID
            session_id = f"{date_str}_{store_id}"
            
            # Format segments for storage
            speakers_json = json.dumps(segments, ensure_ascii=False)
            sellers_json = json.dumps(sellers or [], ensure_ascii=False)
            
            logger.info("Saving diarization result for session %s (%d segments)", session_id, len(segments))
            
            async with self.db_pool.acquire() as conn:
                result = await conn.execute(
                    """
                    INSERT INTO diarization_results (session_id, store_id, sellers, speakers, created_at, updated_at)
                    VALUES ($1, $2, $3, $4, NOW(), NOW())
                    ON CONFLICT (session_id)
                    DO UPDATE
                    SET speakers = EXCLUDED.speakers,
                        sellers = EXCLUDED.sellers,
                        updated_at = NOW();
                    """,
                    session_id,
                    store_id,
                    sellers_json,
                    speakers_json
                )
                logger.info("Saved diarization result for session %s (%d segments)", session_id, len(segments))
        except Exception as e:
            logger.exception("Failed to save diarization result for store %s: %s", store_id, e)

    async def run(self):
        """Запуск worker'а."""
        logger.info("Starting Streaming Diarization Worker")
        logger.info("Kafka: %s, topic: %s", self.kafka_bootstrap, self.kafka_topic)
        logger.info("Triton: %s, model: %s", self.triton_url, self.model_name)
        logger.info("S3: %s, bucket: %s", self.s3_endpoint, self.s3_bucket)
        logger.info("Database: %s", self.db_dsn)

        # Initialize database pool
        await self.start()

        consumer = AIOKafkaConsumer(
            self.kafka_topic,
            bootstrap_servers=self.kafka_bootstrap,
            group_id=self.kafka_group,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            auto_commit_interval_ms=5000
        )

        await consumer.start()
        logger.info("🚀 Streaming Diarization Worker started")

        # Start finalization scheduler
        self.finalization_task = asyncio.create_task(self._schedule_daily_finalization())
        logger.info("Finalization scheduler started")

        # Summary timer
        last_summary_time = time.time()
        summary_interval = 60  # seconds

        try:
            async for msg in consumer:
                try:
                    event = json.loads(msg.value.decode('utf-8'))
                    await self.handle_event(event)
                    
                    # Periodic summary
                    if time.time() - last_summary_time > summary_interval:
                        self._log_store_summary()
                        last_summary_time = time.time()
                        
                except json.JSONDecodeError:
                    logger.error("Failed to decode Kafka message")
                except Exception as e:
                    logger.exception("Failed to process Kafka message: %s", str(e))
        finally:
            # Stop finalization scheduler
            self.finalization_enabled = False
            if self.finalization_task:
                self.finalization_task.cancel()
                try:
                    await self.finalization_task
                except asyncio.CancelledError:
                    pass
                logger.info("Finalization scheduler stopped")
            
            # Cleanup
            logger.info("Shutting down streaming sessions...")
            
            for store_id, session in self.store_sessions.items():
                if session.triton_client:
                    session.triton_client.stop_stream()
                    session.triton_client.close()
            
            self._log_store_summary()
            
            await consumer.stop()
            await self.stop()
            logger.info("Streaming Diarization Worker stopped")


def configure_logging():
    """Настройка логирования."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stdout
    )


async def main():
    """Main entry point."""
    configure_logging()

    worker = StreamingDiarizationWorker()
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
