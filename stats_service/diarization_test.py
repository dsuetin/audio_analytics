"""Страница тестирования PF-модели `diarization_online_pf` (/diarization-test).

Ручной тест PARTIAL FINALIZATION + стабильных speaker ID через Triton gRPC.
Изолировано: без Kafka, PostgreSQL и S3; результаты — в REPORT_DIR/diarization_test
и в памяти процесса. Production-поток (worker, модели) не используется.
"""
import asyncio
import io
import json
import logging
import os
import queue
import re
import threading
import time
import uuid
import wave
from dataclasses import dataclass, field
from datetime import datetime as _dt, timedelta as _td, timezone as _tz
from pathlib import Path
from typing import Optional

import numpy as np
from fastapi import APIRouter, File, HTTPException, UploadFile
from fastapi.responses import FileResponse, HTMLResponse, Response

from stats_service.diarization_protocol import output_pb2

logger = logging.getLogger("stats_service.diarization_test")

router = APIRouter(prefix="/diarization-test", tags=["diarization-test"])

TRITON_URL = os.getenv("TRITON_PF_URL", "server_triton-speech-segmentation:8001")
MODEL_NAME = os.getenv("TRITON_PF_MODEL", "diarization_online_pf")
# Offline-memory mode (Stage 6): отдельная модель с постоянной памятью
# спикеров (ключ store_id+business_date). Дизайн:
# reports/OFFLINE_DIARIZATION_MEMORY_DESIGN.md §7. Та же Triton-сервер.
OFFLINE_MODEL_NAME = os.getenv(
    "TRITON_OFFLINE_MODEL", "diarization_offline_memory")
OFFLINE_MODES = ("new_day", "continue", "finish_day")
SAMPLE_RATE = 16000
DEFAULT_CHUNK_MS = 3000
PARTIAL_MODES = ("none", "each", "5", "10", "20", "manual", "before_full")

STORAGE = Path(os.getenv("REPORT_OUTPUT_DIR", "/reports")) / "diarization_test"

# tritonclient — ленивый импорт: production-образ stats_service может не
# содержать gRPC-зависимости (guarded include в api.py); страница тогда
# показывает понятную ошибку вместо падения всего сервиса.
try:
    from tritonclient.grpc import (
        InferenceServerClient,
        InferInput,
        InferRequestedOutput,
    )
    from tritonclient.utils import InferenceServerException
    TRITON_IMPORT_ERROR: Optional[str] = None
except Exception as _e:  # pragma: no cover
    InferenceServerClient = InferInput = InferRequestedOutput = None
    InferenceServerException = Exception
    TRITON_IMPORT_ERROR = str(_e)

# Stage 12: business date = Moscow UTC+3 (ФИКСИРОВАННЫЙ сдвиг, без DST) —
# никогда не UTC. Используется для default business_date в offline-run.
MSK = _tz(_td(hours=3), name="MSK")


def _require_triton():
    if TRITON_IMPORT_ERROR is not None:
        raise HTTPException(
            503,
            "gRPC-зависимости stats_service не установлены "
            f"({TRITON_IMPORT_ERROR}). Установите grpcio, tritonclient, "
            "protobuf, numpy (stats_service/requirements.txt) и перезапустите "
            "контейнер.",
        )


@dataclass
class TestSession:
    session_id: str
    filename: str
    pcm: np.ndarray                      # mono int16, 16 kHz
    file_info: dict
    chunk_ms: int = DEFAULT_CHUNK_MS
    partial_mode: str = "none"
    sequence_id: int = 0
    chunk_index: int = 0                 # отправленных модельных ячеек (аудио + сигналы)
    cells_sent: int = 0                  # только аудио-ячейки
    state: str = "uploaded"              # uploaded|running|paused|finalized|cancelled|error
    triton: object = None
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    partial_snapshots: list = field(default_factory=list)
    final_segments: list = field(default_factory=list)
    debug: list = field(default_factory=list)
    error: Optional[str] = None
    created: float = field(default_factory=time.time)
    # ---- ASR-ветка (параллельная, копия механизма asr_worker) ----
    asr: object = None                   # AsrBranch
    asr_task: "Optional[asyncio.Task]" = None
    asr_words: list = field(default_factory=list)  # attributed words (после FULL)
    # ---- offline-memory режим (diarization_offline_memory) ----
    offline: dict = field(default_factory=dict)  # результат последнего offline-run

    @property
    def audio_cells_total(self) -> int:
        spc = self.chunk_ms * SAMPLE_RATE // 1000
        return max(1, (len(self.pcm) + spc - 1) // spc)


class _PfTriton:
    """Paced-клиент Triton для одной тестовой сессии.

    Точная копия проверенного worker-паттерна: async_stream_infer + очередь
    callback'ов, одно запрос в полёте, enable_empty_final_response=True.
    """

    def __init__(self):
        self.q: "queue.Queue" = queue.Queue()
        self.client = InferenceServerClient(url=TRITON_URL)

    def _cb(self, result=None, error=None):
        if error:
            self.q.put(("error", error))
        else:
            self.q.put(("result", result))

    def start(self):
        self.client.start_stream(callback=self._cb)

    def model_ready(self) -> bool:
        try:
            return bool(self.client.is_model_ready(MODEL_NAME))
        except Exception as e:
            raise RuntimeError(f"Triton {TRITON_URL} недоступен: {e}")

    def send(self, seq_id: int, audio: np.ndarray, marks_bytes: bytes,
             chunk_id: int, sequence_start: bool, sequence_end: bool,
             partial_finalization: str, request_id: str,
             timeout: float = 120.0):
        """Один запрос + paced-ожидание ответа. Возврат: DiarisationResponse или None."""
        input_np = audio.astype(np.int16).reshape(1, -1)
        vad_np = np.array([[marks_bytes]], dtype=object)
        cid_np = np.array([[chunk_id]], dtype=np.uint16)
        inputs = [
            InferInput("input", input_np.shape, "INT16"),
            InferInput("vad_marks", vad_np.shape, "BYTES"),
            InferInput("chunk_id", cid_np.shape, "UINT16"),
        ]
        inputs[0].set_data_from_numpy(input_np)
        inputs[1].set_data_from_numpy(vad_np)
        inputs[2].set_data_from_numpy(cid_np)
        outputs = [InferRequestedOutput("DiarisationResponse")]
        params = {
            "sample_rate": "16000",
            "window_fs": "1.52",
            "period_fs": "0.7",
            "frame_shift": "10",
            "max_speaker": "20",
            "num_speaker": "0",
            "use_audiogram_vad": "True",
            "partial_finalization": partial_finalization,
        }
        self.client.async_stream_infer(
            MODEL_NAME, inputs, request_id=request_id, outputs=outputs,
            parameters=params, sequence_id=seq_id,
            sequence_start=sequence_start, sequence_end=sequence_end,
            enable_empty_final_response=True)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                msg_type, msg = self.q.get(timeout=0.5)
            except queue.Empty:
                continue
            if msg_type == "error":
                raise RuntimeError(f"Triton inference error: {msg}")
            if msg is None:
                continue
            try:
                out = msg.as_numpy("DiarisationResponse")
            except Exception:
                return None  # пустой финальный ответ (обычный для аудио-ячейки)
            if out is None or out.size == 0:
                return None
            data = out.tolist()
            if isinstance(data, (list, tuple)):
                data = data[0]
            if not isinstance(data, (bytes, bytearray)):
                data = bytes(data)
            return output_pb2.DiarisationResponse.FromString(data)
        raise TimeoutError(f"таймаут {timeout}s ожидания ответа Triton")


def _build_marks(actual_ms: int) -> bytes:
    """vad_marks ячейки: BEGIN 0 -> END actual_ms (пустые marks для сигнала)."""
    seg = output_pb2.SpeakerSegment()
    if actual_ms > 0:
        b = output_pb2.VoiceActivityMark()
        b.mark_type = output_pb2.VoiceActivityMark.VA_MARK_BEGIN
        b.offset_ms = 0
        e = output_pb2.VoiceActivityMark()
        e.mark_type = output_pb2.VoiceActivityMark.VA_MARK_END
        e.offset_ms = actual_ms
        seg.va_marks.extend([b, e])
    return seg.SerializeToString()


def _parse_segments(resp) -> list:
    """DiarisationResponse -> [{start_ms, end_ms, speaker_id}] (модельное время)."""
    out = []
    if resp is None:
        return out
    for seg in resp.speaker_segment:
        if len(seg.va_marks) >= 2:
            out.append({
                "start_ms": int(seg.va_marks[0].offset_ms),
                "end_ms": int(seg.va_marks[1].offset_ms),
                "speaker_id": int(seg.speaker_id),
            })
    out.sort(key=lambda x: (x["start_ms"], x["end_ms"]))
    return out


# ---------------------------------------------------------------------------
# Offline-memory mode: обычный (НЕ sequence) gRPC infer на весь WAV
# (диаризация оффлайн-моделью + слой памяти спикеров в модели).
# ---------------------------------------------------------------------------
_OFFLINE_CLIENT = None
_OFFLINE_CLIENT_LOCK = threading.Lock()


def _offline_client():
    global _OFFLINE_CLIENT
    _require_triton()
    with _OFFLINE_CLIENT_LOCK:
        if _OFFLINE_CLIENT is None:
            _OFFLINE_CLIENT = InferenceServerClient(url=TRITON_URL)
        return _OFFLINE_CLIENT


def _offline_key(store_id: str, business_date: str) -> str:
    """Ключ памяти — тот же формат, что у модели (MemoryStore.make_key)."""
    return f"{business_date}_{store_id}"


def _file_id_from_filename(filename: str) -> str:
    """Автоматический file_id из имени файла (без расширения, без спецсимволов)."""
    stem = Path(filename or "").stem
    return re.sub(r'[\\/:*?"<>|\s]+', "_", stem).strip("_") or "file"


def _offline_infer(pcm: np.ndarray, store_id: str, business_date: str,
                   file_id: str, memory_reset: int, file_start_ms: int,
                   request_id: str, confirm_reset: int = 0,
                   finish_day: int = 0):
    """Один синхронный infer на весь файл. Возврат: (DiarisationResponse, meta).

    Stage 12: memory_reset=new_day (confirm_reset — явное подтверждение
    стирания непустого дня), finish_day — закрыть день после коммита.
    Ошибки lifecycle (TritonModelException в модели) приходят сюда как
    InferenceServerException — вызывающий мапит их в HTTP 4xx."""
    client = _offline_client()
    if not client.is_model_ready(OFFLINE_MODEL_NAME):
        raise HTTPException(
            503,
            f"модель {OFFLINE_MODEL_NAME} не в состоянии READY на {TRITON_URL}. "
            "Загрузите модель: см. models/diarization_offline_memory/MOUNT.md "
            "(вариант A: docker cp + gRPC load).")
    n = len(pcm)
    dur_ms = n * 1000 // SAMPLE_RATE
    inputs = [
        InferInput("input", (1, n), "INT16"),
        InferInput("vad_marks", (1, 1), "BYTES"),
        InferInput("store_id", (1, 1), "BYTES"),
        InferInput("business_date", (1, 1), "BYTES"),
        InferInput("file_id", (1, 1), "BYTES"),
        InferInput("memory_reset", (1, 1), "INT32"),
        InferInput("file_start_ms", (1, 1), "INT64"),
        InferInput("confirm_reset", (1, 1), "INT32"),
        InferInput("finish_day", (1, 1), "INT32"),
    ]
    inputs[0].set_data_from_numpy(
        pcm.astype(np.int16, copy=False).reshape(1, -1))
    inputs[1].set_data_from_numpy(np.array([[_build_marks(dur_ms)]],
                                           dtype=object))
    inputs[2].set_data_from_numpy(
        np.array([[store_id.encode("utf-8")]], dtype=object))
    inputs[3].set_data_from_numpy(
        np.array([[business_date.encode("utf-8")]], dtype=object))
    inputs[4].set_data_from_numpy(
        np.array([[file_id.encode("utf-8")]], dtype=object))
    inputs[5].set_data_from_numpy(
        np.array([[int(bool(memory_reset))]], dtype=np.int32))
    inputs[6].set_data_from_numpy(
        np.array([[file_start_ms]], dtype=np.int64))
    inputs[7].set_data_from_numpy(
        np.array([[int(bool(confirm_reset))]], dtype=np.int32))
    inputs[8].set_data_from_numpy(
        np.array([[int(bool(finish_day))]], dtype=np.int32))
    resp = client.infer(
        OFFLINE_MODEL_NAME, inputs,
        outputs=[InferRequestedOutput("DiarisationResponse"),
                 InferRequestedOutput("memory_meta")],
        request_id=request_id)
    out = resp.as_numpy("DiarisationResponse")
    diar_resp = output_pb2.DiarisationResponse.FromString(bytes(out[0]))
    meta_raw = resp.as_numpy("memory_meta")
    meta = json.loads(bytes(meta_raw[0]).decode("utf-8"))
    return diar_resp, meta


def _decode_wav(data: bytes):
    """WAV bytes -> (pcm int16 mono 16 kHz, info). Исходный файл не изменяется."""
    try:
        wf = wave.open(io.BytesIO(data))
    except Exception as e:
        raise HTTPException(400, f"некорректный WAV: {e}")
    ch = wf.getnchannels()
    sw = wf.getsampwidth()
    sr = wf.getframerate()
    n = wf.getnframes()
    if ch <= 0 or sr <= 0 or n <= 0:
        raise HTTPException(400, "пустой/некорректный WAV-заголовок")
    raw = wf.readframes(n)
    info = {
        "channels": ch,
        "sample_width_bytes": sw,
        "sample_rate": sr,
        "frames": n,
        "duration_ms": int(n * 1000 / sr),
        "resampled": sr != SAMPLE_RATE,
        "mixed_to_mono": ch != 1,
    }
    if sw == 1:
        arr = np.frombuffer(raw, dtype=np.uint8).astype(np.int32) * 32767
    elif sw == 2:
        arr = np.frombuffer(raw, dtype=np.int16).astype(np.int32)
    elif sw == 3:
        b = np.frombuffer(raw, dtype=np.uint8).astype(np.int32)
        v = b[:, 0] | (b[:, 1] << 8) | (b[:, 2] << 16)
        arr = np.where(v >= 0x800000, v - 0x1000000, v)
    elif sw == 4:
        arr = np.frombuffer(raw, dtype=np.int32) >> 16
    else:
        raise HTTPException(
            400, f"неподдерживаемая разрядность {sw} байт "
                 "(float32 WAV не поддерживается модулем wave)")
    if ch > 1:
        arr = arr.reshape(-1, ch).mean(axis=1)
    if sr != SAMPLE_RATE:
        new_len = max(1, int(round(len(arr) / sr * SAMPLE_RATE)))
        old_x = np.arange(len(arr), dtype=np.float64)
        new_x = np.linspace(0.0, len(arr) - 1, new_len)
        arr = np.interp(new_x, old_x, arr)
    pcm = np.clip(arr, -32768, 32767).astype(np.int16)
    if len(pcm) < SAMPLE_RATE // 2:
        raise HTTPException(400, "аудио короче 50 мс — недостаточно для теста")
    return pcm, info


SESSIONS: dict = {}
_REGISTRY_LOCK = asyncio.Lock()


def _get(sid: str) -> TestSession:
    s = SESSIONS.get(sid)
    if s is None:
        raise HTTPException(404, f"сессия {sid} не найдена")
    return s


def _rehydrate_from_disk(sid: str):
    """Восстановление сессии с диска ПОСЛЕ перезапуска процесса.

    Аудио сохраняется на диск при upload (`{sid}_pcm16k_mono.pcm`,
    `{sid}_orig.wav`), поэтому сессия полностью воспроизводимая:
    pcm + filename/file_info из `{sid}_meta.json`; для старых загрузок
    (без meta) file_info реконструируется из заголовка `{sid}_orig.wav`.
    Возврат: TestSession или None (аудио для sid на диске нет).
    """
    safe = re.sub(r"[^A-Za-z0-9._-]", "", sid or "")
    if not safe:
        return None
    pcm_p = STORAGE / f"{safe}_pcm16k_mono.pcm"
    if not pcm_p.exists():
        return None
    try:
        pcm = np.frombuffer(pcm_p.read_bytes(), dtype=np.int16).copy()
    except Exception:
        logger.warning("diarization-test: rehydrate %s: pcm повреждён", sid)
        return None
    filename = f"{safe}_upload.wav"
    file_info = None
    seq_id = int(uuid.uuid4().int >> 32) & 0x7FFFFFFFFFFFFFFF
    meta_p = STORAGE / f"{safe}_meta.json"
    if meta_p.exists():
        try:
            m = json.loads(meta_p.read_text(encoding="utf-8"))
            filename = str(m.get("filename") or filename)
            if isinstance(m.get("file_info"), dict):
                file_info = m["file_info"]
            seq_id = int(m.get("sequence_id") or seq_id)
        except Exception:
            file_info = None
    if file_info is None:
        wav_p = STORAGE / f"{safe}_orig.wav"
        if wav_p.exists():
            try:
                wf = wave.open(str(wav_p))
                ch, sw, sr, n = (wf.getnchannels(), wf.getsampwidth(),
                                 wf.getframerate(), wf.getnframes())
                wf.close()
                file_info = {
                    "channels": ch, "sample_width_bytes": sw,
                    "sample_rate": sr, "frames": n,
                    "duration_ms": int(n * 1000 / sr),
                    "resampled": sr != SAMPLE_RATE,
                    "mixed_to_mono": ch != 1,
                }
            except Exception:
                file_info = None
    if file_info is None:
        n = len(pcm)
        file_info = {
            "channels": 1, "sample_width_bytes": 2, "sample_rate": SAMPLE_RATE,
            "frames": n, "duration_ms": n * 1000 // SAMPLE_RATE,
            "resampled": False, "mixed_to_mono": False,
        }
    return TestSession(
        session_id=sid, filename=filename, pcm=pcm,
        file_info=file_info, sequence_id=seq_id)


async def _get_or_rehydrate(sid: str) -> TestSession:
    """Сессия из памяти; если процесса не было (перезапуск) — восстановить
    с диска; если и на диске нет — 404 (как _get). Используется offline-
    эндпоинтами: их продолжение после рестарта возможно, т.к. аудио и
    результаты лежат на диске."""
    s = SESSIONS.get(sid)
    if s is not None:
        return s
    async with _REGISTRY_LOCK:
        s = SESSIONS.get(sid)
        if s is not None:
            return s
        s = await asyncio.to_thread(_rehydrate_from_disk, sid)
        if s is None:
            raise HTTPException(
                404, f"сессия {sid} не найдена (и нет сохранённого аудио на диске)")
        SESSIONS[sid] = s
        logger.info(
            "diarization-test: session %s rehydrated from disk (%d samples, %s)",
            sid, len(s.pcm), s.filename)
        return s


@router.post("/api/upload")
async def upload(file: UploadFile = File(...)):
    _require_triton()
    data = await file.read()
    if len(data) > 200 * 1024 * 1024:
        raise HTTPException(413, "файл больше 200 МБ")
    pcm, info = _decode_wav(data)
    sid = uuid.uuid4().hex[:12]
    s = TestSession(
        session_id=sid,
        filename=file.filename or "upload.wav",
        pcm=pcm,
        file_info=info,
        sequence_id=int(uuid.uuid4().int >> 32) & 0x7FFFFFFFFFFFFFFF,
    )
    async with _REGISTRY_LOCK:
        SESSIONS[sid] = s
    try:
        STORAGE.mkdir(parents=True, exist_ok=True)
        (STORAGE / f"{sid}_orig.wav").write_bytes(data)
        (STORAGE / f"{sid}_pcm16k_mono.pcm").write_bytes(pcm.tobytes())
        # Метаданные сессии на диске: после перезапуска процесса сессию можно
        # восстановить (rehydrate) из pcm + meta — оффлайн-прогон со старым
        # session_id снова возможен без повторной загрузки.
        (STORAGE / f"{sid}_meta.json").write_text(json.dumps({
            "filename": s.filename,
            "file_info": info,
            "sequence_id": s.sequence_id,
            "uploaded_at": round(time.time(), 3),
        }, ensure_ascii=False), encoding="utf-8")
    except Exception as e:
        logger.warning("diarization-test: storage save failed: %s", e)
    return {
        "session_id": sid,
        "filename": s.filename,
        "file": info,
        "sequence_id": s.sequence_id,
        "audio_cells_total": s.audio_cells_total,
        "chunk_ms_default": DEFAULT_CHUNK_MS,
        "partial_modes": list(PARTIAL_MODES),
        "model": MODEL_NAME,
        "triton_url": TRITON_URL,
    }


@router.get("/api/session/{sid}/audio")
async def audio_file(sid: str):
    """Возвращает исходный WAV для проигрывания в UI."""
    s = await _get_or_rehydrate(sid)
    p = STORAGE / f"{s.session_id}_orig.wav"
    if not p.exists():
        raise HTTPException(404, "аудио сессии не найдено на диске")
    return FileResponse(str(p), media_type="audio/wav", filename=s.filename)


@router.post("/api/session/{sid}/config")
async def set_config(sid: str, body: dict):
    s = _get(sid)
    async with s.lock:
        if s.state not in ("uploaded",):
            raise HTTPException(409, f"настройки только до запуска (state={s.state})")
        chunk_ms = int(body.get("chunk_ms", DEFAULT_CHUNK_MS))
        mode = str(body.get("partial_mode", "none"))
        if not (250 <= chunk_ms <= 10000):
            raise HTTPException(400, "chunk_ms: от 250 до 10000")
        if mode not in PARTIAL_MODES:
            raise HTTPException(400, f"partial_mode: один из {list(PARTIAL_MODES)}")
        s.chunk_ms = chunk_ms
        s.partial_mode = mode
        s.state = "running"
    return {"state": s.state, "chunk_ms": chunk_ms,
            "partial_mode": mode, "audio_cells_total": s.audio_cells_total}


@router.get("/api/session/{sid}")
async def status(sid: str):
    s = _get(sid)
    latest = s.partial_snapshots[-1] if s.partial_snapshots else None
    segs = s.final_segments if s.state == "finalized" else (
        latest["segments"] if latest else [])
    speakers = sorted({x["speaker_id"] for x in segs})
    return {
        "state": s.state,
        "error": s.error,
        "cells_sent": s.cells_sent,
        "audio_cells_total": s.audio_cells_total,
        "chunk_index": s.chunk_index,
        "chunk_ms": s.chunk_ms,
        "partial_mode": s.partial_mode,
        "sent_audio_ms": min(
            s.cells_sent * s.chunk_ms, s.file_info["duration_ms"]),
        "duration_ms": s.file_info["duration_ms"],
        "partial_count": len(s.partial_snapshots),
        "partial_snapshots": s.partial_snapshots,
        "speakers": speakers,
        "latest_segments": segs,
        "final": s.state == "finalized",
        "asr": _asr_status(s),
    }


def _init_triton(s: TestSession):
    _require_triton()
    if s.triton is not None:
        return
    s.triton = _PfTriton()
    s.triton.start()
    if not s.triton.model_ready():
        s.triton = None
        raise HTTPException(
            503,
            f"модель {MODEL_NAME} не в состоянии READY на {TRITON_URL}. "
            "Загрузите модель: см. models/diarization_online_pf/MOUNT.md "
            "(вариант A: docker cp + gRPC load).",
        )


def _start_asr(s: TestSession) -> dict:
    """Запускает параллельную ASR-ветку (копия asr_worker) на всём файле.

    Асинхронно: гRPC-прогон в отдельном потоке (asyncio.to_thread), не держит
    s.lock. Независима от прогресса diarization-ячеек. Идемпотентна.
    """
    if s.asr is not None and s.asr.state in ("running", "done"):
        return _asr_status(s)
    if s.state in ("finalized", "cancelled"):
        raise HTTPException(409, f"тест уже завершён (state={s.state})")
    try:
        from stats_service import asr_engine
    except Exception as e:  # pragma: no cover
        raise HTTPException(503, f"ASR-модуль недоступен: {e}")
    _require_triton()
    s.asr = asr_engine.AsrBranch(
        pcm=s.pcm, session_id=s.session_id,
        base_seq=(s.sequence_id + 1000003) & 0x7FFFFFFFFFFFFFFF)
    s.asr_task = asyncio.get_event_loop().create_task(
        _run_asr_in_thread(s))
    logger.info("diarization-test: ASR-ветка запущена session=%s", s.session_id)
    return _asr_status(s)


async def _run_asr_in_thread(s: TestSession):
    try:
        res = await asyncio.to_thread(s.asr.run)
        if res.error is None:
            s.asr_words = list(s.asr.words)
            # Offline: когда ASR-ветка закончилась, пересохраняем результат
            # на диск, чтобы персист-файл содержал полный word-level
            # транскрипт, даже если UI не запрашивал unified.json (например,
            # страница закрыта во время ASR).
            if (s.offline.get("segments")
                    and not s.offline.get("_persisted_with_asr")):
                s.offline["_persisted_with_asr"] = True
                _persist_offline(s)
    except Exception as e:  # pragma: no cover
        s.asr.error = str(e)
        logger.exception("diarization-test: ASR task failed session=%s", s.session_id)


def _asr_status(s: TestSession) -> dict:
    if s.asr is None:
        return {"state": "idle", "words": 0, "sequences_done": 0,
                "sequences_total": 0, "error": None}
    return {
        "state": s.asr.state,
        "error": s.asr.error,
        "words": len(s.asr.words),
        "latest_interim": s.asr.latest_interim[-300:],
        "sequences_done": s.asr.sequences_done,
        "sequences_total": s.asr.sequences_total,
        "chunks_streamed": s.asr.chunks_streamed,
        "chunks_total": s.asr.chunks_total,
    }


def _auto_partial_due(s: TestSession) -> bool:
    if s.partial_mode == "each":
        return True
    if s.partial_mode in ("5", "10", "20"):
        return s.cells_sent % int(s.partial_mode) == 0
    return False


def _do_debug(s: TestSession, tag: str, kind: str, chunk_id: int,
              ack_ms: int, segments: Optional[list] = None,
              error: Optional[str] = None):
    s.debug.append({
        "t": round(time.time(), 3),
        "tag": tag,
        "kind": kind,
        "chunk_id": chunk_id,
        "ack_ms": ack_ms,
        "segments": segments,
        "error": error,
    })


async def _send_cell(s: TestSession):
    """Одна аудио-ячейка (последняя — с доводом тишиной) + авто-PARTIAL."""
    spc = s.chunk_ms * SAMPLE_RATE // 1000
    offset = s.cells_sent * spc
    if offset >= len(s.pcm):
        raise HTTPException(400, "всё аудио отправлено — выполните FULL FINALIZATION")
    n = min(spc, len(s.pcm) - offset)
    cell = np.zeros(spc, dtype=np.int16)
    cell[:n] = s.pcm[offset:offset + n]
    actual_ms = int(n * 1000 / SAMPLE_RATE)
    _init_triton(s)
    t0 = time.monotonic()
    resp = await asyncio.to_thread(
        s.triton.send, s.sequence_id, cell, _build_marks(actual_ms),
        s.chunk_index, s.chunk_index == 0, False, "False",
        f"test-{s.session_id}-cell-{s.chunk_index}")
    ack_ms = int((time.monotonic() - t0) * 1000)
    cid = s.chunk_index
    s.chunk_index += 1
    s.cells_sent += 1
    segs = _parse_segments(resp)
    _do_debug(s, f"cell-{cid}", "audio", cid, ack_ms,
              segments=segs if segs else None)
    partial_done = False
    if _auto_partial_due(s):
        await _do_partial(s, auto=True)
        partial_done = True
    return {
        "cell": s.cells_sent,
        "chunk_id": cid,
        "ack_ms": ack_ms,
        "actual_ms": actual_ms,
        "is_last_cell": s.cells_sent >= s.audio_cells_total,
        "partial_after": partial_done,
        "latest_snapshot_segments": (
            s.partial_snapshots[-1]["segments"]
            if s.partial_snapshots else segs),
        "state": s.state,
    }


async def _do_partial(s: TestSession, auto: bool = False):
    """PARTIAL-сигнал: тишина 1 чанк, пустые marks, состояние сохраняется."""
    silence = np.zeros(s.chunk_ms * SAMPLE_RATE // 1000, dtype=np.int16)
    _init_triton(s)
    t0 = time.monotonic()
    resp = await asyncio.to_thread(
        s.triton.send, s.sequence_id, silence, _build_marks(0),
        s.chunk_index, False, False, "True",
        f"test-{s.session_id}-partial-{len(s.partial_snapshots)}")
    ack_ms = int((time.monotonic() - t0) * 1000)
    cid = s.chunk_index
    s.chunk_index += 1
    segs = _parse_segments(resp)
    snap = {
        "n": len(s.partial_snapshots) + 1,
        "t": round(time.time(), 3),
        "auto": auto,
        "chunk_id": cid,
        "ack_ms": ack_ms,
        "speakers": sorted({x["speaker_id"] for x in segs}),
        "segments": segs,
    }
    s.partial_snapshots.append(snap)
    _do_debug(s, f"partial-{snap['n']}", "partial", cid, ack_ms, segs)
    return snap


@router.post("/api/session/{sid}/send-chunk")
async def send_chunk(sid: str):
    s = _get(sid)
    async with s.lock:
        if s.state not in ("running", "paused"):
            raise HTTPException(409, f"тест не запущен (state={s.state})")
        if s.state == "paused":
            s.state = "running"
        return await _send_cell(s)


@router.post("/api/session/{sid}/partial")
async def manual_partial(sid: str):
    """Ручной PARTIAL (режим manual или любой — сериализуется lock'ом)."""
    s = _get(sid)
    async with s.lock:
        if s.state not in ("running", "paused"):
            raise HTTPException(409, f"тест не запущен (state={s.state})")
        snap = await _do_partial(s, auto=False)
    return snap


@router.post("/api/session/{sid}/asr/start")
async def asr_start(sid: str):
    """Запуск параллельной ASR-ветки (весь файл). Независимо от ячеек."""
    s = _get(sid)
    async with s.lock:
        if s.state not in ("uploaded", "running", "paused"):
            raise HTTPException(409, f"тест не запущен (state={s.state})")
        if s.state == "paused":
            s.state = "running"
        return _start_asr(s)


@router.post("/api/session/{sid}/full")
async def full_finalization(sid: str):
    """FULL: sequence_end=True — финальный снапшот, состояние освобождается."""
    s = _get(sid)
    async with s.lock:
        if s.state not in ("running", "paused"):
            raise HTTPException(409, f"тест не запущен (state={s.state})")
        if s.partial_mode == "before_full" and not s.partial_snapshots:
            await _do_partial(s, auto=True)
        silence = np.zeros(s.chunk_ms * SAMPLE_RATE // 1000, dtype=np.int16)
        _init_triton(s)
        t0 = time.monotonic()
        resp = await asyncio.to_thread(
            s.triton.send, s.sequence_id, silence, _build_marks(0),
            s.chunk_index, False, True, "False",
            f"test-{s.session_id}-full")
        ack_ms = int((time.monotonic() - t0) * 1000)
        cid = s.chunk_index
        s.chunk_index += 1
        s.final_segments = _parse_segments(resp)
        s.state = "finalized"
        _do_debug(s, "full", "full", cid, ack_ms, s.final_segments)
        _persist_result(s)
        return {
            "state": s.state,
            "chunk_id": cid,
            "ack_ms": ack_ms,
            "segments": s.final_segments,
            "speakers": sorted({x["speaker_id"] for x in s.final_segments}),
            "partial_count": len(s.partial_snapshots),
        }


@router.post("/api/session/{sid}/cancel")
async def cancel(sid: str):
    """Отмена с очисткой sequence: sequence_end=True (без сохранения результата)."""
    s = _get(sid)
    async with s.lock:
        if s.state in ("finalized", "cancelled"):
            return {"state": s.state}
        cleaned = False
        try:
            if s.triton is not None and s.chunk_index > 0:
                silence = np.zeros(
                    s.chunk_ms * SAMPLE_RATE // 1000, dtype=np.int16)
                await asyncio.to_thread(
                    s.triton.send, s.sequence_id, silence, _build_marks(0),
                    s.chunk_index, False, True, "False",
                    f"test-{s.session_id}-cancel")
                s.chunk_index += 1
                cleaned = True
        except Exception as e:
            _do_debug(s, "cancel", "cancel-cleanup", s.chunk_index,
                      0, error=str(e))
        s.state = "cancelled"
        s.error = None
        _do_debug(s, "cancel", "cancel", s.chunk_index, 0,
                  error=None if cleaned else "sequence не очищена")
        _persist_result(s)
        return {"state": s.state, "sequence_cleaned": cleaned}


def _persist_result(s: TestSession):
    try:
        STORAGE.mkdir(parents=True, exist_ok=True)
        payload = {
            "session_id": s.session_id,
            "model": MODEL_NAME,
            "triton_url": TRITON_URL,
            "filename": s.filename,
            "file_info": s.file_info,
            "chunk_ms": s.chunk_ms,
            "partial_mode": s.partial_mode,
            "sequence_id": s.sequence_id,
            "state": s.state,
            "partial_snapshots": s.partial_snapshots,
            "final_segments": s.final_segments,
            "debug": s.debug,
            "asr": _asr_status(s),
            "transcript_attributed": (
                _attribute_words(_asr_words_for(s), s.final_segments)
                if s.state == "finalized" else []),
        }
        (STORAGE / f"{s.session_id}_result.json").write_text(
            json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")
    except Exception as e:
        logger.warning("diarization-test: persist failed: %s", e)


def _export_json(s: TestSession) -> dict:
    return {
        "session_id": s.session_id,
        "model": MODEL_NAME,
        "filename": s.filename,
        "file_info": s.file_info,
        "chunk_ms": s.chunk_ms,
        "partial_mode": s.partial_mode,
        "state": s.state,
        "cells_sent": s.cells_sent,
        "partial_snapshots": s.partial_snapshots,
        "final_segments": s.final_segments,
    }


def _export_txt(s: TestSession) -> str:
    L = []
    L.append(f"diarization_online_pf test — {s.filename}")
    L.append(f"session={s.session_id} model={MODEL_NAME} triton={TRITON_URL}")
    L.append(f"chunk_ms={s.chunk_ms} partial_mode={s.partial_mode} state={s.state}")
    fi = s.file_info
    L.append(f"file: {fi['duration_ms']} ms, {fi['sample_rate']} Hz, "
             f"{fi['channels']} ch, {fi['sample_width_bytes']} B/sample")
    L.append(f"cells sent: {s.cells_sent}/{s.audio_cells_total}, "
             f"model cells (incl. signals): {s.chunk_index}")
    L.append("")
    for p in s.partial_snapshots:
        L.append(f"PARTIAL #{p['n']} (auto={p['auto']}, chunk_id={p['chunk_id']}, "
                 f"ack={p['ack_ms']} ms) speakers={p['speakers']}")
        for x in p["segments"]:
            L.append(f"  {x['start_ms']:>9} - {x['end_ms']:>9} ms  speaker {x['speaker_id']}")
    L.append("")
    if s.state == "finalized":
        L.append(f"FINAL ({len(s.final_segments)} segments):")
        for x in s.final_segments:
            L.append(f"  {x['start_ms']:>9} - {x['end_ms']:>9} ms  speaker {x['speaker_id']}")
    return "\n".join(L) + "\n"


# ---------------------------------------------------------------------------
# ASR + diarization: word-level атрибуция и единый вывод
# ---------------------------------------------------------------------------
def _attribute_words(words, segments):
    """Word-level speaker attribution по перекрытию интервалов.

    Каждое слово (абс. ms от начала WAV) сопоставляется с diarization-сегментом
    по максимальному перекрытию. Если лучшее перекрытие < 50% длительности слова
    (слово не покрыто речью / на стыке) -> UNKNOWN (0). Одно слово никогда не
    «вешает» одного спикера на весь длинный ASR-чанк: атрибуция строго по слову.
    """
    segs = [(x["start_ms"], x["end_ms"], x["speaker_id"]) for x in segments]
    out = []
    for w in words:
        wlen = max(1, w.end_ms - w.start_ms)
        best_spk, best_ov = 0, 0
        for ss, ee, sp in segs:
            ov = min(w.end_ms, ee) - max(w.start_ms, ss)
            if ov > best_ov:
                best_ov, best_spk = ov, sp
        cov = best_ov / wlen
        spk = best_spk if (best_ov > 0 and cov >= 0.5) else 0
        out.append({
            "start_ms": int(w.start_ms),
            "end_ms": int(w.end_ms),
            "text": w.word,
            "confidence": round(float(w.confidence), 3),
            "speaker_id": int(spk),
        })
    return out


def _fmt_ts(ms: int) -> str:
    ms = max(0, int(ms))
    h, r = divmod(ms, 3600000)
    m, r = divmod(r, 60000)
    sec, mm = divmod(r, 1000)
    return f"{h:02d}:{m:02d}:{sec:02d}.{mm:03d}"


def _asr_words_for(s: TestSession):
    if s.asr_words:
        return s.asr_words
    if s.asr is not None:
        return list(s.asr.words)
    return []


def _unified_payload(s: TestSession) -> dict:
    """Единый JSON: diarization-сегменты + ASR-транскрипт + word-атрибуция."""
    words = _attribute_words(_asr_words_for(s), s.final_segments)
    spk_map = {}
    for x in s.final_segments:
        e = spk_map.setdefault(
            x["speaker_id"], {"total_speech_ms": 0, "segments": 0})
        e["total_speech_ms"] += x["end_ms"] - x["start_ms"]
        e["segments"] += 1
    speakers = [{"speaker_id": k, **v} for k, v in sorted(spk_map.items())]
    return {
        "audio_file": s.filename,
        "duration_ms": s.file_info["duration_ms"],
        "session_id": s.session_id,
        "model_diarization": MODEL_NAME,
        "model_asr": "emformer_conformer_online_baseline_v1",
        "sample_rate": SAMPLE_RATE,
        "state": s.state,
        "speakers": speakers,
        "transcript": words,
        "diarization_segments": s.final_segments,
        "asr": _asr_status(s),
    }


def _unified_txt(s: TestSession) -> str:
    return _unified_txt_from(_unified_payload(s))


def _unified_txt_from(d: dict) -> str:
    """Единый TXT из unified-payload (один формат для online и offline)."""
    L = []
    L.append(f"Audio file: {d['audio_file']}  duration={d['duration_ms']} ms")
    L.append(f"Diarization: {d['model_diarization']}  "
             f"ASR: {d['model_asr']}  sample_rate={d['sample_rate']}")
    L.append(f"Words: {len(d['transcript'])}  "
             f"Segments: {len(d['diarization_segments'])}")
    L.append("")
    L.append("Speakers:")
    for sp in d["speakers"]:
        L.append(f"  SPEAKER {sp['speaker_id']}: "
                 f"speech={_fmt_ts(sp['total_speech_ms'])} "
                 f"({sp['total_speech_ms']} ms), segments={sp['segments']}")
    L.append("")
    L.append("Transcript (word-level speaker attribution):")
    runs = []
    for w in d["transcript"]:
        tok = w["text"].strip()
        if not tok:
            continue
        if runs and runs[-1]["speaker_id"] == w["speaker_id"]:
            runs[-1]["end_ms"] = w["end_ms"]
            runs[-1]["text"] = runs[-1]["text"] + " " + tok
        else:
            runs.append({"speaker_id": w["speaker_id"], "start_ms": w["start_ms"],
                         "end_ms": w["end_ms"], "text": tok})
    for r in runs:
        spk = "UNKNOWN" if r["speaker_id"] == 0 else f"SPEAKER {r['speaker_id']}"
        L.append(f"[{_fmt_ts(r['start_ms'])} - {_fmt_ts(r['end_ms'])}] "
                 f"{spk}: {r['text']}")
    return "\n".join(L) + "\n"


def _json_response(obj, filename=None) -> Response:
    r = Response(
        content=json.dumps(obj, ensure_ascii=False, indent=1),
        media_type="application/json")
    if filename:
        r.headers["Content-Disposition"] = (
            "attachment; filename=\"" + filename + "\"")
    return r


@router.get("/api/session/{sid}/export.json")
async def export_json(sid: str):
    s = _get(sid)
    return _json_response(_export_json(s), f"{sid}_result.json")


@router.get("/api/session/{sid}/export.txt")
async def export_txt(sid: str):
    s = _get(sid)
    r = Response(content=_export_txt(s),
                 media_type="text/plain; charset=utf-8")
    r.headers["Content-Disposition"] = (
        "attachment; filename=\"" + sid + "_result.txt\"")
    return r


@router.get("/api/session/{sid}/export.debug")
async def export_debug(sid: str):
    s = _get(sid)
    return _json_response({
        "session_id": s.session_id,
        "sequence_id": s.sequence_id,
        "triton_url": TRITON_URL,
        "model": MODEL_NAME,
        "requests": s.debug,
    }, f"{sid}_debug.json")


@router.get("/api/session/{sid}/export.unified.json")
async def export_unified_json(sid: str):
    s = _get(sid)
    if s.state != "finalized":
        raise HTTPException(409, "унифицированный отчёт доступен после FULL")
    return _json_response(_unified_payload(s), f"{sid}_unified.json")


@router.get("/api/session/{sid}/export.unified.txt")
async def export_unified_txt(sid: str):
    s = _get(sid)
    if s.state != "finalized":
        raise HTTPException(409, "унифицированный отчёт доступен после FULL")
    r = Response(content=_unified_txt(s),
                 media_type="text/plain; charset=utf-8")
    r.headers["Content-Disposition"] = (
        "attachment; filename=\"" + sid + "_unified.txt\"")
    return r


# ---------------------------------------------------------------------------
# Offline-memory mode (diarization_offline_memory) — Stage 6, дизайн §7.
#
# Весь WAV -> ОДИН синхронный infer (не sequence): глобальные speaker ID +
# память спикеров (SQLite в модели, ключ business_date_store_id). Режимы дня
# (Stage 12, lifecycle — см. reports/...STAGE12_LIFECYCLE.md):
#   new_day     — memory_reset=1; НЕПУСТОЙ день стирает ТОЛЬКО с
#                 confirm_reset=true (иначе явная ошибка 409);
#   continue    — продолжение дня; ошибка, если дня нет или он finished;
#   finish_day  — прогон + закрытие дня (реестр иммутабилен: новые файлы —
#                 ошибка; повторный finish_day того же файла — idempotent).
# business_date — Moscow UTC+3 (пустая дата = сегодня MSK, не UTC);
# файл не может пересекать полночь (start_ms + duration <= 86400000).
# Word-level ASR — существующая ветка asr_engine.AsrBranch (тот же механизм,
# что и у PF-режима), атрибуция слов в ГЛОБАЛЬНЫЕ сегменты (_attribute_words).
# Production-поток (8000) не затрагивается: только stand /diarization-test.
# ---------------------------------------------------------------------------
_OFFLINE_LAST_META: dict = {}  # key -> {"meta", "file_id", "mode", "at"}


def _offline_speaker_summary(segments, words=None):
    """Сводка по глобальным speaker ID (дисплейная статистика, без matching):
    время речи (сегменты) + число реплик (сегменты) + число слов (ASR-атрибуция,
    если words переданы; слова с UNKNOWN=0 учитываются в UNKNOWN-строке)."""
    spk = {}
    for x in segments or []:
        e = spk.setdefault(
            x["speaker_id"], {"total_speech_ms": 0, "segments": 0, "words": 0})
        e["total_speech_ms"] += x["end_ms"] - x["start_ms"]
        e["segments"] += 1
    for w in words or []:
        e = spk.setdefault(
            w.get("speaker_id", 0),
            {"total_speech_ms": 0, "segments": 0, "words": 0})
        e["words"] += 1
    return [{"speaker_id": k, **v} for k, v in sorted(spk.items())]


def _persist_offline(s: TestSession):
    try:
        off = s.offline
        if not off.get("segments"):
            return
        STORAGE.mkdir(parents=True, exist_ok=True)
        safe_fid = re.sub(r"[^A-Za-z0-9._-]", "_", off["file_id"])
        payload = {
            "at": round(time.time(), 3),
            "session_id": s.session_id,
            "model": OFFLINE_MODEL_NAME,
            "triton_url": TRITON_URL,
            "filename": s.filename,
            "file_info": s.file_info,
            "key": off["key"],
            "store_id": off["store_id"],
            "business_date": off["business_date"],
            "file_id": off["file_id"],
            "file_start_ms": off["file_start_ms"],
            "mode": off["mode"],
            "memory_reset": off["memory_reset"],
            "finish_day": off.get("finish_day", False),
            "day_state": off.get("day_state"),
            "elapsed_s": off["elapsed_s"],
            "idempotent": off["idempotent"],
            "sha256": off["sha256"],
            "segments": off["segments"],
            "meta": off["meta"],
            "debug": off.get("debug", []),
            "asr": _asr_status(s),
        }
        # word-level транскрипт с атрибуцией (dict'ы; AsrWord-объекты НЕ
        # сериализуются и не подходят в сводку по спикерам)
        attr = _attribute_words(_asr_words_for(s), off["segments"])
        payload["transcript_attributed"] = attr
        payload["speakers"] = _offline_speaker_summary(off["segments"], attr)
        payload["asr_words_total"] = len(attr)
        payload["asr_words_attributed"] = sum(
            1 for w in attr if w.get("speaker_id", 0) > 0)
        (STORAGE / f"offline_{s.session_id}_{safe_fid}.json").write_text(
            json.dumps(payload, ensure_ascii=False, indent=1),
            encoding="utf-8")
    except Exception as e:
        logger.warning("diarization-test: offline persist failed: %s", e)


def _offline_unified(s: TestSession) -> dict:
    """Единый offline-отчёт: глобальные сегменты + память + word-атрибуция."""
    off = s.offline
    words = _attribute_words(_asr_words_for(s), off["segments"])
    speakers = _offline_speaker_summary(off["segments"], words)
    return {
        "audio_file": s.filename,
        "duration_ms": s.file_info["duration_ms"],
        "session_id": s.session_id,
        "mode_offline": "offline_memory",
        "model_diarization": OFFLINE_MODEL_NAME,
        "model_asr": "emformer_conformer_online_baseline_v1",
        "sample_rate": SAMPLE_RATE,
        "key": off["key"],
        "store_id": off["store_id"],
        "business_date": off["business_date"],
        "file_id": off["file_id"],
        "file_start_ms": off["file_start_ms"],
        "mode": off["mode"],
        "finish_day": off.get("finish_day", False),
        "idempotent": off["idempotent"],
        "elapsed_s": off["elapsed_s"],
        "sha256": off["sha256"],
        "speakers": speakers,
        "memory_speakers": off["memory_speakers"],
        "clusters": off["clusters"],
        "new_speakers": off["new_speakers"],
        "asr_words_total": len(words),
        "asr_words_attributed": sum(
            1 for w in words if w.get("speaker_id", 0) > 0),
        "transcript": words,
        "diarization_segments": off["segments"],
        "asr": _asr_status(s),
    }


def _offline_unified_from_persist(d: dict) -> dict:
    """Unified-payload (тот же формат, что у online `_unified_payload`) из
    persist-файла offline-результата. Read-only агрегация уже сохранённых
    данных (сегменты + word-level транскрипт + сводка по спикерам) — ни
    matching, ни память здесь не пересчитываются. Работает после перезагрузки
    страницы, когда in-memory сессия уже не существует."""
    segs = d.get("segments") or []
    words = d.get("transcript_attributed") or []
    speakers = d.get("speakers") or _offline_speaker_summary(segs, words)
    meta = d.get("meta") or {}
    return {
        "audio_file": d.get("filename"),
        "duration_ms": (d.get("file_info") or {}).get("duration_ms"),
        "session_id": d.get("session_id"),
        "state": "finalized",
        "model_diarization": OFFLINE_MODEL_NAME,
        "model_asr": "emformer_conformer_online_baseline_v1",
        "sample_rate": SAMPLE_RATE,
        "mode_offline": "offline_memory",
        "key": d.get("key"),
        "store_id": d.get("store_id"),
        "business_date": d.get("business_date"),
        "file_id": d.get("file_id"),
        "file_start_ms": d.get("file_start_ms"),
        "mode": d.get("mode"),
        "elapsed_s": d.get("elapsed_s"),
        "idempotent": d.get("idempotent"),
        "sha256": d.get("sha256"),
        "speakers": speakers,
        "asr_words_total": d.get("asr_words_total", len(words)),
        "asr_words_attributed": d.get(
            "asr_words_attributed",
            sum(1 for w in words if w.get("speaker_id", 0) > 0)),
        "transcript": words,
        "diarization_segments": segs,
        "asr": d.get("asr") or {"state": "idle"},
        "memory_speakers": d.get("memory_speakers") or meta.get("speakers", []),
        "clusters": d.get("clusters") or meta.get("clusters", []),
        "new_speakers": d.get("new_speakers") or meta.get("new_speakers", []),
    }


def _offline_unified_txt(d: dict) -> str:
    """Unified TXT оффлайн-результата — тот же текст-формат, что у online
    (`_unified_txt`): Speakers + построчный транскрипт с атрибуцией."""
    return _unified_txt_from(_offline_unified_from_persist(d))


@router.post("/api/offline/run")
async def offline_run(body: dict):
    """Offline-run по уже загруженной сессии: синхронный, один запрос Triton.

    body: {session_id, store_id, business_date, file_id?, file_start_ms?,
           mode: new_day|continue|finish_day, asr?: bool (default true)}
    Rehydrate: после перезапуска сервиса старая сессия восстанавливается с
    диска (аудио сохранено при upload) — прогон возможен без повторной
    загрузки; если аудио на диске нет — явная 404."""
    s = await _get_or_rehydrate(str(body.get("session_id") or ""))
    store_id = str(body.get("store_id") or "").strip()
    business_date = str(body.get("business_date") or "").strip()
    business_date_defaulted = False
    # Stage 12: пустая дата = СЕГОДНЯ ПО MOSCOW UTC+3 (не UTC — фикс 2026-11-15)
    if not business_date:
        business_date = _dt.now(MSK).strftime("%Y-%m-%d")
        business_date_defaulted = True
    file_id = str(body.get("file_id") or "").strip()
    file_id = file_id or _file_id_from_filename(s.filename)
    mode = str(body.get("mode") or "continue")
    asr_on = bool(body.get("asr", True))
    confirm_reset = bool(body.get("confirm_reset", False))
    if mode not in OFFLINE_MODES:
        raise HTTPException(400, f"mode: один из {list(OFFLINE_MODES)}")
    if not store_id:
        raise HTTPException(400, "store_id обязателен")
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", business_date):
        raise HTTPException(
            400, "business_date: формат YYYY-MM-DD (Moscow UTC+3)")
    try:
        _dt.strptime(business_date, "%Y-%m-%d")
    except ValueError:
        raise HTTPException(400, f"business_date: некорректная дата {business_date!r}")
    try:
        file_start_ms = int(body.get("file_start_ms") or 0)
    except (TypeError, ValueError):
        raise HTTPException(400, "file_start_ms: целое число (мс)")
    if file_start_ms < 0:
        raise HTTPException(400, "file_start_ms: >= 0")
    if s.state in ("running", "paused"):
        raise HTTPException(
            409, f"сессия занята PF-тестом (state={s.state})")

    async with s.lock:
        if s.offline.get("running"):
            raise HTTPException(
                409, "offline-run уже выполняется в этой сессии")
        prev_off = s.offline if isinstance(s.offline, dict) else {}
        s.offline = {
            "running": True, "store_id": store_id,
            "business_date": business_date, "file_id": file_id, "mode": mode,
        }
        rid = f"offmem-{s.session_id}-{int(time.time() * 1000)}"
        try:
            t0 = time.monotonic()
            try:
                resp, meta = await asyncio.to_thread(
                    _offline_infer, s.pcm, store_id, business_date, file_id,
                    1 if mode == "new_day" else 0, file_start_ms,
                    rid,
                    1 if confirm_reset else 0,
                    1 if mode == "finish_day" else 0)
            except InferenceServerException as e:
                # Stage 12: lifecycle-ошибка модели (new_day без confirm,
                # continue/finish после finish_day, пересечение полуночи,
                # формат business_date) — явная 4xx с текстом модели.
                raise HTTPException(409, f"offline lifecycle: {e}")
            elapsed = round(time.monotonic() - t0, 2)
            segs = _parse_segments(resp)
            key = _offline_key(store_id, business_date)
            _OFFLINE_LAST_META[key] = {
                "meta": meta, "file_id": file_id, "mode": mode,
                "at": round(time.time(), 3),
            }
            s.offline = {
                "key": key, "store_id": store_id,
                "business_date": business_date, "file_id": file_id,
                "file_start_ms": file_start_ms, "mode": mode,
                "memory_reset": 1 if mode == "new_day" else 0,
                "confirm_reset": confirm_reset,
                "business_date_defaulted": business_date_defaulted,
                "finish_day": mode == "finish_day",
                "day_state": meta.get("day_state"),
                "elapsed_s": elapsed,
                "idempotent": bool(meta.get("idempotent")),
                "sha256": meta.get("sha256"),
                "n_segments": len(segs),
                "n_local_clusters": meta.get("n_local_clusters"),
                "new_speakers": meta.get("new_speakers", []),
                "clusters": meta.get("clusters", []),
                "memory_speakers": meta.get("speakers", []),
                "segments": segs,
                "meta": meta,
                # debug-лог прогона (аналог s.debug у online; один синхронный
                # запрос на весь файл): сохраняется в persist-файл и отдаётся
                # эндпоинтом /api/offline/debug.
                "debug": [{
                    "t": round(time.time(), 3),
                    "tag": f"offline-run:{mode}",
                    "kind": "infer",
                    "request_id": rid,
                    "elapsed_ms": int(elapsed * 1000),
                    "n_segments": len(segs),
                    "n_local_clusters": meta.get("n_local_clusters"),
                    "idempotent": bool(meta.get("idempotent")),
                    "sha256": meta.get("sha256"),
                    "error": None,
                }],
            }
            _persist_offline(s)
            logger.info(
                "diarization-test: offline run session=%s key=%s file_id=%s "
                "mode=%s segs=%d elapsed=%.1fs idempotent=%s",
                s.session_id, key, file_id, mode, len(segs), elapsed,
                s.offline["idempotent"])
            asr_st: dict = {"state": "idle"}
            if asr_on:
                # Повтор того же файла (idem) с готовой/идущей ASR —
                # ветку не перезапускаем; новый файл — новая ASR-ветка.
                reuse_asr = (
                    prev_off.get("file_id") == file_id and
                    s.asr is not None and
                    s.asr.state in ("done", "running"))
                if not reuse_asr:
                    s.asr = None
                    s.asr_task = None
                    s.asr_words = []
                try:
                    asr_st = _start_asr(s)
                except HTTPException as e:
                    asr_st = {"state": "error", "error": str(e.detail)}
            return {
                "session_id": s.session_id,
                "filename": s.filename,
                "key": key,
                "mode": mode,
                "file_id": file_id,
                "file_start_ms": file_start_ms,
                "business_date": business_date,
                "business_date_defaulted": business_date_defaulted,
                "finish_day": s.offline.get("finish_day", False),
                "day_state": s.offline.get("day_state"),
                "elapsed_s": elapsed,
                "idempotent": s.offline["idempotent"],
                "n_segments": len(segs),
                "n_speakers": len({x["speaker_id"] for x in segs}),
                "n_local_clusters": s.offline["n_local_clusters"],
                "new_speakers": s.offline["new_speakers"],
                "clusters": s.offline["clusters"],
                "speakers": s.offline["memory_speakers"],
                "segments": segs,
                "sha256": s.offline["sha256"],
                # asr.state может быть 'idle' в момент ответа (поток ещё не
                # перешёл в 'running') — UI опрашивает по asr_requested.
                "asr_requested": asr_on,
                "asr": asr_st,
            }
        finally:
            if isinstance(s.offline, dict):
                s.offline.pop("running", None)


@router.get("/api/offline/speakers")
async def offline_speakers(store_id: str, date: str):
    """Память ключа (date+store) — из последнего offline-run в этом процессе."""
    key = _offline_key(store_id, date)
    entry = _OFFLINE_LAST_META.get(key)
    if entry is None:
        raise HTTPException(
            404,
            f"нет завершённого offline-run для ключа {key} в этом процессе "
            "(кэш stand'а очищается при перезапуске; сама память — в модели)")
    return {
        "key": key,
        "store_id": store_id,
        "business_date": date,
        "speakers": entry["meta"].get("speakers", []),
        "last_run": {"file_id": entry["file_id"], "mode": entry["mode"],
                     "at": entry["at"]},
        "source": "last_run_in_process",
    }


@router.get("/api/session/{sid}/offline/status")
async def offline_status(sid: str):
    """Статус offline-run и ASR-ветки сессии."""
    s = await _get_or_rehydrate(sid)
    off = s.offline if isinstance(s.offline, dict) else {}
    return {
        "offline": {k: off.get(k) for k in (
            "key", "file_id", "mode", "elapsed_s", "idempotent",
            "n_segments", "running")} if off else {},
        "asr": _asr_status(s),
        "words": len(_asr_words_for(s)),
    }


@router.get("/api/session/{sid}/offline/unified.json")
async def offline_unified_json(sid: str):
    s = await _get_or_rehydrate(sid)
    if not s.offline.get("segments"):
        raise HTTPException(409, "offline-run ещё не выполнен в этой сессии")
    if _asr_words_for(s) and not s.offline.get("_persisted_with_asr"):
        s.offline["_persisted_with_asr"] = True
        _persist_offline(s)
    return _json_response(_offline_unified(s),
                          f"offline_{s.session_id}_unified.json")


@router.get("/api/session/{sid}/offline/result.json")
async def offline_result_json(sid: str):
    """Полный результат offline-run (мета памяти + глобальные сегменты)."""
    s = await _get_or_rehydrate(sid)
    if not s.offline.get("segments"):
        raise HTTPException(409, "offline-run ещё не выполнен в этой сессии")
    off = s.offline
    return _json_response({
        "session_id": s.session_id,
        "model": OFFLINE_MODEL_NAME,
        "triton_url": TRITON_URL,
        "filename": s.filename,
        "file_info": s.file_info,
        "key": off.get("key"),
        "store_id": off.get("store_id"),
        "business_date": off.get("business_date"),
        "file_id": off.get("file_id"),
        "file_start_ms": off.get("file_start_ms"),
        "mode": off.get("mode"),
        "memory_reset": off.get("memory_reset"),
        "finish_day": off.get("finish_day"),
        "elapsed_s": off.get("elapsed_s"),
        "idempotent": off.get("idempotent"),
        "sha256": off.get("sha256"),
        "n_segments": off.get("n_segments"),
        "n_local_clusters": off.get("n_local_clusters"),
        "new_speakers": off.get("new_speakers"),
        "clusters": off.get("clusters"),
        "memory_speakers": off.get("memory_speakers"),
        "segments": off.get("segments"),
        "meta": off.get("meta"),
        "asr": _asr_status(s),
        "transcript_attributed": (
            _attribute_words(_asr_words_for(s), off.get("segments", []))),
        "speakers": _offline_speaker_summary(
            off.get("segments", []),
            _attribute_words(_asr_words_for(s), off.get("segments", []))),
    }, f"offline_{s.session_id}_result.json")


def _scan_persisted_offline(key: str) -> list:
    """Персист-результаты offline-run'ов для ключа (offline_*.json в STORAGE).

    Только для ОТОБРАЖЕНИЯ (восстановление вида после перезагрузки страницы,
    список файлов дня, общая память дня). Ни matching, ни Speaker Memory здесь
    не пересчитываются: читаются сохранённые результаты последней обработки.
    Старые/чужие/битые файлы пропускаются; на file_id — newest wins.
    """
    if not STORAGE.exists():
        return []
    out = []
    for p in STORAGE.glob("offline_*.json"):
        try:
            d = json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            continue
        if not isinstance(d, dict) or d.get("key") != key:
            continue
        segs = d.get("segments") or []
        words = d.get("transcript_attributed") or []
        meta = d.get("meta") or {}
        fi = d.get("file_info") or {}
        out.append({
            "session_id": d.get("session_id"),
            "file_id": d.get("file_id"),
            "filename": d.get("filename"),
            "at": d.get("at"),
            "mode": d.get("mode"),
            "n_segments": (d.get("n_segments")
                           if d.get("n_segments") is not None else len(segs)),
            "n_local_clusters": (d.get("n_local_clusters")
                                 if d.get("n_local_clusters") is not None
                                 else meta.get("n_local_clusters")),
            "n_speakers_file": len({x.get("speaker_id") for x in segs}),
            "n_words": len(words),
            "n_words_attributed": sum(
                1 for w in words if w.get("speaker_id", 0) > 0),
            "idempotent": bool(d.get("idempotent")),
            "sha256": d.get("sha256"),
            "elapsed_s": d.get("elapsed_s"),
            "duration_ms": fi.get("duration_ms"),
            "day_state": meta.get("day_state"),
            "new_speakers": d.get("new_speakers",
                                  meta.get("new_speakers", [])),
            "clusters": d.get("clusters", meta.get("clusters", [])),
            "memory_speakers": (d.get("memory_speakers")
                                or meta.get("speakers", [])),
        })
    best = {}
    for e in out:
        fid = e.get("file_id") or "?"
        if fid not in best or (e.get("at") or 0) > (best[fid].get("at") or 0):
            best[fid] = e
    return sorted(best.values(),
                  key=lambda x: (x.get("at") or 0), reverse=True)


@router.get("/api/offline/day")
async def offline_day(store_id: str, date: str):
    """Состояние дня (ключ business_date_store_id): обработанные файлы +
    общая Speaker Memory (глобальные спикеры) на основе персист-результатов.

    Источник — результаты, сохранённые на диск (+ кэш последнего run'а в
    процессе, если персист не успел). matching/память НЕ пересчитываются:
    память дня = memory_speakers из последнего коммита (модель отдаёт полный
    реестр ключа)."""
    key = _offline_key(store_id, date)
    files = _scan_persisted_offline(key)
    entry = _OFFLINE_LAST_META.get(key)
    if entry is not None:
        meta = entry.get("meta") or {}
        if entry.get("file_id") not in {e.get("file_id") for e in files}:
            files.insert(0, {
                "session_id": None, "file_id": entry.get("file_id"),
                "filename": None, "at": entry.get("at"),
                "mode": entry.get("mode"),
                "n_segments": meta.get("n_segments"),
                "n_local_clusters": meta.get("n_local_clusters"),
                "n_speakers_file": len(
                    {c.get("global_id") for c in meta.get("clusters", [])}),
                "n_words": 0, "n_words_attributed": 0,
                "idempotent": bool(meta.get("idempotent")),
                "sha256": meta.get("sha256"), "elapsed_s": None,
                "duration_ms": (int(meta["duration_s"] * 1000)
                                if meta.get("duration_s") else None),
                "day_state": meta.get("day_state"),
                "new_speakers": meta.get("new_speakers", []),
                "clusters": meta.get("clusters", []),
                "memory_speakers": meta.get("speakers", []),
            })
    newest = files[0] if files else None
    day_state = (newest or {}).get("day_state")
    if day_state is None and entry is not None:
        day_state = (entry.get("meta") or {}).get("day_state")
    return {
        "key": key,
        "store_id": store_id,
        "business_date": date,
        "day_state": day_state,
        "n_files": len(files),
        "files": files,
        "memory_speakers": ((newest or {}).get("memory_speakers")
                            or ((entry or {}).get("meta") or {}).get(
                                "speakers", [])),
    }


def _load_persisted_offline(session_id: str, file_id: str) -> dict:
    """Persist-файл offline-результата (read-only, с диска):
    offline_{session_id}_{file_id}.json. Работает после перезагрузки
    страницы/контейнера, когда in-memory сессии уже нет."""
    safe_sid = re.sub(r"[^A-Za-z0-9._-]", "", session_id or "")
    safe_fid = re.sub(r"[^A-Za-z0-9._-]", "_", file_id or "")
    p = STORAGE / f"offline_{safe_sid}_{safe_fid}.json"
    if not p.exists():
        raise HTTPException(
            404, f"нет сохранённого результата для {safe_sid}/{safe_fid}")
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        raise HTTPException(500, "сохранённый результат повреждён")


def _safe_off_suffix(session_id: str, file_id: str) -> str:
    safe_sid = re.sub(r"[^A-Za-z0-9._-]", "", session_id or "")
    safe_fid = re.sub(r"[^A-Za-z0-9._-]", "_", file_id or "")
    return f"offline_{safe_sid}_{safe_fid}"


@router.get("/api/offline/result")
async def offline_result_file(session_id: str, file_id: str):
    """Полный персист-результат конкретного файла (для восстановления вида
    после перезагрузки страницы: сегменты + word-level транскрипт + память)."""
    d = _load_persisted_offline(session_id, file_id)
    segs = d.get("segments") or []
    words = d.get("transcript_attributed") or []
    d["speakers"] = _offline_speaker_summary(segs, words)
    d["asr_words_total"] = len(words)
    d["asr_words_attributed"] = sum(
        1 for w in words if w.get("speaker_id", 0) > 0)
    return _json_response(
        d, _safe_off_suffix(session_id, file_id) + "_result.json")


@router.get("/api/offline/unified.json")
async def offline_unified_file(session_id: str, file_id: str):
    """Unified JSON оффлайн-результата (тот же формат, что online
    export.unified.json) — с диска, работает после перезагрузки страницы."""
    d = _load_persisted_offline(session_id, file_id)
    return _json_response(
        _offline_unified_from_persist(d),
        _safe_off_suffix(session_id, file_id) + "_unified.json")


@router.get("/api/offline/unified.txt")
async def offline_unified_file_txt(session_id: str, file_id: str):
    """Unified TXT оффлайн-результата — тот же текст-формат, что online
    export.unified.txt (Speakers + построчный транскрипт с атрибуцией)."""
    d = _load_persisted_offline(session_id, file_id)
    r = Response(content=_offline_unified_txt(d),
                 media_type="text/plain; charset=utf-8")
    r.headers["Content-Disposition"] = (
        "attachment; filename=\"" + _safe_off_suffix(session_id, file_id) +
        "_unified.txt\"")
    return r


@router.get("/api/offline/debug")
async def offline_debug_file(session_id: str, file_id: str):
    """Debug JSON оффлайн-прогона (аналог online export.debug): лог запроса
    (один синхронный infer на весь файл) + мета модели — с persist-файла."""
    d = _load_persisted_offline(session_id, file_id)
    return _json_response({
        "session_id": d.get("session_id"),
        "model": OFFLINE_MODEL_NAME,
        "triton_url": TRITON_URL,
        "filename": d.get("filename"),
        "key": d.get("key"),
        "file_id": d.get("file_id"),
        "mode": d.get("mode"),
        "requests": d.get("debug") or [],
        "asr": d.get("asr") or {},
    }, _safe_off_suffix(session_id, file_id) + "_debug.json")


@router.get("/api/offline/audio")
async def offline_audio(session_id: str):
    """Оригинальный WAV с диска: работает после перезагрузки страницы,
    когда in-memory сессия уже не существует (файл сохраняется при upload)."""
    safe_sid = re.sub(r"[^A-Za-z0-9._-]", "", session_id or "")
    p = STORAGE / f"{safe_sid}_orig.wav"
    if not p.exists():
        raise HTTPException(404, "аудио сессии не найдено на диске")
    return FileResponse(str(p), media_type="audio/wav")


PAGE_HTML = """<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<link rel="icon" href="data:,">
<title>Офлайн-диаризация со Speaker Memory — тест</title>
<style>
  :root {
    --bg:#f3f5f9; --card:#fff; --text:#1f2937; --muted:#6b7280;
    --border:#e5e7eb; --accent:#2563eb; --accent-h:#1d4ed8;
    --ok:#16a34a; --err-bg:#fef2f2; --err-t:#b91c1c;
  }
  * { box-sizing:border-box; }
  body { margin:0; background:var(--bg); color:var(--text);
    font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,Arial,sans-serif;
    padding:20px; }
  .wrap { max-width:1080px; margin:0 auto; display:flex; flex-direction:column; gap:14px; }
  .card { background:var(--card); border:1px solid var(--border); border-radius:12px;
    padding:16px 18px; }
  h1 { font-size:20px; margin:0 0 4px; }
  h2 { font-size:13px; margin:0 0 12px; color:var(--muted);
    text-transform:uppercase; letter-spacing:.04em; }
  .muted { color:var(--muted); font-size:13px; }
  .row { display:flex; gap:10px; flex-wrap:wrap; align-items:center; }
  button { background:var(--accent); border:none; color:#fff; border-radius:8px;
    padding:9px 15px; font-size:14px; cursor:pointer; }
  button:hover:not(:disabled) { background:var(--accent-h); }
  button:disabled { opacity:.45; cursor:default; }
  button.sec { background:#6b7280; }
  button.danger { background:#dc2626; }
  button.ok { background:var(--ok); }
  select,input[type=number],input[type=file] {
    border:1px solid var(--border); border-radius:8px; padding:8px 10px;
    font-size:14px; background:#fff; }
  audio { width:100%; margin-top:10px; }
  .bar { height:10px; background:var(--border); border-radius:6px; overflow:hidden; }
  .bar>div { height:100%; background:var(--accent); width:0; transition:width .2s; }
  .bar.asr>div { background:#7c3aed; }
  table { width:100%; border-collapse:collapse; font-size:13px; }
  th,td { text-align:left; padding:4px 8px; border-bottom:1px solid var(--border); }
  th { color:var(--muted); font-weight:600; }
  .err { background:var(--err-bg); color:var(--err-t); border:1px solid #fecaca;
    border-radius:8px; padding:10px 14px; font-size:14px; display:none; }
  .okbox { background:#f0fdf4; color:var(--ok); border:1px solid #bbf7d0;
    border-radius:8px; padding:10px 14px; font-size:14px; display:none; }
  .kv { display:flex; flex-wrap:wrap; gap:8px 18px; font-size:14px; }
  .kv b { font-weight:600; }
  .hidden { display:none; }
  a.dl { color:var(--accent); text-decoration:none; font-size:14px; margin-right:14px; }
  a.dl:hover { text-decoration:underline; }
  /* ---- timeline ---- */
  #tlWrap { position:relative; }
  #tlGrid { position:relative; }
  .tlRow { display:flex; align-items:center; height:26px; margin:2px 0; }
  .tlLabel { width:84px; flex:0 0 84px; font-size:12px; color:var(--muted);
    padding-right:8px; text-align:right; overflow:hidden; text-overflow:ellipsis; }
  .tlTrack { position:relative; flex:1; height:18px; background:#f1f5f9;
    border-radius:4px; overflow:hidden; }
  .tlBlock { position:absolute; top:0; height:100%; border-radius:3px;
    opacity:.92; cursor:pointer; }
  .tlRow.active .tlLabel { color:var(--text); font-weight:700; }
  .tlRow.active .tlTrack { outline:2px solid var(--accent); outline-offset:1px; }
  #tlPlay { position:absolute; top:0; bottom:0; width:2px; background:#dc2626;
    pointer-events:none; z-index:5; }
  #tlRuler { position:relative; height:18px; margin-left:84px; margin-bottom:4px; }
  .tlTick { position:absolute; top:0; font-size:10px; color:var(--muted);
    transform:translateX(-50%); }
  /* ---- transcript ---- */
  #trList { max-height:420px; overflow:auto; border:1px solid var(--border);
    border-radius:8px; padding:6px 8px; background:#fafafa; }
  .trLine { padding:3px 8px; border-radius:6px; cursor:pointer; font-size:14px;
    line-height:1.5; margin:1px 0; }
  .trLine:hover { background:#eef2ff; }
  .trLine.active { background:#dbeafe; outline:1px solid var(--accent); }
  .trTime { color:var(--muted); font-size:12px; font-variant-numeric:tabular-nums; }
  .trSpk { font-weight:700; font-size:12px; padding:1px 7px; border-radius:8px;
    margin:0 6px; color:#fff; }
  .trWord { border-radius:3px; padding:0 1px; }
  .trWord:hover { background:#e0e7ff; }
  .trWord.now { background:#fde68a; outline:1px solid #f59e0b; }
  /* ---- speakers ---- */
  .spkRow { display:flex; align-items:center; gap:10px; padding:6px 4px;
    border-bottom:1px solid var(--border); font-size:13px; flex-wrap:wrap; }
  .swatch { width:16px; height:16px; border-radius:4px; flex:0 0 16px; }
  .spkInts { color:var(--muted); font-size:12px; }
  /* ---- mode switch / day / file list (offline UI) ---- */
  #modeSwitch button { font-size:15px; padding:10px 18px; }
  #modeSwitch button.active { outline:2px solid #111827; outline-offset:1px; }
  .dayBadge { font-size:13px; font-weight:700; padding:3px 12px; border-radius:12px;
    background:#e5e7eb; color:#374151; }
  .dayBadge.open { background:#dcfce7; color:#166534; }
  .dayBadge.finished { background:#e5e7eb; color:#6b7280; }
  .warn { background:#fffbeb; color:#92400e; border:1px solid #fde68a;
    border-radius:8px; padding:8px 12px; font-size:13px; }
  .dayFileRow { display:flex; align-items:center; gap:10px; padding:7px 8px;
    border:1px solid var(--border); border-radius:8px; margin:4px 0;
    font-size:13px; flex-wrap:wrap; }
  .dayFileRow.active { border-color:var(--accent); background:#eff6ff; }
  .dayFileRow .fid { font-weight:700; }
  .modeTag { font-size:11px; font-weight:700; padding:1px 8px; border-radius:8px;
    background:#e5e7eb; color:#374151; }
  .modeTag.new_day { background:#dbeafe; color:#1e40af; }
  .modeTag.finish_day { background:#fee2e2; color:#991b1b; }
  .clTag { font-size:11px; font-weight:700; padding:1px 8px; border-radius:8px; }
  .clTag.matched, .clTag.bridged { background:#dcfce7; color:#166534; }
  .clTag.new { background:#fee2e2; color:#991b1b; }
  .clTag.singleton, .clTag.weak { background:#f3f4f6; color:#6b7280; }
  .asrNote { background:#f8fafc; border:1px dashed var(--border); border-radius:8px;
    padding:8px 12px; font-size:13px; color:var(--muted); margin-bottom:8px; }
  .asrNote.bad { background:var(--err-bg); border-color:#fecaca; color:var(--err-t); }
</style>
</head>
<body>
<div class="wrap">
  <div class="card">
    <h1>Офлайн-диаризация со Speaker Memory + ASR</h1>
    <div class="muted">Основной режим: <b>diarization_offline_memory</b> (один
      infer на весь WAV) + <b>SQLite Speaker Memory</b> (ключ
      <code>business_date_store_id</code>, глобальные speaker ID сохраняются
      между файлами дня) + word-level ASR. Аудио — оригинальное; таймлайн,
      транскрипт и плеер синхронизированы. Без Kafka/PG/S3. Онлайн-режим
      (<b>diarization_online_pf</b>) — вторая вкладка, поведение без изменений.</div>
  </div>

  <div class="card">
    <div class="row" id="modeSwitch">
      <button id="btnModeOffline" class="ok">Офлайн с памятью</button>
      <button id="btnModeOnline" class="sec">Онлайн PF</button>
      <span class="muted" id="modeHint"></span>
    </div>
  </div>

  <div class="card">
    <h2>1. Аудио</h2>
    <div class="row">
      <input type="file" id="file" accept=".wav,audio/wav" style="display:none">
      <button id="btnPick">Выбрать WAV</button>
      <span class="muted">После выбора файл загрузится автоматически.</span>
    </div>
    <div id="uplWrap" class="hidden" style="margin-top:12px">
      <div class="row" style="justify-content:space-between">
        <span class="muted" id="uplLabel">Загрузка…</span>
        <span class="muted" id="uplPct"></span>
      </div>
      <div class="bar" style="margin-top:6px"><div id="uplBar"></div></div>
    </div>
    <div id="fileInfo" class="kv hidden" style="margin-top:12px"></div>
    <div id="audioWrap" class="hidden">
      <audio id="player" controls preload="auto"></audio>
      <div class="row" style="margin-top:8px">
        <button class="sec" id="btnPlay">Play / Pause</button>
        <button class="sec" id="btnSeekStart">⏮ 0:00</button>
        <span class="muted" id="timeNow">00:00:00.000 / 00:00:00.000</span>
      </div>
    </div>
  </div>

  <div class="card" id="settingsCard">
    <h2>2. Запуск обработки</h2>
    <div class="row">
      <label class="muted">chunk_ms
        <input type="number" id="chunkMs" value="3000" min="250" max="10000" step="100" style="width:90px">
      </label>
      <label class="muted">PARTIAL
        <select id="partialMode">
          <option value="none">none</option>
          <option value="each" selected>each (после каждой ячейки)</option>
          <option value="5">каждые 5</option>
          <option value="10">каждые 10</option>
          <option value="20">каждые 20</option>
          <option value="manual">manual</option>
          <option value="before_full">before_full</option>
        </select>
      </label>
      <button id="btnStart">Начать обработку</button>
      <button class="sec" id="btnPause" disabled>Пауза</button>
      <button class="sec" id="btnPartial" disabled>PARTIAL</button>
      <button class="ok" id="btnFull" disabled>FULL</button>
      <button class="danger" id="btnCancel" disabled>Отмена</button>
    </div>
    <div style="margin-top:14px">
      <div class="row" style="justify-content:space-between">
        <span class="muted" id="dialLabel">Диаризация: —</span>
        <span class="muted" id="dialPct"></span>
      </div>
      <div class="bar" style="margin-top:4px"><div id="dialBar"></div></div>
    </div>
    <div style="margin-top:10px">
      <div class="row" style="justify-content:space-between">
        <span class="muted" id="asrLabel">ASR: —</span>
        <span class="muted" id="asrPct"></span>
      </div>
      <div class="bar asr" style="margin-top:4px"><div id="asrBar"></div></div>
    </div>
    <div class="err" id="errBox" style="margin-top:12px"></div>
    <div class="okbox" id="okBox" style="margin-top:12px"></div>
  </div>

  <div class="card hidden" id="offCard">
    <h2>2. Офлайн с Speaker Memory (diarization_offline_memory)</h2>
    <div class="muted">Весь WAV — одним infer (не sequence). Стабильные ГЛОБАЛЬНЫЕ
      speaker ID между файлами одного магазина/дня (память — SQLite в модели,
      переживает перезапуск). business_date — Moscow UTC+3 (пустая дата =
      сегодня MSK); файл не может пересекать полночь. Word-level ASR — на
      существующей ASR-ветке.</div>
    <div class="row" style="margin-top:10px">
      <label class="muted">store_id
        <input type="text" id="offStore" placeholder="г_Пятигорск_ул_Калинина_299" style="width:240px">
      </label>
      <label class="muted">business_date
        <input type="date" id="offDate" style="width:160px">
      </label>
      <label class="muted">file_id
        <input type="text" id="offFileId" style="width:210px">
      </label>
      <label class="muted">file_start_ms
        <input type="number" id="offStartMs" value="0" min="0" step="1000" style="width:110px">
      </label>
      <label class="muted"><input type="checkbox" id="offAsr" checked style="width:auto"> ASR</label>
      <label class="muted"><input type="checkbox" id="offConfirm" style="width:auto">
        confirm_reset (обязателен для new_day на непустом дне)</label>
    </div>
    <div class="row" style="margin-top:10px">
      <button id="btnOffNewDay" disabled>New day (начать день)</button>
      <button id="btnOffContinue" disabled>Continue (добавить запись)</button>
      <button class="danger" id="btnOffFinish" disabled>Finish day (завершить)</button>
    </div>
    <div class="row" style="margin-top:10px">
      <span class="dayBadge" id="offDayBadge">День: —</span>
      <span class="muted" id="offDayInfo"></span>
      <span class="muted" id="offLabel">Ключ памяти: —</span>
      <span class="muted" id="offPct"></span>
    </div>
    <div class="warn" style="margin-top:8px"><b>new_day</b> на непустом дне
      СТИРАЕТ память ключа — только с confirm_reset (иначе модель вернёт
      явную ошибку). <b>Finish day</b> закрывает день: continue после него
      запрещён, повторный finish_day того же файла — idempotent.</div>
    <div class="bar" style="margin-top:8px"><div id="offBar"></div></div>
    <div class="err" id="offErr" style="margin-top:10px"></div>
    <div class="okbox" id="offOk" style="margin-top:10px"></div>
  </div>

  <div class="card hidden" id="tlCard">
    <h2>3. Таймлайн спикеров <span class="muted" id="tlCaption"></span></h2>
    <div id="tlWrap">
      <div id="tlRuler"></div>
      <div id="tlGrid"></div>
    </div>
    <div class="muted" style="margin-top:8px">Клик по блоку — перемотка. Красная линия —
      текущая позиция воспроизведения. Строка подсвечивается, когда звучит этот спикер.</div>
  </div>

  <div class="card hidden" id="trCard">
    <h2>4. Транскрипт (word-level, атрибуция спикера) <span class="muted" id="trCaption"></span></h2>
    <div class="row" style="margin-bottom:8px">
      <button class="sec" id="btnTrFollow" title="Прокрутить к текущему слову и включить автоскролл">К текущему слову</button>
      <span class="muted" id="trFollowHint"></span>
    </div>
    <div id="trInterim" class="muted" style="margin-bottom:8px"></div>
    <div id="trList" tabindex="0"></div>
  </div>

  <div class="card hidden" id="spkCard">
    <h2>5. Спикеры</h2>
    <div id="spkList"></div>
  </div>

  <div class="card hidden" id="offInfoCard">
    <h2>Информация о прогоне (offline)</h2>
    <div class="kv" id="offInfoBody"></div>
  </div>

  <div class="card hidden" id="offFileSpkCard">
    <h2>Спикеры в этом файле (глобальные ID) <span class="muted" id="offFileSpkCaption"></span></h2>
    <table id="offFileSpkTable"><thead>
      <tr><th>Speaker ID</th><th>Время речи</th><th>Реплики</th><th>Слова</th>
          <th>Статус</th></tr>
    </thead><tbody></tbody></table>
  </div>

  <div class="card hidden" id="offClusCard">
    <h2>Локальные кластеры → глобальные (этот файл)</h2>
    <div class="muted" id="offClusCaption" style="margin-bottom:8px"></div>
    <table id="offClusTable"><thead>
      <tr><th>local</th><th>global</th><th>тип</th><th>best cos</th>
          <th>second cos</th><th>intra</th><th>subseg</th></tr>
    </thead><tbody></tbody></table>
  </div>

  <div class="card hidden" id="offDayCard">
    <h2>День: файлы и Speaker Memory <span class="muted" id="offDayCaption"></span></h2>
    <div id="offDayFiles"></div>
    <h2 style="margin-top:16px">Speaker Memory за день (все файлы, глобальные ID)</h2>
    <div class="muted" id="offSpkCaption" style="margin-bottom:8px"></div>
    <table id="offSpkTable"><thead>
      <tr><th>ID</th><th>obs</th><th>refs</th><th>files</th><th>first</th>
          <th>last</th><th>best min</th><th>best max</th><th>pair cos</th></tr>
    </thead><tbody></tbody></table>
  </div>

  <div class="card hidden" id="histCard">
    <h2>6. История PARTIAL</h2>
    <div id="hist"></div>
  </div>

  <div class="card hidden" id="exportCard">
    <h2>7. Экспорт</h2>
    <div class="row">
      <a class="dl" id="dlUnifJson" href="#">unified JSON</a>
      <a class="dl" id="dlUnifTxt" href="#">unified TXT</a>
      <a class="dl" id="dlRawJson" href="#">raw JSON (diarization)</a>
      <a class="dl" id="dlDebug" href="#">debug JSON</a>
    </div>
  </div>

  <div class="card hidden" id="offExpCard">
    <h2>Offline: экспорт</h2>
    <div class="row">
      <a class="dl" id="dlOffUnif" href="#">unified JSON</a>
      <a class="dl" id="dlOffUnifTxt" href="#">unified TXT</a>
      <a class="dl" id="dlOffResult" href="#">result JSON (сегменты + ASR + память)</a>
      <a class="dl" id="dlOffDebug" href="#">debug JSON</a>
    </div>
    <div class="muted" style="margin-top:8px">Тот же набор, что и у Online Stand;
      ссылки работают после перезагрузки страницы (читают сохранённый результат с диска).</div>
  </div>
</div>
<script>
var S = { sid: null, total: 0, state: 'idle', paused: false,
          unified: null, duration_ms: 0, off: null, offRunning: false,
          mode: 'offline', offDay: null, offAsrOn: true,
          loadedSig: null, activeFile: null, onlineDone: false,
          offHasResults: false,
          // Плеер↔транскрипт: подсветка ВСЕГДА синхронна с аудио;
          // autoFollow = отдельный режим АВТОСКРОЛЛА (отключается ручным
          // скроллом, включается заново кнопкой «К текущему слову»/Play).
          autoFollow: true,
          _trProgScrollAt: 0,
          _syncU: null, _trActLineEl: -1, _trActWordEl: -1, _trNowEl: null,
          _tlActArr: null };
var loopToken = 0, uplToken = 0, offToken = 0, uplXHR = null, rafId = null;
function $(id) { return document.getElementById(id); }

/* ---------- форматирование ---------- */
function fmt(ms) {
  var t = Math.max(0, Math.floor(ms / 1000));
  var m = Math.floor(t / 60), s = t - m * 60;
  return m + ':' + (s < 10 ? '0' : '') + s;
}
function fmtFull(ms) {
  ms = Math.max(0, Math.floor(ms));
  var h = Math.floor(ms / 3600000); ms -= h * 3600000;
  var m = Math.floor(ms / 60000); ms -= m * 60000;
  var s = Math.floor(ms / 1000), mm = ms - s * 1000;
  function p2(x) { return (x < 10 ? '0' : '') + x; }
  function p3(x) { return (x < 100 ? (x < 10 ? '00' : '0') : '') + x; }
  return p2(h) + ':' + p2(m) + ':' + p2(s) + '.' + p3(mm);
}
function fmtSize(b) {
  if (b >= 1048576) return (b / 1048576).toFixed(1) + ' МБ';
  if (b >= 1024) return Math.round(b / 1024) + ' КБ';
  return b + ' Б';
}
function setErr(msg) {
  $('errBox').textContent = msg || '';
  $('errBox').style.display = msg ? 'block' : 'none';
  if (msg) $('okBox').style.display = 'none';
}
function setOk(msg) {
  $('okBox').textContent = msg || '';
  $('okBox').style.display = msg ? 'block' : 'none';
  if (msg) $('errBox').style.display = 'none';
}

/* ---------- API ---------- */
async function api(path, body) {
  var opt = { method: 'GET' };
  if (body) {
    opt.method = 'POST';
    if (body instanceof FormData) { opt.body = body; }
    else {
      opt.headers = { 'Content-Type': 'application/json' };
      opt.body = JSON.stringify(body);
    }
  }
  var url = (path === 'upload')
    ? '/diarization-test/api/upload'
    : (path.indexOf('offline/') === 0)
    ? '/diarization-test/api/' + path
    : '/diarization-test/api/session/' + path;
  var r;
  try {
    r = await fetch(url, opt);
  } catch (e) {
    // Сетевой обрыв (сервер недоступен/перезапускается/таймаут прокси).
    // Важно: сервер мог УСПЕШНО выполнить запрос — вызывающий обязан
    // проверить результат по статусу/диску, а не показывать ошибку сразу.
    var ne = new Error('нет соединения с сервером');
    ne.network = true;
    throw ne;
  }
  var j = null;
  try { j = await r.json(); } catch (e) {}
  if (!r.ok) {
    var d = (j && (j.detail || j.message)) || ('HTTP ' + r.status);
    if (typeof d !== 'string') d = JSON.stringify(d);
    var he = new Error(d);
    he.status = r.status;
    throw he;
  }
  return j;
}
function base(sid) { return '/diarization-test/api/session/' + sid + '/'; }

/* ---------- цвета спикеров ---------- */
var PALETTE = ['#2563eb', '#16a34a', '#dc2626', '#9333ea', '#ea580c',
  '#0891b2', '#ca8a04', '#db2777', '#4d7c0f', '#7c3aed', '#0f766e',
  '#b45309', '#6d28d9', '#15803d', '#be123c', '#1d4ed8', '#a16207',
  '#1e40af', '#831843', '#3f6212', '#7e22ce', '#9f1239', '#0e7490',
  '#b91c1c', '#4338ca', '#a21caf', '#166534', '#c2410c', '#3730a3',
  '#86198f', '#065f46', '#713f12'];
var UNKNOWN_COLOR = '#9ca3af';
function spkColor(id) { return id === 0 ? UNKNOWN_COLOR : PALETTE[(id - 1) % PALETTE.length]; }
function spkName(id) { return id === 0 ? 'UNKNOWN' : 'SPEAKER ' + id; }

/* ---------- режимы (offline — основной, online — без изменений) ---------- */
var OFFLINE_RESULT_CARDS = ['offFileSpkCard', 'offClusCard', 'offInfoCard',
  'offExpCard'];
var ONLINE_CARDS = ['settingsCard', 'histCard', 'exportCard'];
function setMode(m) {
  S.mode = m;
  try { localStorage.setItem('diarMode', m); } catch (e) {}
  var off = (m === 'offline');
  $('modeHint').textContent = off
    ? 'Офлайн: весь файл одним infer; память спикеров сохраняется между файлами дня'
    : 'Онлайн: PF-стриминг (PARTIAL/FULL), sequence-запросы';
  // конфиг-карточка offline видна всегда в offline-режиме
  $('offCard').classList.toggle('hidden', !off);
  // карточка дня (состояние + файлы) управляется renderDayUI по ключу
  $('offDayCard').classList.toggle('hidden', !off);
  // карточки РЕЗУЛЬТАТОВ offline — только если результат уже есть
  OFFLINE_RESULT_CARDS.forEach(function (id) {
    $(id).classList.toggle('hidden', !(off && S.offHasResults));
  });
  // общий таймлайн/транскрипт: offline-результат или online-результат
  var showCommon = (off && S.offHasResults) || (!off && S.onlineDone);
  ['tlCard', 'trCard'].forEach(function (id) {
    $(id).classList.toggle('hidden', !showCommon);
  });
  ONLINE_CARDS.forEach(function (id) { $(id).classList.toggle('hidden', off); });
  // карточка «Спикеры» — общий компонент: онлайн-результат ИЛИ оффлайн-результат
  $('spkCard').classList.toggle('hidden',
    off ? !S.offHasResults : !S.onlineDone);
  $('btnModeOffline').className = off ? 'ok active' : 'sec';
  $('btnModeOnline').className = off ? 'sec' : 'ok active';
  if (off) { renderDayUI(); }
  updateButtons();
}
$('btnModeOffline').onclick = function () { setMode('offline'); };
$('btnModeOnline').onclick = function () { setMode('online'); };

/* ---------- кнопки ---------- */
function updateButtons() {
  var offReady = S.state === 'uploaded' && !S.offRunning;
  $('btnPick').disabled = S.state === 'uploading';
  $('btnStart').disabled = S.state !== 'uploaded';
  $('btnPause').disabled = S.state !== 'running';
  $('btnPause').textContent = S.paused ? 'Продолжить' : 'Пауза';
  $('btnPartial').disabled = S.state !== 'running';
  $('btnFull').disabled = S.state !== 'running';
  $('btnCancel').disabled = !(S.state === 'running' || S.state === 'error');
  $('btnOffNewDay').disabled = !offReady;
  $('btnOffContinue').disabled = !offReady;
  $('btnOffFinish').disabled = !offReady;
}

/* ---------- сброс UI при новом файле ---------- */
function resetRunUI() {
  ['tlCard', 'trCard', 'spkCard', 'exportCard', 'histCard', 'offCard',
   'offDayCard', 'offFileSpkCard', 'offClusCard', 'offInfoCard',
   'offExpCard'].forEach(
    function (id) { $(id).classList.add('hidden'); });
  $('tlGrid').innerHTML = ''; $('tlRuler').innerHTML = '';
  $('trList').innerHTML = ''; $('trInterim').textContent = '';
  $('spkList').innerHTML = ''; $('hist').innerHTML = '';
  $('offInfoBody').innerHTML = '';
  $('dialBar').style.width = '0%'; $('dialLabel').textContent = 'Диаризация: —';
  $('dialPct').textContent = '';
  $('asrBar').style.width = '0%'; $('asrLabel').textContent = 'ASR: —';
  $('asrPct').textContent = '';
  $('offBar').style.width = '0%'; $('offPct').textContent = '';
  setOffErr(''); setOffOk('');
  $('offSpkTable').querySelector('tbody').innerHTML = '';
  $('offFileSpkTable').querySelector('tbody').innerHTML = '';
  $('offClusTable').querySelector('tbody').innerHTML = '';
  $('offDayFiles').innerHTML = '';
  S.unified = null; S.off = null; S.activeFile = null;
  S.onlineDone = false; S.offHasResults = false;
}

/* ---------- загрузка (авто по выбору файла) ---------- */
$('btnPick').onclick = function () { $('file').click(); };
$('file').onchange = function () {
  var f = this.files && this.files[0];
  if (!f) return;
  var sig = f.name + ':' + f.size;
  // Если файл уже загружен в этой сессии — не загружаем повторно.
  if (sig === S.loadedSig && S.sid &&
      (S.state === 'uploaded' || S.state === 'offline_done')) {
    if (S.state === 'offline_done') { S.state = 'uploaded'; }
    $('fileInfo').classList.remove('hidden');
    $('audioWrap').classList.remove('hidden');
    setOk('Файл «' + f.name + '» уже загружен (сессия ' + S.sid + ') — ' +
      'повторная загрузка не требуется.');
    if (S.mode === 'offline') {
      $('offCard').classList.remove('hidden');
      fetchDay();
    }
    updateButtons();
    return;
  }
  var myUpl = ++uplToken;
  if (uplXHR) { uplXHR.abort(); uplXHR = null; }
  offToken++; S.offRunning = false;
  if (S.state === 'running' || S.state === 'error') {
    loopToken++; S.running = false; S.paused = false;
    if (S.sid) { api(S.sid + '/cancel', {}).catch(function () {}); }
  }
  S.sid = null; S.total = 0; S.state = 'uploading';
  setErr(''); setOk(''); resetRunUI();
  $('fileInfo').classList.add('hidden');
  $('audioWrap').classList.add('hidden');
  $('uplWrap').classList.remove('hidden');
  $('uplLabel').textContent = 'Загрузка: ' + f.name + ' (' + fmtSize(f.size) + ')…';
  $('uplPct').textContent = '0%';
  $('uplBar').style.width = '0%';
  updateButtons();
  var fd = new FormData();
  fd.append('file', f);
  uplXHR = new XMLHttpRequest();
  uplXHR.open('POST', '/diarization-test/api/upload');
  uplXHR.upload.addEventListener('progress', function (e) {
    if (myUpl !== uplToken || !e.lengthComputable) return;
    var p = Math.round(e.loaded / e.total * 100);
    $('uplPct').textContent = p + '%';
    $('uplBar').style.width = p + '%';
  });
  uplXHR.onload = function () {
    if (myUpl !== uplToken) return;
    var x = uplXHR; uplXHR = null;
    var j = null; try { j = JSON.parse(x.responseText); } catch (e) {}
    if (x.status !== 200) {
      S.state = 'idle';
      $('uplWrap').classList.add('hidden');
      setErr('Загрузка: ' + ((j && (j.detail || j.message)) || 'HTTP ' + x.status));
      // офлайн-конфиг не скрываем после ошибки загрузки
      if (S.mode === 'offline') {
        $('offCard').classList.remove('hidden');
        setMode('offline');
      }
      updateButtons();
      return;
    }
    S.sid = j.session_id;
    S.loadedSig = f.name + ':' + f.size;
    S.total = j.audio_cells_total;
    S.duration_ms = j.file.duration_ms;
    S.state = 'uploaded';
    $('uplWrap').classList.add('hidden');
    $('fileInfo').classList.remove('hidden');
    $('fileInfo').innerHTML =
      '<span>Файл: <b>' + f.name + '</b></span>' +
      '<span>Размер: <b>' + fmtSize(f.size) + '</b></span>' +
      '<span>Длительность: <b>' + fmtFull(j.file.duration_ms) + '</b></span>' +
      '<span>Частота: <b>' + j.file.sample_rate + ' Hz</b></span>' +
      '<span>Каналов: <b>' + j.file.channels + '</b></span>' +
      '<span>Ячеек по ' + $('chunkMs').value + ' мс: <b>' + j.audio_cells_total + '</b></span>';
    var au = $('player');
    au.src = base(j.session_id) + 'audio';
    au.load();
    $('audioWrap').classList.remove('hidden');
    $('timeNow').textContent = '00:00:00.000 / ' + fmtFull(j.file.duration_ms);
    // offline-memory режим: показать форму и подставить дефолты
    if (S.mode === 'offline') {
      $('offCard').classList.remove('hidden');
      fetchDay();
    }
    $('offFileId').value = autoFileId(f.name);
    if (!$('offDate').value) {
      // Stage 12: Moscow UTC+3 (не UTC!) — фиксированный сдвиг +3h, без DST
      $('offDate').value =
        new Date(Date.now() + 3 * 3600 * 1000).toISOString().slice(0, 10);
    }
    offUpdateKey();
    updateButtons();
  };
  uplXHR.onerror = function () {
    if (myUpl !== uplToken) return;
    uplXHR = null; S.state = 'idle';
    $('uplWrap').classList.add('hidden');
    setErr('Загрузка не удалась (сеть). Попробуйте ещё раз.');
    updateButtons();
  };
  uplXHR.send(fd);
};

/* ---------- плеер ---------- */
$('btnPlay').onclick = function () {
  var au = $('player');
  if (au.paused) {
    // Запуск воспроизведения — явный запрос следовать за словом:
    // авто-скролл включается (подсветка всё равно всегда синхронна).
    au.play();
    S.autoFollow = true;
    trFollowHint();
  } else { au.pause(); }
};
$('btnSeekStart').onclick = function () {
  $('player').currentTime = 0;
  syncPlayer(true);
};
$('player').addEventListener('play', function () { startRaf(); });
$('player').addEventListener('pause', function () { stopRaf(); syncPlayer(true); });
$('player').addEventListener('ended', function () { stopRaf(); syncPlayer(true); });
function startRaf() {
  if (rafId) return;
  (function tick() {
    syncPlayer(false);
    rafId = requestAnimationFrame(tick);
  })();
}
function stopRaf() {
  if (rafId) { cancelAnimationFrame(rafId); rafId = null; }
}
function curMs() {
  var au = $('player');
  return (au.duration && isFinite(au.duration))
    ? au.currentTime * 1000 : 0;
}
/* Скролл транскрипта к активной строке (центр видимой области).
   Отмечает программный скролл — обработчик 'scroll' его НЕ считает
   ручным действием пользователя. */
/* Верх строки относительно прокручиваемого содержимого контейнера
   (getBoundingClientRect — независимо от position-предков). */
function trLineTop(box, el) {
  return el.getBoundingClientRect().top - box.getBoundingClientRect().top
    + box.scrollTop;
}
function trScrollToActive() {
  var u = S.unified;
  if (!u || S._trActLineEl < 0) return;
  var box = $('trList');
  var el = document.querySelectorAll('#trList .trLine')[S._trActLineEl];
  if (!el) return;
  S._trProgScrollAt = Date.now();
  box.scrollTop = Math.max(0, trLineTop(box, el) - box.clientHeight / 2);
}
function trFollowHint() {
  $('trFollowHint').textContent = S.autoFollow
    ? 'Автоскролл включён — текст следует за воспроизведением'
    : 'Автоскролл выключен (ручной скролл). Подсветка слова продолжает ' +
      'синхронизироваться с аудио; «К текущему слову» — вернуть следование';
}
/* Синхронизация плеера и транскрипта. ДВА независимых механизма:
   A) ПОДСВЕТКА — активная строка и слово ВСЕГДА соответствуют реальному
      времени аудио (rAF), независимо от прокрутки;
   B) АВТОСКРОЛЛ — только если S.autoFollow: строка доводится в область
      видимости, если она вне её. Любой ручной скролл (wheel/touch/клавиши/
      колесо) отключает B, не трогая A. DOM-записи — только при смене
      активной строки/слова (не каждый кадр). */
function syncPlayer(force) {
  var t = curMs();
  var au = $('player');
  var dur = (au.duration && isFinite(au.duration)) ? au.duration * 1000 : S.duration_ms;
  $('timeNow').textContent = fmtFull(t) + ' / ' + fmtFull(dur);
  // playhead на таймлайне
  var ph = $('tlPlay');
  if (ph && S.unified && dur > 0) {
    var frac = Math.max(0, Math.min(1, t / dur));
    ph.style.left = 'calc(84px + (100% - 84px) * ' + frac + ')';
  }
  var u = S.unified;
  if (!u) return;
  // новый результат — сброс кэшей синхронизации
  if (S._syncU !== u) {
    S._syncU = u; S._trActLineEl = -1; S._trActWordEl = -1;
    S._trNowEl = null; S._tlActArr = null;
  }
  // активные строки таймлайна (только при смене состояния)
  var rows = document.querySelectorAll('#tlGrid .tlRow');
  var tlArr = [];
  for (var i = 0; i < rows.length; i++) {
    var id = +rows[i].getAttribute('data-spk');
    tlArr.push(!!u.diarization_segments.some(function (s) {
      return s.speaker_id === id && s.start_ms <= t && t < s.end_ms;
    }));
  }
  if (!S._tlActArr || S._tlActArr.length !== tlArr.length) {
    S._tlActArr = tlArr.map(function () { return false; });
  }
  for (var i2 = 0; i2 < rows.length; i2++) {
    if (S._tlActArr[i2] !== tlArr[i2]) {
      rows[i2].classList.toggle('active', tlArr[i2]);
      S._tlActArr[i2] = tlArr[i2];
    }
  }
  // активная строка и слово: реальные временные границы слов из ASR
  // (w.start_ms/w.end_ms) — без приблизительных расчётов по тексту
  var actLine = -1, actWord = -1;
  var tr = u.transcript;
  for (var w = 0; w < tr.length; w++) {
    if (tr[w].start_ms <= t && t < tr[w].end_ms) { actWord = w; actLine = tr[w]._line; break; }
  }
  if (actWord < 0) {
    // пауза/зазор между словами — последнее слово, уже начавшееся
    for (var v = tr.length - 1; v >= 0; v--) {
      if (tr[v].start_ms <= t) { actWord = v; actLine = tr[v]._line; break; }
    }
  }
  var lines = document.querySelectorAll('#trList .trLine');
  if (S._trActLineEl !== actLine) {
    if (S._trActLineEl >= 0 && lines[S._trActLineEl]) {
      lines[S._trActLineEl].classList.remove('active');
    }
    if (actLine >= 0 && lines[actLine]) lines[actLine].classList.add('active');
    S._trActLineEl = actLine;
  }
  if (S._trActWordEl !== actWord) {
    if (S._trNowEl) { S._trNowEl.classList.remove('now'); S._trNowEl = null; }
    if (actLine >= 0 && lines[actLine] && actWord >= 0) {
      var wEl = lines[actLine].querySelectorAll('.trWord')[
        actWord - (u._lineStart[actLine] || 0)];
      if (wEl) { wEl.classList.add('now'); S._trNowEl = wEl; }
    }
    S._trActWordEl = actWord;
  }
  // B) авто-скролл: только при включённом следовании и если активная
  // строка вне видимости. Ручная прокрутка не перебивается.
  if (S.autoFollow && actLine >= 0 && lines[actLine]) {
    var box = $('trList');
    var el = lines[actLine];
    var top = trLineTop(box, el), bot = top + el.offsetHeight;
    if (top < box.scrollTop || bot > box.scrollTop + box.clientHeight) {
      S._trProgScrollAt = Date.now();
      box.scrollTop = Math.max(0, top - box.clientHeight / 2);
    }
  }
}
/* Ручное управление приоритетнее автоскролла: wheel/touch/клавиши на
   списке, а также 'scroll', не вызванный программно (программный
   помечается S._trProgScrollAt), отключают автоследование. Подсветка
   при этом не прерывается. Обработчики вешаются один раз на контейнер
   (пересборка innerHTML их не сбрасывает). */
(function () {
  var box = $('trList');
  box.addEventListener('wheel', function () {
    S.autoFollow = false; trFollowHint();
  }, { passive: true });
  box.addEventListener('touchmove', function () {
    S.autoFollow = false; trFollowHint();
  }, { passive: true });
  box.addEventListener('keydown', function (e) {
    if (['ArrowUp', 'ArrowDown', 'PageUp', 'PageDown', 'Home', 'End', ' ']
        .indexOf(e.key) >= 0) {
      S.autoFollow = false; trFollowHint();
    }
  });
  box.addEventListener('scroll', function () {
    // Программный скролл (возможно, несколько 'scroll'-событий от одной
    // установки scrollTop) игнорируем всё окно 250 мс; только скролл ПОСЛЕ
    // окна считаем ручным.
    if (S._trProgScrollAt && Date.now() - S._trProgScrollAt < 250) return;
    S.autoFollow = false; trFollowHint();
  });
})();
/* Явный возврат к текущему слову + повторное включение автоскролла. */
$('btnTrFollow').onclick = function () {
  S.autoFollow = true;
  trScrollToActive();
  trFollowHint();
};
function seekTo(ms) {
  var au = $('player');
  au.currentTime = ms / 1000;
  au.play().catch(function () {});
  syncPlayer(true);
}

/* ---------- запуск обработки ---------- */
S.running = false;
$('btnStart').onclick = async function () {
  if (S.state !== 'uploaded' || !S.sid) return;
  setErr(''); setOk('');
  var chunkMs = parseInt($('chunkMs').value, 10) || 3000;
  var mode = $('partialMode').value;
  S.state = 'running'; S.paused = false;
  updateButtons();
  try {
    await api(S.sid + '/config', { chunk_ms: chunkMs, partial_mode: mode });
    var a = await api(S.sid + '/asr/start', {});
    $('asrLabel').textContent = 'ASR: запущена (' + a.sequences_total + ' seq)';
    S.running = true;
    await loop();
  } catch (e) {
    S.state = 'error'; S.running = false;
    setErr(e.message);
    updateButtons();
  }
};
$('btnPause').onclick = function () {
  S.paused = !S.paused;
  updateButtons();
};
$('btnPartial').onclick = async function () {
  if (S.state !== 'running' || !S.sid) return;
  try { await api(S.sid + '/partial', {}); }
  catch (e) { setErr('PARTIAL: ' + e.message); }
};
$('btnFull').onclick = async function () {
  if (S.state !== 'running' || !S.sid) return;
  loopToken++; S.running = false; S.paused = false;
  updateButtons();
  try {
    await api(S.sid + '/full', {});
    await finishRun();
  } catch (e) {
    S.state = 'error';
    setErr('FULL: ' + e.message);
    updateButtons();
  }
};
$('btnCancel').onclick = async function () {
  if (!S.sid) return;
  loopToken++; S.running = false; S.paused = false;
  try { await api(S.sid + '/cancel', {}); } catch (e) {}
  S.state = 'idle'; S.sid = null;
  setErr('Тест отменён, sequence освобождена. Выберите новый файл.');
  updateButtons();
};

async function loop() {
  var my = ++loopToken;
  while (S.running && !S.paused && my === loopToken) {
    var st = null;
    try { st = await api(S.sid + ''); }
    catch (e) {
      S.running = false; S.state = 'error';
      setErr(e.message + '. Нажмите «Отмена», чтобы освободить sequence.');
      break;
    }
    renderProgress(st);
    if (st.cells_sent >= st.audio_cells_total) break;
    try {
      await api(S.sid + '/send-chunk', {});
    } catch (e) {
      S.running = false; S.state = 'error';
      setErr('Ошибка: ' + e.message + ' — тест остановлен. Нажмите «Отмена».');
      break;
    }
  }
  if (my !== loopToken) return;
  if (S.paused) { updateButtons(); return; }
  S.running = false;
  if (S.state === 'running') {
    $('dialLabel').textContent = 'Аудио отправлено полностью — FULL…';
    try {
      await api(S.sid + '/full', {});
      await finishRun();
    } catch (e) {
      S.state = 'error';
      setErr('FULL: ' + e.message);
      updateButtons();
    }
  }
  updateButtons();
}

async function finishRun() {
  // ждём завершения ASR-ветки (обычно уже закончилась)
  for (var i = 0; i < 120; i++) {
    var st;
    try { st = await api(S.sid + ''); } catch (e) { break; }
    renderProgress(st);
    if (st.asr && st.asr.state === 'done') break;
    if (st.asr && st.asr.state === 'error') {
      setErr('ASR-ветка: ' + st.asr.error);
    }
    await new Promise(function (r) { setTimeout(r, 1000); });
  }
  var u;
  try { u = await api(S.sid + '/export.unified.json'); }
  catch (e) {
    S.state = 'error';
    setErr('FULL выполнен, но unified-отчёт недоступен: ' + e.message);
    updateButtons();
    return;
  }
  S.state = 'finalized';
  S.unified = u;
  renderUnified(u);
  var asrSt = u.asr || {};
  setOk('Готово: ' + u.diarization_segments.length + ' сегментов, ' +
    (u.speakers.length) + ' speaker(s), ' + u.transcript.length +
    ' word(s). ASR: ' + (asrSt.sequences_done || 0) + '/' +
    (asrSt.sequences_total || 0) + ' seq. Sequence освобождена.');
  updateButtons();
}

/* ---------- прогресс ---------- */
function renderProgress(st) {
  S.lastStatus = st;
  var pct = st.audio_cells_total ? st.cells_sent / st.audio_cells_total * 100 : 0;
  $('dialBar').style.width = Math.min(100, pct) + '%';
  $('dialLabel').textContent = 'Диаризация: чанков ' + st.cells_sent + ' / ' +
    st.audio_cells_total + (st.partial_count ? '  |  PARTIAL: ' + st.partial_count : '');
  $('dialPct').textContent = fmt(st.sent_audio_ms) + ' / ' + fmt(st.duration_ms);
  var a = st.asr || {};
  if (a.state === 'done') {
    $('asrBar').style.width = '100%';
    $('asrLabel').textContent = 'ASR: готово, слов: ' + a.words;
  } else if (a.state === 'error') {
    $('asrLabel').textContent = 'ASR: ошибка';
    $('asrPct').textContent = (a.error || '').slice(0, 80);
  } else if (a.state === 'running') {
    var p2 = a.sequences_total ? a.sequences_done / a.sequences_total * 100 : 0;
    $('asrBar').style.width = p2 + '%';
    $('asrLabel').textContent = 'ASR: seq ' + a.sequences_done + ' / ' + a.sequences_total +
      ' (чанков ' + a.chunks_streamed + '/' + a.chunks_total + ')';
  } else {
    $('asrLabel').textContent = 'ASR: ожидание';
  }
  // interim-текст ASR
  if (a.latest_interim && S.state === 'running') {
    $('trInterim').textContent = 'ASR (interim): …' + a.latest_interim;
  }
}

/* ---------- таймлайн ---------- */
function renderTimeline(u) {
  var dur = Math.max(1, u.duration_ms);
  // линейка
  var step = dur > 300000 ? 30000 : dur > 120000 ? 10000 : dur > 45000 ? 5000 : 2000;
  var ticks = '';
  for (var t = 0; t <= dur; t += step) {
    ticks += '<div class="tlTick" style="left:' + (t / dur * 100) + '%">' + fmt(t) + '</div>';
  }
  $('tlRuler').innerHTML = ticks;
  var rows = '';
  u.speakers.forEach(function (sp) {
    var id = sp.speaker_id;
    var blocks = u.diarization_segments
      .filter(function (s) { return s.speaker_id === id; })
      .map(function (s) {
        var l = s.start_ms / dur * 100, w = (s.end_ms - s.start_ms) / dur * 100;
        return '<div class="tlBlock" style="left:' + l + '%;width:' +
          Math.max(0.15, w) + '%;background:' + spkColor(id) +
          '" title="' + spkName(id) + ' ' + fmtFull(s.start_ms) + '–' + fmtFull(s.end_ms) +
          '" data-seek="' + s.start_ms + '"></div>';
      }).join('');
    rows += '<div class="tlRow" data-spk="' + id + '">' +
      '<div class="tlLabel">' + spkName(id) + '</div>' +
      '<div class="tlTrack">' + blocks + '</div></div>';
  });
  $('tlGrid').innerHTML = rows;
  var ph = document.createElement('div');
  ph.id = 'tlPlay';
  $('tlWrap').appendChild(ph);
  $('tlCaption').textContent = '— ' + u.speakers.length + ' speaker(s), ' +
    u.diarization_segments.length + ' сегментов';
  $('tlCard').classList.remove('hidden');
  // клик по блоку — перемотка
  $('tlGrid').querySelectorAll('.tlBlock').forEach(function (b) {
    b.addEventListener('click', function () { seekTo(+b.getAttribute('data-seek')); });
  });
}

/* ---------- транскрипт ---------- */
function renderTranscript(u) {
  var tr = u.transcript;
  // группируем слова в строки: один спикер + зазор <= 600 мс
  var lines = [];
  tr.forEach(function (w, i) {
    var last = lines[lines.length - 1];
    if (last && last.speaker_id === w.speaker_id &&
        w.start_ms - last.end_ms <= 600) {
      last.end_ms = w.end_ms; last.words.push(i);
    } else {
      lines.push({ speaker_id: w.speaker_id, start_ms: w.start_ms,
                   end_ms: w.end_ms, words: [i] });
    }
    w._line = lines.length - 1;
  });
  u._lineStart = lines.map(function (ln) { return ln.words[0]; });
  var html = lines.map(function (ln, li) {
    var spk = ln.speaker_id;
    var words = ln.words.map(function (wi) {
      var w = tr[wi];
      return '<span class="trWord" data-seek="' + w.start_ms + '" ' +
        'title="' + fmtFull(w.start_ms) + '–' + fmtFull(w.end_ms) +
        ' (conf ' + w.confidence + ')">' +
        w.text.trim() + '</span>';
    }).join(' ');
    return '<div class="trLine" data-line="' + li + '">' +
      '<span class="trTime">[' + fmtFull(ln.start_ms) + ' – ' + fmtFull(ln.end_ms) + ']</span>' +
      '<span class="trSpk" style="background:' + spkColor(spk) + '">' + spkName(spk) +
      '</span><span class="trWords">' + words + '</span></div>';
  }).join('');
  $('trList').innerHTML = html;
  $('trCaption').textContent = '— ' + tr.length + ' слов, ' + lines.length + ' строк';
  // новый результат: прокрутка с нуля, следование за воспроизведением
  // включено (ручные намерения относятся к старому результату)
  $('trList').scrollTop = 0;
  S.autoFollow = true;
  trFollowHint();
  $('trCard').classList.remove('hidden');
  $('trList').querySelectorAll('.trWord').forEach(function (el) {
    el.addEventListener('click', function () { seekTo(+el.getAttribute('data-seek')); });
  });
  $('trList').querySelectorAll('.trLine').forEach(function (el) {
    el.addEventListener('click', function (e) {
      if (e.target.classList.contains('trWord')) return;
      var w = tr[u._lineStart[+el.getAttribute('data-line')]];
      if (w) seekTo(w.start_ms);
    });
  });
}

/* ---------- список спикеров ---------- */
function renderSpeakers(u) {
  var html = u.speakers.map(function (sp) {
    var id = sp.speaker_id;
    var ints = u.diarization_segments
      .filter(function (s) { return s.speaker_id === id; })
      .map(function (s) {
        return '<span style="margin-right:6px;cursor:pointer" data-seek="' +
          s.start_ms + '" title="клик — перемотка">' +
          fmtFull(s.start_ms) + '–' + fmtFull(s.end_ms) + '</span>';
      }).join('');
    return '<div class="spkRow">' +
      '<span class="swatch" style="background:' + spkColor(id) + '"></span>' +
      '<b>' + spkName(id) + '</b>' +
      '<span>речь: <b>' + fmtFull(sp.total_speech_ms) + '</b> (' +
        sp.total_speech_ms + ' мс)</span>' +
      '<span>сегментов: <b>' + sp.segments + '</b></span>' +
      '<span class="spkInts">' + ints + '</span></div>';
  }).join('');
  $('spkList').innerHTML = html;
  $('spkCard').classList.remove('hidden');
  $('spkList').querySelectorAll('[data-seek]').forEach(function (el) {
    el.addEventListener('click', function () { seekTo(+el.getAttribute('data-seek')); });
  });
}

/* ---------- история PARTIAL + экспорт ---------- */
function renderHist(u) {
  // partial_snapshots приходят из последнего status — перебираем из unified нет;
  // история доступна в debug-экспорте. Показываем, если есть в S.unified (нет),
  // поэтому берём из последнего status, сохранённого в S.lastStatus.
  var ps = S.lastStatus && S.lastStatus.partial_snapshots;
  if (!ps || !ps.length) { $('histCard').classList.add('hidden'); return; }
  var h = [];
  for (var i = ps.length - 1; i >= 0; i--) {
    var p = ps[i];
    h.push('<details><summary>PARTIAL #' + p.n + (p.auto ? ' (авто)' : ' (ручной)') +
      ' — ' + p.segments.length + ' сегм.</summary><table><tbody>' +
      p.segments.map(function (x) {
        return '<tr><td>' + fmtFull(x.start_ms) + '</td><td>' + fmtFull(x.end_ms) +
          '</td><td>#' + x.speaker_id + '</td></tr>'; }).join('') +
      '</tbody></table></details>');
  }
  $('hist').innerHTML = h.join('');
  $('histCard').classList.remove('hidden');
}
function renderUnified(u) {
  S.lastStatus = null;
  S.onlineDone = true;
  renderTimeline(u);
  renderTranscript(u);
  renderSpeakers(u);
  var b = base(S.sid);
  $('dlUnifJson').href = b + 'export.unified.json';
  $('dlUnifTxt').href = b + 'export.unified.txt';
  $('dlRawJson').href = b + 'export.json';
  $('dlDebug').href = b + 'export.debug';
  $('exportCard').classList.remove('hidden');
  syncPlayer(true);
}

/* ---------- offline-memory режим (diarization_offline_memory) ---------- */
function setOffErr(msg) {
  $('offErr').textContent = msg || '';
  $('offErr').style.display = msg ? 'block' : 'none';
  if (msg) $('offOk').style.display = 'none';
}
function setOffOk(msg) {
  $('offOk').textContent = msg || '';
  $('offOk').style.display = msg ? 'block' : 'none';
  if (msg) $('offErr').style.display = 'none';
}
function autoFileId(name) {
  var n = String(name || '');
  var dot = n.lastIndexOf('.');
  var stem = dot > 0 ? n.slice(0, dot) : n;
  // то же, что серверный _file_id_from_filename: без расширения и спецсимволов
  return stem.replace(/[^A-Za-z0-9._а-яА-ЯЁё-]+/g, '_').replace(/^_+|_+$/g, '') || 'file';
}
function offKey() {
  return ($('offDate').value || '?') + '_' + ($('offStore').value || '?');
}
function offUpdateKey() {
  $('offLabel').textContent = 'Ключ памяти: ' + offKey();
  try { localStorage.setItem('diarKey', offKey()); } catch (e) {}
  if (dayTimer) { clearTimeout(dayTimer); }
  dayTimer = setTimeout(fetchDay, 400);
}
var dayTimer = null;
$('offStore').addEventListener('input', offUpdateKey);
$('offDate').addEventListener('input', offUpdateKey);

/* ---------- состояние дня: список файлов + общая память (backend-данные) ---------- */
async function fetchDay() {
  var store = $('offStore').value.trim();
  var date = $('offDate').value;
  if (!store || !date) { S.offDay = null; renderDayUI(); return; }
  try {
    S.offDay = await api(
      'offline/day?store_id=' + encodeURIComponent(store) +
      '&date=' + encodeURIComponent(date));
  } catch (e) { S.offDay = null; }
  renderDayUI();
}
function fx(v) { return (v === null || v === undefined) ? '—' : v; }
function renderDayBadge() {
  var b = $('offDayBadge'), info = $('offDayInfo');
  var d = S.offDay;
  // модель отдаёт state в нижнем регистре ('open'/'finished'),
  // opened_at/finished_at — ISO-8601 строки (UTC)
  var ds = d && d.day_state ? d.day_state : null;
  var st = ds && String(ds.state || '').toUpperCase();
  var dtFmt = function (s) {
    if (!s) return '';
    var t = new Date(s).toLocaleString();
    return (isNaN(Date.parse(s)) ? String(s) : t);
  };
  if (st === 'OPEN') {
    b.textContent = 'День: OPEN'; b.className = 'dayBadge open';
    info.textContent = 'открыт ' + (dtFmt(ds.opened_at) || '—') +
      ' · файлов: ' + (d.n_files || 0);
  } else if (st === 'FINISHED') {
    b.textContent = 'День: FINISHED'; b.className = 'dayBadge finished';
    info.textContent = 'закрыт ' + (dtFmt(ds.finished_at) || '—') +
      ' — continue запрещён';
  } else {
    b.textContent = 'День: не начат'; b.className = 'dayBadge';
    info.textContent = (d && d.n_files)
      ? 'данные есть, day_state не записан'
      : (d ? 'записей по ключу нет' : 'введите store_id и business_date');
  }
}
function renderMemoryTable(ms) {
  var rows = (ms || []).map(function (sp) {
    return '<tr><td><span class="swatch" style="background:' +
      spkColor(sp.global_id) + '"></span> ' + spkName(sp.global_id) + '</td>' +
      '<td>' + fx(sp.obs_count) + '</td>' +
      '<td>' + (sp.refs_count !== undefined ? sp.refs_count : '—') + '</td>' +
      '<td>' + fx(sp.file_count) + ' (' + (sp.files || []).join(', ') + ')</td>' +
      '<td>' + fmtFull((sp.first_seen_s || 0) * 1000) + '</td>' +
      '<td>' + fmtFull((sp.last_seen_s || 0) * 1000) + '</td>' +
      '<td>' + fx(sp.min_best_cos) + '</td><td>' + fx(sp.max_best_cos) +
      '</td><td>' + fx(sp.mean_pair_cos) + '</td></tr>';
  }).join('');
  $('offSpkTable').querySelector('tbody').innerHTML = rows;
  $('offSpkCaption').textContent = 'ключ ' + (S.offDay ? S.offDay.key : offKey()) +
    ' — ' + (ms || []).length + ' глобальных спикеров в памяти (SQLite)';
}
function renderDayUI() {
  renderDayBadge();
  var store = $('offStore').value.trim();
  var date = $('offDate').value;
  var d = S.offDay;
  if (!store || !date) {
    // ключ не задан — карточка дня скрыта
    $('offDayCard').classList.add('hidden');
    return;
  }
  if (!d || !d.n_files) {
    $('offDayFiles').innerHTML =
      '<div class="muted">Файлов по ключу ещё не обработано.</div>';
    $('offDayCaption').textContent = '';
    renderMemoryTable(d ? (d.memory_speakers || []) : []);
    $('offDayCard').classList.toggle('hidden', S.mode !== 'offline');
    return;
  }
  $('offDayCard').classList.remove('hidden');
  $('offDayCaption').textContent = '— файлов: ' + d.n_files + ' · ключ ' + d.key;
  var rows = d.files.map(function (f) {
    var act = (S.activeFile && S.activeFile.session_id === f.session_id &&
               S.activeFile.file_id === f.file_id) ? ' active' : '';
    return '<div class="dayFileRow' + act + '" ' +
      'data-sid="' + (f.session_id || '') + '" data-fid="' + f.file_id + '">' +
      '<span class="fid">' + f.file_id + '</span>' +
      '<span class="muted">' + (f.filename || '—') +
        (f.duration_ms ? ' · ' + fmtFull(f.duration_ms) : '') +
        (f.at ? ' · ' + new Date(f.at * 1000).toLocaleString() : '') + '</span>' +
      '<span class="modeTag ' + (f.mode || '') + '">' + (f.mode || '?') + '</span>' +
      '<span>сегм. ' + fx(f.n_segments) + ' · кластеры ' +
        fx(f.n_local_clusters) + ' · новых ' + (f.new_speakers || []).length + '</span>' +
      '<span>слов ' + fx(f.n_words) + ' (привяз. ' + fx(f.n_words_attributed) + ')</span>' +
      (f.idempotent ? '<span class="clTag new">идемпотентный</span>' : '') +
      (f.session_id ? '<button data-openfile>Открыть</button>'
                    : '<span class="muted">(кэш процесса)</span>') +
      '</div>';
  }).join('');
  $('offDayFiles').innerHTML = rows;
  $('offDayFiles').querySelectorAll('button[data-openfile]').forEach(function (b) {
    b.onclick = function () {
      var row = b.closest('.dayFileRow');
      openFile(row.getAttribute('data-sid'), row.getAttribute('data-fid'));
    };
  });
  renderMemoryTable(d.memory_speakers || []);
}
/* ---------- восстановление вида файла из персист-результата ---------- */
async function openFile(sid, fid) {
  if (!sid) { setOffErr('Файл доступен только в кэше процесса (нет сессии).'); return; }
  setOffErr('');
  try {
    var j = await api('offline/result?session_id=' + encodeURIComponent(sid) +
      '&file_id=' + encodeURIComponent(fid));
    restoreFromFile(j);
    S.activeFile = { session_id: sid, file_id: fid };
    renderDayUI();
    var dst = j.day_state || (j.meta && j.meta.day_state) || null;
    var ds = dst ? (', день ' + String(dst.state).toUpperCase()) : '';
    setOffOk('Открыт сохранённый результат: ' + j.file_id +
      (j.filename ? ' (' + j.filename + ')' : '') +
      ' — сегментов ' + (j.segments || []).length + ', слов ' +
      (j.transcript_attributed || []).length + ', ключ ' + j.key + ds);
  } catch (e) { setOffErr('Открыть файл: ' + e.message); }
}
function restoreFromFile(j) {
  var segs = j.segments || [];
  var words = j.transcript_attributed || [];
  // в персист-файле память/кластеры лежат в meta (top-level — только у
  // in-memory run-ответа), поэтому fallback на meta.*
  var meta = j.meta || {};
  var u = {
    duration_ms: (j.file_info && j.file_info.duration_ms) || S.duration_ms,
    diarization_segments: segs,
    transcript: words,
    speakers: (j.speakers && j.speakers.length) ? j.speakers
      : speakersFromSegments(segs),
    memory_speakers: j.memory_speakers || meta.speakers || [],
    clusters: j.clusters || meta.clusters || [],
    new_speakers: j.new_speakers || meta.new_speakers || [],
    asr: j.asr || { state: 'idle' },
    asr_words_total: (j.asr_words_total === undefined) ? words.length : j.asr_words_total,
    asr_words_attributed: (j.asr_words_attributed === undefined)
      ? words.filter(function (w) { return w.speaker_id > 0; }).length
      : j.asr_words_attributed,
    key: j.key, file_id: j.file_id
  };
  S.unified = u;
  S.duration_ms = u.duration_ms;
  S.off = j;
  S.offHasResults = true;
  var au = $('player');
  au.src = '/diarization-test/api/offline/audio?session_id=' +
    encodeURIComponent(j.session_id);
  au.load();
  $('audioWrap').classList.remove('hidden');
  $('fileInfo').classList.remove('hidden');
  $('fileInfo').innerHTML =
    '<span>Файл: <b>' + (j.filename || j.file_id) + '</b></span>' +
    (u.duration_ms ? '<span>Длительность: <b>' + fmtFull(u.duration_ms) + '</b></span>' : '') +
    '<span>Ключ: <b>' + (j.key || '—') + '</b></span>' +
    '<span>Режим: <b>' + (j.mode || '—') + '</b></span>' +
    '<span class="muted">восстановлено из сохранённого результата</span>';
  // общий набор тех же компонентов + экспорт с диска (работает после
  // перезагрузки страницы/контейнера)
  renderOfflineCommon(u, j);
}
/* ---------- явное отображение состояния ASR ---------- */
function renderAsrNote(u) {
  var box = $('trInterim');
  var a = (u && u.asr) || {};
  if (S.mode !== 'offline' || !u) { box.textContent = ''; return; }
  var n = (u.transcript || []).length;
  if (S.offAsrOn === false) {
    box.innerHTML = '<div class="asrNote">ASR не запускался (флажок выключен) — ' +
      'текст недоступен; сегменты показаны без атрибуции слов.</div>';
    return;
  }
  if (a.state === 'error') {
    box.innerHTML = '<div class="asrNote bad">ASR: ошибка — «' +
      (a.error || '—') + '». Текст не подменяется догадками.</div>';
    return;
  }
  if (a.state === 'running' || a.state === 'idle') {
    box.innerHTML = '<div class="asrNote">ASR выполняется — транскрипт ' +
      'появится по завершении…</div>';
    return;
  }
  if (a.state === 'done' && n === 0) {
    box.innerHTML = '<div class="asrNote bad">ASR завершён, но слов не ' +
      'распознано (тишина или нераспознанные фрагменты) — текст не ' +
      'подменяется догадками.</div>';
    return;
  }
  box.innerHTML = '';
}

function speakersFromSegments(segs) {
  var m = {};
  segs.forEach(function (s) {
    var e = (m[s.speaker_id] = m[s.speaker_id] || { total_speech_ms: 0, segments: 0 });
    e.total_speech_ms += s.end_ms - s.start_ms; e.segments++;
  });
  return Object.keys(m).map(Number).sort(function (a, b) { return a - b; })
    .map(function (id) {
      return { speaker_id: id, total_speech_ms: m[id].total_speech_ms,
               segments: m[id].segments };
    });
}
/* ---------- таблица спикеров ФАЙЛА (глобальные ID + слова) ---------- */
function renderOfflineFileSpeakers(u) {
  var newGids = {};
  (u.new_speakers || []).forEach(function (n) { newGids[n.global_id] = true; });
  var rows = (u.speakers || []).map(function (sp) {
    var id = sp.speaker_id;
    var status = id === 0
      ? '<span class="clTag weak">UNKNOWN — слова не привязаны к спикеру</span>'
      : (newGids[id]
          ? '<span class="clTag new">новый в этом файле</span>'
          : '<span class="clTag matched">узнан — был в памяти до этого файла</span>');
    return '<tr><td><span class="swatch" style="background:' + spkColor(id) +
      '"></span> ' + spkName(id) + '</td>' +
      '<td>' + fmtFull(sp.total_speech_ms) + ' (' + sp.total_speech_ms + ' мс)</td>' +
      '<td>' + sp.segments + '</td>' +
      '<td>' + (sp.words === undefined ? '—' : sp.words) + '</td>' +
      '<td>' + status + '</td></tr>';
  }).join('');
  $('offFileSpkTable').querySelector('tbody').innerHTML = rows;
  var attr = (u.asr_words_attributed === undefined) ? '' :
    (u.asr_words_attributed + ' из ' + u.asr_words_total +
     ' слов ASR привязаны к спикеру');
  $('offFileSpkCaption').textContent = attr ? '— ' + attr : '';
  $('offFileSpkCard').classList.remove('hidden');
}
function clTypeTag(t) {
  var label = { matched: 'узнан', bridged: 'bridged', new: 'новый',
                singleton: 'singleton', weak: 'weak' }[t] || String(t || '?');
  return '<span class="clTag ' + (t || 'weak') + '">' + label + '</span>';
}
function renderOfflineClusters(u) {
  var rows = (u.clusters || []).map(function (c) {
    return '<tr><td>' + c.local + '</td><td>' + spkName(c.global_id) +
      '</td><td>' + clTypeTag(c.type) + '</td>' +
      '<td>' + (c.best >= 0 ? c.best : '—') + '</td>' +
      '<td>' + (c.second >= 0 ? c.second : '—') + '</td>' +
      '<td>' + c.intra + '</td><td>' + c.n_subseg + '</td></tr>';
  }).join('');
  $('offClusTable').querySelector('tbody').innerHTML = rows;
  var news = (u.new_speakers || []).map(function (n) {
    return spkName(n.global_id) + ' (local ' + n.local + ', best ' +
      (n.best >= 0 ? n.best : '—') + ')';
  }).join(', ');
  var matched = (u.clusters || []).filter(function (c) {
    return c.type === 'matched' || c.type === 'bridged';
  }).length;
  $('offClusCaption').textContent =
    (matched + ' кластер(ов) сопоставлено с ранее известными спикерами; ') +
    (news ? 'новые глобальные ID: ' + news : 'новых глобальных ID нет');
  $('offClusCard').classList.remove('hidden');
}
/* ---------- общий рендер оффлайн-результата (те же компоненты, что
   Online Stand: таймлайн + word-транскрипт + «Спикеры» с интервалами +
   полный экспорт + информация о прогоне). Оффлайн-специфичные карточки
   (глобальные ID файла, кластеры, день) — дополнения после общего набора. ---------- */
function offExportLinks(sid, fid) {
  var q = 'session_id=' + encodeURIComponent(sid || '') + '&file_id=' +
    encodeURIComponent(fid || '');
  $('dlOffUnif').href = '/diarization-test/api/offline/unified.json?' + q;
  $('dlOffUnifTxt').href = '/diarization-test/api/offline/unified.txt?' + q;
  $('dlOffResult').href = '/diarization-test/api/offline/result?' + q;
  $('dlOffDebug').href = '/diarization-test/api/offline/debug?' + q;
  $('offExpCard').classList.remove('hidden');
}
function renderOfflineInfo(src, u) {
  var segs = (src.segments && src.segments.length)
    ? src.segments : (u.diarization_segments || []);
  var nlc = (src.n_local_clusters !== undefined) ? src.n_local_clusters
    : (src.meta && src.meta.n_local_clusters !== undefined
        ? src.meta.n_local_clusters : null);
  var dst = src.day_state || (src.meta && src.meta.day_state) || null;
  var ds = (dst && String(dst.state).toUpperCase()) || '—';
  var attr = (u.asr_words_attributed !== undefined)
    ? (u.asr_words_attributed + ' из ' + u.asr_words_total + ' слов к спикеру')
    : '—';
  var asrSt = (u.asr && u.asr.state) || '—';
  $('offInfoBody').innerHTML =
    '<span>Модель: <b>' + (src.model || 'diarization_offline_memory') +
      '</b> — один синхронный infer на весь файл (sequence-состояния нет,' +
      ' state не сбрасывается между фрагментами)</span>' +
    '<span>Файл: <b>' + (src.filename || src.file_id || '—') + '</b></span>' +
    '<span>Ключ памяти: <b>' + (src.key || '—') + '</b></span>' +
    '<span>Режим: <b>' + (src.mode || '—') + '</b>' +
    (src.finish_day ? ' <span class="muted">(день закрыт)</span>' : '') + '</span>' +
    '<span>file_start_ms: <b>' + (src.file_start_ms || 0) + '</b></span>' +
    '<span>Сегментов: <b>' + segs.length + '</b></span>' +
    '<span>Локальных кластеров: <b>' + (nlc === null ? '—' : nlc) + '</b></span>' +
    '<span>Время infer: <b>' +
      (src.elapsed_s === undefined ? '—' : src.elapsed_s + ' с') + '</b></span>' +
    '<span>Идемпотентный повтор: <b>' + (src.idempotent ? 'да' : 'нет') + '</b></span>' +
    '<span>sha256: <b>' + (src.sha256 ? String(src.sha256).slice(0, 16) + '…' : '—') + '</b></span>' +
    '<span>День: <b>' + ds + '</b></span>' +
    '<span>ASR: <b>' + asrSt + '</b> (' + attr + ')</span>';
  $('offInfoCard').classList.remove('hidden');
}
function renderOfflineCommon(u, src) {
  renderTimeline(u);
  renderTranscript(u);
  renderSpeakers(u);
  renderOfflineInfo(src, u);
  renderOfflineFileSpeakers(u);
  renderOfflineClusters(u);
  renderAsrNote(u);
  offExportLinks(src.session_id || S.sid, src.file_id);
  syncPlayer(true);
}
function renderOfflineFromRun(j) {
  var u = {
    duration_ms: S.duration_ms,
    speakers: speakersFromSegments(j.segments),
    diarization_segments: j.segments,
    transcript: [],
    asr: j.asr || { state: 'idle' },
    asr_words_total: 0,
    asr_words_attributed: 0,
    key: j.key, file_id: j.file_id
  };
  u.memory_speakers = j.speakers;
  u.clusters = j.clusters;
  u.new_speakers = j.new_speakers;
  S.unified = u;
  S.offHasResults = true;
  renderOfflineCommon(u, j);
}
/* ---------- lifecycle-кнопки (Stage 12 правила, ошибки модели — в offErr) ---------- */
function offRun(mode) {
  if (S.state !== 'uploaded' || !S.sid || S.offRunning) return;
  var store = $('offStore').value.trim();
  var date = $('offDate').value;
  if (!store) { setOffErr('Введите store_id'); return; }
  if (!date) { setOffErr('Введите business_date'); return; }
  var confirmReset = $('offConfirm').checked;
  // предупреждение перед destructive reset (new_day на непустом дне)
  if (mode === 'new_day' && !confirmReset) {
    var d = S.offDay;
    var nonempty = d && (d.n_files > 0 || (d.day_state && d.day_state.state));
    if (nonempty) {
      var okc = window.confirm(
        'День НЕ ПУСТОЙ: файлов — ' + d.n_files + ', спикеров в памяти — ' +
        (d.memory_speakers || []).length + '.\\n\\n' +
        '«New day» СТИРНЕТ память спикеров ключа ' + offKey() + ' ' +
        '(необратимо; бэкапы — см. ops-процедуру).\\n\\n' +
        'OK — установить confirm_reset и продолжить; Cancel — ничего не делать.');
      if (!okc) return;
      confirmReset = true;
      $('offConfirm').checked = true;
    }
  }
  if (mode === 'continue' && S.offDay && S.offDay.day_state &&
      String(S.offDay.day_state.state || '').toUpperCase() === 'FINISHED') {
    var okc2 = window.confirm(
      'День FINISHED — «continue» запрещён, модель вернёт ошибку.\\n' +
      'Отправить запрос всё равно?');
    if (!okc2) return;
  }
  offRunCore(mode, confirmReset);
}
$('btnOffNewDay').onclick = function () { offRun('new_day'); };
$('btnOffContinue').onclick = function () { offRun('continue'); };
$('btnOffFinish').onclick = function () { offRun('finish_day'); };

async function offRunCore(mode, confirmReset) {
  var store = $('offStore').value.trim();
  var date = $('offDate').value;
  var my = ++offToken;
  setOffErr(''); setOffOk('');
  S.offRunning = true;
  S.offAsrOn = $('offAsr').checked;
  updateButtons();
  $('offLabel').textContent = 'Infer на Triton (' + mode + ', весь файл, ' +
    'память ключа ' + date + '_' + store + ')… обычно 1–3 минуты';
  $('offBar').style.width = '30%'; $('offPct').textContent = '';
  try {
    var j = await api('offline/run', {
      session_id: S.sid, store_id: store, business_date: date,
      file_id: $('offFileId').value.trim(),
      file_start_ms: parseInt($('offStartMs').value, 10) || 0,
      mode: mode, asr: S.offAsrOn, confirm_reset: confirmReset
    });
    if (my !== offToken) return;
    S.off = j; S.state = 'offline_done';
    S.activeFile = { session_id: S.sid, file_id: j.file_id };
    renderOfflineFromRun(j);
    // бейдж дня — сразу из ответа (fetchDay обновит полностью)
    S.offDay = S.offDay || {};
    S.offDay.day_state = j.day_state || null;
    renderDayBadge();
    fetchDay();
    var ds = (j.day_state && String(j.day_state.state).toUpperCase()) || '—';
    setOffOk('Готово (' + mode + '): ' + j.n_segments + ' сегментов, ' +
      j.n_speakers + ' глоб. спикеров в файле, ' + j.speakers.length +
      ' в памяти, ' + (j.clusters ? j.clusters.length : 0) +
      ' локальных кластеров' +
      (j.idempotent ? ' (идемпотентный повтор файла — в память ничего не ' +
                      'добавлено)' : '') +
      ' за ' + j.elapsed_s + ' с. День: ' + ds +
      (j.business_date_defaulted
        ? ' (business_date = сегодня MSK, подставлено)' : ''));
    if (j.asr_requested && j.asr) {
      if (j.asr.state === 'running' || j.asr.state === 'idle') { offPollAsr(); }
      else if (j.asr.state === 'done') { offFinishAsr(); }
      else if (j.asr.state === 'error') {
        setOffErr('ASR: ' + j.asr.error);
        renderAsrNote(S.unified);
      }
    } else {
      renderAsrNote(S.unified);
    }
  } catch (e) {
    if (my !== offToken) return;
    var fid = $('offFileId').value.trim() || (S.off ? S.off.file_id : '');
    if (e.network) {
      // Обрыв соединения во время длинного запроса: сервер мог ещё
      // выполнять/завершить infer. Это НЕ ошибка — восстановление по
      // статусу и сохранённому на диске результату (см. offRecover).
      offRecover(my, fid);
      return;
    }
    S.state = 'error';
    if (e.status === 404) {
      // Сессия не найдена: сервис перезапускался после загрузки файла
      // (в-memory сессия утеряна). Не показываем «общую ошибку» —
      // причина явная (e.message — detail от backend), сохранённые
      // результаты на месте.
      S.sid = null;
      S.loadedSig = null;
      setOffErr('Сессия не найдена (' + e.message + '). Сервис, вероятно, ' +
        'перезапускался после загрузки файла. Результаты прошлых прогонов ' +
        'не потеряны — см. список файлов дня ниже. Выберите файл ещё раз и ' +
        'повторите запуск.');
      fetchDay();
    } else {
      // Реальная ошибка с её причиной (lifecycle-правила модели, 5xx и т.п.)
      setOffErr('Offline: ' + e.message);
    }
    S.offRunning = false;
    updateButtons();
    return;
  }
  S.offRunning = false;
  updateButtons();
}
/* Восстановление после обрыва соединения во время POST /api/offline/run.
   Сервер мог: (a) ещё выполнять infer -> offline.status.running=true;
   (b) завершить и сохранить результат на диск -> offline/result = 200
   (ASR-транскрипт пересохраняется на диск по завершении ASR-ветки);
   (c) не завершить (прерывание/перезапуск) -> точная ошибка, а не «общая».
   Каждый исход показывается своим статусом; при успехе результат
   отображается без перезагрузки страницы. */
async function offRecover(my, fid) {
  S.offRunning = true;
  updateButtons();
  $('offLabel').textContent = 'Соединение оборвалось во время обработки — ' +
    'проверяю статус и сохранённый результат…';
  var q = 'session_id=' + encodeURIComponent(S.sid || '') +
    '&file_id=' + encodeURIComponent(fid || '');
  var restoreDone = function (j) {
    if (my !== offToken || !S.sid) { S.offRunning = false; updateButtons(); return; }
    S.offRunning = false;
    S.state = 'offline_done';
    S.activeFile = { session_id: S.sid, file_id: fid };
    restoreFromFile(j);
    fetchDay();
    setOffOk('Соединение во время обработки оборвалось, но прогон завершён — ' +
      'результат восстановлен без перезагрузки (' +
      (j.segments || []).length + ' сегментов, ' +
      (j.transcript_attributed || []).length + ' слов).');
    updateButtons();
  };
  for (var i = 0; i < 150; i++) {           // ~5 минут, шаг 2 с
    await new Promise(function (r) { setTimeout(r, 2000); });
    if (my !== offToken || !S.sid) { S.offRunning = false; updateButtons(); return; }
    // 1) Сессия жива? (сначала статус: пока infer идёт, старый результат
    //    того же файла на диске — НЕ результат этого прогона)
    var st = null, lostMsg = '';
    try { st = await api(S.sid + '/offline/status'); } catch (e) {
      if (e.status === 404) {
        // сессия утеряна (рестарт + аудио не найдено) — detail для сообщения
        st = 'LOST'; lostMsg = e.message;
      } else {
        // сеть недоступна — продолжаем опрос (сервер может вернуться)
        $('offPct').textContent = 'нет связи с сервером, проверяю результат…';
        continue;
      }
    }
    if (st === 'LOST') {
      // Результат мог сохраниться на диск до перезапуска — проверяем.
      try {
        var jl = await api('offline/result?' + q);
        restoreDone(jl);
        return;
      } catch (e2) {
        S.offRunning = false; S.state = 'error'; S.sid = null; S.loadedSig = null;
        setOffErr('Обработка не завершена: сессия не найдена (' + lostMsg +
          ') — сервис, вероятно, перезапускался во время обработки. ' +
          'Сохранённые результаты прошлых прогонов не потеряны — см. список ' +
          'файлов дня ниже. Выберите файл ещё раз и повторите запуск.');
        fetchDay();
        updateButtons();
        return;
      }
    }
    if (st.offline && st.offline.running) {
      $('offBar').style.width = '60%';
      $('offPct').textContent = 'обработка ещё идёт на сервере — ожидаю…';
      continue;
    }
    // 2) Сессия жива, infer не идёт: если прогон завершался, результат
    //    сохранён на диске (пересохраняется и по завершении ASR-ветки).
    try {
      var j = await api('offline/result?' + q);
      restoreDone(j);
      return;
    } catch (e2) {
      if (e2.status === 404) {
        S.offRunning = false; S.state = 'error';
        setOffErr('Обработка не завершилась (соединение оборвалось, а прогон ' +
          'не завершён на сервере — возможно, запрос не дошёл или сервис ' +
          'перезапускался). Повторите запуск — файл загружен, повторная ' +
          'загрузка не требуется.');
        fetchDay();
        updateButtons();
        return;
      }
      // сеть снова недоступна — продолжаем опрос
      $('offPct').textContent = 'нет связи с сервером, проверяю результат…';
    }
  }
  S.offRunning = false; S.state = 'error';
  setOffErr('Не удалось проверить результат обработки (нет связи с сервером ' +
    '~5 минут). Если сервис восстановился — обновите страницу и откройте файл ' +
    'из списка дня (результаты сохраняются на диск).');
  fetchDay();
  updateButtons();
}
async function offPollAsr() {
  var my = offToken;
  var netFails = 0;
  for (var i = 0; i < 300; i++) {
    await new Promise(function (r) { setTimeout(r, 1500); });
    if (my !== offToken || !S.off) return;
    var st;
    try { st = await api(S.sid + '/offline/status'); netFails = 0; }
    catch (e) {
      // Нестабильная связь: не останавливаемся молча — показываем статус
      // и после серии сбоев пробуем восстановить результат с диска.
      netFails++;
      $('offPct').textContent = 'ASR: нет связи с сервером, повторяю…';
      if (netFails >= 5) { offFinishAsr(); return; }
      continue;
    }
    var a = st.asr || {};
    var p = a.sequences_total ? a.sequences_done / a.sequences_total * 100 : 0;
    $('offBar').style.width = Math.min(99, 30 + p * 0.7) + '%';
    $('offPct').textContent = 'ASR: seq ' + (a.sequences_done || 0) + '/' +
      (a.sequences_total || 0);
    if (a.state === 'done') { offFinishAsr(); return; }
    if (a.state === 'error') { setOffErr('ASR: ' + a.error); return; }
  }
  // Опрос исчерпан без отчёта о завершении ASR — пробуем восстановить
  // результат (транскрипт сохраняется на диск по завершении ASR-ветки).
  offFinishAsr();
}
async function offFinishAsr() {
  if (!S.off) return;
  $('offBar').style.width = '100%'; $('offPct').textContent = '';
  var u = null;
  try { u = await api(S.sid + '/offline/unified.json'); } catch (e) { u = null; }
  if (u) {
    S.unified = u;
    // общий набор тех же компонентов (транскрипт теперь со словами;
    // src = ответ run — полная информация о прогоне)
    renderOfflineCommon(u, S.off);
    var attr = (u.asr_words_attributed === undefined) ? '' :
      (u.asr_words_attributed + '/' + u.asr_words_total + ' слов к спикеру');
    if ($('offOk').style.display !== 'block') {
      setOffOk('Готово: ' + u.diarization_segments.length +
        ' сегментов, ' + u.transcript.length + ' word(s)' +
        (attr ? ' (' + attr + ')' : '') + '.');
    } else {
      setOffOk($('offOk').textContent + ' ASR: ' + u.transcript.length +
        ' word(s)' + (attr ? ' (' + attr + ')' : '') + '.');
    }
    return;
  }
  // In-memory результат недоступен (сессия утеряна после перезапуска,
  // обрыв связи): восстанавливаем из персист-файла на диске.
  var fid = (S.off && S.off.file_id) || '';
  var j;
  try {
    j = await api('offline/result?session_id=' +
      encodeURIComponent(S.sid || '') + '&file_id=' +
      encodeURIComponent(fid));
  } catch (e2) {
    setOffErr('Транскрипт получить не удалось (' + e2.message +
      '). Если прогон завершался, результат сохранён — откройте файл ' +
      'из списка дня (кнопка «Открыть»).');
    fetchDay();
    return;
  }
  restoreFromFile(j);
  setOffOk('Транскрипт восстановлен из сохранённого результата (' +
    (j.transcript_attributed || []).length + ' слов).');
  fetchDay();
}

/* ---------- инициализация: режим + ключ из localStorage ---------- */
(function init() {
  try {
    var lm = localStorage.getItem('diarMode');
    if (lm === 'online' || lm === 'offline') { S.mode = lm; }
    var lk = localStorage.getItem('diarKey');
    if (lk && lk.indexOf('_') > 0) {
      var p = lk.split('_');
      var dd = p[0], ss = p.slice(1).join('_');
      if (/^[0-9]{4}-[0-9]{2}-[0-9]{2}$/.test(dd)) {
        $('offStore').value = ss;
        $('offDate').value = dd;
      }
    }
  } catch (e) {}
  setMode(S.mode);
  offUpdateKey();
  updateButtons();
})();
</script>
</body>
</html>
"""


def render_page() -> HTMLResponse:
    info = ""
    if TRITON_IMPORT_ERROR:
        info = ("<div class=err style='display:block'>gRPC-зависимости не "
                "установлены: " + TRITON_IMPORT_ERROR + "</div>")
    return HTMLResponse(
        PAGE_HTML.replace("<div class=\"wrap\">",
                          "<div class=\"wrap\">" + info, 1))
