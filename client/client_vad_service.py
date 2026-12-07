from __future__ import annotations

from typing import Optional, List, Tuple
from collections import deque

import asyncio
import json
import math
import os
import time
import urllib.request
from datetime import datetime
import uuid
from zoneinfo import ZoneInfo

import grpc
import numpy as np
import tritonclient.grpc as grpcclient

import bridge_pb2
import bridge_pb2_grpc
import audio_pb2
import audio_pb2_grpc

from vad_pb.output_pb2 import Response


MODEL = "online_vad"
URL = "server_triton-speech-segmentation:8001"


def _msk_now() -> datetime:
    """Текущее время по Москве — единая точка для bypass-пути
    (тестируемо: тесты могут подменить на фиксированную дату)."""
    return datetime.now(ZoneInfo("Europe/Moscow"))

# Pre-roll configuration
SAMPLE_RATE = 16000


def _load_pre_roll_seconds() -> float:
    """Загружает длительность pre-roll из переменных окружения (один раз при старте).

    - VAD_PRE_ROLL_SECONDS — float, должно быть > 0, default 5.0

    Недопустимое значение (не число / <= 0) — ошибка при старте:
    сервис НЕ стартует с молчаливым фолбэком на старое значение.
    Rollback без изменения кода: VAD_PRE_ROLL_SECONDS=3.0 + перезапуск vad-client.
    """
    raw = os.environ.get("VAD_PRE_ROLL_SECONDS", "5.0")
    try:
        seconds = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"VAD_PRE_ROLL_SECONDS={raw!r}: не число") from exc
    if not math.isfinite(seconds) or not (seconds > 0.0):
        raise ValueError(
            f"VAD_PRE_ROLL_SECONDS={raw!r}: должно быть конечное число > 0"
        )
    return seconds


VAD_PRE_ROLL_SECONDS = _load_pre_roll_seconds()
PRE_ROLL_SAMPLES = int(VAD_PRE_ROLL_SECONDS * SAMPLE_RATE)  # 80000 samples = 5.0 sec

print(f"VAD pre-roll: {VAD_PRE_ROLL_SECONDS} seconds", flush=True)
print(f"VAD pre-roll samples: {PRE_ROLL_SAMPLES}", flush=True)


def _load_vad_params() -> tuple:
    """Загружает параметры VAD из переменных окружения (один раз при старте).

    - VAD_THRESHOLD      — float16, диапазон (0.0, 1.0], default 0.05
    - VAD_MIN_SILENCE_MS — int16,  диапазон [1, 32767],  default 5000

    Недопустимое значение (не число / вне диапазона) — ошибка при старте:
    сервис НЕ стартует с молчаливым фолбэком на старые значения.
    Rollback без изменения кода: VAD_THRESHOLD=0.1 VAD_MIN_SILENCE_MS=1500
    + перезапуск vad-client.
    """
    raw_threshold = os.environ.get("VAD_THRESHOLD", "0.05")
    raw_min_silence = os.environ.get("VAD_MIN_SILENCE_MS", "5000")

    try:
        threshold = float(raw_threshold)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"VAD_THRESHOLD={raw_threshold!r}: не число") from exc
    if not (0.0 < threshold <= 1.0):
        raise ValueError(f"VAD_THRESHOLD={raw_threshold!r}: должно быть в (0.0, 1.0]")

    try:
        min_silence = int(raw_min_silence)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"VAD_MIN_SILENCE_MS={raw_min_silence!r}: не целое число") from exc
    if not (1 <= min_silence <= 32767):
        raise ValueError(
            f"VAD_MIN_SILENCE_MS={raw_min_silence!r}: должно быть int в [1, 32767] (int16)"
        )

    print(
        f"🔥 VAD PARAMS APPLIED: VAD_THRESHOLD={float(np.float16(threshold))} "
        f"(fp16) VAD_MIN_SILENCE_MS={int(np.int16(min_silence))} "
        f"| env: VAD_THRESHOLD={raw_threshold!r} VAD_MIN_SILENCE_MS={raw_min_silence!r}",
        flush=True,
    )
    return (
        np.array([[threshold]], dtype=np.float16),
        np.array([[min_silence]], dtype=np.int16),
    )


VAD_THRESHOLD_ARRAY, VAD_MIN_SILENCE_ARRAY = _load_vad_params()


# ---------------------------------------------------------------------------
# AUDIO MODE (VAD_ENABLED) — Docker-Compose-switchable VAD bypass
# ---------------------------------------------------------------------------
def _load_vad_enabled() -> bool:
    """Загружает режим аудио из переменной окружения (один раз при старте).

    - VAD_ENABLED — "true" (default) или "false" (регистр не важен;
      принимаются также 1/0/yes/no/on/off).

    true  = VAD_FILTERED: штатное поведение (VAD-фильтрация, сессии
            BEGIN/END, pre/post-roll).
    false = CONTINUOUS_BYPASS: VAD не участвует вообще (нет вызовов
            Triton, нет детекции речи) — все непустые аудиочанки
            передаются в storage, тишина включительно.

    Недопустимое значение (не true/false) — ошибка при старте:
    сервис НЕ стартует с молчаливым фолбэком (то же правило, что и
    для остальных VAD-env).
    """
    raw = os.environ.get("VAD_ENABLED", "true")
    v = raw.strip().lower()
    if v in ("true", "1", "yes", "on"):
        return True
    if v in ("false", "0", "no", "off"):
        return False
    raise ValueError(f"VAD_ENABLED={raw!r}: ожидалось true или false")


def _load_bypass_segment_seconds() -> float:
    """Длина сегмента в CONTINUOUS_BYPASS (один раз при старте).

    - VAD_BYPASS_SESSION_SECONDS — float, должно быть > 0, default 30.0

    Поток bypass сегментируется на сессии такой длины (граница — на
    границе чанка, каждый чанк принадлежит ровно одной сессии), чтобы
    downstream (storage worker, S3, Kafka, ASR, diarization) видел те же
    формы сессий, которые он уже обрабатывает в VAD-режиме (Triton VAD
    принудительно режет речь на ~30 s). Сегментация без потерь: чанк
    никогда не дублируется и не теряется на границе сегмента.
    """
    raw = os.environ.get("VAD_BYPASS_SESSION_SECONDS", "30.0")
    try:
        seconds = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"VAD_BYPASS_SESSION_SECONDS={raw!r}: не число"
        ) from exc
    if not math.isfinite(seconds) or not (seconds > 0.0):
        raise ValueError(
            f"VAD_BYPASS_SESSION_SECONDS={raw!r}: должно быть конечное число > 0"
        )
    return seconds


def _load_bypass_buffer_seconds() -> float:
    """Буферизация при сбое storage в CONTINUOUS_BYPASS (один раз при старте).

    - VAD_BYPASS_BUFFER_SECONDS — float, должно быть >= 0, default 600.0

    > 0 = буферизация ВКЛ: чанки копятся в per-mic очереди (не более
          N секунд аудио на мик), неудачная отправка повторяется с
          backoff и health-пробом MinIO не более N секунд; затем поток
          завершается с ЯВНЫМ учётом потерь ([BYPASS-STREAM-ABORT]).
    0   = fail-fast (поведение 2026-11-23): ошибка storage сразу
          учитывается, логируется и пробрасывается — поток
          завершается, мик-клиент переподключается. Без буфера и
          повторов.
    """
    raw = os.environ.get("VAD_BYPASS_BUFFER_SECONDS", "600.0")
    try:
        seconds = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"VAD_BYPASS_BUFFER_SECONDS={raw!r}: не число"
        ) from exc
    if not math.isfinite(seconds) or not (seconds >= 0.0):
        raise ValueError(
            f"VAD_BYPASS_BUFFER_SECONDS={raw!r}: должно быть конечное число >= 0"
        )
    return seconds


def _load_bypass_retry_base_seconds() -> float:
    """База backoff повторов отправки в CONTINUOUS_BYPASS (один раз при
    старте). VAD_BYPASS_RETRY_BASE_SECONDS — float, > 0, default 1.0.
    Повторы: base, 2*base, 4*base, ... (кап 10 с)."""
    raw = os.environ.get("VAD_BYPASS_RETRY_BASE_SECONDS", "1.0")
    try:
        seconds = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"VAD_BYPASS_RETRY_BASE_SECONDS={raw!r}: не число"
        ) from exc
    if not math.isfinite(seconds) or not (seconds > 0.0):
        raise ValueError(
            f"VAD_BYPASS_RETRY_BASE_SECONDS={raw!r}: должно быть конечное число > 0"
        )
    return seconds


def _load_bypass_state_dir() -> str:
    """Каталог состояния дневных записей (один раз при старте).

    VAD_BYPASS_STATE_DIR — default /app/state. Файл
    continuous_recording.json хранит per-mic логическое состояние
    дневной записи (recording_id, глобальный счётчик чанков, разрывы)
    и переживает перезапуск vad-client (атомарная запись tmp+rename).
    """
    raw = os.environ.get("VAD_BYPASS_STATE_DIR", "/app/state")
    raw = raw.strip()
    if not raw:
        raise ValueError("VAD_BYPASS_STATE_DIR: пустое значение")
    return raw


def _load_bypass_health_check() -> bool:
    """Health-проб MinIO перед отправкой/повтором в CONTINUOUS_BYPASS
    (один раз при старте). VAD_BYPASS_HEALTH_CHECK — on (default) / off."""
    raw = os.environ.get("VAD_BYPASS_HEALTH_CHECK", "on").strip().lower()
    if raw in ("on", "true", "1", "yes"):
        return True
    if raw in ("off", "false", "0", "no"):
        return False
    raise ValueError(f"VAD_BYPASS_HEALTH_CHECK={raw!r}: ожидалось on или off")


VAD_ENABLED = _load_vad_enabled()
VAD_BYPASS_SEGMENT_SECONDS = _load_bypass_segment_seconds()
BYPASS_SEGMENT_SAMPLES = int(VAD_BYPASS_SEGMENT_SECONDS * SAMPLE_RATE)
VAD_BYPASS_BUFFER_SECONDS = _load_bypass_buffer_seconds()
VAD_BYPASS_RETRY_BASE_SECONDS = _load_bypass_retry_base_seconds()
VAD_BYPASS_STATE_DIR = _load_bypass_state_dir()
VAD_BYPASS_HEALTH_CHECK_ON = _load_bypass_health_check()
VAD_BYPASS_MINIO_HEALTH_URL = os.environ.get(
    "VAD_BYPASS_MINIO_HEALTH_URL", "http://minio:9000/minio/health/live"
)
# Пауза в сохранении одного мика в течение дня дольше этого порога
# логируется как реальный разрыв записи (RECORDING-GAP) и учитывается
# в метриках (gaps / gap_seconds).
RECORDING_GAP_THRESHOLD_S = 30.0

if VAD_ENABLED:
    print("[AUDIO MODE] VAD_ENABLED=true", flush=True)
    print("[AUDIO MODE] Mode=VAD_FILTERED", flush=True)
else:
    print("[AUDIO MODE] VAD_ENABLED=false", flush=True)
    print("[AUDIO MODE] Mode=CONTINUOUS_BYPASS", flush=True)
    print(
        "[AUDIO MODE] VAD filtering disabled; all audio chunks will be forwarded",
        flush=True,
    )
    print(
        f"[AUDIO MODE] bypass segment: {VAD_BYPASS_SEGMENT_SECONDS} seconds",
        flush=True,
    )
    if VAD_BYPASS_BUFFER_SECONDS > 0:
        print(
            f"[AUDIO MODE] storage buffer: {VAD_BYPASS_BUFFER_SECONDS:.0f} s "
            f"of audio per mic (VAD_BYPASS_BUFFER_SECONDS), "
            f"retry base {VAD_BYPASS_RETRY_BASE_SECONDS} s",
            flush=True,
        )
    else:
        print(
            "[AUDIO MODE] storage buffer: off (fail-fast, "
            "VAD_BYPASS_BUFFER_SECONDS=0)",
            flush=True,
        )
    print(f"[AUDIO MODE] recording state dir: {VAD_BYPASS_STATE_DIR}", flush=True)
    print(
        f"[AUDIO MODE] minio health check: "
        f"{'on' if VAD_BYPASS_HEALTH_CHECK_ON else 'off'} "
        f"({VAD_BYPASS_MINIO_HEALTH_URL})",
        flush=True,
    )
    print("[VAD] Triton inference disabled", flush=True)


class PreRollBuffer:
    """
    Кольцевой буфер для pre-roll аудио с абсолютной нумерацией сэмплов.
    
    Каждый элемент: (sample_start: int, audio_bytes: bytes)
    sample_start - абсолютный номер первого сэмпла в чанке
    """
    
    def __init__(self, max_samples: int):
        self.max_samples = max_samples
        self.buffer: deque = deque()
        self.total_samples = 0
    
    def add_chunk(self, sample_start: int, audio_bytes: bytes) -> None:
        """Добавить чанк в буфер с абсолютным номером первого сэмпла."""
        self.buffer.append((sample_start, audio_bytes))
        self.total_samples += len(audio_bytes) // 2  # 2 bytes per sample (int16)
        
        # Удаляем старые данные, если буфер переполнен
        while self.total_samples > self.max_samples:
            old_sample_start, old_audio = self.buffer.popleft()
            self.total_samples -= len(old_audio) // 2
    
    def get_preroll(
        self, 
        current_sample_start: int,
        last_used_sample_end: Optional[int] = None,
        debug: bool = False
    ) -> List[Tuple[int, bytes]]:
        """
        Получить pre-roll данные, исключая уже использованные сэмплы.
        
        Args:
            current_sample_start: Абсолютный номер первого сэмпла текущего чанка (is_begin)
            last_used_sample_end: Последний использованный сэмпл в предыдущей сессии (exclusive)
            debug: Включить детальное логирование
            
        Returns:
            Список (sample_start, audio_bytes) для отправки в новую сессию
        """
        result = []
        
        if debug:
            print(f"[DEBUG get_preroll] buffer has {len(self.buffer)} chunks")
            print(f"[DEBUG get_preroll] current_sample_start={current_sample_start}, last_used_sample_end={last_used_sample_end}")
        
        for sample_start, audio_bytes in self.buffer:
            sample_end = sample_start + len(audio_bytes) // 2
            
            if debug:
                print(f"[DEBUG get_preroll] checking chunk [{sample_start}-{sample_end}]")
            
            # Пропускаем чанки, которые полностью до last_used_sample_end
            if last_used_sample_end is not None and sample_end <= last_used_sample_end:
                if debug:
                    print(f"[DEBUG get_preroll] SKIP: chunk ends before last_used_end")
                continue
            
            # Пропускаем чанки, которые начинаются после или в начале текущего чанка
            # (текущий чанк будет отправлен отдельно после обработки is_begin)
            if sample_start >= current_sample_start:
                if debug:
                    print(f"[DEBUG get_preroll] BREAK: chunk starts at or after current")
                break
            
            # Если чанк частично перекрывается с last_used_sample_end, обрезаем
            if last_used_sample_end is not None and sample_start < last_used_sample_end < sample_end:
                # Вычисляем смещение для обрезки
                skip_samples = last_used_sample_end - sample_start
                skip_bytes = skip_samples * 2
                audio_bytes = audio_bytes[skip_bytes:]
                sample_start = last_used_sample_end
                if debug:
                    print(f"[DEBUG get_preroll] TRIM: chunk trimmed to [{sample_start}-{sample_start+len(audio_bytes)//2}]")
            
            if len(audio_bytes) > 0:
                result.append((sample_start, audio_bytes))
                if debug:
                    print(f"[DEBUG get_preroll] ADD: chunk [{sample_start}-{sample_start+len(audio_bytes)//2}]")
        
        return result
    
    def clear(self) -> None:
        """Очистить буфер."""
        self.buffer.clear()
        self.total_samples = 0


class _SampleBoundedQueue:
    """FIFO-очередия, ограниченная суммарным числом СЭМПЛОВ (временем
    аудио), а не количеством элементов.

    put() блокируется, пока (в очереди + новый чанк) превышает
    max_samples и очередь непуста — это backpressure: при сбое storage
    аудио ЗАДЕРЖИВАЕТСЯ в RAM (и дальше, по цепочке, в RAM мик-клиента),
    а не теряется. Первый чанк всегда проходит (даже если он больше
    бюджета).
    """

    def __init__(self, max_samples: int):
        self._q: "asyncio.Queue" = asyncio.Queue()
        self._cond = asyncio.Condition()
        self._max = max(1, int(max_samples))
        self._samples = 0

    @property
    def pending_count(self) -> int:
        return self._q.qsize()

    @property
    def pending_samples(self) -> int:
        return self._samples

    async def put(self, item, samples: int) -> None:
        async with self._cond:
            while self._samples + samples > self._max and not self._q.empty():
                await self._cond.wait()
            self._q.put_nowait((item, samples))
            self._samples += samples

    async def get(self):
        """Возвращает (item, samples) или None (sentinel)."""
        raw = await self._q.get()
        self._q.task_done()
        if raw is None:
            return None
        item, samples = raw
        async with self._cond:
            self._samples -= samples
            self._cond.notify_all()
        return item, samples

    def put_sentinel(self) -> None:
        """Неблокирующий сигнал writer'у: очередь доделана."""
        self._q.put_nowait(None)

    async def drain_async(self) -> list:
        """Снимает все оставшиеся элементы (sentinel не считается) и
        будит ожидающего reader'а (notify под condition — иначе reader,
        заблокированный на put из-за полного бюджета, никогда не
        проснётся после отказа writer'а).

        Используется при отказе от потока: снятые чанки — явные потери
        (учёт делает caller). Сбрасывает счётчик сэмплов (очередь пуста).
        """
        async with self._cond:
            out = []
            while not self._q.empty():
                raw = self._q.get_nowait()
                if raw is not None:
                    out.append(raw)
            self._samples = 0
            self._cond.notify_all()
        return out


class VADGateway(bridge_pb2_grpc.AudioBridgeServicer):
    def __init__(self, storage_stub):
        self.storage = storage_stub

        # Клиент Triton VAD создаётся ТОЛЬКО в режиме VAD_FILTERED
        # (VAD_ENABLED=true). В CONTINUOUS_BYPASS путь VAD никогда не
        # вызывается, поэтому клиент не создаётся вообще: 0 подключений
        # и 0 вызовов к Triton, а недоступность сервиса Triton не влияет
        # на старт и на путь сохранения аудио.
        if VAD_ENABLED:
            # 🔥 один клиент как в working script
            self.vad_client = grpcclient.InferenceServerClient(url=URL)
        else:
            self.vad_client = None

        self.seq_map = {}
        self.triton_seq_map = {}
        self.recording = {}
        self.active_sessions = {}

        # Pre-roll buffers, ISOLATED per mic (base_session_id):
        # a single global buffer mixed chunks of all stores, so audio of one
        # store could leak into the pre-roll (start) of another store's session.
        self._preroll_buffers: dict[str, PreRollBuffer] = {}
        self._last_used_sample_end: dict[str, int] = {}  # Track last used sample end per base_session_id
        self._sample_counters: dict[str, int] = {}  # Per-mic sample counter (per base_session_id)
        # Stage D guard (2026-11-21 Triton incident, root cause confirmed):
        # per-stream counter of empty MicChunks suppressed by the guard below.
        self._empty_chunk_counts: dict[str, int] = {}
        # Stage 6 (PART 6): per-session diagnostic metrics. One log line at
        # BEGIN and one at END — O(sessions) log volume, never O(chunks).
        self._session_metrics: dict[str, dict] = {}
        self._last_session_end_ts: dict[str, float] = {}
        # CONTINUOUS_BYPASS (VAD_ENABLED=false): per-mic state used only
        # by _stream_mic_bypass; the VAD_FILTERED path never touches it.
        self._bypass_stats: dict[str, dict] = {}
        self._bypass_segment: dict[str, Optional[dict]] = {}
        # CONTINUOUS_DAILY_RECORDING (VAD_ENABLED=false): логическая
        # дневная запись на мик — стабильный recording_id
        # `YYYYMMDD-<store>-<worker>`, глобальный (не сбрасывается на
        # границах технических сегментов) счётчик чанков, учёт разрывов.
        # Персистится в VAD_BYPASS_STATE_DIR/continuous_recording.json и
        # переживает перезапуск процесса. Instance-атрибуты ниже —
        # производные от env (тесты могут сузить без перезапуска).
        self._bypass_buffer_seconds = VAD_BYPASS_BUFFER_SECONDS
        self._bypass_retry_base_seconds = VAD_BYPASS_RETRY_BASE_SECONDS
        self._state_dir = VAD_BYPASS_STATE_DIR
        self._recording_states: dict[str, dict] = {}
        self._recording_states_loaded = False

    # -------------------------
    # CLEAN INFER (как working script)
    # -------------------------
    def _run_vad(
        self,
        audio_np: np.ndarray,
        sequence_id: int,
        sequence_start: bool,
    ) -> Response:
        threshold = VAD_THRESHOLD_ARRAY
        min_silence = VAD_MIN_SILENCE_ARRAY
        mode = np.array([[b"ONLY_SPEECH"]])

        # 🔥 ЖЁСТКО фиксируем форму
        audio_np = np.asarray(audio_np, dtype=np.int16)
        audio_np = audio_np.reshape(1, -1)

        infer_inputs = [
            grpcclient.InferInput("audio", [1, audio_np.shape[1]], "INT16"),
            grpcclient.InferInput("threshold", [1, 1], "FP16"),
            grpcclient.InferInput("min_silence_ms", [1, 1], "INT16"),
            grpcclient.InferInput("mode", [1, 1], "BYTES"),
        ]

        infer_inputs[0].set_data_from_numpy(audio_np)
        infer_inputs[1].set_data_from_numpy(threshold)
        infer_inputs[2].set_data_from_numpy(min_silence)
        infer_inputs[3].set_data_from_numpy(mode)

        outputs = [grpcclient.InferRequestedOutput("Response")]

        result = self.vad_client.infer(
            MODEL,
            infer_inputs,
            outputs=outputs,
            sequence_id=sequence_id,
            sequence_start=sequence_start,
            sequence_end=False,
        )

        output = result.as_numpy("Response").item()
        return Response.FromString(output)

    # -------------------------
    # ENTRYPOINT
    # -------------------------

    async def StreamMic(self, request_iterator, context):
        """Диспетчер по режиму аудио (VAD_ENABLED, читается один раз при старте).

        VAD_FILTERED (default) — исходный VAD-путь, поведение без изменений.
        CONTINUOUS_BYPASS — путь непрерывной записи без VAD. Один поток
        всегда использует ровно один путь (параллельной работы старого и
        нового пути нет — дублей аудио быть не может).
        """
        if VAD_ENABLED:
            async for event in self._stream_mic_vad(request_iterator, context):
                yield event
        else:
            async for event in self._stream_mic_bypass(request_iterator, context):
                yield event

    # -------------------------
    # VAD_FILTERED PATH (штатный, VAD_ENABLED=true)
    # -------------------------

    async def _stream_mic_vad(self, request_iterator, context):
        current_base_session_id = None

        try:
            async for chunk in request_iterator:
                base_session_id = chunk.session_id
                current_base_session_id = base_session_id

                # STAGE D GUARD (2026-11-21 Triton incident, root cause
                # confirmed): a MicChunk with zero audio bytes must never
                # reach Triton — a 0-sample request in the sequence-batched
                # VAD killed the instance (every 11-21 probe request was
                # exactly this shape: audio=b""). Healthy clients
                # (AudioBuffer.extract_batch) never send <2400 samples, so
                # this only triggers on malformed/external input.
                # The chunk is skipped ENTIRELY — no Triton call, no
                # sequence-number advance, no pre-roll buffer entry — so
                # non-empty chunks behave exactly as before (zero behavior
                # change) and the sample timeline stays contiguous.
                if len(chunk.audio) == 0:
                    # STAGE D GUARD: skipped ENTIRELY — no Triton call, no
                    # sequence-number advance, no pre-roll buffer entry —
                    # so non-empty chunks behave exactly as before (zero
                    # behavior change) and the sample timeline stays
                    # contiguous. Shared with the bypass path.
                    self._note_empty_chunk(base_session_id)
                    continue

                triton_state = self.triton_seq_map.get(base_session_id)
                if triton_state is None:
                    triton_state = {
                        "sequence_id": uuid.uuid4().int & ((1 << 63) - 1),
                        "sequence": 0,
                    }
                    self.triton_seq_map[base_session_id] = triton_state

                sequence_start = triton_state["sequence"] == 0
                triton_state["sequence"] += 1

                # Per-mic pre-roll buffer + sample counter (isolated per base_session_id)
                preroll_buffer = self._preroll_buffers.setdefault(
                    base_session_id, PreRollBuffer(PRE_ROLL_SAMPLES)
                )
                current_sample_start = self._sample_counters.get(base_session_id, 0)
                num_samples = len(chunk.audio) // 2  # 2 bytes per sample (int16)
                
                audio_np = np.frombuffer(chunk.audio, dtype=np.int16).reshape(1, -1)

                vad_response = await asyncio.to_thread(
                    self._run_vad,
                    audio_np,
                    triton_state["sequence_id"],
                    sequence_start,
                )

                # -------------------------
                # P0-1: ORDERED MARK PROCESSING
                # -------------------------
                # Triton emits va_marks in chronological order within one
                # response. The old code collapsed them into two booleans
                # (is_begin/is_end) and lost the order, so in a combined
                # [END, BEGIN] response the gate below still saw the OLD
                # session as open (it is only closed at the end of the
                # chunk handling) and the new session was never created:
                # the old session was closed and ALL audio after the
                # transition was silently dropped until the next BEGIN —
                # the customer's next speech (and purchase) was lost.
                #
                # New semantics (pinned by client/test_vad_marks.py):
                #  * marks are applied one by one, in response order;
                #  * END closes the current session exactly once; its final
                #    chunk (the current one) carries is_end=True;
                #  * BEGIN creates the new session even right after an END
                #    in the same response (with its own pre-roll);
                #  * a BEGIN while a session is already open is ignored
                #    (no uncontrolled session creation); a redundant END
                #    without an open session is ignored;
                #  * the boundary chunk is delivered to BOTH the closing and
                #    the new session: it contains the tail of the old speech
                #    and the head of the new one. No other chunk is delivered
                #    to two sessions, and no chunk is delivered twice to the
                #    same session.
                cur_session_id = self.active_sessions.get(base_session_id)
                # [vad_session_id, is_begin, is_end] for the current chunk,
                # in delivery order; is_end is set when the session is closed
                # by this response.
                deliveries = []
                if cur_session_id is not None:
                    deliveries.append([cur_session_id, False, False])

                # Add current chunk to this mic's pre-roll buffer BEFORE VAD processing
                # This ensures pre-roll contains current chunk when is_begin is detected
                preroll_buffer.add_chunk(current_sample_start, chunk.audio)

                # Debug: log buffer state (every 10 chunks to avoid spam)
                if current_sample_start % 24000 == 0:  # Every 10 chunks
                    buffer_info = f"buffer_size={len(preroll_buffer.buffer)}"
                    if len(preroll_buffer.buffer) > 0:
                        first_ss, _ = preroll_buffer.buffer[0]
                        last_ss, _ = preroll_buffer.buffer[-1]
                        buffer_info += f" range=[{first_ss}-{last_ss+len(preroll_buffer.buffer[-1][1])//2}]"
                        print(f"[BUFFER DEBUG] {buffer_info}")
                    else:
                        print(f"[BUFFER DEBUG] buffer is empty")
                
                # Stage 6: an END mark followed by a BEGIN mark in the same
                # response means the boundary chunk is shared with the next
                # session (boundary_chunk_count for the closing session).
                _mark_types = [m.mark_type for m in vad_response.va_marks]
                shared_end_boundary = (
                    2 in _mark_types
                    and any(t == 1 for t in _mark_types[_mark_types.index(2):])
                )

                for mark in vad_response.va_marks:
                    if mark.mark_type == 1:  # BEGIN
                        if cur_session_id is None:
                            cur_session_id = (
                                f"{datetime.now(ZoneInfo('Europe/Moscow')):%Y%m%d-%H%M%S}-"
                                f"{base_session_id}-"
                                f"{uuid.uuid4()}"
                            )

                            self.active_sessions[base_session_id] = cur_session_id
                            self.seq_map[cur_session_id] = 0
                            self.recording[cur_session_id] = True

                            # 🔥 PRE-ROLL LOGIC: Extract pre-roll data for new session
                            # (same per-mic buffer logic as before; unchanged).
                            # In a combined [END, BEGIN] response the END branch
                            # has just set last_used_sample_end to the end of
                            # this boundary chunk, so the pre-roll here is empty:
                            # the boundary chunk itself becomes the new session's
                            # first chunk (is_begin=True) and nothing is
                            # re-attached from the previous session's audio.
                            last_used_end = self._last_used_sample_end.get(base_session_id)

                            # Debug: show buffer state before get_preroll
                            print(f"[PRE-ROLL] Session: {cur_session_id}")
                            print(f"[PRE-ROLL] buffer_size={len(preroll_buffer.buffer)}")
                            if len(preroll_buffer.buffer) > 0:
                                chunks_info = ", ".join(f"[{s}-{s+len(a)//2}]" for s, a in list(preroll_buffer.buffer)[-5:])
                                print(f"[PRE-ROLL] buffer chunks: {chunks_info}")
                            print(f"[PRE-ROLL] Current sample start: {current_sample_start}")
                            print(f"[PRE-ROLL] Last used sample end (exclusive): {last_used_end}")

                            preroll_chunks = preroll_buffer.get_preroll(
                                current_sample_start, last_used_end, debug=True
                            )

                            # Log diagnostic info
                            total_preroll_samples = sum(len(c[1]) // 2 for c in preroll_chunks)
                            excluded_samples = 0
                            if last_used_end is not None and current_sample_start > last_used_end:
                                excluded_samples = current_sample_start - last_used_end

                            print(f"[PRE-ROLL] Pre-roll chunks: {len(preroll_chunks)}")
                            print(f"[PRE-ROLL] Pre-roll samples: {total_preroll_samples}")
                            print(f"[PRE-ROLL] Excluded samples (already used): {excluded_samples}")

                            # Send pre-roll chunks first
                            for preroll_sample_start, preroll_audio in preroll_chunks:
                                self.seq_map[cur_session_id] += 1
                                preroll_chunk = audio_pb2.AudioChunk(
                                    session_id=cur_session_id,
                                    sequence=self.seq_map[cur_session_id],
                                    audio=preroll_audio,
                                    sample_rate=chunk.sample_rate,
                                    is_begin=True,
                                    is_end=False,
                                    timestamp_ms=0,
                                    encoding="pcm_s16le",
                                )
                                await self.storage.StreamAudio(iter([preroll_chunk]))

                            # Mark pre-roll chunks as sent (update last_used_sample_end)
                            if preroll_chunks:
                                last_preroll_sample_end = preroll_chunks[-1][0] + len(preroll_chunks[-1][1]) // 2
                                self._last_used_sample_end[base_session_id] = last_preroll_sample_end
                                print(f"[PRE-ROLL] Updated last_used_sample_end to: {last_preroll_sample_end}")

                            # Stage 6 (PART 6): per-session metric at BEGIN.
                            # One log line per session — no per-chunk logging.
                            _now_ms = time.time() * 1000
                            _prev_end_ts = self._last_session_end_ts.get(base_session_id)
                            _prev_gap_ms = (
                                int(_now_ms - _prev_end_ts) if _prev_end_ts is not None else -1
                            )
                            _shared_first = last_used_end is not None and current_sample_start < last_used_end
                            if last_used_end is None:
                                _preroll_reason = "cold_start"
                            elif _shared_first:
                                _preroll_reason = "shared_boundary"
                            elif total_preroll_samples == 0:
                                _preroll_reason = "no_audio_between"
                            elif (current_sample_start - last_used_end) > PRE_ROLL_SAMPLES:
                                _preroll_reason = "gap_exceeds_buffer_cap"
                            else:
                                _preroll_reason = "full_gap_captured"
                            self._session_metrics[cur_session_id] = {
                                "mic": base_session_id,
                                "first_chunk_ts_ms": int(_now_ms),
                                "pre_roll_requested_ms": int(VAD_PRE_ROLL_SECONDS * 1000),
                                "pre_roll_actual_ms": int(total_preroll_samples * 1000 / SAMPLE_RATE),
                                "pre_roll_reason": _preroll_reason,
                                "prev_end_gap_ms": _prev_gap_ms,
                                "chunk_count": len(preroll_chunks),
                                "boundary_first_chunk": 1 if _shared_first else 0,
                                "boundary_last_chunk": 0,
                                # structurally 0 per session: a chunk is
                                # delivered to a given session at most once
                                # (pinned by test_audio_continuity S12/S14)
                                "duplicate_chunk_count": 0,
                            }
                            print(
                                f"[SESSION-BEGIN-METRICS] mic={base_session_id!r} "
                                f"session={cur_session_id} "
                                f"pre_roll_requested_ms={int(VAD_PRE_ROLL_SECONDS * 1000)} "
                                f"pre_roll_actual_ms={int(total_preroll_samples * 1000 / SAMPLE_RATE)} "
                                f"pre_roll_reason={_preroll_reason} "
                                f"prev_end_gap_ms={_prev_gap_ms} "
                                f"boundary_first_chunk={1 if _shared_first else 0}",
                                flush=True,
                            )

                            deliveries.append([cur_session_id, True, False])
                        # A BEGIN while a session is already open is ignored:
                        # the VAD normally emits END before BEGIN, and a second
                        # BEGIN in the same response must not spawn a duplicate
                        # session for this mic.
                    elif mark.mark_type == 2:  # END
                        if cur_session_id is not None:
                            deliveries[-1][2] = True
                            # The current chunk is the final chunk of the
                            # closing session; exclude its samples from the
                            # next session's pre-roll.
                            current_sample_end = current_sample_start + num_samples
                            self._last_used_sample_end[base_session_id] = current_sample_end
                            # Stage 6: record the END-mark position in the
                            # boundary chunk. offset_ms is relative to the
                            # chunk start (vad_pb/output.proto); the chunk
                            # tail after the mark is the post-roll audio kept
                            # in S3 on top of the min_silence window.
                            _m = self._session_metrics.get(cur_session_id)
                            if _m is not None:
                                _end_offset_ms = int(mark.offset_ms)
                                _chunk_ms = int(num_samples * 1000 / SAMPLE_RATE)
                                _m["end_mark_offset_ms"] = _end_offset_ms
                                _m["post_roll_tail_ms"] = max(0, _chunk_ms - _end_offset_ms)
                                _m["boundary_last_chunk"] = 1 if shared_end_boundary else 0
                            self._last_session_end_ts[base_session_id] = time.time() * 1000
                            print(
                                f"[SESSION END] {cur_session_id} closed, "
                                f"last_used_sample_end={current_sample_end}"
                            )
                            cur_session_id = None
                        # An END without an open session is ignored.

                # -------------------------
                # WRITE DELIVERIES: one send per affected session, in order
                # (a closing session first, then the new one for [END, BEGIN])
                # -------------------------
                closed_vad_session_id = None
                closed_vad_seq_id = 0
                sent_seq = {}
                for vad_session_id, is_begin, is_end in deliveries:
                    if self.recording.get(vad_session_id, None) is not None:
                        print("vad_session_id", vad_session_id, "is_begin", is_begin, "is_end", is_end)
                        self.seq_map[vad_session_id] += 1
                        sent_seq[vad_session_id] = self.seq_map[vad_session_id]

                        enriched_chunk = audio_pb2.AudioChunk(
                            session_id=vad_session_id,
                            sequence=self.seq_map[vad_session_id],
                            audio=chunk.audio,
                            sample_rate=chunk.sample_rate,
                            is_begin=is_begin,
                            is_end=is_end,
                            timestamp_ms=0,
                            encoding="pcm_s16le",
                        )

                        await self.storage.StreamAudio(iter([enriched_chunk]))

                        # Stage 6: count delivered live chunks (pre-roll
                        # chunks are already counted at BEGIN).
                        _m = self._session_metrics.get(vad_session_id)
                        if _m is not None:
                            _m["last_chunk_ts_ms"] = int(time.time() * 1000)
                            _m["chunk_count"] = _m.get("chunk_count", 0) + 1

                    if is_end:
                        closed_vad_session_id = vad_session_id
                        closed_vad_seq_id = sent_seq.get(vad_session_id, 0)

                        self.recording.pop(vad_session_id, None)
                        self.seq_map.pop(vad_session_id, None)
                        # Only unmap if the base still points at the closed
                        # session: in a combined [END, BEGIN] response the
                        # new session has already replaced the mapping and
                        # must stay registered.
                        if self.active_sessions.get(base_session_id) == vad_session_id:
                            self.active_sessions.pop(base_session_id, None)

                        # Stage 6: one [SESSION-END-METRICS] line per closed
                        # session (no per-chunk logging).
                        self._emit_session_end_metrics(vad_session_id, "vad_end")
                
                # Update per-mic sample counter
                self._sample_counters[base_session_id] = current_sample_start + num_samples
                
                # -------------------------
                # CLIENT EVENT: one per affected session, in delivery order
                # ([END, BEGIN] yields the END event first, then the BEGIN)
                # -------------------------
                if deliveries:
                    for vad_session_id, is_begin, is_end in deliveries:
                        yield bridge_pb2.VadEvent(
                            session_id=vad_session_id,
                            sequence=sent_seq.get(vad_session_id, 0),
                            is_begin=is_begin,
                            is_end=is_end,
                        )
                else:
                    # No session is affected by this chunk (no open session
                    # and no effective marks) — keep the historical "None"
                    # event.
                    yield bridge_pb2.VadEvent(
                        session_id="None",
                        sequence=0,
                        is_begin=False,
                        is_end=False,
                    )
        finally:
            if current_base_session_id is not None:
                self.triton_seq_map.pop(current_base_session_id, None)
                # Free per-mic pre-roll state: a reconnect (same session_id)
                # starts a fresh sample timeline, so stale counters/last_used
                # values must not suppress the new timeline's pre-roll.
                self._preroll_buffers.pop(current_base_session_id, None)
                self._sample_counters.pop(current_base_session_id, None)
                self._last_used_sample_end.pop(current_base_session_id, None)
                self._empty_chunk_counts.pop(current_base_session_id, None)
                # Stage 6: sessions still open when the mic stream ends
                # (store reconnect without a VAD END mark) are closed in the
                # log with end_reason=stream_end. No audio is affected:
                # everything received was already delivered above.
                for sid in [s for s, m in self._session_metrics.items()
                            if m["mic"] == current_base_session_id]:
                    self._emit_session_end_metrics(sid, "stream_end")
                self._last_session_end_ts.pop(current_base_session_id, None)

    def _note_empty_chunk(self, base_session_id: str) -> None:
        """Stage D guard bookkeeping, shared by VAD and bypass paths:
        per-stream counter + rate-limited log (first 3 always, then
        every 500th — a broken client must not flood the log)."""
        n = self._empty_chunk_counts.get(base_session_id, 0) + 1
        self._empty_chunk_counts[base_session_id] = n
        if n <= 3 or n % 500 == 0:
            print(
                f"[EMPTY CHUNK] mic={base_session_id!r}: skipped "
                f"empty MicChunk (0 bytes), VAD request "
                f"suppressed (total for this stream: {n})",
                flush=True,
            )

    # -------------------------
    # CONTINUOUS_BYPASS PATH (VAD_ENABLED=false)
    # -------------------------
    async def _stream_mic_bypass(self, request_iterator, context):
        """CONTINUOUS_BYPASS: захват аудио без VAD. Диспетчер по стратегии.

        Общий для обеих стратегий контракт:
        * каждый непустой MicChunk уходит в storage — без вызова Triton,
          без детекции речи, без pre/post-roll: тишина передаётся так же,
          как речь; чанк никогда не отбрасывается из-за отсутствия
          BEGIN/END;
        * логическая ДНЕВНАЯ ЗАПИСЬ: все сегменты мика за календарный
          (MSK) день принадлежат одной записи со стабильным id
          `YYYYMMDD-<store>-<worker>`; глобальный счётчик чанков не
          сбрасывается на границах технических сегментов и переживает
          перезапуск процесса (VAD_BYPASS_STATE_DIR);
        * физические сегменты не длиннее VAD_BYPASS_SESSION_SECONDS
          (контракт ASR: finalize по is_end); жёсткий кап
          BYPASS_SEGMENT_SAMPLES: сегмент НИКОГДА не превышает лимит —
          чанк, пересекающий границу, разрезается на уровне сэмплов
          (голова закрывает сегмент ровно на капе, хвост открывает
          следующий); граница сегмента — НЕ граница потери: каждый
          сэмпл принадлежит ровно одному сегменту, на стыках дублей,
          дыр и искусственной тишины нет;
        * конец потока с открытым сегментом: закрывается в логе
          (end_reason=stream_end); пустой marker-чанк в storage НЕ
          отправляется (0-sample запрос — форма, убившая Triton-VAD
          2026-11-21; ASR-финализатор — тоже Triton-модель). Аудио
          сегмента полностью в S3, не выполняется только real-time
          ASR-финализация последнего сегмента (та же остаточная граница,
          что и в VAD-режиме);
        * пустые чанки — Stage D guard (общий с VAD-путём).

        Стратегии обработки сбоев storage:
        * VAD_BYPASS_BUFFER_SECONDS > 0 (_bypass_stream_buffered):
          reader/writer, очередь на N секунд аудио на мик, health-проб
          MinIO, повторы с backoff; исчерпание бюджета — явный abort с
          полным учётом потерь ([BYPASS-STREAM-ABORT]);
        * VAD_BYPASS_BUFFER_SECONDS = 0 (_bypass_stream_failfast):
          поведение 2026-11-23 — ошибка учитывается, логируется,
          пробрасывается; поток завершается, мик-клиент переподключается.
        """
        if VAD_BYPASS_BUFFER_SECONDS > 0:
            async for ev in self._bypass_stream_buffered(request_iterator, context):
                yield ev
        else:
            async for ev in self._bypass_stream_failfast(request_iterator, context):
                yield ev

    # -------------------------
    # CONTINUOUS_BYPASS: жёсткий кап сегмента (sample-level split)
    # -------------------------
    @staticmethod
    def _bypass_slice_chunk(audio_bytes: bytes, open_segment_samples: int) -> List[bytes]:
        """Разрезает один входной чанк на непрерывные части так, чтобы
        НИ ОДИН сегмент не превысил BYPASS_SEGMENT_SAMPLES
        (VAD_BYPASS_SESSION_SECONDS × SAMPLE_RATE) аудио.

        `open_segment_samples` — сэмпл, уже накопленные в открытом
        сегменте мика (0, если сегмент не открыт):
          * первая часть доводит его ровно до капа (если чанка хватает —
            она и есть весь чанк);
          * каждая следующая часть — полный свежий сегмент ровно в
            BYPASS_SEGMENT_SAMPLES, кроме последней.

        Части — точная партиция входного чанка: их конкатенация в
        порядке следования байт-в-байт воспроизводит исходный чанк
        (без потерь, дублей и искусственной тишины). Часть, закрывающая
        сегмент, содержит ровно
        BYPASS_SEGMENT_SAMPLES − (предыдущие сэмплы сегмента), поэтому
        закрытый сегмент ВСЕГДА ровно на капе и никогда выше.
        Пустой чанк -> [] (пустые обрабатывает Stage D guard выше).
        """
        total = len(audio_bytes)
        if total == 0:
            return []
        cap_bytes = BYPASS_SEGMENT_SAMPLES * 2
        room_bytes = cap_bytes - open_segment_samples * 2
        if room_bytes <= 0:
            # Defensive: открытый сегмент не может уже быть на капе
            # (сегменты закрываются ровно на капе).
            room_bytes = cap_bytes
        parts: List[bytes] = []
        left = 0
        while left < total:
            take = min(total - left, room_bytes)
            parts.append(audio_bytes[left : left + take])
            left += take
            room_bytes = cap_bytes  # следующая часть — свежий сегмент
        return parts

    # -------------------------
    # CONTINUOUS_BYPASS: fail-fast (VAD_BYPASS_BUFFER_SECONDS=0)
    # -------------------------
    async def _bypass_stream_failfast(self, request_iterator, context):
        """Поведение 2026-11-23 (без буферизации и повторов) + логическая
        дневная запись (recording_id, глобальный счётчик, разрывы,
        состояние в VAD_BYPASS_STATE_DIR). Сбой storage: учтено,
        залогировано, проброслено — поток завершается, мик-клиент
        переподключается; финальная [BYPASS-METRICS] показывает разрыв
        ровно в один чанк (delta=1)."""
        current_base_session_id = None
        daily_rec = None

        try:
            async for chunk in request_iterator:
                base_session_id = chunk.session_id
                if base_session_id != current_base_session_id:
                    # Новый мик в потоке (defensive): фиксируем состояние
                    # прежнего, открываем дневную запись нового.
                    if daily_rec is not None:
                        self._persist_recording_states()
                    current_base_session_id = base_session_id
                    daily_rec = self._bypass_daily_rec(base_session_id)

                stats = self._bypass_stats.setdefault(
                    base_session_id,
                    self._new_bypass_stats(),
                )
                stats["chunks_in"] += 1
                stats["last_chunk_recv_ts"] = time.time()

                # Агрегированная сводка раз в 60 с на мик:
                # объём логов O(минут), никогда O(чанков).
                now = time.time()
                if now - stats["last_log_ts"] >= 60.0:
                    stats["last_log_ts"] = now
                    self._log_bypass_metrics(base_session_id, stats, final=False)
                    self._log_continuous_recording(
                        base_session_id, daily_rec, stats, final=False
                    )

                if len(chunk.audio) == 0:
                    # Stage D guard (однаковое правило в обоих режимах):
                    # пустой чанк учитывается и пропускается — в storage
                    # не попадает (worker занумеровал бы его, а ASR-буфер
                    # завис бы на дыре) и никуда не отправляется.
                    stats["chunks_empty"] += 1
                    self._note_empty_chunk(base_session_id)
                    continue

                stats["bytes_in"] += len(chunk.audio)

                # ЖЁСТКИЙ КАП СЕГМЕНТА: граница — ровно
                # BYPASS_SEGMENT_SAMPLES сэмплов, а не ближайшая
                # граница чанка. Чанк, пересекающий лимит, разрезается
                # на уровне сэмплов (см. _bypass_slice_chunk): голова
                # доводит текущий сегмент ровно до капа (is_end=True),
                # хвост уходит в новый сегмент (is_begin=True); чанк
                # длиннее капа даёт несколько полных сегментов. Каждый
                # сэмпл входного чанка уходит ровно в один сегмент —
                # дублей, дыр и искусственной тишины нет.
                cur_seg = self._bypass_segment.get(base_session_id)
                parts = self._bypass_slice_chunk(
                    chunk.audio,
                    cur_seg["samples"] if cur_seg is not None else 0,
                )
                if len(parts) > 1:
                    # Один входной чанк разрезан на несколько частей:
                    # chunks_out считает части, chunks_split — лишние
                    # (баланс метрик — см. _log_bypass_metrics).
                    stats["chunks_split"] += len(parts) - 1

                for part_bytes in parts:
                    seg = self._bypass_segment.get(base_session_id)
                    if seg is None:
                        seg = {
                            "session_id": (
                                f"{_msk_now():%Y%m%d-%H%M%S}-"
                                f"{base_session_id}-"
                                f"{uuid.uuid4()}"
                            ),
                            "samples": 0,
                            "chunks": 0,
                        }
                        self._bypass_segment[base_session_id] = seg
                        stats["segments"] += 1
                        daily_rec["last_segment_session_id"] = seg["session_id"]
                        is_begin = True
                        print(
                            f"[BYPASS-SEGMENT-BEGIN] mic={base_session_id!r} "
                            f"session={seg['session_id']} "
                            f"recording_id={daily_rec['recording_id']}",
                            flush=True,
                        )
                    else:
                        is_begin = False

                    part_samples = len(part_bytes) // 2
                    seg["samples"] += part_samples
                    seg["chunks"] += 1
                    # Часть не превышает остаток до капа, поэтому is_end
                    # срабатывает ТОЧНО тогда, когда сегмент достиг
                    # лимита (ровно BYPASS_SEGMENT_SAMPLES, не выше).
                    is_end = seg["samples"] >= BYPASS_SEGMENT_SAMPLES

                    try:
                        await self.storage.StreamAudio(
                            iter(
                                [
                                    audio_pb2.AudioChunk(
                                        session_id=seg["session_id"],
                                        sequence=seg["chunks"],
                                        audio=part_bytes,
                                        sample_rate=chunk.sample_rate,
                                        is_begin=is_begin,
                                        is_end=is_end,
                                        timestamp_ms=0,
                                        encoding="pcm_s16le",
                                    )
                                ]
                            )
                        )
                    except Exception as exc:
                        # fail-fast: учитываем, объясняем, пробрасываем —
                        # поток завершается, мик-клиент переподключается.
                        # Финальная [BYPASS-METRICS] покажет разрыв ровно
                        # в один неотправленный PART (delta = 1).
                        stats["storage_errors"] += 1
                        print(
                            f"[BYPASS-STORAGE-ERROR] mic={base_session_id!r} "
                            f"session={seg['session_id']} chunk={seg['chunks']}: "
                            f"StreamAudio failed: {exc}",
                            flush=True,
                        )
                        raise

                    stats["chunks_out"] += 1
                    stats["bytes_out"] += len(part_bytes)
                    # Дневная запись: глобальный счётчик (не сбрасывается
                    # на границе сегмента) + время последнего сохранённого.
                    daily_rec["global_chunks_saved"] += 1
                    daily_rec["global_samples_saved"] += part_samples
                    daily_rec["last_saved_ts"] = time.time()
                    daily_rec["last_saved_global"] = daily_rec["global_chunks_saved"]
                    stats["last_saved_ts"] = daily_rec["last_saved_ts"]
                    stats["last_saved_global"] = daily_rec["last_saved_global"]

                    if is_end:
                        self._emit_bypass_segment_end(
                            base_session_id, seg, "segment_roll"
                        )
                        self._bypass_segment.pop(base_session_id, None)
                        self._persist_recording_states()

                    yield bridge_pb2.VadEvent(
                        session_id=seg["session_id"],
                        sequence=seg["chunks"],
                        is_begin=is_begin,
                        is_end=is_end,
                    )
        finally:
            if current_base_session_id is not None:
                bid = current_base_session_id
                seg = self._bypass_segment.pop(bid, None)
                if seg is not None:
                    # Сегмент открыт на момент конца потока (переподключение
                    # мика): закрывается в логе — см. docstring
                    # _stream_mic_bypass.
                    self._emit_bypass_segment_end(bid, seg, "stream_end")
                self._persist_recording_states()
                stats = self._bypass_stats.pop(bid, None)
                if stats is not None:
                    self._log_bypass_metrics(bid, stats, final=True)
                    rec = self._recording_states.get(bid)
                    if rec is not None:
                        self._log_continuous_recording(
                            bid, rec, stats, final=True
                        )
                # Stage D guard state (общий словарь обоих путей):
                self._empty_chunk_counts.pop(bid, None)

    # -------------------------
    # CONTINUOUS_BYPASS: buffered reader/writer
    # (VAD_BYPASS_BUFFER_SECONDS > 0)
    # -------------------------
    async def _bypass_stream_buffered(self, request_iterator, context):
        """Reader (gRPC-поток -> очередь) + writer (очередь -> storage с
        health-пробом MinIO и повторами). Очередь ограничена
        VAD_BYPASS_BUFFER_SECONDS секунд аудио на мик: при сбое storage
        аудио буферизуется (backpressure доходит до RAM мик-клиента), а
        не теряется; исчерпание бюджета — явный abort с полным учётом
        потерь ([BYPASS-STREAM-ABORT]), мик-клиент переподключается.

        Инвариант (потери всегда объясняемы):
            chunks_in + chunks_split == chunks_empty + chunks_out
                                        + chunks_lost
        (chunks_out считает отправленные части после sample-level
        разрезов; stop проверяется ПЕРЕД подсчётом чанка, поэтому
        «хвост без учёта», как в fail-fast, в этой стратегии
        невозможен).
        """
        base = None
        pipe = None  # (q, writer, metrics_task, stop, rec, stats)

        try:
            async for chunk in request_iterator:
                new_base = chunk.session_id
                if new_base != base:
                    # Первый чанк потока / смена мика (defensive):
                    # дожидаемся доводки прежнего конвейера и открываем
                    # новый.
                    if pipe is not None:
                        await self._bypass_close_pipeline(base, pipe)
                    base = new_base
                    rec = self._bypass_daily_rec(base)
                    stats = self._new_bypass_stats()
                    self._bypass_stats[base] = stats
                    q = _SampleBoundedQueue(
                        int(self._bypass_buffer_seconds * SAMPLE_RATE)
                    )
                    stats["_q"] = q
                    stop = asyncio.Event()
                    writer = asyncio.create_task(
                        self._bypass_writer(base, q, rec, stats, stop)
                    )
                    metrics_task = asyncio.create_task(
                        self._bypass_metrics_task(base, rec, stats, stop)
                    )
                    pipe = (q, writer, metrics_task, stop, rec, stats)
                q, _w, _m, stop, rec, stats = pipe
                if stop.is_set():
                    # Writer отказался от storage (бюджет исчерпан) —
                    # перестаём потреблять; потери уже учтены.
                    break
                stats["chunks_in"] += 1
                stats["last_chunk_recv_ts"] = time.time()

                if len(chunk.audio) == 0:
                    # Stage D guard (одинаковое правило в обоих режимах).
                    stats["chunks_empty"] += 1
                    self._note_empty_chunk(base)
                    continue

                stats["bytes_in"] += len(chunk.audio)

                # ЖЁСТКИЙ КАП СЕГМЕНТА: граница — ровно
                # BYPASS_SEGMENT_SAMPLES сэмплов, а не ближайшая
                # граница чанка. Чанк, пересекающий лимит, разрезается
                # на уровне сэмплов (см. _bypass_slice_chunk): голова
                # доводит текущий сегмент ровно до капа (is_end=True),
                # хвост уходит в новый сегмент (is_begin=True); чанк
                # длиннее капа даёт несколько полных сегментов. Каждая
                # часть — ровно в одном сегменте (без потерь и дублей).
                cur_seg = self._bypass_segment.get(base)
                parts = self._bypass_slice_chunk(
                    chunk.audio,
                    cur_seg["samples"] if cur_seg is not None else 0,
                )
                if len(parts) > 1:
                    stats["chunks_split"] += len(parts) - 1

                for part_bytes in parts:
                    seg = self._bypass_segment.get(base)
                    if seg is None:
                        seg = {
                            "session_id": (
                                f"{_msk_now():%Y%m%d-%H%M%S}-"
                                f"{base}-"
                                f"{uuid.uuid4()}"
                            ),
                            "samples": 0,
                            "chunks": 0,
                        }
                        self._bypass_segment[base] = seg
                        stats["segments"] += 1
                        rec["last_segment_session_id"] = seg["session_id"]
                        is_begin = True
                        print(
                            f"[BYPASS-SEGMENT-BEGIN] mic={base!r} "
                            f"session={seg['session_id']} "
                            f"recording_id={rec['recording_id']}",
                            flush=True,
                        )
                    else:
                        is_begin = False

                    part_samples = len(part_bytes) // 2
                    seg["samples"] += part_samples
                    seg["chunks"] += 1
                    # Часть не превышает остаток до капа, поэтому is_end
                    # срабатывает ТОЧНО тогда, когда сегмент достиг
                    # лимита (ровно BYPASS_SEGMENT_SAMPLES, не выше).
                    is_end = seg["samples"] >= BYPASS_SEGMENT_SAMPLES
                    if is_end:
                        self._emit_bypass_segment_end(base, seg, "segment_roll")
                        self._bypass_segment.pop(base, None)
                        self._persist_recording_states()

                    achunk = audio_pb2.AudioChunk(
                        session_id=seg["session_id"],
                        sequence=seg["chunks"],
                        audio=part_bytes,
                        sample_rate=chunk.sample_rate,
                        is_begin=is_begin,
                        is_end=is_end,
                        timestamp_ms=0,
                        encoding="pcm_s16le",
                    )
                    # Блокируется, пока очередь превышает бюджет:
                    # backpressure, а не потеря (мик-клиент буферизует
                    # в RAM).
                    await q.put(achunk, part_samples)

                    yield bridge_pb2.VadEvent(
                        session_id=seg["session_id"],
                        sequence=seg["chunks"],
                        is_begin=is_begin,
                        is_end=is_end,
                    )
        finally:
            if pipe is not None:
                await self._bypass_close_pipeline(base, pipe)

    async def _bypass_close_pipeline(self, base, pipe) -> None:
        """Остановка buffered-конвейера мика (конец потока или смена мика):
        sentinel -> writer довождает очередь -> остаток очереди = явные
        потери -> metrics task отменяется -> финальные строки метрик."""
        q, writer, metrics_task, stop, rec, stats = pipe
        q.put_sentinel()
        try:
            await writer
        except Exception as exc:
            print(
                f"[BYPASS-PIPELINE] mic={base!r}: writer error: {exc!r}",
                flush=True,
            )
        # Чанки, не ушедшие в storage (после отказа writer'а) — явные,
        # учтённые потери.
        leftover = await q.drain_async()
        if leftover:
            stats["chunks_lost"] += len(leftover)
        stop.set()
        metrics_task.cancel()
        try:
            await metrics_task
        except (asyncio.CancelledError, Exception):
            pass
        seg = self._bypass_segment.pop(base, None)
        if seg is not None:
            # Сегмент открыт на момент конца потока (переподключение мика):
            # закрывается в логе; в storage пустой marker НЕ отправляется.
            self._emit_bypass_segment_end(base, seg, "stream_end")
        self._persist_recording_states()
        self._bypass_stats.pop(base, None)
        self._empty_chunk_counts.pop(base, None)
        self._log_bypass_metrics(base, stats, final=True)
        self._log_continuous_recording(base, rec, stats, final=True)

    async def _bypass_writer(self, base, q, rec, stats, stop) -> None:
        """Отправка накопленных чанков в storage с health-пробом MinIO и
        повторами с backoff в пределах бюджета. Бюджет исчерпан — stop:
        поток завершится, мик-клиент переподключится, потери учтены.
        Глобальный счётчик дневной записи увеличивается ТОЛЬКО после
        успешного ack — несуществующее аудио не выдаётся за сохранённое.
        """
        try:
            while True:
                item = await q.get()
                if item is None:
                    break
                achunk, samples = item
                ok = await self._bypass_send_with_retry(achunk, base, stats)
                if not ok:
                    # Явный отказ: проваленный чанк + всё, что ещё в
                    # очереди (drain_async разблокирует reader'а).
                    drained = await q.drain_async()
                    lost = 1 + len(drained)
                    stats["chunks_lost"] += lost
                    print(
                        f"[BYPASS-STREAM-ABORT] mic={base!r} "
                        f"session={achunk.session_id} seq={achunk.sequence}: "
                        f"storage недоступен {self._bypass_buffer_seconds:.0f} s "
                        f"(бюджет исчерпан), потеряно чанков: {lost}; "
                        f"поток завершён, мик-клиент переподключится",
                        flush=True,
                    )
                    stop.set()
                    return
                rec["global_chunks_saved"] += 1
                rec["global_samples_saved"] += samples
                rec["last_saved_ts"] = time.time()
                rec["last_saved_global"] = rec["global_chunks_saved"]
                stats["chunks_out"] += 1
                stats["bytes_out"] += samples * 2
                stats["last_saved_ts"] = rec["last_saved_ts"]
                stats["last_saved_global"] = rec["last_saved_global"]
        finally:
            self._persist_recording_states()

    async def _bypass_metrics_task(self, base, rec, stats, stop) -> None:
        """Периодический блок [CONTINUOUS-RECORDING] каждые 60 с —
        независимо от поступления чанков: тихий мик на живом потоке
        виден как chunks_in=0, а зависший — как замороженный
        last_chunk_recv."""
        while True:
            try:
                await asyncio.wait_for(stop.wait(), timeout=60.0)
                return  # stop установлен (конец потока)
            except asyncio.TimeoutError:
                self._log_continuous_recording(base, rec, stats, final=False)

    async def _bypass_send_with_retry(self, achunk, base, stats) -> bool:
        """Одна отправка чанка в storage с health-пробом MinIO и
        повторами с backoff (base, 2x, 4x, ... cap 10 s) в пределах
        бюджета. True — доставлено (ack storage-worker), False — бюджет
        исчерпан (caller делает явный abort)."""
        deadline = time.monotonic() + self._bypass_buffer_seconds
        backoff = self._bypass_retry_base_seconds
        attempts = 0
        last_wait_log = 0.0
        while True:
            attempts += 1
            healthy = True
            if VAD_BYPASS_HEALTH_CHECK_ON:
                healthy = await asyncio.to_thread(self._minio_healthy)
            if healthy:
                try:
                    await asyncio.wait_for(
                        self.storage.StreamAudio(iter([achunk])), timeout=30.0
                    )
                    return True
                except Exception as exc:
                    stats["storage_errors"] += 1
                    print(
                        f"[BYPASS-STORAGE-ERROR] mic={base!r} "
                        f"session={achunk.session_id} seq={achunk.sequence}: "
                        f"StreamAudio failed: {exc} (повтор {attempts})",
                        flush=True,
                    )
            else:
                # Первый unhealthy-проб логируется всегда, далее — раз в 30 s.
                now = time.monotonic()
                if attempts == 1 or now - last_wait_log >= 30.0:
                    last_wait_log = now
                    print(
                        f"[BYPASS-WAITING] mic={base!r} "
                        f"session={achunk.session_id}: MinIO не отвечает "
                        f"({VAD_BYPASS_MINIO_HEALTH_URL}); аудио "
                        f"буферизуется, ожидание восстановления",
                        flush=True,
                    )
            if time.monotonic() >= deadline:
                return False
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2.0, 10.0)

    def _minio_healthy(self) -> bool:
        """Health-проб MinIO (блокирующий — вызывается через
        asyncio.to_thread)."""
        try:
            with urllib.request.urlopen(
                VAD_BYPASS_MINIO_HEALTH_URL, timeout=3
            ) as resp:
                return getattr(resp, "status", 200) == 200
        except Exception:
            return False

    @staticmethod
    def _new_bypass_stats() -> dict:
        """Счётчики одного потока мика (обе стратегии bypass)."""
        return {
            "chunks_in": 0,
            "chunks_empty": 0,
            "chunks_out": 0,
            "bytes_in": 0,
            "bytes_out": 0,
            "storage_errors": 0,
            "segments": 0,
            "last_log_ts": time.time(),
            "chunks_lost": 0,
            # Чанки, разрезанные на sample-уровне: chunks_out считает
            # отправленные Части, chunks_split — лишние части сверх
            # входных чанков (chunks_in + chunks_split == ... — см.
            # _log_bypass_metrics).
            "chunks_split": 0,
            "stream_start_ts": time.time(),
            "last_chunk_recv_ts": None,
            "last_saved_ts": None,
            "last_saved_global": None,
        }

    def _bypass_daily_rec(self, base_session_id: str) -> dict:
        """Логическая дневная запись мика: стабильный id
        `YYYYMMDD-<store>-<worker>` (MSK-дата), глобальный счётчик,
        учёт разрывов. Состояние загружается из VAD_BYPASS_STATE_DIR
        один раз за процесс и персистится на событиях — переживает
        перезапуск vad-client."""
        if not self._recording_states_loaded:
            self._load_recording_states()
            self._recording_states_loaded = True
        now = _msk_now()
        day = f"{now:%Y%m%d}"
        rec = self._recording_states.get(base_session_id)
        if rec is not None and rec.get("day") != day:
            print(
                f"[DAILY-RECORDING-NEW-DAY] mic={base_session_id!r} "
                f"old_recording_id={rec.get('recording_id')} "
                f"new_recording_id={day}-{base_session_id}",
                flush=True,
            )
            rec = None
        if rec is None:
            rec = {
                "recording_id": f"{day}-{base_session_id}",
                "day": day,
                "global_chunks_saved": 0,
                "global_samples_saved": 0,
                "last_saved_ts": None,
                "last_saved_global": None,
                "last_segment_session_id": None,
                "gaps": 0,
                "gap_seconds_total": 0.0,
                "stream_starts": 0,
            }
            self._recording_states[base_session_id] = rec
            print(
                f"[DAILY-RECORDING-START] mic={base_session_id!r} "
                f"recording_id={rec['recording_id']}",
                flush=True,
            )
        rec["stream_starts"] += 1
        last = rec.get("last_saved_ts")
        if last is not None:
            gap_s = time.time() - last
            if gap_s > RECORDING_GAP_THRESHOLD_S:
                rec["gaps"] += 1
                rec["gap_seconds_total"] += gap_s
                print(
                    f"[RECORDING-GAP] mic={base_session_id!r} "
                    f"recording_id={rec['recording_id']} "
                    f"gap_seconds={gap_s:.1f} "
                    f"last_saved_ts={last} "
                    f"stream_starts={rec['stream_starts']}",
                    flush=True,
                )
        return rec

    def _load_recording_states(self) -> None:
        path = os.path.join(self._state_dir, "continuous_recording.json")
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
            mics = data.get("mics", {})
            if isinstance(mics, dict):
                self._recording_states = mics
        except FileNotFoundError:
            pass
        except Exception as exc:
            print(
                f"[RECORDING-STATE] не удалось загрузить {path}: {exc} "
                f"(начинаем с чистого состояния)",
                flush=True,
            )

    def _persist_recording_states(self) -> None:
        """Атомарная запись (tmp+rename) состояния дневных записей.
        Ошибки НЕ роняют поток (состояние — диагностика, а не данные
        аудио): логируется, запись продолжается."""
        if not self._recording_states:
            return
        try:
            os.makedirs(self._state_dir, exist_ok=True)
            path = os.path.join(self._state_dir, "continuous_recording.json")
            tmp = f"{path}.tmp{os.getpid()}"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(
                    {"version": 1, "mics": self._recording_states},
                    f,
                    ensure_ascii=False,
                    indent=1,
                )
            os.replace(tmp, path)
        except Exception as exc:
            print(f"[RECORDING-STATE] не удалось сохранить: {exc}", flush=True)

    def _log_continuous_recording(
        self, base_session_id: str, rec: dict, stats: dict, final: bool
    ) -> None:
        """Блок метрик непрерывной дневной записи: фактические показатели
        поступления и сохранения аудио (периодически каждые 60 s и
        финально; объём O(минут), никогда O(чанков))."""
        store, _, worker = base_session_id.partition("-")

        def iso(ts):
            if ts is None:
                return "-"
            return datetime.fromtimestamp(
                ts, ZoneInfo("Europe/Moscow")
            ).strftime("%Y-%m-%dT%H:%M:%S")

        q = stats.get("_q")
        pending_chunks = q.pending_count if q is not None else 0
        pending_samples = q.pending_samples if q is not None else 0
        last_saved_chunk_id = rec.get("last_saved_global")
        print(
            f"[CONTINUOUS-RECORDING] store={store} mic={worker} "
            f"mode=CONTINUOUS_BYPASS "
            f"recording_id={rec['recording_id']} "
            f"stream_start={iso(stats['stream_start_ts'])} "
            f"last_chunk_recv={iso(stats.get('last_chunk_recv_ts'))} "
            f"last_saved={iso(stats.get('last_saved_ts'))} "
            f"chunks_in={stats['chunks_in']} "
            f"chunks_saved={rec['global_chunks_saved']} "
            f"chunks_pending={pending_chunks} "
            f"chunks_lost={stats['chunks_lost']} "
            f"audio_received_s={stats['bytes_in'] / 2 / SAMPLE_RATE:.2f} "
            f"audio_saved_s={rec['global_samples_saved'] / SAMPLE_RATE:.2f} "
            f"pending_s={pending_samples / SAMPLE_RATE:.2f} "
            f"storage_errors={stats['storage_errors']} "
            f"empty_skipped={stats['chunks_empty']} "
            f"gaps={rec['gaps']} gap_seconds={rec['gap_seconds_total']:.1f} "
            f"last_saved_chunk_id="
            f"{last_saved_chunk_id if last_saved_chunk_id else '-'} "
            f"final={str(final).lower()}",
            flush=True,
        )

    def _emit_bypass_segment_end(
        self, base_session_id: str, seg: dict, end_reason: str
    ) -> None:
        """Одна строка на закрытие bypass-сегмента (O(сегментов),
        никогда O(чанков))."""
        duration_ms = int(seg["samples"] * 1000 / SAMPLE_RATE)
        print(
            f"[BYPASS-SEGMENT-END] mic={base_session_id!r} "
            f"session={seg['session_id']} end_reason={end_reason} "
            f"chunks={seg['chunks']} duration_ms={duration_ms}",
            flush=True,
        )

    def _log_bypass_metrics(
        self, base_session_id: str, stats: dict, final: bool
    ) -> None:
        """Агрегированный учёт входящего/исходящего (PART 7).

        Инвариант (потери всегда объясняемы):
            chunks_in + chunks_split == chunks_empty + chunks_out
                                        + chunks_lost + undelivered_tail,
        где chunks_split = лишние части, появившиеся при sample-level
        разрезе чанков, пересекающих кап сегмента (chunks_out считает
        отправленные части, а не входные чанки); undelivered_tail = 0,
        кроме fail-fast-смерти потока на storage-ошибке (тогда
        storage_errors это явно показывает, и разность равна одному
        неотправленному part'у). Сэмпл-баланс строже и не зависит от
        разрезов: bytes_in == bytes_out + bytes_lost.
        """
        in_s = stats["bytes_in"] / 2 / SAMPLE_RATE
        out_s = stats["bytes_out"] / 2 / SAMPLE_RATE
        delta = (
            stats["chunks_in"]
            + stats.get("chunks_split", 0)
            - stats["chunks_empty"]
            - stats["chunks_out"]
            - stats.get("chunks_lost", 0)
        )
        print(
            f"[BYPASS-METRICS] mic={base_session_id!r} "
            f"final={str(final).lower()} "
            f"chunks_in={stats['chunks_in']} "
            f"empty_skipped={stats['chunks_empty']} "
            f"chunks_out={stats['chunks_out']} "
            f"chunks_split={stats.get('chunks_split', 0)} "
            f"chunks_lost={stats.get('chunks_lost', 0)} "
            f"storage_errors={stats['storage_errors']} "
            f"audio_in_s={in_s:.2f} audio_out_s={out_s:.2f} "
            f"delta_chunks={delta} "
            f"segments={stats['segments']}",
            flush=True,
        )

    def _emit_session_end_metrics(self, vad_session_id: str, end_reason: str) -> None:
        """Stage 6 (PART 6): emit the per-session metric line and free state.

        One line per session close — log volume stays O(sessions), never
        O(chunks). Field names follow PART 6 of the AUDIO CONTINUITY task.
        `missing_chunk_count` is not measurable client-side: MicChunk carries
        no per-chunk sequence number (proto/bridge.proto), so gaps in the
        mic feed cannot be detected here — the S3-side audit (Stage C)
        measured 0 intra-session resends / no gaps on stored audio.
        `at_max_speech_estimate` flags sessions whose delivered duration
        reaches the 30 s Triton cap (measured signature, audit Stage C);
        the cap itself is server-side, so the flag is an estimate, not a
        Triton-provided reason.
        """
        m = self._session_metrics.pop(vad_session_id, None)
        if m is None:
            return
        first_ts = m.get("first_chunk_ts_ms")
        last_ts = m.get("last_chunk_ts_ms")
        duration_ms = (
            last_ts - first_ts if (first_ts is not None and last_ts is not None) else -1
        )
        min_silence_ms = int(np.int16(VAD_MIN_SILENCE_ARRAY[0][0]))
        tail_ms = m.get("post_roll_tail_ms", -1)
        post_roll_actual_ms = (min_silence_ms + tail_ms) if tail_ms >= 0 else -1
        print(
            f"[SESSION-END-METRICS] mic={m['mic']!r} session={vad_session_id} "
            f"end_reason={end_reason} "
            f"chunk_count={m.get('chunk_count', 0)} "
            f"first_chunk_ts_ms={first_ts if first_ts is not None else -1} "
            f"last_chunk_ts_ms={last_ts if last_ts is not None else -1} "
            f"duration_ms={duration_ms} "
            f"pre_roll_requested_ms={m['pre_roll_requested_ms']} "
            f"pre_roll_actual_ms={m['pre_roll_actual_ms']} "
            f"pre_roll_reason={m['pre_roll_reason']} "
            f"prev_end_gap_ms={m['prev_end_gap_ms']} "
            f"min_silence_ms={min_silence_ms} "
            f"end_mark_offset_ms={m.get('end_mark_offset_ms', -1)} "
            f"post_roll_tail_ms={tail_ms} "
            f"post_roll_actual_ms={post_roll_actual_ms} "
            f"boundary_chunk_count={m['boundary_first_chunk'] + m.get('boundary_last_chunk', 0)} "
            f"duplicate_chunk_count={m['duplicate_chunk_count']} "
            f"missing_chunk_count=unknown_no_chunk_seq_in_MicChunk "
            f"at_max_speech_estimate={str(duration_ms >= 29500).lower()}",
            flush=True,
        )


async def serve():
    channel = grpc.aio.insecure_channel("worker:50051")
    storage_stub = audio_pb2_grpc.AudioIngestionStub(channel)

    server = grpc.aio.server()

    bridge_pb2_grpc.add_AudioBridgeServicer_to_server(
        VADGateway(storage_stub),
        server,
    )

    server.add_insecure_port("[::]:6000")

    await server.start()
    print("🔥 VAD CLIENT STARTED", flush=True)
    await server.wait_for_termination()


if __name__ == "__main__":
    asyncio.run(serve())
