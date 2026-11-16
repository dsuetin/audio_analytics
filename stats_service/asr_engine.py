"""ASR-ветка для тестового контура /diarization-test.

Точная копия механизма production `asr_worker` (triton_client.TritonASRClient +
session_buffer): 16 kHz mono int16, чанки 160 мс (2560 семплов / 5120 байт),
ONLINE-модель на батчи, FINAL-модель в конце с enable_word_time_offsets.

ОТЛИЧИЕ от production (и почему): production-сессии ASR — отдельные короткие
VAD-сессии (одна реплика клиента), поэтому одна sequence живёт недолго. Здесь
мы прогоняем целый файл (до минут), а ONLINE-модель ограничена
max_full_len=1300 кадров (~13с state, ~55с суммарного стрима на sequence —
проверено эмпирически, см. reports). Поэтому файл режем на последовательности
~44.8с (280 чанков) и для каждой держим последний чанк (160 мс) для FINAL,
чтобы payload FINAL всегда непустой (пустой FINAL -> INVALID_ARGUMENT).

Временная точка отсчёта: word-таймстампы FINAL относительны начала sequence.
Абсолютное время = start_of_sequence_ms + word_relative_ms. Одна точка отсчёта
на весь файл — начало WAV.
"""
import logging
import os
from dataclasses import dataclass, field
from typing import List, Optional

import numpy as np

from stats_service import asr_output_pb2 as pb2

logger = logging.getLogger("stats_service.asr_engine")

ASR_TRITON_URL = os.getenv("TRITON_ASR_URL", "triton-asr:8001")
ONLINE_MODEL = "emformer_conformer_online_baseline_v1"
FINAL_MODEL = "emformer_conformer_online_finalize_baseline_v1"

SAMPLE_RATE = 16000
CHUNK_MS = 160
CHUNK_SAMPLES = SAMPLE_RATE * CHUNK_MS // 1000          # 2560
CHUNK_BYTES = CHUNK_SAMPLES * 2                         # 5120
BATCH_CHUNKS = 93                                       # как в asr_worker
SEQ_CHUNKS = 280                                        # 44.8s < ~55s лимита


def _lazy_triton():
    from tritonclient.grpc import InferenceServerClient, InferInput, InferRequestedOutput
    from tritonclient.utils import np_to_triton_dtype
    return InferenceServerClient, InferInput, InferRequestedOutput, np_to_triton_dtype


@dataclass
class AsrWord:
    start_ms: int          # абсолютное (от начала WAV)
    end_ms: int
    word: str
    confidence: float


@dataclass
class AsrResult:
    words: List[AsrWord] = field(default_factory=list)
    sequences: int = 0
    chunks_total: int = 0
    chunks_streamed: int = 0
    error: Optional[str] = None


class AsrBranch:
    """Одна ASR-ветка на сессию. Запуск в отдельном потоке (blocking gRPC)."""

    def __init__(self, pcm: np.ndarray, session_id: str, base_seq: int):
        self.pcm = np.ascontiguousarray(pcm, dtype=np.int16)
        self.session_id = session_id
        self.base_seq = base_seq            # суффикс seq_id по sequence
        # live-состояние (читается статус-эндпоинтом; GIL-атомарные записи)
        self.state = "idle"                 # idle|running|done|error
        self.error: Optional[str] = None
        self.words: List[AsrWord] = []
        self.latest_interim: str = ""
        self.sequences_done: int = 0
        self.sequences_total: int = 0
        self.chunks_streamed: int = 0
        self.chunks_total: int = 0
        self._client = None

    # ---------------- планирование последовательностей ----------------
    def _plan(self):
        total_bytes = len(self.pcm) * 2
        full_chunks = total_bytes // CHUNK_BYTES
        partial = total_bytes - full_chunks * CHUNK_BYTES      # 0..CHUNK_BYTES-1
        n_seq = max(1, (full_chunks + SEQ_CHUNKS - 1) // SEQ_CHUNKS)
        seqs = []
        for k in range(n_seq):
            a = k * SEQ_CHUNKS
            b = min(a + SEQ_CHUNKS, full_chunks)
            is_last = (k == n_seq - 1)
            # байтовый диапазон полных чанков [a,b)
            byte_a = a * CHUNK_BYTES
            byte_b = b * CHUNK_BYTES
            tail = self.pcm.tobytes()[byte_b:byte_b + (partial if is_last else 0)]
            seqs.append({
                "k": k, "a": a, "b": b,
                "start_ms": a * CHUNK_MS,
                "full_bytes": self.pcm.tobytes()[byte_a:byte_b],
                "tail": tail,
                "is_last": is_last,
            })
        self.sequences_total = n_seq
        self.chunks_total = full_chunks
        return seqs

    # ---------------- один gRPC-запрос ----------------
    def _infer(self, model, pcm_bytes, seq_id, seq_start, seq_end, tag):
        InferInput, InferRequestedOutput, np_to_triton_dtype = _lazy_triton()[1:]
        audio = np.frombuffer(pcm_bytes, dtype=np.int16)[None, :]
        inp = InferInput("audio", audio.shape, np_to_triton_dtype(audio.dtype))
        inp.set_data_from_numpy(audio)
        params = {"interim_results": True}
        if seq_end:
            params["enable_word_time_offsets"] = True
        resp = self._client.infer(
            model, [inp],
            outputs=[InferRequestedOutput("SpeechRecognitionHypothesis")],
            sequence_id=seq_id, sequence_start=seq_start, sequence_end=seq_end,
            parameters=params, request_id=f"asr-{self.session_id}-{tag}")
        raw = resp.as_numpy("SpeechRecognitionHypothesis")
        if raw is None:
            return None
        payload = raw.item() if raw.shape == () else raw[0]
        if not payload:
            return None
        h = pb2.SpeechRecognitionHypothesis()
        h.ParseFromString(payload)
        return h

    # ---------------- одна sequence ----------------
    def _run_sequence(self, seq):
        seq_id = (self.base_seq + seq["k"]) & 0x7FFFFFFFFFFFFFFF
        start_ms = seq["start_ms"]
        full = seq["full_bytes"]
        n_full = (seq["b"] - seq["a"])
        if n_full <= 0:
            # только partial tail (файл < 160 мс в этой sequence)
            if seq["tail"]:
                h = self._infer(FINAL_MODEL, seq["tail"], seq_id,
                                seq_start=True, seq_end=True, tag=f"s{seq['k']}-fin")
                self._collect(h, start_ms)
            return
        # держим последний полный чанк для FINAL (payload всегда непуст)
        hold = CHUNK_BYTES if not seq["is_last"] else CHUNK_BYTES
        online_end = len(full) - hold          # ONLINE: всё, кроме последнего чанка
        final_payload = full[online_end:] + seq["tail"]
        first = True
        pos = 0
        while pos < online_end:
            n = min(BATCH_CHUNKS * CHUNK_BYTES, online_end - pos)
            data = full[pos:pos + n]
            h = self._infer(ONLINE_MODEL, data, seq_id,
                            seq_start=first, seq_end=False,
                            tag=f"s{seq['k']}-on{pos // CHUNK_BYTES}")
            first = False
            if h is not None:
                self.latest_interim = (h.normalized_transcript or h.transcript or "")
            self.chunks_streamed += n // CHUNK_BYTES
            pos += n
        h = self._infer(FINAL_MODEL, final_payload, seq_id,
                        seq_start=first, seq_end=True, tag=f"s{seq['k']}-fin")
        self._collect(h, start_ms)
        self.sequences_done += 1

    def _collect(self, h, start_ms):
        if h is None or not h.words:
            return
        for w in h.words:
            self.words.append(AsrWord(
                start_ms=start_ms + int(w.start_time_ms),
                end_ms=start_ms + int(w.end_time_ms),
                word=w.word,
                confidence=float(w.confidence),
            ))
        self.words.sort(key=lambda x: x.start_ms)

    # ---------------- полный прогон ----------------
    def run(self) -> AsrResult:
        InferenceServerClient, *_ = _lazy_triton()
        try:
            self._client = InferenceServerClient(url=ASR_TRITON_URL)
            if not self._client.is_model_ready(ONLINE_MODEL) or \
               not self._client.is_model_ready(FINAL_MODEL):
                raise RuntimeError(
                    f"ASR-модели не READY на {ASR_TRITON_URL} "
                    f"({ONLINE_MODEL} / {FINAL_MODEL})")
            self.state = "running"
            seqs = self._plan()
            for seq in seqs:
                self._run_sequence(seq)
            self.state = "done"
        except Exception as e:  # pragma: no cover
            self.state = "error"
            self.error = str(e)
            logger.exception("asr-ветка упала session=%s", self.session_id)
        return AsrResult(
            words=self.words, sequences=self.sequences_done,
            chunks_total=self.chunks_total,
            chunks_streamed=self.chunks_streamed, error=self.error)
