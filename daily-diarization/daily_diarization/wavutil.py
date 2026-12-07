"""daily_diarization.wavutil — WAV-хелперы (16 kHz mono int16 только).

Исходные чанки production (storage_worker): 16 kHz mono int16 WAV,
длина переменная (измерено 1.35..5.85 s). Все артефакты конвейера —
тот же формат. Никакого ресемплинга: модельные контракты 16k mono s16.
Окна фильтров = конкатенация чанков БЕЗ доливки тишиной (реальные гэпы
сохраняются на уровне интервалов, а не сэмплов).
"""
from __future__ import annotations

import hashlib
import io
import wave
from pathlib import Path

import numpy as np

SR = 16000
WAV_HDR = 44  # байт стандартного RIFF-заголовка (16k mono s16)


class WavFormatError(ValueError):
    pass


def parse_wav_pcm(data: bytes) -> np.ndarray:
    """WAV-байты -> int16 PCM (assert 16k mono s16)."""
    with wave.open(io.BytesIO(data), "rb") as w:
        if not (w.getframerate() == SR and w.getnchannels() == 1
                and w.getsampwidth() == 2):
            raise WavFormatError(
                f"expected 16k mono s16, got sr={w.getframerate()} "
                f"ch={w.getnchannels()} w={w.getsampwidth()}")
        return np.frombuffer(w.readframes(w.getnframes()), dtype=np.int16)


def read_wav_pcm(path: str | Path) -> np.ndarray:
    return parse_wav_pcm(Path(path).read_bytes())


def pcm_to_wav_bytes(pcm: np.ndarray) -> bytes:
    assert pcm.dtype == np.int16, f"pcm must be int16, got {pcm.dtype}"
    buf = io.BytesIO()
    with wave.open(buf, "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(SR)
        w.writeframes(pcm.tobytes())
    return buf.getvalue()


def write_wav(path: str | Path, pcm: np.ndarray) -> None:
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(pcm_to_wav_bytes(pcm))


def concat_pcms(*parts: np.ndarray) -> np.ndarray:
    return np.concatenate([np.ascontiguousarray(p, dtype=np.int16)
                           for p in parts]) if parts else np.zeros(
                               0, dtype=np.int16)


def dur_s(pcm: np.ndarray | int) -> float:
    n = len(pcm) if not isinstance(pcm, int) else pcm
    return n / SR


def sha256_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def sha256_file(path: str | Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def chunk_duration_s(pcm: np.ndarray) -> float:
    """Длительность чанка в секундах (двойная)."""
    return dur_s(pcm)
