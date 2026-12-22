"""Стенд «Nemotron Diarization» (/nemotron-diarization).

Независимый bench-стенд: окно записи (магазин + дата + start/end) собирается
из S3 (MinIO, тот же механизм, что у /audio и offline-стенда) в один
wall-clock WAV с реальными паузами (zero-pad), затем прогоняется последними
чанками через уже развёрнутую Triton-модель `nemotron_diarization`
(HTTP-инференс — без gRPC, работает в production-образе stats_service).

Изоляция:
  * результаты — только reports/NEMOTRON_DIARIZATION_BENCH/<date>_<store>_<start>_<end>/;
  * ни Kafka, ни PostgreSQL, ни production-модели не затрагиваются;
  * модель НЕ перезагружается автоматически — только проверка статуса
    (если не READY — явная ошибка в UI);
  * один логический session_id на эксперимент: "<date>_<store>_<start>_<end>";
  * состояние модели освобождается is_last при завершении, ошибке и отмене.

Сегменты модели возвращаются КУМУЛЯТИВНО на каждом шаге — клиент берёт
последний ответ (протокол из scripts/nemotron_real_audio_run.py, 9/9 PASS).
speaker_id модели НЕ сопоставляются с ID других моделей и ролями
seller/client — только дисплейные номера.
"""
import base64
import csv
import hashlib
import io
import json
import logging
import os
import re
import statistics
import threading
import time
import wave
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import boto3
import numpy as np
import requests
from fastapi import APIRouter, HTTPException
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, Response

from stats_service.stores import get_all_stores

logger = logging.getLogger("stats_service.nemotron_bench")

# Статс-API не вызывает basicConfig: без хендлера INFO-записи не попадают
# в docker logs вовсе (только WARNING+ через lastResort). Локальный
# хендлер модуля — аудит readiness/ошибок Nemotron; propagate=False,
# чтобы не дублировать, если app когда-нибудь настроит логирование.
logger.setLevel(logging.INFO)
if not logger.handlers:
    _h = logging.StreamHandler()
    _h.setFormatter(logging.Formatter(
        "%(asctime)s %(levelname)s %(name)s: %(message)s"))
    logger.addHandler(_h)
    logger.propagate = False

router = APIRouter(prefix="/nemotron-diarization", tags=["nemotron-diarization"])

MODEL_NAME = "nemotron_diarization"
SAMPLE_RATE = 16000
DEFAULT_CHUNK_SEC = 2.0
ALLOWED_CHUNKS = (1.0, 2.0, 4.0, 8.0)

# Triton HTTP (в контейнере — docker-имя сервиса; снаружи можно через env).
TRITON_HTTP_URL = os.getenv(
    "NEMOTRON_TRITON_HTTP_URL",
    "http://server_triton-speech-segmentation:8000").rstrip("/")

# S3 (те же env, что в stats_service/api.py; в контейнере minio:9000).
S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL", "http://localhost:9000")
S3_ACCESS_KEY_ID = os.getenv("S3_ACCESS_KEY_ID", "minioadmin")
S3_SECRET_ACCESS_KEY = os.getenv("S3_SECRET_ACCESS_KEY", "minioadmin")
S3_BUCKET = os.getenv("S3_BUCKET", "audio-sessions")

_REPORTS_ROOT = Path(os.getenv("REPORT_OUTPUT_DIR", "reports"))
BENCH_ROOT = _REPORTS_ROOT / "NEMOTRON_DIARIZATION_BENCH"
# Reference-результат предыдущего эксперимента (read-only, только для показа).
REFERENCE_DIR = Path(os.getenv(
    "NEMOTRON_BENCH_REFERENCE",
    str(_REPORTS_ROOT / "NEMOTRON_AUDIO_TEST"
        / "2026-11-16_г_Ставрополь_ул_50_лет_ВЛКСМ_43_А")))
REFERENCE_ID = "reference"

EXPORTABLE_FILES = {
    "diarization.json": "application/json",
    "diarization.csv": "text/csv; charset=utf-8",
    "diarization_partial.json": "application/json",
    "speaker_statistics.csv": "text/csv; charset=utf-8",
    "experiment.json": "application/json",
    "manifest.json": "application/json",
    "progress.json": "application/json",
    "report.md": "text/markdown; charset=utf-8",
}

STATE_ORDER = ("created", "preparing", "processing", "done", "error",
               "cancelled")


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _hhmmss_to_sec(s: str) -> int:
    s = s.strip()
    if ":" in s:
        parts = s.split(":")
        if len(parts) == 2:
            parts.append("0")
        h, m, sec = (int(x) for x in parts[:3])
    else:
        h, m, sec = int(s[0:2]), int(s[2:4]), int(s[4:6])
    if not (0 <= h < 24 and 0 <= m < 60 and 0 <= sec < 60):
        raise ValueError(f"некорректное время: {s!r}")
    return h * 3600 + m * 60 + sec


def _sec_to_hhmmss(t: int) -> str:
    t = int(t)
    return f"{t // 3600:02d}:{(t % 3600) // 60:02d}:{t % 60:02d}"


def _parse_hhmmss(value: str, name: str) -> int:
    try:
        return _hhmmss_to_sec(str(value or ""))
    except (ValueError, TypeError):
        raise HTTPException(400, f"{name}: формат HH:MM:SS (получено {value!r})")


def _parse_date(value: str) -> str:
    v = str(value or "").strip()
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", v):
        raise HTTPException(400, f"date: формат YYYY-MM-DD (получено {value!r})")
    try:
        datetime.strptime(v, "%Y-%m-%d")
    except ValueError:
        raise HTTPException(400, f"date: некорректная дата {value!r}")
    return v


def _safe_id_part(s: str) -> str:
    # Сохраняем Unicode-буквы (вкл. кириллицу), цифры, _ . -; заменяем только
    # небезопасные для имени файла (пробелы, / и т.п.). Имя магазина в ID
    # каталога остаётся читаемым: YYYY-MM-DD_<store>_<start>_<end>.
    return re.sub(r"[^\w.\-]", "_", str(s))


# ---------------------------------------------------------------------------
# S3: те же константы/ключи, что и в stats_service/api.py и
# scripts/nemotron_real_audio_download.py (bucket audio-sessions,
# audio/<YYYYMMDD-HHMMSS-store-seller-uuid>/NNNNNN.wav, PCM16 mono 16 kHz).
# ---------------------------------------------------------------------------

def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT_URL,
        aws_access_key_id=S3_ACCESS_KEY_ID,
        aws_secret_access_key=S3_SECRET_ACCESS_KEY,
    )


def list_window_sessions(s3, date: str, store: str, t0: int, t1: int):
    """VAD-сессии магазина в окне [t0, t1) дня (только метаданные S3)."""
    ymd = date.replace("-", "")
    sessions = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=S3_BUCKET,
                                   Prefix=f"audio/{ymd}-", Delimiter="/"):
        for pref in page.get("CommonPrefixes", []):
            sid = pref["Prefix"].strip("/").split("/")[-1]
            seg = sid.split("-")
            if len(seg) < 9:
                continue
            sid_store = "-".join(seg[2:-6])
            if sid_store != store:
                continue
            try:
                ts = _hhmmss_to_sec(seg[1])
            except ValueError:
                continue
            if t0 <= ts < t1:
                sessions.append((ts, sid))
    sessions.sort()
    return sessions


def session_chunk_keys(s3, session_id: str):
    r = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=f"audio/{session_id}/")
    keys = sorted(o["Key"] for o in r.get("Contents", []))
    if r.get("IsTruncated"):
        logger.warning("nemotron-bench: listing truncated for %s", session_id)
    return keys


def _chunk_audio_sec(key: str, size: int) -> float:
    # WAV: 44-байтовый заголовок + PCM16 mono 16 kHz
    return max(0, size - 44) / 2 / SAMPLE_RATE


def window_audio_estimate(s3, sessions, t0: int, t1: int):
    """Приблизительная длительность аудио в окне (без загрузки чанков):
    сумма размеров объектов, обрезанная по правому краю окна."""
    total = 0.0
    n_objects = 0
    for ts, sid in sessions:
        r = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=f"audio/{sid}/")
        remaining = t1 - ts
        for o in r.get("Contents", []):
            n_objects += 1
            take = min(_chunk_audio_sec(o["Key"], int(o.get("Size", 0))),
                       remaining)
            total += max(0.0, take)
            remaining -= take
            if remaining <= 0:
                break
    return total, n_objects


def build_wallclock_audio(s3, sessions, t0: int, t1: int,
                          on_progress=None) -> tuple:
    """Сборка окна в один wall-clock WAV (zero-pad паузы между VAD-сессиями).

    Чанки в S3 имеют ПЕРЕМЕННУЮ длину (дельта от предыдущего flush), поэтому
    внутри сессии чанки ставятся последовательно, а сессии — в свои реальные
    wall-clock позиции. Возвращает (pcm_i16, manifest).
    """
    dur = t1 - t0
    total_samples = dur * SAMPLE_RATE
    buf = np.zeros(total_samples, dtype=np.int16)
    written = np.zeros(total_samples, dtype=bool)
    overlaps = 0
    missing = []
    n_chunks_total = 0

    session_keys = {}
    for ts, sid in sessions:
        session_keys[sid] = (ts, session_chunk_keys(s3, sid))
    n_chunks_total = sum(len(k) for _, k in session_keys.values())

    def fetch_session(sid):
        ts, keys = session_keys[sid]
        out = []
        for k in keys:
            obj = s3.get_object(Bucket=S3_BUCKET, Key=k)
            data = obj["Body"].read()
            if data[:4] == b"RIFF":
                data = data[44:]
            out.append(np.frombuffer(data, dtype=np.int16))
        return ts, sid, out

    n_placed = 0
    done_sessions = 0
    with ThreadPoolExecutor(max_workers=16) as ex:
        futs = [ex.submit(fetch_session, sid) for sid in session_keys]
        for f in as_completed(futs):
            try:
                ts, sid, pcms = f.result()
            except Exception as e:
                missing.append(f"{sid}: {e}")
                done_sessions += 1
                if on_progress:
                    on_progress(done_sessions, len(session_keys))
                continue
            off = int(round((ts - t0) * SAMPLE_RATE))
            for pcm in pcms:
                o0 = off
                o1 = off + len(pcm)
                if o0 < 0 or o1 > total_samples:
                    pcm = pcm[max(0, -o0):]
                    o0 = max(o0, 0)
                    o1 = min(o1, total_samples)
                    pcm = pcm[:o1 - o0]
                    if o1 <= o0:
                        continue
                overlaps += int(written[o0:o1].sum())
                buf[o0:o1] = pcm
                written[o0:o1] = True
                off = o1
                n_placed += 1
            done_sessions += 1
            if on_progress:
                on_progress(done_sessions, len(session_keys))

    audio_sec = float(written.sum()) / SAMPLE_RATE
    padded = np.concatenate(([0], written.view(np.int8), [0]))
    d = np.diff(padded)
    gap_starts = np.flatnonzero(d == -1) + 1
    gap_ends = np.flatnonzero(d == 1) + 1
    gaps = [(a / SAMPLE_RATE, b / SAMPLE_RATE)
            for a, b in zip(gap_starts, gap_ends[1:]) if b > a]
    manifest = {
        "date": None,  # заполнит вызывающий
        "store": None,
        "window_start": _sec_to_hhmmss(t0),
        "window_end": _sec_to_hhmmss(t1),
        "window_sec": dur,
        "sessions": [{"session_start": _sec_to_hhmmss(ts), "session_id": sid}
                     for ts, sid in sessions],
        "audio_sec_in_window": round(audio_sec, 2),
        "silence_sec": round(dur - audio_sec, 2),
        "max_gap_sec": round(max((b - a for a, b in gaps), default=0), 2),
        "n_gaps": len(gaps),
        "n_chunks_total": n_chunks_total,
        "n_chunks_placed": n_placed,
        "overlapped_samples": overlaps,
        "download_errors": missing,
    }
    return buf, manifest


def write_wav(path: Path, pcm: np.ndarray):
    with wave.open(str(path), "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(SAMPLE_RATE)
        w.writeframes(pcm.tobytes())


def load_wav_mono16k(path: Path) -> np.ndarray:
    with wave.open(str(path), "rb") as w:
        if w.getnchannels() != 1 or w.getframerate() != SAMPLE_RATE:
            raise RuntimeError(
                f"{path.name}: ожидается mono 16 kHz, получено "
                f"{w.getnchannels()} ch {w.getframerate()} Hz")
        return np.frombuffer(w.readframes(w.getnframes()), dtype=np.int16)


# ---------------------------------------------------------------------------
# Triton HTTP-клиент (протокол nemotron_diarization; гRPC не требуется —
# production-образ stats_service не содержит grpcio/tritonclient).
# Особенности этого builds Triton HTTP JSON:
#   * INT16-данные — только список целых (base64 не парсится);
#   * BYTES (STRING) — обычный строковый JSON (base64 НЕ декодируется);
#   * выходные segments/stream_state/error — строки (JSON-объекты внутри).
# ---------------------------------------------------------------------------

class TritonHTTP:
    def __init__(self, url: str, timeout: float = 120.0):
        self.url = url.rstrip("/")
        self.timeout = timeout
        self.s = requests.Session()
        # 2026-12-10: результат детекта sequence_batching у модели
        # (None = ещё не определяли; см. uses_sequence_batching).
        self._sequence_batching: Optional[bool] = None

    def live(self) -> bool:
        try:
            r = self.s.get(self.url + "/v2/health/live", timeout=10)
            return r.status_code == 200
        except requests.RequestException:
            return False

    def uses_sequence_batching(self) -> bool:
        """2026-12-10: использует ли ОБСЛУЖИВАЕМАЯ nemotron_diarization
        sequence_batching (конфиг triton-audio-ai от 12.10, git
        triton-audio-ai-stack 7bcc4c4)?

        С этого конфига Triton ОТКЛОНЯЕТ запрос без sequence-control
        параметров (400 INVALID_ARG «must specify a non-zero or
        non-empty correlation ID» — проверено живым пробоем 12.10),
        поэтому каждый запрос обязан нести sequence_id / sequence_start /
        sequence_end. Протокол — request-level parameters в JSON-body,
        ТОЧНАЯ конвенция daily-diarization/triton_client.py
        (sequence_start == is_first, sequence_end == is_last; модель
        семантику не меняет — только пиннинг запросов сессии на инстанс).
        Для старых конфигов БЕЗ sequence_batching (dynamic_batching,
        triton275 / baseline b50d0df) параметры НЕ отправляются —
        исходное поведение до 12.10 сохранено.
        Детект — read-only GET /v2/models/<model>/config; успешно
        полученный конфиг кэшируется на клиенте. При недоступности
        запроса (сеть/404) — True БЕЗ кэша (текущий конфиг требует
        параметры; против старого конфига 400 проявится явно) и
        следующий запрос повторит детект.
        """
        if self._sequence_batching is None:
            try:
                r = self.s.get(
                    f"{self.url}/v2/models/{MODEL_NAME}/config", timeout=10)
                if r.status_code == 200:
                    self._sequence_batching = bool(
                        r.json().get("sequence_batching"))
                    return self._sequence_batching
            except requests.RequestException:
                pass
            return True
        return self._sequence_batching

    @staticmethod
    def sequence_id_for(session_id: str) -> str:
        """Детерминированный 63-bit id (первая половина sha256) — точная
        копия daily-diarization/triton_client.py::_sequence_id: повторный
        claim той же сессии получает тот же id, батчер корректно
        сбрасывает sequence на новом sequence_start."""
        return str(int(
            hashlib.sha256(session_id.encode("utf-8")).hexdigest()[:16], 16)
            & 0x7FFFFFFFFFFFFFFF)

    def model_state(self) -> Optional[str]:
        try:
            r = self.s.post(self.url + "/v2/repository/index", timeout=15)
            if r.status_code != 200:
                return None
            for m in r.json():
                if m.get("name") == MODEL_NAME:
                    return m.get("state")
            return None
        except requests.RequestException:
            return None

    def check_ready(self):
        """Read-only readiness: GET /v2/health/live + POST
        /v2/repository/index — оба запроса НЕ меняют состояние Triton.
        Стенд НИКОГДА не вызывает load/unload/restart: при недоступном
        Triton или модели не в READY — явная ошибка 503 с инструкцией
        оператора (и запись в лог для аудита)."""
        if not self.live():
            logger.warning(
                "nemotron-bench: READINESS FAIL: triton=%s live=False "
                "(GET /v2/health/live) — 503 без действий над моделью "
                "(load/unload/restart не выполняются)", self.url)
            raise HTTPException(
                503, f"Triton недоступен по HTTP: {self.url} "
                     f"(health/live не ответил).")
        st = self.model_state()
        if st != "READY":
            logger.warning(
                "nemotron-bench: READINESS FAIL: triton=%s live=True "
                "model=%s state=%r (POST /v2/repository/index) — 503 без "
                "load/unload/restart; загрузка модели — только вручную "
                "оператором", self.url, MODEL_NAME, st)
            raise HTTPException(
                503, f"модель {MODEL_NAME} не в состоянии READY "
                     f"(state={st}) на {self.url}. Загрузите модель вручную: "
                     f"POST {self.url}/v2/repository/models/"
                     f"{MODEL_NAME}/load?repository=/mnt/models — см. "
                     f"docs/NEMOTRON_DIARIZATION_TRITON.md. Стенд не "
                     f"перезагружает модель автоматически.")

    def infer(self, pcm: list, session_id: str, is_first: bool,
              is_last: bool, t_start: float):
        """Один чанк. Возвращает (segments, stream_state, error_str)."""
        body = {
            "inputs": [
                {"name": "pcm", "shape": [1, len(pcm)],
                 "datatype": "INT16", "data": pcm},
                {"name": "sample_rate", "shape": [1, 1],
                 "datatype": "INT64", "data": [SAMPLE_RATE]},
                {"name": "session_id", "shape": [1, 1],
                 "datatype": "BYTES", "data": [session_id]},
                {"name": "mode", "shape": [1, 1],
                 "datatype": "BYTES", "data": ["streaming"]},
                {"name": "is_first", "shape": [1, 1],
                 "datatype": "BOOL", "data": [bool(is_first)]},
                {"name": "is_last", "shape": [1, 1],
                 "datatype": "BOOL", "data": [bool(is_last)]},
                {"name": "t_start", "shape": [1, 1],
                 "datatype": "FP32", "data": [float(t_start)]},
            ],
            "outputs": [{"name": "segments"}, {"name": "stream_state"},
                         {"name": "error"}],
        }
        # 2026-12-10: sequence-control параметры — только если обслуживаемая
        # модель использует sequence_batching (см. uses_sequence_batching).
        if self.uses_sequence_batching():
            body["parameters"] = {
                "sequence_id": self.sequence_id_for(session_id),
                "sequence_start": bool(is_first),
                "sequence_end": bool(is_last),
            }
        r = self.s.post(f"{self.url}/v2/models/{MODEL_NAME}/infer",
                        json=body, timeout=(15, self.timeout))
        out = {}
        if r.status_code == 200:
            for o in r.json().get("outputs", []):
                data = o.get("data") or []
                out[o["name"]] = data[0] if data else None
            err = out.get("error") or ""
            if err:
                raise ModelError(err)
            segs_raw = out.get("segments")
            state_raw = out.get("stream_state")
            segs = json.loads(segs_raw) if segs_raw else []
            state = json.loads(state_raw) if state_raw else {}
            return segs, state, ""
        # Не-200: разбираем текст ошибки Triton/модели
        try:
            detail = r.json().get("error") or r.text
        except ValueError:
            detail = r.text
        raise ModelError(f"HTTP {r.status_code}: {detail[:500]}")


class ModelError(Exception):
    pass


# ---------------------------------------------------------------------------
# Статистика и валидация (форматы как в scripts/nemotron_real_audio_run.py)
# ---------------------------------------------------------------------------

def validate_segments(segs, audio_ms: int) -> dict:
    checks = {}
    starts = [s["start_ms"] for s in segs]
    ends = [s["end_ms"] for s in segs]
    checks["n_segments"] = len(segs)
    checks["no_negative_starts"] = all(s >= 0 for s in starts)
    checks["within_audio"] = all(e <= audio_ms + 1 for e in ends)
    checks["sorted"] = all(a <= b for a, b in zip(starts, starts[1:]))
    checks["positive_duration"] = all(e > s for s, e in zip(starts, ends))
    ov_total = 0
    per_spk = {}
    for i in range(len(segs)):
        for j in range(i + 1, len(segs)):
            if segs[j]["start_ms"] >= segs[i]["end_ms"]:
                break
            if segs[j]["speaker_id"] != segs[i]["speaker_id"]:
                ov_total += 1
                per_spk[segs[i]["speaker_id"]] = (
                    per_spk.get(segs[i]["speaker_id"], 0) + 1)
                per_spk[segs[j]["speaker_id"]] = (
                    per_spk.get(segs[j]["speaker_id"], 0) + 1)
    checks["cross_speaker_overlaps"] = ov_total
    checks["per_speaker_overlaps"] = per_spk
    checks["no_merged_speaker_ids"] = True  # без пост-объединения сегментов
    return checks


def _ms_to_seg(model_seg: dict) -> dict:
    """Сегмент модели (сек) -> миллисекунды, ключи UI-формата."""
    return {
        "speaker_id": int(model_seg["speaker"]),
        "start_ms": int(round(model_seg["start"] * 1000)),
        "end_ms": int(round(model_seg["end"] * 1000)),
        "duration_ms": int(round((model_seg["end"] - model_seg["start"])
                                 * 1000)),
        "confidence": (round(float(model_seg["confidence"]), 4)
                       if model_seg.get("confidence") is not None else None),
    }


def compute_stats(segs_ms: list, window_ms: int) -> dict:
    """Сводка: уникальные спикеры, сегменты, длительность речи, распределение."""
    by_spk = {}
    for s in segs_ms:
        by_spk.setdefault(s["speaker_id"], []).append(s)
    total_speech_ms = sum(s["duration_ms"] for s in segs_ms)
    rows = []
    for spk in sorted(by_spk):
        ss = by_spk[spk]
        durs = [s["duration_ms"] for s in ss]
        dur = sum(durs)
        rows.append({
            "speaker_id": spk,
            "n_segments": len(ss),
            "total_speech_ms": dur,
            "share_of_window_pct": round(100.0 * dur / window_ms, 2)
            if window_ms else 0.0,
            "share_of_labeled_pct": round(100.0 * dur / total_speech_ms, 2)
            if total_speech_ms else 0.0,
            "first_ms": ss[0]["start_ms"],
            "last_ms": ss[-1]["end_ms"],
            "mean_seg_ms": round(statistics.fmean(durs), 1),
            "median_seg_ms": round(statistics.median(durs), 1),
            "short_lt_03s": sum(1 for d in durs if d < 300),
            "overlaps": 0,  # заполняется из validations
        })
    # распределение речи по времени (стек по спикерам) — adaptive buckets
    n_buckets = min(120, max(12, int(window_ms // 30000)))
    bucket_ms = max(1, window_ms // n_buckets)
    hist = [[0] * (max(by_spk) + 1 if by_spk else 0) for _ in range(n_buckets)]
    for s in segs_ms:
        b0 = min(int(s["start_ms"] // bucket_ms), n_buckets - 1)
        b1 = min(int((s["end_ms"] - 1) // bucket_ms), n_buckets - 1)
        for b in range(b0, b1 + 1):
            part = (min(s["end_ms"], (b + 1) * bucket_ms)
                    - max(s["start_ms"], b * bucket_ms))
            if part > 0 and s["speaker_id"] < len(hist[b]):
                hist[b][s["speaker_id"]] += part
    return {
        "n_speakers": len(by_spk),
        "speaker_ids": sorted(by_spk),
        "n_segments": len(segs_ms),
        "total_speech_ms": total_speech_ms,
        "speech_share_of_window_pct": round(
            100.0 * total_speech_ms / window_ms, 2) if window_ms else 0.0,
        "silence_share_of_window_pct": round(
            100.0 - (100.0 * total_speech_ms / window_ms), 2)
        if window_ms else 0.0,
        "mean_seg_ms": round(statistics.fmean(
            [s["duration_ms"] for s in segs_ms]), 1) if segs_ms else None,
        "median_seg_ms": round(statistics.median(
            [s["duration_ms"] for s in segs_ms]), 1) if segs_ms else None,
        "short_lt_03s": sum(
            1 for s in segs_ms if s["duration_ms"] < 300),
        "speakers": rows,
        "hist": {"bucket_ms": bucket_ms, "n_buckets": n_buckets,
                 "per_bucket_speaker_ms": hist},
    }


# ---------------------------------------------------------------------------
# Артефакты: timeline.html и report.md (самодостаточные файлы эксперимента)
# ---------------------------------------------------------------------------

def build_timeline_html(exp_id: str, window_ms: int, speakers: list,
                        segs_ms: list, session_id: str, window_start: str,
                        window_end: str) -> str:
    """Статичный timeline (аналог scripts/nemotron_make_timeline.py):
    пер-спикер lanes, абсолютные позиции, tooltips, <audio> + playhead."""
    rows = []
    for sp in speakers:
        blocks = "".join(
            '<div class="blk" style="left:{l}%;width:{w}%;background:{c}" '
            'title="{n} {a}–{b} (conf {cf})" data-seek="{s}"></div>'.format(
                l=round(s["start_ms"] / window_ms * 100, 4),
                w=round(max(0.05, s["duration_ms"] / window_ms * 100), 4),
                c=sp_color(sp["speaker_id"]),
                n="SPEAKER " + str(sp["speaker_id"]),
                a=_ms_fmt(s["start_ms"]), b=_ms_fmt(s["end_ms"]),
                cf=s["confidence"] if s["confidence"] is not None else "—",
                s=s["start_ms"])
            for s in segs_ms if s["speaker_id"] == sp["speaker_id"])
        rows.append(
            '<div class="row"><span class="lab" style="background:{c}">'
            'S{sid}</span><div class="track">{b}</div></div>'.format(
                c=sp_color(sp["speaker_id"]), sid=sp["speaker_id"], b=blocks))
    return f"""<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<title>Nemotron Diarization — {exp_id}</title>
<style>
  body {{ font-family:-apple-system,Segoe UI,Roboto,Arial,sans-serif;
    margin:20px; background:#f3f5f9; color:#1f2937; }}
  h1 {{ font-size:18px; }} .muted {{ color:#6b7280; font-size:13px; }}
  .tl {{ position:relative; margin-top:14px; }}
  .ruler {{ position:relative; height:20px; border-bottom:1px solid #e5e7eb; }}
  .tick {{ position:absolute; top:0; font-size:11px; color:#6b7280; }}
  .row {{ display:flex; align-items:center; height:30px;
    border-bottom:1px solid #f0f1f4; }}
  .lab {{ width:70px; flex:0 0 70px; color:#fff; font-size:12px;
    padding:4px 6px; border-radius:4px; margin-right:8px; }}
  .track {{ position:relative; flex:1; height:26px; background:#fafafa;
    border:1px solid #eee; border-radius:4px; }}
  .blk {{ position:absolute; top:2px; height:22px; border-radius:3px;
    opacity:.9; cursor:pointer; }}
  audio {{ width:100%; margin-top:14px; }}
  .playhead {{ position:absolute; top:0; width:2px; background:#dc2626;
    height:100%; pointer-events:none; }}
  #ph {{ position:absolute; left:78px; right:0; top:20px; }}
</style>
</head>
<body>
  <h1>Nemotron Diarization — {session_id}</h1>
  <div class="muted">Окно {window_start}–{window_end} ({_ms_fmt(window_ms)}),
    {len(speakers)} спикеров, {len(segs_ms)} сегментов. Клик по блоку —
    перемотка. Файл: {exp_id}/ (audio.wav рядом).</div>
  <div class="tl">
    <div class="ruler" id="ruler"></div>
    <div id="ph"></div>
    {''.join(rows)}
  </div>
  <audio id="pl" controls preload="metadata" src="../audio"></audio>
<script>
var DUR = {window_ms};
(function () {{
  var step = DUR > 1800000 ? 180000 : DUR > 600000 ? 60000 :
             DUR > 180000 ? 30000 : DUR > 60000 ? 10000 : 5000;
  var r = document.getElementById('ruler'), h = '';
  for (var t = 0; t <= DUR; t += step)
    h += '<div class="tick" style="left:' + (t / DUR * 100) +
         '%">' + Math.floor(t / 60000) + ':' +
         String(Math.floor(t / 1000) % 60).padStart(2, '0') + '</div>';
  r.innerHTML = h;
  var ph = document.createElement('div'); ph.className = 'playhead';
  document.getElementById('ph').appendChild(ph);
  var pl = document.getElementById('pl');
  function tick() {{
    if (pl.duration) ph.style.left = (pl.currentTime * 1000 / DUR * 100) + '%';
    requestAnimationFrame(tick);
  }}
  tick();
  document.querySelectorAll('.blk').forEach(function (b) {{
    b.addEventListener('click', function () {{
      pl.currentTime = +b.getAttribute('data-seek') / 1000;
      pl.play();
    }});
  }});
}})();
</script>
</body>
</html>
"""


def _ms_fmt(ms: int) -> str:
    ms = max(0, int(ms))
    h, ms_ = divmod(ms, 3600000)
    m, ms_ = divmod(ms_, 60000)
    s, mm = divmod(ms_, 1000)
    return f"{h:02d}:{m:02d}:{s:02d}.{mm:03d}"


def sp_color(spk: int) -> str:
    palette = ["#2563eb", "#16a34a", "#dc2626", "#9333ea", "#ea580c",
               "#0891b2", "#ca8a04", "#db2777", "#4d7c0f", "#7c3aed"]
    return palette[(spk - 1) % len(palette)] if spk > 0 else "#9ca3af"


def build_report_md(exp: "Experiment", stats: dict, validations: dict,
                    final_state: dict, manifest: dict) -> str:
    lines = [
        f"# Nemotron Diarization bench — {exp.exp_id}",
        "",
        f"- **Модель:** `{MODEL_NAME}` (Triton `{exp.triton_url}`, HTTP)",
        f"- **Магазин:** {exp.store_id}",
        f"- **Дата:** {exp.date}",
        f"- **Окно:** {exp.start}–{exp.end} "
        f"({manifest.get('window_sec', 0)} s)",
        f"- **chunk:** {exp.chunk_sec} s, всего чанков: "
        f"{exp.progress.get('chunks_total', 0)}",
        f"- **session_id модели:** `{exp.model_session_id}`",
        f"- **Запущено:** {exp.created_at}, **завершено:** {exp.finished_at or '—'}",
        "",
        "## Аудио (S3 → wall-clock WAV, zero-pad паузы)",
        f"- сессий в окне: {len(manifest.get('sessions', []))}",
        f"- аудио в окне: {manifest.get('audio_sec_in_window', 0)} s "
        f"({manifest.get('audio_sec_in_window', 0) / max(1, manifest.get('window_sec', 1)) * 100:.1f}%),"
        f" пауза: {manifest.get('silence_sec', 0)} s",
        f"- максимальный gap: {manifest.get('max_gap_sec', 0)} s, "
        f"gaps: {manifest.get('n_gaps', 0)},"
        f" чанков: {manifest.get('n_chunks_placed', 0)}/{manifest.get('n_chunks_total', 0)}",
        "",
        "## Результат",
        f"- спикеров: **{stats['n_speakers']}** ({stats['speaker_ids']})",
        f"- сегментов: **{stats['n_segments']}**",
        f"- речь: **{stats['total_speech_ms'] / 1000:.1f} s** "
        f"({stats['speech_share_of_window_pct']}% окна)",
        f"- скорость: {exp.speedup_vs_realtime}× realtime, "
        f"wall {exp.inference_wall_sec} s",
        "",
        "## По спикерам",
        "| spk | сегм. | речь, s | % окна | % речи | first | last | "
        "mean, s | median, s | <0.3 s | overlaps |",
        "|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for r in stats["speakers"]:
        lines.append(
            f"| {r['speaker_id']} | {r['n_segments']} | "
            f"{r['total_speech_ms'] / 1000:.1f} | "
            f"{r['share_of_window_pct']} | {r['share_of_labeled_pct']} | "
            f"{_ms_fmt(r['first_ms'])} | {_ms_fmt(r['last_ms'])} | "
            f"{r['mean_seg_ms'] / 1000:.2f} | {r['median_seg_ms'] / 1000:.2f} | "
            f"{r['short_lt_03s']} | {r['overlaps']} |")
    lines += [
        "",
        "## Валидация",
        "```json",
        json.dumps({k: v for k, v in validations.items()
                    if k != "per_speaker_overlaps"}, ensure_ascii=False,
                   indent=1),
        "```",
        "",
        "## Final state модели",
        "```json",
        json.dumps(final_state, ensure_ascii=False, indent=1),
        "```",
        "",
        "> speaker_id — дисплейные номера Nemotron; автоматическое"
        " сопоставление с ID других моделей и ролями seller/client НЕ"
        " выполняется.",
    ]
    return "\n".join(lines) + "\n"


def _atomic_write_text(path: Path, text: str):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def write_csv_files(dir_: Path, segs_ms: list, stats: dict):
    with open(dir_ / "diarization.csv", "w", newline="",
              encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["start_ms", "end_ms", "duration_ms", "speaker_id",
                    "confidence"])
        for s in segs_ms:
            w.writerow([s["start_ms"], s["end_ms"], s["duration_ms"],
                        s["speaker_id"],
                        s["confidence"] if s["confidence"] is not None
                        else ""])
    with open(dir_ / "speaker_statistics.csv", "w", newline="",
              encoding="utf-8") as f:
        fields = ["speaker_id", "n_segments", "total_speech_ms",
                  "share_of_window_pct", "share_of_labeled_pct", "first_ms",
                  "last_ms", "mean_seg_ms", "median_seg_ms", "short_lt_03s",
                  "overlaps"]
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        for r in stats["speakers"]:
            w.writerow({k: r.get(k, "") for k in fields})


# ---------------------------------------------------------------------------
# Эксперимент
# ---------------------------------------------------------------------------

@dataclass
class Experiment:
    exp_id: str
    store_id: str
    date: str
    start: str          # HH:MM:SS
    end: str            # HH:MM:SS
    chunk_sec: float
    dir_: Path = field(repr=False, default=None)
    model_session_id: str = ""
    triton_url: str = TRITON_HTTP_URL
    state: str = "created"
    error: Optional[str] = None
    created_at: str = field(default_factory=_now_iso)
    finished_at: Optional[str] = None
    # прогресс
    progress: dict = field(default_factory=dict)
    # результат (заполняется при finalize; для старых — с диска)
    n_speakers: Optional[int] = None
    n_segments: Optional[int] = None
    total_speech_ms: Optional[int] = None
    inference_wall_sec: Optional[float] = None
    speedup_vs_realtime: Optional[float] = None
    latency_ms: Optional[dict] = None

    # runtime-only (не сериализуются)
    cancel_event: threading.Event = field(default_factory=threading.Event,
                                          repr=False)
    lock: threading.Lock = field(default_factory=threading.Lock,
                                 repr=False)
    _triton: Optional[TritonHTTP] = field(default=None, repr=False)
    _pcm: Optional[np.ndarray] = field(default=None, repr=False)
    _manifest: Optional[dict] = field(default=None, repr=False)

    def __post_init__(self):
        self.dir_ = BENCH_ROOT / self.exp_id
        self.model_session_id = self.exp_id  # уникален на эксперимент

    # -- прогресс ----------------------------------------------------------
    def set_progress(self, **kw):
        with self.lock:
            self.progress.update(kw)
            self.progress["state"] = self.state
            self.progress["updated_at"] = _now_iso()
            snap = dict(self.progress)
        try:
            _atomic_write_text(self.dir_ / "progress.json",
                               json.dumps(snap, ensure_ascii=False, indent=1))
        except Exception as e:  # noqa: BLE001
            logger.warning("nemotron-bench: progress write failed: %s", e)

    # -- worker ------------------------------------------------------------
    def run_worker(self):
        """audio prep -> inference -> finalize (или error/cancelled)."""
        try:
            self._prepare_audio()
            if self.cancel_event.is_set():
                self._finish("cancelled", "отменено на этапе подготовки")
                return
            self._run_inference()
            if self.state == "processing":
                self._finalize()
        except HTTPException as e:
            self._fail(str(e.detail))
        except ModelError as e:
            self._fail(f"модель: {e}")
        except Exception as e:  # noqa: BLE001
            logger.exception("nemotron-bench: worker failed %s", self.exp_id)
            self._fail(f"{type(e).__name__}: {e}")

    def _prepare_audio(self):
        self.state = "preparing"
        self.set_progress(stage="audio_prep", sessions_done=0,
                          sessions_total=0)
        t0 = _parse_hhmmss(self.start, "start")
        t1 = _parse_hhmmss(self.end, "end")
        if t1 <= t0:
            raise HTTPException(400, "end должен быть позже start")
        s3 = get_s3_client()
        sessions = list_window_sessions(s3, self.date, self.store_id, t0, t1)
        if not sessions:
            raise HTTPException(
                404, f"в S3 нет VAD-сессий для {self.store_id} {self.date} "
                     f"в окне {self.start}–{self.end} (bucket {S3_BUCKET}, "
                     f"prefix audio/{self.date.replace('-', '')}-)")
        self.set_progress(sessions_total=len(sessions),
                          sessions_done=len(sessions))

        def on_progress(done, total):
            self.set_progress(sessions_done=done, sessions_total=total)

        buf, manifest = build_wallclock_audio(s3, sessions, t0, t1,
                                              on_progress)
        manifest["date"] = self.date
        manifest["store"] = self.store_id
        if buf.size == 0:
            raise HTTPException(
                404, "аудио в окне пустое (все сессии не скачались): "
                     + "; ".join(manifest["download_errors"][:3]))
        self.dir_.mkdir(parents=True, exist_ok=True)
        write_wav(self.dir_ / "audio.wav", buf)
        _atomic_write_text(self.dir_ / "manifest.json",
                           json.dumps(manifest, ensure_ascii=False, indent=1))
        self._pcm = buf
        self._manifest = manifest
        self.set_progress(stage="audio_done",
                          audio_sec=round(buf.size / SAMPLE_RATE, 2),
                          n_sessions=len(sessions))

    def _get_triton(self) -> TritonHTTP:
        if self._triton is None:
            self._triton = TritonHTTP(self.triton_url)
            self._triton.check_ready()
        return self._triton

    def _infer_chunk(self, triton: TritonHTTP, chunk: np.ndarray, i: int,
                     n_chunks: int):
        """Один чанк с ретраями на сетевых ошибках (2 повтора)."""
        t_start = i * self.chunk_sec
        last_err = None
        for attempt in range(3):
            try:
                return triton.infer(chunk.tolist(), self.model_session_id,
                                    is_first=(i == 0),
                                    is_last=(i == n_chunks - 1),
                                    t_start=t_start)
            except requests.RequestException as e:
                last_err = e
                time.sleep(1.0 + attempt)
        raise ModelError(
            f"сеть/Triton: 3 попытки не удались (t_start={t_start:.1f}s): "
            f"{last_err}")

    def _close_model_state(self, triton: TritonHTTP, i_next: int,
                           reason: str):
        """Освобождение состояния модели: тишина + is_last (как cancel в
        /diarization-test: sequence_end). Best-effort."""
        try:
            n_samples = int(self.chunk_sec * SAMPLE_RATE)
            silence = np.zeros(n_samples, dtype=np.int16)
            triton.infer(silence.tolist(), self.model_session_id,
                         is_first=False, is_last=True,
                         t_start=i_next * self.chunk_sec)
            self.set_progress(state_released=True, state_release=reason)
            logger.info("nemotron-bench: %s: model state released (%s)",
                        self.exp_id, reason)
        except Exception as e:  # noqa: BLE001
            self.set_progress(state_released=False,
                              state_release_error=str(e)[:300])
            logger.warning("nemotron-bench: %s: state release failed: %s",
                           self.exp_id, e)

    def _run_inference(self):
        self.state = "processing"
        triton = self._get_triton()
        pcm = self._pcm
        n = pcm.size
        chunk_samples = int(self.chunk_sec * SAMPLE_RATE)
        n_chunks = int(np.ceil(n / chunk_samples))
        audio_ms = int(n / SAMPLE_RATE * 1000)
        t_begin = time.time()
        latencies = []
        last_segs, last_state = [], {}
        for i in range(n_chunks):
            if self.cancel_event.is_set():
                self._close_model_state(triton, i, "cancel")
                self._finish("cancelled",
                             f"отменено после {i}/{n_chunks} чанков; "
                             "состояние модели освобождено is_last")
                return
            if self.cancel_event.is_set():
                break
            off = i * chunk_samples
            chunk = pcm[off:off + chunk_samples]
            t0 = time.monotonic()
            segs, state, _ = self._infer_chunk(triton, chunk, i, n_chunks)
            lat = time.monotonic() - t0
            latencies.append(lat)
            last_segs, last_state = segs, state
            sent = i + 1
            self.set_progress(
                stage="infer", chunks_sent=sent, chunks_total=n_chunks,
                elapsed_s=round(time.time() - t_begin, 1),
                speed=round(sent * self.chunk_sec /
                            max(1e-6, time.time() - t_begin), 2),
                n_segments=len(last_segs),
                n_speakers=len({s["speaker"] for s in last_segs})
                if last_segs else 0,
                latency_ms_mean=round(statistics.fmean(latencies[-50:])
                                      * 1000, 0),
            )
            if sent % 100 == 0:
                self._checkpoint(last_segs, last_state, sent, n_chunks)
        wall = time.time() - t_begin
        self.inference_wall_sec = round(wall, 2)
        self.speedup_vs_realtime = round(n / SAMPLE_RATE / max(1e-6, wall), 2)
        self.latency_ms = {
            "min": round(min(latencies) * 1000, 1) if latencies else None,
            "mean": round(statistics.fmean(latencies) * 1000, 1)
            if latencies else None,
            "median": round(statistics.median(latencies) * 1000, 1)
            if latencies else None,
            "max": round(max(latencies) * 1000, 1) if latencies else None,
        }
        self._final_payload = (last_segs, last_state, latencies, audio_ms)

    def _checkpoint(self, segs, state, sent, total):
        try:
            _atomic_write_text(
                self.dir_ / "diarization_partial.json",
                json.dumps({
                    "session_id": self.model_session_id,
                    "chunks": f"{sent}/{total}",
                    "at": _now_iso(),
                    "final_state": state,
                    "segments": [_ms_to_seg(s) for s in segs],
                }, ensure_ascii=False, indent=1))
        except Exception as e:  # noqa: BLE001
            logger.warning("nemotron-bench: checkpoint failed: %s", e)

    def _finalize(self):
        last_segs, last_state, latencies, audio_ms = self._final_payload
        segs_ms = [_ms_to_seg(s) for s in last_segs]
        window_ms = int((self._pcm.size) / SAMPLE_RATE * 1000)
        validations = validate_segments(segs_ms, window_ms)
        stats = compute_stats(segs_ms, window_ms)
        for r in stats["speakers"]:
            r["overlaps"] = validations["per_speaker_overlaps"].get(
                r["speaker_id"], 0)
        self.n_speakers = stats["n_speakers"]
        self.n_segments = stats["n_segments"]
        self.total_speech_ms = stats["total_speech_ms"]
        self.state = "done"
        self.finished_at = _now_iso()
        # persist
        _atomic_write_text(
            self.dir_ / "diarization.json",
            json.dumps({
                "session_id": self.model_session_id,
                "store_id": self.store_id,
                "date": self.date,
                "window_start": self.start,
                "window_end": self.end,
                "audio": "audio.wav",
                "audio_ms": window_ms,
                "model": MODEL_NAME,
                "chunk_sec": self.chunk_sec,
                "final_state": last_state,
                "segments": segs_ms,
                "stats": stats,
            }, ensure_ascii=False, indent=1))
        write_csv_files(self.dir_, segs_ms, stats)
        _atomic_write_text(
            self.dir_ / "experiment.json",
            json.dumps({
                "exp_id": self.exp_id,
                "model": MODEL_NAME,
                "session_id": self.model_session_id,
                "store_id": self.store_id,
                "date": self.date,
                "window_start": self.start,
                "window_end": self.end,
                "chunk_sec": self.chunk_sec,
                "triton_url": self.triton_url,
                "state": self.state,
                "error": self.error,
                "created_at": self.created_at,
                "finished_at": self.finished_at,
                "n_chunks_sent": len(latencies),
                "inference_wall_sec": self.inference_wall_sec,
                "speedup_vs_realtime": self.speedup_vs_realtime,
                "latency_ms": self.latency_ms,
                "final_state": last_state,
                "stats": stats,
                "validations": validations,
                "manifest": self._manifest,
            }, ensure_ascii=False, indent=1))
        _atomic_write_text(
            self.dir_ / "timeline.html",
            build_timeline_html(
                self.exp_id, window_ms, stats["speakers"], segs_ms,
                self.model_session_id, self.start, self.end))
        _atomic_write_text(
            self.dir_ / "report.md",
            build_report_md(self, stats, validations, last_state,
                            self._manifest or {}))
        self._pcm = None  # освобождаем память
        self.set_progress(stage="done")
        logger.info("nemotron-bench: %s DONE spks=%d segs=%d speech=%.1fs",
                    self.exp_id, self.n_speakers, self.n_segments,
                    self.total_speech_ms / 1000)

    def _finish(self, state: str, error: Optional[str]):
        self.state = state
        self.error = error
        self.finished_at = _now_iso()
        self.set_progress(stage=state, error=error)

    def _fail(self, error: str):
        """Ошибка: освободить состояние модели (если открыто) + persist."""
        triton = self._triton
        if triton is not None:
            sent = self.progress.get("chunks_sent", 0)
            self._close_model_state(triton, sent, "error")
        self._finish("error", error)
        # сохраняем частичный результат для диагностики
        try:
            partial = self.dir_ / "diarization_partial.json"
            if not partial.exists():
                _atomic_write_text(
                    partial,
                    json.dumps({"error": error, "at": _now_iso(),
                                "state": self.state},
                               ensure_ascii=False, indent=1))
            _atomic_write_text(
                self.dir_ / "experiment.json",
                json.dumps({
                    "exp_id": self.exp_id, "model": MODEL_NAME,
                    "session_id": self.model_session_id,
                    "store_id": self.store_id, "date": self.date,
                    "window_start": self.start, "window_end": self.end,
                    "chunk_sec": self.chunk_sec,
                    "triton_url": self.triton_url, "state": self.state,
                    "error": error, "created_at": self.created_at,
                    "finished_at": self.finished_at,
                    "progress": self.progress,
                }, ensure_ascii=False, indent=1))
        except Exception as e:  # noqa: BLE001
            logger.warning("nemotron-bench: fail-persist: %s", e)


# ---------------------------------------------------------------------------
# Реестр экспериментов
# ---------------------------------------------------------------------------

EXPERIMENTS: dict = {}
_REGISTRY_LOCK = threading.Lock()


def _unique_exp_id(store_id: str, date: str, start: str, end: str) -> str:
    base = f"{date}_{_safe_id_part(store_id)}_{start.replace(':', '')}_" \
           f"{end.replace(':', '')}"
    cand = base
    i = 2
    while (BENCH_ROOT / cand).exists():
        cand = f"{base}_{i}"
        i += 1
    return cand


def _rehydrate():
    """Восстановить реестр с диска (после перезапуска контейнера)."""
    if not BENCH_ROOT.exists():
        return
    for d in sorted(BENCH_ROOT.iterdir()):
        if not d.is_dir():
            continue
        exp = _exp_from_dir(d)
        if exp is not None:
            EXPERIMENTS[exp.exp_id] = exp


def _exp_from_dir(d: Path) -> Optional[Experiment]:
    meta = None
    for name in ("experiment.json", "progress.json"):
        p = d / name
        if p.exists():
            try:
                meta = json.loads(p.read_text(encoding="utf-8"))
                break
            except Exception:
                continue
    if meta is None:
        return None
    # имя dir: date_store_start_end[_n]
    parts = d.name.split("_")
    date = parts[0] if len(parts) >= 4 else ""
    # store может содержать _ — восстанавливаем из meta
    store = meta.get("store_id", "")
    start = meta.get("window_start", "")
    end = meta.get("window_end", "")
    state = meta.get("state", "error")
    # если на диске 'preparing'/'processing' без experiment.json — прервано
    if state in ("preparing", "processing") and \
            not (d / "experiment.json").exists():
        state = "error"
        meta["error"] = meta.get("error") or "прервано перезапуском сервиса"
    try:
        exp = Experiment(
            exp_id=d.name, store_id=store, date=date,
            start=start, end=end,
            chunk_sec=float(meta.get("chunk_sec", DEFAULT_CHUNK_SEC)),
            triton_url=meta.get("triton_url", TRITON_HTTP_URL),
            state=state, error=meta.get("error"),
            created_at=meta.get("created_at", _now_iso()),
            finished_at=meta.get("finished_at"),
            n_speakers=meta.get("stats", {}).get("n_speakers"),
            n_segments=meta.get("stats", {}).get("n_segments"),
            total_speech_ms=meta.get("stats", {}).get("total_speech_ms"),
            inference_wall_sec=meta.get("inference_wall_sec"),
            speedup_vs_realtime=meta.get("speedup_vs_realtime"),
            latency_ms=meta.get("latency_ms"),
        )
        exp.progress = meta.get("progress") or {}
        return exp
    except Exception as e:  # noqa: BLE001
        logger.warning("nemotron-bench: rehydrate %s failed: %s", d.name, e)
        return None


_rehydrate()


def _public_status(exp: Experiment) -> dict:
    """Статус + (для завершённых) сводка результата с диска."""
    d = exp.dir_
    files = []
    if d.exists():
        files = sorted(p.name for p in d.iterdir()
                       if p.is_file() and not p.name.endswith(".tmp"))
    result = None
    expj = d / "experiment.json"
    if exp.state == "done" and expj.exists():
        try:
            m = json.loads(expj.read_text(encoding="utf-8"))
            st = m.get("stats") or {}
            result = {
                "n_speakers": st.get("n_speakers", exp.n_speakers),
                "speaker_ids": st.get("speaker_ids", []),
                "n_segments": st.get("n_segments", exp.n_segments),
                "total_speech_ms": st.get("total_speech_ms",
                                          exp.total_speech_ms),
                "speech_share_of_window_pct":
                    st.get("speech_share_of_window_pct"),
                "mean_seg_ms": st.get("mean_seg_ms"),
                "median_seg_ms": st.get("median_seg_ms"),
                "short_lt_03s": st.get("short_lt_03s"),
                "speakers": st.get("speakers", []),
                "hist": st.get("hist"),
                "validations": m.get("validations"),
                "final_state": m.get("final_state"),
                "latency_ms": m.get("latency_ms"),
                "inference_wall_sec": m.get("inference_wall_sec"),
                "speedup_vs_realtime": m.get("speedup_vs_realtime"),
            }
        except Exception as e:  # noqa: BLE001
            logger.warning("nemotron-bench: read experiment.json: %s", e)
    return {
        "id": exp.exp_id,
        "state": exp.state,
        "error": exp.error,
        "store_id": exp.store_id,
        "date": exp.date,
        "start": exp.start,
        "end": exp.end,
        "chunk_sec": exp.chunk_sec,
        "session_id": exp.model_session_id,
        "triton_url": exp.triton_url,
        "created_at": exp.created_at,
        "finished_at": exp.finished_at,
        "progress": dict(exp.progress),
        "result": result,
        "files": files,
    }


# ---------------------------------------------------------------------------
# Reference-эксперимент (read-only, для показа)
# ---------------------------------------------------------------------------

def _reference_status() -> Optional[dict]:
    if not (REFERENCE_DIR / "diarization.json").exists():
        return None
    try:
        d = json.loads(
            (REFERENCE_DIR / "diarization.json").read_text(encoding="utf-8"))
        manifest = {}
        mp = REFERENCE_DIR / "manifest.json"
        if mp.exists():
            manifest = json.loads(mp.read_text(encoding="utf-8"))
        segs_raw = d.get("segments", [])
        segs_ms = [_ms_to_seg(s) for s in segs_raw]
        window_ms = int(d.get("audio_sec", 0)) * 1000
        stats = compute_stats(segs_ms, window_ms)
        files = sorted(p.name for p in REFERENCE_DIR.iterdir()
                       if p.is_file())
        return {
            "id": REFERENCE_ID,
            "source": "reference",
            "state": "done",
            "error": None,
            "store_id": manifest.get("store", ""),
            "date": manifest.get("date", ""),
            "start": manifest.get("window_start", ""),
            "end": manifest.get("window_end", ""),
            "chunk_sec": 2.0,
            "session_id": d.get("session_id", ""),
            "triton_url": "(архивный прогон)",
            "created_at": "2026-11-16",
            "finished_at": "2026-11-16",
            "progress": {},
            "result": {
                "n_speakers": stats["n_speakers"],
                "speaker_ids": stats["speaker_ids"],
                "n_segments": stats["n_segments"],
                "total_speech_ms": stats["total_speech_ms"],
                "speech_share_of_window_pct":
                    stats["speech_share_of_window_pct"],
                "mean_seg_ms": stats["mean_seg_ms"],
                "median_seg_ms": stats["median_seg_ms"],
                "short_lt_03s": stats["short_lt_03s"],
                "speakers": stats["speakers"],
                "hist": stats["hist"],
                "validations": None,
                "final_state": d.get("final_state"),
                "latency_ms": None,
                "inference_wall_sec": None,
                "speedup_vs_realtime": None,
            },
            "files": files,
        }
    except Exception as e:  # noqa: BLE001
        logger.warning("nemotron-bench: reference status failed: %s", e)
        return None


def _resolve(exp_id: str) -> Experiment:
    if exp_id == REFERENCE_ID:
        st = _reference_status()
        if st is None:
            raise HTTPException(404,
                                f"reference-результат не найден: "
                                f"{REFERENCE_DIR}")
        # виртуальный Experiment только для маршрутизации файлов
        exp = Experiment(exp_id=REFERENCE_ID, store_id=st["store_id"],
                         date=st["date"], start=st["start"], end=st["end"],
                         chunk_sec=2.0, state="done")
        exp.dir_ = REFERENCE_DIR
        exp.model_session_id = st["session_id"]
        return exp
    exp = EXPERIMENTS.get(exp_id)
    if exp is None and (BENCH_ROOT / exp_id).exists():
        exp = _exp_from_dir(BENCH_ROOT / exp_id)
        if exp is not None:
            EXPERIMENTS[exp_id] = exp
    if exp is None:
        raise HTTPException(404, f"эксперимент не найден: {exp_id}")
    return exp


# ---------------------------------------------------------------------------
# API
# ---------------------------------------------------------------------------

# Страница отдаётся из stats_service/api.py (@app.get("/nemotron-diarization")),
# как у /diarization-test и /vad.
def page() -> HTMLResponse:
    from stats_service import nemotron_bench_page
    return nemotron_bench_page.render_page()


@router.get("/api/stores")
async def api_stores():
    return {"stores": get_all_stores()}


@router.get("/api/health")
async def api_health():
    triton = TritonHTTP(TRITON_HTTP_URL)
    live = triton.live()
    state = triton.model_state() if live else None
    return {
        "triton_url": TRITON_HTTP_URL,
        "triton_live": live,
        "model": MODEL_NAME,
        "model_state": state,
        "ready": live and state == "READY",
        "s3": {"endpoint": S3_ENDPOINT_URL, "bucket": S3_BUCKET},
        "bench_root": str(BENCH_ROOT),
        "allowed_chunks": list(ALLOWED_CHUNKS),
        "default_chunk": DEFAULT_CHUNK_SEC,
    }


@router.get("/api/availability")
async def api_availability(store_id: str, date: str, start: str, end: str):
    date = _parse_date(date)
    t0 = _parse_hhmmss(start, "start")
    t1 = _parse_hhmmss(end, "end")
    if t1 <= t0:
        raise HTTPException(400, "end должен быть позже start")
    store_id = (store_id or "").strip()
    if not store_id:
        raise HTTPException(400, "store_id обязателен")
    try:
        s3 = get_s3_client()
        sessions = list_window_sessions(s3, date, store_id, t0, t1)
        est_sec, n_obj = window_audio_estimate(s3, sessions, t0, t1)
        return {
            "store_id": store_id,
            "date": date,
            "start": _sec_to_hhmmss(t0),
            "end": _sec_to_hhmmss(t1),
            "window_sec": t1 - t0,
            "n_sessions": len(sessions),
            "n_chunk_objects": n_obj,
            "approx_audio_sec": round(est_sec, 1),
            "first_session": _sec_to_hhmmss(sessions[0][0]) if sessions else None,
            "last_session": _sec_to_hhmmss(sessions[-1][0]) if sessions else None,
            "ok": bool(sessions and est_sec > 1),
            "message": (f"{len(sessions)} сессий, ≈{est_sec:.0f} s аудио"
                        if sessions else
                        "нет VAD-сессий в окне"),
        }
    except HTTPException:
        raise
    except Exception as e:  # noqa: BLE001
        raise HTTPException(502, f"S3: {e}")


@router.post("/api/experiments")
async def api_create_experiment(body: dict):
    store_id = str(body.get("store_id") or "").strip()
    date = _parse_date(body.get("date"))
    start = _sec_to_hhmmss(_parse_hhmmss(body.get("start"), "start"))
    end = _sec_to_hhmmss(_parse_hhmmss(body.get("end"), "end"))
    chunk_sec = float(body.get("chunk_sec", DEFAULT_CHUNK_SEC))
    if not store_id:
        raise HTTPException(400, "store_id обязателен")
    if chunk_sec not in ALLOWED_CHUNKS:
        raise HTTPException(400,
                            f"chunk_sec: один из {list(ALLOWED_CHUNKS)}")
    t0 = _hhmmss_to_sec(start)
    t1 = _hhmmss_to_sec(end)
    if t1 - t0 < 30:
        raise HTTPException(400, "окно слишком короткое (< 30 s)")
    # блокировка параллельного запуска того же session_id
    exp_id = _unique_exp_id(store_id, date, start, end)
    model_sid = exp_id
    with _REGISTRY_LOCK:
        for e in EXPERIMENTS.values():
            if e.model_session_id == model_sid and \
                    e.state in ("created", "preparing", "processing"):
                raise HTTPException(
                    409, f"уже идёт эксперимент с тем же session_id: "
                         f"{e.exp_id}")
    exp = Experiment(exp_id=exp_id, store_id=store_id, date=date,
                     start=start, end=end, chunk_sec=chunk_sec)
    # проверка модели ДО старта потока
    try:
        TritonHTTP(TRITON_HTTP_URL).check_ready()
    except HTTPException:
        raise
    except Exception as e:  # noqa: BLE001
        raise HTTPException(503, f"Triton: {e}")
    with _REGISTRY_LOCK:
        EXPERIMENTS[exp_id] = exp
    th = threading.Thread(target=exp.run_worker, name=f"nemotron-bench-{exp_id}",
                          daemon=True)
    th.start()
    return _public_status(exp)


@router.get("/api/experiments")
async def api_list_experiments():
    items = []
    for exp in EXPERIMENTS.values():
        st = _public_status(exp)
        st["source"] = "bench"
        items.append(st)
    ref = _reference_status()
    if ref:
        items.append(ref)
    # sort: running first (stable), затем по created_at desc (stable)
    items.sort(key=lambda s: s.get("created_at", "") or "", reverse=True)
    items.sort(key=lambda s: 0 if s["state"] in
               ("created", "preparing", "processing") else 1)
    return {"experiments": items}


@router.get("/api/experiments/{exp_id}")
async def api_experiment_status(exp_id: str):
    exp = _resolve(exp_id)
    st = _public_status(exp)
    st["source"] = "reference" if exp_id == REFERENCE_ID else "bench"
    return st


@router.post("/api/experiments/{exp_id}/cancel")
async def api_cancel(exp_id: str):
    exp = _resolve(exp_id)
    if exp_id == REFERENCE_ID:
        raise HTTPException(409, "reference-эксперимент read-only")
    if exp.state in ("done", "cancelled", "error"):
        return {"id": exp.exp_id, "state": exp.state}
    exp.cancel_event.set()
    return {"id": exp.exp_id, "state": "cancelling",
            "note": "станет cancelled после текущего чанка; состояние "
                    "модели освобождается is_last"}


@router.get("/api/experiments/{exp_id}/audio")
async def api_audio(exp_id: str):
    exp = _resolve(exp_id)
    p = exp.dir_ / "audio.wav"
    if not p.exists():
        raise HTTPException(404, "audio.wav ещё не собран (идёт подготовка)")
    return FileResponse(str(p), media_type="audio/wav")


@router.get("/api/experiments/{exp_id}/file/{name}")
async def api_file(exp_id: str, name: str):
    exp = _resolve(exp_id)
    if name not in EXPORTABLE_FILES:
        raise HTTPException(404, f"файл не отдаётся: {name}")
    p = exp.dir_ / name
    if not p.exists():
        raise HTTPException(404, f"нет файла {name} (эксперимент ещё не "
                                 f"завершён?)")
    return FileResponse(str(p), media_type=EXPORTABLE_FILES[name])


@router.get("/api/experiments/{exp_id}/result")
async def api_result(exp_id: str):
    """Нормализованный результат для UI (единый формат для bench-экспериментов
    и reference: segments в мс + stats + window)."""
    exp = _resolve(exp_id)
    if exp.state != "done":
        raise HTTPException(409, f"результат недоступен (state={exp.state})")
    p = exp.dir_ / "diarization.json"
    if not p.exists():
        raise HTTPException(409, "diarization.json отсутствует")
    d = json.loads(p.read_text(encoding="utf-8"))
    if d.get("stats") and d.get("audio_ms"):
        return d
    # reference-формат (аудио в секундах, без stats) — нормализуем read-only
    segs_raw = d.get("segments", [])
    segs_ms = [_ms_to_seg(s) for s in segs_raw]
    window_ms = int(round(float(d.get("audio_sec", 0)) * 1000))
    manifest = {}
    mp = exp.dir_ / "manifest.json"
    if mp.exists():
        try:
            manifest = json.loads(mp.read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001
            manifest = {}
    stats = compute_stats(segs_ms, window_ms)
    out = {
        "session_id": d.get("session_id"),
        "store_id": manifest.get("store", ""),
        "date": manifest.get("date", ""),
        "window_start": manifest.get("window_start", ""),
        "window_end": manifest.get("window_end", ""),
        "audio": "audio.wav",
        "audio_ms": window_ms,
        "model": d.get("model", MODEL_NAME),
        "chunk_sec": 2.0,
        "final_state": d.get("final_state"),
        "segments": segs_ms,
        "stats": stats,
        "source": "reference",
    }
    return out


@router.get("/api/experiments/{exp_id}/diarization.json")
async def api_diarization(exp_id: str):
    exp = _resolve(exp_id)
    p = exp.dir_ / "diarization.json"
    if not p.exists():
        raise HTTPException(409, "diarization.json появится после "
                                 "завершения прогона")
    return JSONResponse(json.loads(p.read_text(encoding="utf-8")))


@router.get("/api/experiments/{exp_id}/timeline",
            response_class=HTMLResponse)
async def api_timeline(exp_id: str):
    exp = _resolve(exp_id)
    p = exp.dir_ / "timeline.html"
    if not p.exists():
        raise HTTPException(409, "timeline.html появится после завершения")
    return HTMLResponse(p.read_text(encoding="utf-8"))