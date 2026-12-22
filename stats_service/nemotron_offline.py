"""Стенд /nemotron-offline — офлайн-диаризация загруженного файла
(NVIDIA Nemotron 3 Diarization, Triton `nemotron_diarization`)
+ word-level ASR-транскрипт с атрибуцией слов к спикерам.

Сценарий (без store/даты/окна/S3): пользователь загружает аудиофайл
(WAV/MP3/FLAC/OGG) с PC -> файл детерминированно приводится к
mono 16 kHz PCM16 (конвертация — точная копия /diarization-test) ->
параллельно:

  * Nemotron-диаризация по Triton-модели:
    * режим "streaming" (по умолчанию): чанками по chunk_sec, один
      session_id на эксперимент, память спикеров (AOSC) сохраняется
      между чанками, t_start — от начала файла, is_last закрывает и
      освобождает сессию модели;
    * режим "offline": весь файл одним вызовом (внутреннее chunking
      модели, 30.4 s буфер), сессия не создаётся;
  * ASR-ветка — ТОТ ЖЕ механизм, что в /diarization-test
    (stats_service.asr_engine.AsrBranch: gRPC triton-asr:8001,
    emformer online+final, чанки 160 мс, word-таймстемпы в
    абсолютных мс от начала файла). ASR-модель и её конфигурация
    НЕ изменяются — переиспользуется как есть.

Финализация: слова ASR атрибутируются к сегментам Nemotron локальной
функцией _attribute_words_nemotron (любое положительное пересечение
суммируется по сегментам спикера; побеждает максимум суммарного
пересечения; иначе — граничное совпадение в пределах допуска; иначе
UNKNOWN=0). Модель выдаёт спикеров в 0-based нумерации, поэтому при
переводе в UI-формат применяется +1 (общая 1-based конвенция,
0 остаётся только UNKNOWN). Unified-отчёт сохраняется в том же
формате (унифицированный JSON/TXT: diarization_segments + transcript
+ speakers + asr-статус).

Таймстемпы результатов — от начала загруженного файла (сдвигов нет).
Артефакты — отдельно от других стендов:
  <REPORT_OUTPUT_DIR>/NEMOTRON_DIARIZATION_OFFLINE/<exp_id>/
    original.<ext>, prepared.wav, upload.json, progress.json,
    diarization.json, diarization.csv, speaker_statistics.csv,
    asr_words.json, transcript_attributed.json,
    unified.json, unified.txt,
    experiment.json, report.md, timeline.html
Эксперименты персистентны и открываются после перезапуска сервиса
без повторного запуска ASR и диаризации (всё читается с диска);
повторный прогон — только новый эксперимент (ничьи результаты не
перезаписываются).

Страница (nemotron_offline_page.py) — полный рабочий скелет
/diarization-test: та же загрузка с progress bar, два индикатора
(диаризация + ASR), таймлайн спикеров, word-level транскрипт с
привязкой к спикерам, подсветка слова при воспроизведении,
клик по слову/блоку — перемотка, авто-скролл, экспорт. Существующие
/diarization-test и /nemotron-diarization НЕ изменяются.
Nemotron-инференс — только Triton HTTP (как в nemotron_bench.py);
ASR — gRPC, как в /diarization-test.
"""
import asyncio
import csv
import hashlib
import io
import json
import logging
import os
import re
import shutil
import statistics
import threading
import time
import uuid
import wave
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import numpy as np
import requests
from fastapi import APIRouter, File, HTTPException, UploadFile
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse

logger = logging.getLogger("stats_service.nemotron_offline")

# Статс-API не вызывает basicConfig (см. scheduler.py — другой процесс):
# без хендлера INFO-записи не попадают в docker logs вовсе (только
# WARNING+ через lastResort). Локальный хендлер модуля — диагностика
# прогона (cancel_event, ASR-ветка, запросы к Triton); propagate=False,
# чтобы не дублировать, если app когда-нибудь настроит логирование.
logger.setLevel(logging.INFO)
if not logger.handlers:
    _h = logging.StreamHandler()
    _h.setFormatter(logging.Formatter(
        "%(asctime)s %(levelname)s %(name)s: %(message)s"))
    logger.addHandler(_h)
    logger.propagate = False

router = APIRouter(prefix="/nemotron-offline", tags=["nemotron-offline"])

MODEL_NAME = "nemotron_diarization"
SAMPLE_RATE = 16000
DEFAULT_CHUNK_SEC = 2.0
ALLOWED_CHUNKS = (1.0, 2.0, 4.0, 8.0)
RUN_MODES = ("streaming", "offline")

# Triton HTTP (в контейнере — docker-имя сервиса; снаружи можно через env).
# Тот же адрес и протокол, что в nemotron_bench.py.
TRITON_HTTP_URL = os.getenv(
    "NEMOTRON_TRITON_HTTP_URL",
    "http://server_triton-speech-segmentation:8000").rstrip("/")

# Артефакты — отдельный корень (не смешиваем с другими стендами).
_REPORTS_ROOT = Path(os.getenv("REPORT_OUTPUT_DIR", "reports"))
OFFLINE_ROOT = _REPORTS_ROOT / "NEMOTRON_DIARIZATION_OFFLINE"

MAX_UPLOAD_BYTES = 200 * 1024 * 1024
MAX_DURATION_SEC = 3600  # 1 h: prepared PCM ~30 MB в памяти контейнера
# OFFLINE-режим шлёт ВЕСЬ файл одним HTTP-запросом, а python-backend Nemotron
# обрабатывает его целиком (один forward, внутреннее chunking по 30.4 s,
# сессия не создаётся). ВАЖНО: у самой модели НЕТ ограничения по длине
# (config dims [-1]) — 600 s было ПОЛНОСТЬЮ программной защитой, введённой
# 18.11.2026 после OOM-kill 8 GiB-контейнера (см. CURRENT_STATUS.md, часть 3).
#
# Замер 20.11.2026 (контейнер 16 GiB, бэкап offline600fix):
#   * 1031 s offline-запрос успешен (200, 399 сегм., ~2.8 s);
#   * пик memory.current упирается в 100% лимита 16 GiB, пик anon ~12.5 GiB
#     (дельта ~1.0 GiB на 1031 s, ~0.96 MB/s — почти линейно от длины);
#   * каждый длинный offline-запрос ПОСТОЯННО поднимает базовый anon
#     контейнера (~0.8 GiB первым, ~0.09 GiB каждым следующим) — хронический
#     рост, который и вёл к OOM. Итого: один запрос безопасен (~2 GiB запаса),
#     но запас исчерпывается повторами.
# Лимит поднят 600 -> 1500 s (покрывает 1031 s с запасом; у 1500 s пик anon
# ~13.3 GiB, запас ~1.4 GiB). Длинные файлы (>1500 s) и случаи, когда базовый
# anon контейнера уже высокий, — только streaming (чанки 1-8 с).
OFFLINE_MAX_DURATION_SEC = int(os.getenv("NEMO_OFFLINE_MAX_SEC", "1500"))
ALLOWED_EXT = {".wav": "wav", ".mp3": "mp3", ".flac": "flac", ".ogg": "ogg"}

ORIG_CONTENT_TYPES = {
    ".wav": "audio/wav",
    ".mp3": "audio/mpeg",
    ".flac": "audio/flac",
    ".ogg": "audio/ogg",
}

EXPORTABLE_FILES = {
    "diarization.json": "application/json",
    "diarization.csv": "text/csv; charset=utf-8",
    "diarization_partial.json": "application/json",
    "speaker_statistics.csv": "text/csv; charset=utf-8",
    "asr_words.json": "application/json",
    "transcript_attributed.json": "application/json",
    "unified.json": "application/json",
    "unified.txt": "text/plain; charset=utf-8",
    "experiment.json": "application/json",
    "progress.json": "application/json",
    "upload.json": "application/json",
    "report.md": "text/markdown; charset=utf-8",
}

# soundfile — только для не-WAV (MP3/FLAC/OGG). WAV — модуль wave
# (как в /diarization-test). Если пакета нет в образе, стенд работает
# в WAV-only режиме с явной ошибкой на другом формате.
try:
    import soundfile as sf
    SOUNDFILE_AVAILABLE = True
except Exception:  # noqa: BLE001
    sf = None
    SOUNDFILE_AVAILABLE = False

# ASR-ветка — тот же механизм, что в /diarization-test (asr_engine).
# Ленивая проверка доступности: если в сборке нет grpc-зависимостей,
# стенд поднимается, а /run даёт явную 503 (не «пустой текст = успех»).
try:
    from stats_service import asr_engine
    ASR_IMPORT_ERROR: Optional[str] = None
except Exception as _e:  # pragma: no cover
    asr_engine = None
    ASR_IMPORT_ERROR = str(_e)

# Переиспользование ПРОВЕРЕННОГО механизма /diarization-test:
#   _unified_txt_from — форматирование unified TXT (тот же формат).
# Атрибуция слов для Nemotron — локальная _attribute_words_nemotron
# (любое положительное пересечение + граничный допуск): модель выдаёт
# 0-based спикеров, а порог 50% из /diarization-test давал бы
# избыточные UNKNOWN. /diarization-test сам НЕ изменяется.
# Модуль diarization_test уже включён в api.py (guarded), повторный
# импорт возвращает кэшированный модуль — роутеры не дублируются,
# сам /diarization-test не изменяется.
try:
    from stats_service.diarization_test import (
        _attribute_words, _unified_txt_from)
    _DT_IMPORT_ERROR: Optional[str] = None
except Exception as _e:  # pragma: no cover
    _attribute_words = None
    _unified_txt_from = None
    _DT_IMPORT_ERROR = str(_e)

# Трёхуровневое выравнивание ASR↔диаризация (новый ЧИСТЫЙ модуль,
# 2026-11-20): L1 EXACT_OVERLAP / L2 TEMPORAL_TOLERANCE (адаптивный
# допуск) / L3 CONTEXT_RECOVERY + per-word method/reason + диагностика
# + проблемные интервалы. UNKNOWN/AMBIGUOUS — без принудительных
# назначений (анти metric-gaming). Старый _attribute_words_nemotron
# (40ms) ОСТАЁТСЯ в файле: A/B-сравнение и аварийное переключение
# (env NEMOTRON_USE_OLD_ALIGNMENT=1).
try:
    from stats_service import speaker_alignment
    _ALIGN_IMPORT_ERROR: Optional[str] = None
except Exception as _e:  # pragma: no cover
    speaker_alignment = None
    _ALIGN_IMPORT_ERROR = str(_e)

USE_NEW_ALIGNMENT = (
    speaker_alignment is not None
    and os.getenv("NEMOTRON_USE_OLD_ALIGNMENT", "") not in ("1", "true"))

# P0 (2026-11-26): идентификация сотрудников по голосу — post-hoc enrichment
# (STAGE7-алгоритм + employe_db + WavLM/ECAPA :8011). ЧИСТЫЙ модуль,
# диаризация и ASR-ветка не изменяются. Отключение:
# NEMOTRON_EMPLOYEE_IDENTITY=0. При любой ошибке — UNKNOWN, прогон
# продолжается (ошибки идентификации не роняют анализ).
try:
    from stats_service import employee_identity
    _EMP_IDENT_IMPORT_ERROR: Optional[str] = None
except Exception as _e:  # pragma: no cover
    employee_identity = None
    _EMP_IDENT_IMPORT_ERROR = str(_e)

# P1 (2026-11-26): batch Speaker Verification — много-сегментная
# идентификация (length-bucketing, batch inference wavlm_ecapa,
# агрегация голосового профиля, consistency-gate). Путь по умолчанию;
# P0-движок остаётся fallback'ом при ошибке/недоступности. Отключение
# П1 (только P0): NEMOTRON_SPEAKER_VERIFICATION=0.
try:
    from stats_service import speaker_verification
    _SV_IMPORT_ERROR: Optional[str] = None
except Exception as _e:  # pragma: no cover
    speaker_verification = None
    _SV_IMPORT_ERROR = str(_e)

EMPLOYEE_IDENTITY_ENABLED = (
    employee_identity is not None
    and os.getenv("NEMOTRON_EMPLOYEE_IDENTITY", "1")
    not in ("0", "false", "off"))
EMPLOYEE_EMBEDDER_URL = os.getenv(
    "NEMOTRON_EMBEDDER_URL", "http://wavlm-embedder-shim:8011").rstrip("/")
# employe_db — изолированная БД в том же postgres-контейнере (read-only).
EMPLOYEE_PG_CFG = {
    "host": os.getenv("POSTGRES_HOST", "postgres"),
    "port": int(os.getenv("POSTGRES_PORT", "5432")),
    "user": os.getenv("POSTGRES_USER", "speech"),
    "password": os.getenv("POSTGRES_PASSWORD", "speech"),
    "database": os.getenv("NEMOTRON_EMPLOYEE_DB", "employe_db"),
}

ASR_MODEL_ONLINE = getattr(asr_engine, "ONLINE_MODEL",
                           "emformer_conformer_online_baseline_v1")
ASR_TRITON_URL = getattr(asr_engine, "ASR_TRITON_URL", "triton-asr:8001")


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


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


def _atomic_write_text(path: Path, text: str):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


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


def _pcm_to_wav_bytes(pcm: np.ndarray) -> bytes:
    buf = io.BytesIO()
    with wave.open(buf, "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(SAMPLE_RATE)
        w.writeframes(pcm.tobytes())
    return buf.getvalue()


def _ms_to_seg(model_seg: dict) -> dict:
    """Сегмент модели (сек) -> миллисекунды, ключи UI-формата.

    ВАЖНО: модель Nemotron выдаёт спикеров в 0-based нумерации (0..N),
    а весь рендер-стек (страница, unified/TXT, атрибуция слов) использует
    конвенцию «0 = UNKNOWN, спикеры 1..N» (тот же, что у /diarization-test).
    Без +1 реальный спикер 0 модели смешивался с UNKNOWN: все его слова и
    сегменты отображались как «неизвестный». Сдвиг на +1 устраняет коллизию
    и приводит Nemotron к общей 1-based конвенции (SPEAKER 1..N)."""
    return {
        "speaker_id": int(model_seg["speaker"]) + 1,  # 0-based -> 1-based
        "start_ms": int(round(model_seg["start"] * 1000)),
        "end_ms": int(round(model_seg["end"] * 1000)),
        "duration_ms": int(round((model_seg["end"] - model_seg["start"])
                                 * 1000)),
        "confidence": (round(float(model_seg["confidence"]), 4)
                       if model_seg.get("confidence") is not None else None),
    }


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


def compute_stats(segs_ms: list, window_ms: int) -> dict:
    """Сводка: уникальные спикеры, сегменты, длительность речи, распределение.
    (Копия nemotron_bench.compute_stats — единый формат результатов.)"""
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


def _attribute_words_nemotron(words, segments, boundary_tol_ms: int = 40):
    """Атрибуция слова -> спикер для стенда Nemotron (1-based, 0=UNKNOWN).

    Замена порога «покрытие >= 50%» из diarization_test._attribute_words
    (та функция НЕ трогается — /diarization-test сохраняет старое
    поведение). Новое правило:
      1. Слово получает спикера, если его интервал имеет ЛЮБОЕ положительное
         пересечение с сегментами этого спикера (пересечения по всем
         сегментам спикера суммируются).
      2. Если слово пересекает сегменты нескольких спикеров — побеждает
         спикер с наибольшей СУММАРНОЙ длительностью пересечения.
      3. Ничья по пересечению -> ближайший центр сегмента к центру слова;
         точная ничья -> меньший speaker_id (детерминированно).
      4. Без положительного пересечения, но граница слова в пределах
         `boundary_tol_ms` от границы сегмента (допуск на погрешность
         таймстемпов) -> назначается этот спикер (при неоднозначности —
         ближайший; точная ничья между разными спикерами -> UNKNOWN).
         Слова, далёкие от любого сегмента, НЕ назначаются.
      5. UNKNOWN (0) — только если нет ни положительного пересечения, ни
         допустимого граничного совпадения.

    `segments` — уже 1-based (см. _ms_to_seg). Таймстемпы слов ASR и
    сегментов — одна абсолютная шкала (ms от начала файла), пересчёта нет.
    """
    spk_segs = {}
    for s in segments:
        spk_segs.setdefault(s["speaker_id"], []).append(
            (s["start_ms"], s["end_ms"]))
    out = []
    for w in words:
        ws, we = w.start_ms, w.end_ms
        wc = (ws + we) / 2.0
        spk = 0
        # --- 1) суммарное положительное пересечение по спикерам ---
        ov_spk = {}  # spk -> (total_overlap, nearest_center_dist)
        for s2, segs in spk_segs.items():
            tot, nearest = 0, None
            for ss, ee in segs:
                ov = min(we, ee) - max(ws, ss)
                if ov > 0:
                    tot += ov
                    d = abs((ss + ee) / 2.0 - wc)
                    if nearest is None or d < nearest:
                        nearest = d
            if tot > 0:
                ov_spk[s2] = (tot, nearest)
        if ov_spk:
            # max пересечение -> ближайший центр -> меньший speaker_id
            spk = min(ov_spk,
                      key=lambda s2: (-ov_spk[s2][0], ov_spk[s2][1], s2))
        else:
            # --- 2) граничное совпадение (пересечения нет) ---
            cands = []  # (gap, center_dist, spk)
            for s2, segs in spk_segs.items():
                for ss, ee in segs:
                    gap = max(ss - we, ws - ee, 0)
                    if gap <= boundary_tol_ms:
                        cands.append(
                            (gap, abs((ss + ee) / 2.0 - wc), s2))
            if cands:
                g0 = min(c[0] for c in cands)
                min_gap = [c for c in cands if c[0] == g0]
                if len({c[2] for c in min_gap}) == 1:
                    spk = min_gap[0][2]
                else:
                    d0 = min(c[1] for c in min_gap)
                    nearest = [c for c in min_gap if c[1] == d0]
                    if len({c[2] for c in nearest}) == 1:
                        spk = nearest[0][2]
                    # точная ничья между разными спикерами -> UNKNOWN
        out.append({
            "start_ms": int(ws),
            "end_ms": int(we),
            "text": w.word,
            "confidence": round(float(w.confidence), 3),
            "speaker_id": int(spk),
        })
    return out


# ---------------------------------------------------------------------------
# Triton HTTP-клиент (протокол nemotron_diarization; gRPC не требуется —
# production-образ stats_service не содержит grpcio/tritonclient.
# Особенности этого build Triton HTTP JSON:
#   * INT16-данные — только список целых (base64 не парсится);
#   * BYTES (STRING) — обычный строковый JSON (base64 НЕ декодируется);
#   * выходные segments/stream_state/error — строки (JSON-объекты внутри).
# ---------------------------------------------------------------------------

class ModelError(Exception):
    pass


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
                "nemotron-offline: READINESS FAIL: triton=%s live=False "
                "(GET /v2/health/live) — 503 без действий над моделью "
                "(load/unload/restart не выполняются)", self.url)
            raise HTTPException(
                503, f"Triton недоступен по HTTP: {self.url} "
                     f"(health/live не ответил).")
        st = self.model_state()
        if st != "READY":
            logger.warning(
                "nemotron-offline: READINESS FAIL: triton=%s live=True "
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
              is_last: bool, t_start: float, mode: str = "streaming"):
        """Один чанк (в offline-режиме — весь файл).
        Возвращает (segments, stream_state, error_str).

        PCM передаётся бинарным протоколом Triton (JSON-заголовок +
        сырые INT16 little-endian байты, parameters.binary_data_size).
        Причина: JSON-массив int'ов на 600 с = ~78 MB > лимит 64 MB
        сервера Triton (HTTP 400); binary — 30 MB (2 байта/выборка,
        без overhead'а). Для модели входной тензор идентичен (тот же
        INT16[-1]; сверка binary/JSON на стенде 2026-11-26 — выводы
        совпадают). Ответ Triton остаётся JSON (бинарные выходы не
        запрашиваются)."""
        pcm_arr = np.asarray(pcm, dtype=np.int16)
        raw = pcm_arr.tobytes()
        body = {
            "inputs": [
                {"name": "pcm", "shape": [1, pcm_arr.size],
                 "datatype": "INT16",
                 "parameters": {"binary_data_size": len(raw)}},
                {"name": "sample_rate", "shape": [1, 1],
                 "datatype": "INT64", "data": [SAMPLE_RATE]},
                {"name": "session_id", "shape": [1, 1],
                 "datatype": "BYTES", "data": [session_id]},
                {"name": "mode", "shape": [1, 1],
                 "datatype": "BYTES", "data": [mode]},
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
        hjson = json.dumps(body).encode()
        r = self.s.post(f"{self.url}/v2/models/{MODEL_NAME}/infer",
                        data=hjson + raw,
                        headers={
                            "Content-Type": "application/octet-stream",
                            "Inference-Header-Content-Length":
                                str(len(hjson)),
                        },
                        timeout=(15, self.timeout))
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


# ---------------------------------------------------------------------------
# Конвертация загруженного файла -> mono 16 kHz PCM16
# ---------------------------------------------------------------------------

def _pcm_from_wav_bytes(data: bytes):
    """WAV bytes -> (pcm int16 mono 16 kHz, info).

    ТОЧНАЯ копия stats_service/diarization_test.py::_decode_wav —
    при одинаковом WAV-входе оба стенда дают идентичный prepared PCM
    (parity проверяется SHA256 в тестах). Исходный файл не изменяется.
    """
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


def _decode_non_wav(data: bytes, fmt: str):
    """MP3/FLAC/OGG -> (pcm int16 mono 16 kHz, info) через soundfile.

    Детерминированная цепочка: decode -> float32 [-1..1] -> int16
    (round(x*32767)) -> временный WAV (native sr/ch, PCM16) -> тот же
    конвертер, что и для WAV (_pcm_from_wav_bytes): mono-микс mean +
    линейный np.interp до 16 kHz.
    """
    if not SOUNDFILE_AVAILABLE:
        raise HTTPException(
            501, f"формат {fmt}: soundfile не установлен в образе — "
                 "скачайте WAV или пересоберите образ "
                 "(soundfile в stats_service/requirements.txt)")
    try:
        x, sr = sf.read(io.BytesIO(data), dtype="float32")
    except Exception as e:
        raise HTTPException(400, f"не удалось декодировать {fmt}: {e}")
    if x.size == 0 or sr <= 0:
        raise HTTPException(400, f"пустой файл {fmt}")
    ch = int(x.shape[1]) if x.ndim > 1 else 1
    flat = x.reshape(-1) if x.ndim > 1 else x
    i16 = np.round(flat * 32767.0).clip(-32768, 32767).astype(np.int16)
    buf = io.BytesIO()
    with wave.open(buf, "wb") as w:
        w.setnchannels(ch)
        w.setsampwidth(2)
        w.setframerate(int(sr))
        w.writeframes(i16.tobytes())
    pcm, info = _pcm_from_wav_bytes(buf.getvalue())
    info = dict(info)
    info["source_format"] = fmt
    info["decode"] = ("soundfile: decode->float32->int16->"
                      "mono(mean)/16 kHz(np.interp)")
    return pcm, info


def _decode_upload(data: bytes, fmt: str):
    if fmt == "wav":
        return _pcm_from_wav_bytes(data)
    return _decode_non_wav(data, fmt)


# ---------------------------------------------------------------------------
# Эксперимент
# ---------------------------------------------------------------------------

@dataclass
class OfflineExperiment:
    exp_id: str
    filename: str
    fmt: str                # wav|mp3|flac|ogg
    dir_: Path = field(repr=False, default=None)
    # run-параметры (заполняются при /run)
    chunk_sec: Optional[float] = None
    mode: Optional[str] = None        # streaming|offline
    model_session_id: str = ""
    triton_url: str = TRITON_HTTP_URL
    state: str = "uploaded"   # uploaded|running|done|error|cancelled
    error: Optional[str] = None
    created_at: str = field(default_factory=_now_iso)
    run_started_at: Optional[str] = None
    finished_at: Optional[str] = None
    upload: dict = field(default_factory=dict)
    progress: dict = field(default_factory=dict)
    # результат (заполняется при finalize; для старых — с диска)
    n_speakers: Optional[int] = None
    n_segments: Optional[int] = None
    total_speech_ms: Optional[int] = None
    inference_wall_sec: Optional[float] = None
    speedup_vs_realtime: Optional[float] = None
    latency_ms: Optional[dict] = None
    # ASR-ветка (параллельная; тот же механизм, что в /diarization-test)
    asr_state: str = "idle"  # idle|running|done|error|cancelled|missing
    asr_error: Optional[str] = None
    asr_started_at: Optional[str] = None   # старт ASR-ветки (ISO)
    asr_finished_at: Optional[str] = None  # фиксация состояния ASR-ветки (ISO)
    n_asr_words: Optional[int] = None
    n_asr_words_attributed: Optional[int] = None
    # выравнивание speaker_alignment (2026-11-20; None — старый алгоритм
    # или эксперимент, созданный до добавления)
    alignment_stats: Optional[dict] = None
    alignment_problems: Optional[list] = None
    # P0 (2026-11-26): идентификация сотрудников (post-hoc; None — до
    # finalize или эксперимент, созданный до добавления шага)
    employee_identity: Optional[dict] = None

    # runtime-only (не сериализуются)
    cancel_event: threading.Event = field(default_factory=threading.Event,
                                          repr=False)
    # Кто/почему установил cancel_event (для честного статуса ASR и логов):
    # "отмена пользователем ..." | "error: <ошибка прогона>" | None.
    cancel_reason: Optional[str] = None
    lock: threading.Lock = field(default_factory=threading.Lock,
                                 repr=False)
    _pcm: Optional[np.ndarray] = field(default=None, repr=False)
    _final_payload: Optional[tuple] = field(default=None, repr=False)
    _asr_branch: object = field(default=None, repr=False)
    _asr_thread: object = field(default=None, repr=False)
    _asr_words: list = field(default_factory=list, repr=False)  # сырые AsrWord
    # Атрибутированные слова, восстановленные С ДИСКА после рестарта
    # сервиса (transcript_attributed.json) — для готовых экспериментов.
    _attributed_disk: list = field(default_factory=list, repr=False)

    def __post_init__(self):
        if self.dir_ is None:
            self.dir_ = OFFLINE_ROOT / self.exp_id
        self.model_session_id = f"offline_{self.exp_id}"  # уникален на эксперимент
        # Детерминированный base_seq для ASR-последовательностей (как
        # sequence_id у /diarization-test: число, устойчивое для exp_id).
        self.base_seq = (int(hashlib.md5(self.exp_id.encode("utf-8"))
                             .hexdigest()[:8], 16) + 1000003) \
            & 0x7FFFFFFFFFFFFFFF

    @property
    def ext(self) -> str:
        return os.path.splitext(self.filename)[1].lower()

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
            logger.warning("nemotron-offline: progress write failed: %s", e)

    # -- worker ------------------------------------------------------------
    def run_worker(self):
        """Nemotron-inference + параллельная ASR-ветка -> finalize
        (или error/cancelled). ASR-ветка — тот же механизм, что в
        /diarization-test: asr_engine.AsrBranch в отдельном потоке,
        независима от прогресса Nemotron-чанков."""
        try:
            if not (self.dir_ / "prepared.wav").exists():
                raise HTTPException(
                    404, "prepared.wav не найден на диске (повредилась загрузка?)")
            if _unified_txt_from is None:
                raise HTTPException(
                    503, f"модуль /diarization-test недоступен "
                         f"({_DT_IMPORT_ERROR}): нет форматирования "
                         f"unified.txt — стенд не запускается, чтобы не "
                         f"выдать неполный результат за успех")
            self.state = "running"
            self.error = None
            self.run_started_at = _now_iso()
            self._pcm = load_wav_mono16k(self.dir_ / "prepared.wav")
            audio_ms = int(self._pcm.size / SAMPLE_RATE * 1000)
            chunk_samples = int((self.chunk_sec or DEFAULT_CHUNK_SEC)
                                * SAMPLE_RATE)
            n_chunks = 1 if self.mode == "offline" else \
                int(np.ceil(self._pcm.size / chunk_samples))
            self.set_progress(stage="start", mode=self.mode,
                              chunk_sec=self.chunk_sec,
                              chunks_total=n_chunks, chunks_sent=0,
                              audio_ms=audio_ms)
            logger.info(
                "nemotron-offline: %s: WORKER START mode=%s audio=%.1fs "
                "chunks=%d (cancel_event: %s)",
                self.exp_id, self.mode, audio_ms / 1000, n_chunks,
                "УЖЕ SET" if self.cancel_event.is_set() else "clear")
            # ASR-ветка — ПЕРЕД инференсом, параллельно (gRPC в своём потоке).
            self._start_asr()
            triton = TritonHTTP(self.triton_url)
            triton.check_ready()
            if self.cancel_event.is_set():
                self._finish("cancelled", "отменено до старта инференса")
                return
            if self.mode == "offline":
                self._run_offline(triton, audio_ms)
            else:
                self._run_streaming(triton, audio_ms)
            if self.state == "running" and self.cancel_event.is_set():
                # Отмена во время offline-POST: единый запрос нельзя
                # прервать раньше, чем он сам завершится, — но результат
                # НЕ принимаем (отмена пользователя первична).
                self._finish(
                    "cancelled",
                    "отменено; offline-запрос дошёл до конца, "
                    "результат не принят")
                return
            if self.state == "running":
                self._wait_asr(audio_ms)
                if self.state == "running":
                    self._finalize()
        except HTTPException as e:
            self._fail(str(e.detail))
        except ModelError as e:
            self._fail(f"модель: {e}")
        except Exception as e:  # noqa: BLE001
            logger.exception("nemotron-offline: worker failed %s", self.exp_id)
            self._fail(f"{type(e).__name__}: {e}")

    # -- ASR-ветка (переиспользованный механизм /diarization-test) ---------
    def _start_asr(self):
        """Запуск параллельной ASR-ветки на всём файле (16 kHz mono).
        Идемпотентна; при отсутствии модуля — явный asr_state='error'."""
        if self._asr_thread is not None:
            return
        if ASR_IMPORT_ERROR is not None:
            self.asr_state = "error"
            self.asr_error = f"ASR-модуль недоступен: {ASR_IMPORT_ERROR}"
            self.set_progress(asr_state=self.asr_state, asr_error=self.asr_error)
            return
        self.asr_state = "running"
        self.asr_error = None
        branch = asr_engine.AsrBranch(
            pcm=self._pcm, session_id=self.exp_id,
            base_seq=self.base_seq, cancel_event=self.cancel_event)
        self._asr_branch = branch
        self.set_progress(asr_state=self.asr_state,
                          asr_sequences_total=branch.sequences_total,
                          asr_chunks_total=branch.chunks_total)
        t = threading.Thread(target=self._asr_run, args=(branch,),
                             daemon=True, name=f"nemo-off-asr-{self.exp_id}")
        self._asr_thread = t
        t.start()
        self.asr_started_at = _now_iso()
        self.set_progress(asr_started_at=self.asr_started_at)
        # sequences_total считается в branch.run() (план последовательностей),
        # на момент старта ветки он ещё 0 — не логим его, чтобы не вводить
        # в заблуждение ("ASR-ветка запущена (0 seq)").
        logger.info(
            "nemotron-offline: %s: ASR-ветка запущена "
            "(seq/chunks посчитаются в branch.run())",
            self.exp_id)

    def _asr_run(self, branch):
        """Тело ASR-потока: blocking gRPC-прогон, затем фиксация состояния."""
        branch.run()
        self.asr_finished_at = _now_iso()
        if branch.state == "done":
            self._asr_words = list(branch.words)
            self.asr_state = "done"
        elif branch.state == "cancelled":
            self.asr_state = "cancelled"
            if (self.cancel_reason or "").startswith("error:"):
                # Честно: ветку остановили НЕ пользователь, а ошибка
                # Nemotron-ветки (весь прогон остановлен).
                self.asr_error = (f"остановлена вместе с прогоном "
                                  f"({self.cancel_reason})")
            else:
                self.asr_error = branch.error or "отменено"
        else:
            self.asr_state = "error"
            self.asr_error = branch.error or "ASR-ветка упала"
        self.set_progress(asr_state=self.asr_state, asr_error=self.asr_error,
                          asr_finished_at=self.asr_finished_at,
                          asr_words=len(self._asr_words),
                          asr_sequences_done=branch.sequences_done,
                          asr_sequences_total=branch.sequences_total,
                          asr_chunks_streamed=branch.chunks_streamed)
        logger.info("nemotron-offline: %s: ASR-ветка %s (words=%d)",
                    self.exp_id, self.asr_state, len(self._asr_words))

    def _asr_status(self) -> dict:
        """JSON-статус ASR-ветки (тот же набор полей, что у /diarization-test)."""
        b = self._asr_branch
        return {
            "state": self.asr_state,
            "error": self.asr_error,
            "words": (self.n_asr_words or 0) if self.asr_state == "done" else 0,
            "latest_interim": (getattr(b, "latest_interim", "") or "")[-300:],
            "sequences_done": getattr(b, "sequences_done", 0),
            "sequences_total": getattr(b, "sequences_total", 0),
            "chunks_streamed": getattr(b, "chunks_streamed", 0),
            "chunks_total": getattr(b, "chunks_total", 0),
            "started_at": self.asr_started_at,
            "finished_at": self.asr_finished_at,
            "cancel_reason": self.cancel_reason,
            "model": ASR_MODEL_ONLINE,
            "triton_url": ASR_TRITON_URL,
        }

    def _progress_asr(self) -> dict:
        """ASR-поля для set_progress (вызывается из инференс-цикла)."""
        b = self._asr_branch
        if b is None:
            return {}
        return {
            "asr_state": self.asr_state,
            "asr_sequences_done": b.sequences_done,
            "asr_sequences_total": b.sequences_total,
            "asr_chunks_streamed": b.chunks_streamed,
            "asr_chunks_total": b.chunks_total,
        }

    def _wait_asr(self, audio_ms: int):
        """Ожидание завершения ASR-ветки перед finalize (обычно она уже
        закончилась — ASR быстрее стриминговой Nemotron-обработки).
        Таймаут — с большим запасом: 2x длительности аудио, минимум 5 минут."""
        if self._asr_thread is None:
            return  # ветка не запускалась (модуль недоступен) — состояние
                    # уже зафиксировано в _start_asr
        timeout = max(300.0, audio_ms / 1000.0 * 2.0)
        t0 = time.time()
        while self._asr_thread.is_alive():
            if self.cancel_event.is_set():
                logger.info(
                    "nemotron-offline: %s: _wait_asr: cancel_event — выход "
                    "(asr_state=%s, words=%d, wait=%.1fs)",
                    self.exp_id, self.asr_state, len(self._asr_words),
                    time.time() - t0)
                return
            if time.time() - t0 > timeout:
                self.asr_state = "error"
                self.asr_error = (f"ASR-ветка не завершилась за {timeout:.0f} с "
                                  f"(распознано слов: {len(self._asr_words)})")
                self.set_progress(asr_state=self.asr_state,
                                  asr_error=self.asr_error)
                logger.warning(
                    "nemotron-offline: %s: _wait_asr: TIMEOUT (%.0fs)",
                    self.exp_id, timeout)
                return
            time.sleep(0.5)
        if self.asr_state == "running":  # страховка от гонки
            self.asr_state = "error"
            self.asr_error = "ASR-ветка завершилась без фиксации состояния"
        self.set_progress(stage="asr_done", asr_state=self.asr_state,
                          asr_error=self.asr_error,
                          asr_words=len(self._asr_words))
        logger.info(
            "nemotron-offline: %s: _wait_asr: ASR state=%s words=%d "
            "wait=%.1fs", self.exp_id, self.asr_state,
            len(self._asr_words), time.time() - t0)

    def _infer_chunk(self, triton: TritonHTTP, chunk: np.ndarray, i: int,
                     n_chunks: int):
        """Один чанк с ретраями на сетевых ошибках (2 повтора).
        t_start = i * chunk_sec — позиция первого сэмпла чанка в файле;
        чанки без наложений => модельный таймлайн == таймлайн файла."""
        t_start = i * (self.chunk_sec or DEFAULT_CHUNK_SEC)
        last_err = None
        for attempt in range(3):
            try:
                return triton.infer(
                    chunk.tolist(), self.model_session_id,
                    is_first=(i == 0), is_last=(i == n_chunks - 1),
                    t_start=t_start, mode="streaming")
            except requests.RequestException as e:
                last_err = e
                time.sleep(1.0 + attempt)
        raise ModelError(
            f"сеть/Triton: 3 попытки не удались (t_start={t_start:.1f}s): "
            f"{last_err}")

    def _close_model_state(self, triton: TritonHTTP, i_next: int,
                           reason: str):
        """Освобождение состояния модели: тишина + is_last (как в bench:
        best-effort). В offline-режиме состояние не создавалось."""
        try:
            n_samples = int((self.chunk_sec or DEFAULT_CHUNK_SEC) * SAMPLE_RATE)
            silence = np.zeros(n_samples, dtype=np.int16)
            triton.infer(silence.tolist(), self.model_session_id,
                         is_first=False, is_last=True,
                         t_start=i_next * (self.chunk_sec or DEFAULT_CHUNK_SEC),
                         mode="streaming")
            self.set_progress(state_released=True, state_release=reason)
            logger.info("nemotron-offline: %s: model state released (%s)",
                        self.exp_id, reason)
        except Exception as e:  # noqa: BLE001
            self.set_progress(state_released=False,
                              state_release_error=str(e)[:300])
            logger.warning("nemotron-offline: %s: state release failed: %s",
                           self.exp_id, e)

    def _run_streaming(self, triton: TritonHTTP, audio_ms: int):
        pcm = self._pcm
        n = pcm.size
        chunk_samples = int((self.chunk_sec or DEFAULT_CHUNK_SEC) * SAMPLE_RATE)
        n_chunks = int(np.ceil(n / chunk_samples))
        t_begin = time.time()
        latencies = []
        last_segs, last_state = [], {}
        for i in range(n_chunks):
            if self.cancel_event.is_set():
                self._close_model_state(triton, i, "cancel")
                self._finish(
                    "cancelled",
                    f"отменено после {i}/{n_chunks} чанков; "
                    "состояние модели освобождено is_last")
                return
            off = i * chunk_samples
            chunk = pcm[off:off + chunk_samples]
            t0 = time.monotonic()
            logger.debug("nemotron-offline: %s: STREAMING REQ chunk %d/%d "
                         "(%.1f-%.1fs)",
                         self.exp_id, i + 1, n_chunks,
                         i * (self.chunk_sec or DEFAULT_CHUNK_SEC),
                         min((i + 1) * (self.chunk_sec or DEFAULT_CHUNK_SEC),
                             audio_ms / 1000))
            segs, state, _ = self._infer_chunk(triton, chunk, i, n_chunks)
            lat = time.monotonic() - t0
            logger.debug("nemotron-offline: %s: STREAMING RESP chunk %d/%d "
                         "lat=%.0fms segs=%d",
                         self.exp_id, i + 1, n_chunks, lat * 1000, len(segs))
            latencies.append(lat)
            last_segs, last_state = segs, state
            sent = i + 1
            if (i + 1) % 50 == 0 or i + 1 == n_chunks:
                logger.info(
                    "nemotron-offline: %s: STREAMING %d/%d chunks "
                    "elapsed=%.1fs speed=%.1fx asr=%s",
                    self.exp_id, i + 1, n_chunks,
                    time.time() - t_begin,
                    (i + 1) * (self.chunk_sec or DEFAULT_CHUNK_SEC)
                    / max(1e-6, time.time() - t_begin), self.asr_state)
            self.set_progress(
                stage="infer", chunks_sent=sent, chunks_total=n_chunks,
                elapsed_s=round(time.time() - t_begin, 1),
                speed=round(sent * (self.chunk_sec or DEFAULT_CHUNK_SEC) /
                            max(1e-6, time.time() - t_begin), 2),
                n_segments=len(last_segs),
                n_speakers=len({s["speaker"] for s in last_segs})
                if last_segs else 0,
                latency_ms_mean=round(statistics.fmean(latencies[-50:])
                                      * 1000, 0),
                freed=bool(state.get("freed")),
                **self._progress_asr(),
            )
            if sent % 50 == 0 or sent == n_chunks:
                self._checkpoint(last_segs, last_state, sent, n_chunks)
        wall = time.time() - t_begin
        self.inference_wall_sec = round(wall, 2)
        self.speedup_vs_realtime = round(
            n / SAMPLE_RATE / max(1e-6, wall), 2)
        self.latency_ms = {
            "min": round(min(latencies) * 1000, 1) if latencies else None,
            "mean": round(statistics.fmean(latencies) * 1000, 1)
            if latencies else None,
            "median": round(statistics.median(latencies) * 1000, 1)
            if latencies else None,
            "max": round(max(latencies) * 1000, 1) if latencies else None,
        }
        self._final_payload = (last_segs, last_state, latencies, audio_ms)

    def _run_offline(self, triton: TritonHTTP, audio_ms: int):
        """Весь файл одним вызовом (mode=offline): модель чанкует
        внутренне (буфер 30.4 s), сессия не создаётся, is_last не нужен."""
        t_begin = time.time()
        logger.info(
            "nemotron-offline: %s: OFFLINE REQ -> %s (samples=%d, %.1fs, "
            "~%d MB int16, один запрос на весь файл)",
            self.exp_id, self.triton_url, len(self._pcm),
            len(self._pcm) / SAMPLE_RATE,
            len(self._pcm) * 2 // (1024 * 1024))
        segs, state, _ = triton.infer(
            self._pcm.tolist(), self.model_session_id,
            is_first=False, is_last=False, t_start=0.0, mode="offline")
        wall = time.time() - t_begin
        logger.info(
            "nemotron-offline: %s: OFFLINE RESP segs=%d speakers=%d "
            "wall=%.2fs", self.exp_id, len(segs),
            len({s["speaker"] for s in segs}) if segs else 0, wall)
        self.inference_wall_sec = round(wall, 2)
        self.speedup_vs_realtime = round(
            self._pcm.size / SAMPLE_RATE / max(1e-6, wall), 2)
        self.latency_ms = {
            "min": round(wall * 1000, 1), "mean": round(wall * 1000, 1),
            "median": round(wall * 1000, 1), "max": round(wall * 1000, 1),
        }
        self.set_progress(
            stage="infer", chunks_sent=1, chunks_total=1,
            elapsed_s=round(wall, 1),
            speed=round(self._pcm.size / SAMPLE_RATE / max(1e-6, wall), 2),
            n_segments=len(segs),
            n_speakers=len({s["speaker"] for s in segs}) if segs else 0,
            **self._progress_asr())
        self._final_payload = (segs, state, [wall], audio_ms)

    def _employee_identity(self, segs_ms: list) -> dict:
        """P1: batch Speaker Verification (много-сегментная
        идентификация: bucketing + batch inference + агрегация профиля +
        consistency-gate; пороги STAGE7 0.65/0.45/0.10 без изменений).
        Fallback: P0 (один голосовой образец на спикера) при ошибке
        P1-движка или его выключении.

        Post-hoc: сегменты и ASR НЕ изменяются. НИКОГДА не бросает
        исключений: при любой ошибке — payload с error и UNKNOWN у
        всех спикеров (ошибки идентификации не роняют диаризацию)."""
        base: dict = {
            "version": 1,
            "enabled": EMPLOYEE_IDENTITY_ENABLED,
            "embedder_url": EMPLOYEE_EMBEDDER_URL,
            "speakers": {},
            "error": None,
        }
        if not EMPLOYEE_IDENTITY_ENABLED:
            base["reason"] = ("выключено: "
                              + ("модуль не импортирован: "
                                 + str(_EMP_IDENT_IMPORT_ERROR)
                                 if employee_identity is None else
                                 "NEMOTRON_EMPLOYEE_IDENTITY=0"))
            return base
        if self._pcm is None or not segs_ms:
            base["error"] = "нет аудио/сегментов для идентификации"
            return base

        # --- P1: batch SV (основной путь) ------------------------------
        # streaming (Online) -> накопительный no-flip движок;
        # offline -> одиночный batch SV. Оба дают version-2 контракт.
        if speaker_verification is not None \
                and speaker_verification.SPEAKER_VERIFICATION_ENABLED:
            try:
                if (self.mode == "streaming"
                        and speaker_verification.ONLINE_ENABLED):
                    out = speaker_verification.CumulativeIdentityEngine(
                        embedder_url=EMPLOYEE_EMBEDDER_URL,
                        pg_cfg=EMPLOYEE_PG_CFG).run(
                            self._pcm, segs_ms,
                            progress_cb=lambda d: self.set_progress(**d))
                else:
                    out = speaker_verification.SpeakerVerificationEngine(
                        embedder_url=EMPLOYEE_EMBEDDER_URL,
                        pg_cfg=EMPLOYEE_PG_CFG).run(
                            self._pcm, segs_ms,
                            progress_cb=lambda d: self.set_progress(**d))
                # защита: payload должен покрывать ВСЕ локальные
                # speaker_id (иначе UI потеряет имена)
                want = {str(s["speaker_id"]) for s in segs_ms}
                got = out.get("speakers") if isinstance(out, dict) else None
                if (isinstance(got, dict)
                        and want.issubset(got.keys())
                        and out.get("error") is None):
                    return out
                logger.warning(
                    "nemotron-offline: %s: speaker_verification: "
                    "неполный payload (error=%r, speakers=%s/%s) -> "
                    "P0 fallback",
                    self.exp_id,
                    out.get("error") if isinstance(out, dict) else None,
                    len(got) if isinstance(got, dict) else 0, len(want))
            except Exception as e:  # noqa: BLE001
                logger.warning(
                    "nemotron-offline: %s: speaker_verification: %s "
                    "-> P0 fallback", self.exp_id, e)

        # --- Fallback: P0 (исходный путь, без изменений) ---------------
        if employee_identity is None:
            base["error"] = ("speaker_verification: "
                             + str(_SV_IMPORT_ERROR)
                             + "; employee_identity: "
                             + str(_EMP_IDENT_IMPORT_ERROR))
            return base
        try:
            out = employee_identity.EmployeeIdentityEngine(
                embedder_url=EMPLOYEE_EMBEDDER_URL,
                pg_cfg=EMPLOYEE_PG_CFG).run(self._pcm, segs_ms)
            if speaker_verification is not None:
                out = dict(out)
                out["fallback"] = "P0"
            return out
        except Exception as e:  # noqa: BLE001
            logger.warning(
                "nemotron-offline: %s: employee_identity: %s",
                self.exp_id, e)
            base["error"] = f"{type(e).__name__}: {e}"
            return base

    def _checkpoint(self, segs, state, sent, total):
        try:
            _atomic_write_text(
                self.dir_ / "diarization_partial.json",
                json.dumps({
                    "exp_id": self.exp_id,
                    "session_id": self.model_session_id,
                    "mode": self.mode,
                    "chunks": f"{sent}/{total}",
                    "at": _now_iso(),
                    "final_state": state,
                    "segments": [_ms_to_seg(s) for s in segs],
                }, ensure_ascii=False, indent=1))
        except Exception as e:  # noqa: BLE001
            logger.warning("nemotron-offline: checkpoint failed: %s", e)

    def _finalize(self):
        """Сборка результата: сегменты + статистика + АТРИБУЦИЯ слов ASR
        к спикерам (та же функция, что в /diarization-test) + unified-
        отчёт в том же формате. Все артефакты — атомарно на диск."""
        self.set_progress(stage="finalize")
        last_segs, last_state, latencies, audio_ms = self._final_payload
        segs_ms = [_ms_to_seg(s) for s in last_segs]
        validations = validate_segments(segs_ms, audio_ms)
        stats = compute_stats(segs_ms, audio_ms)
        for r in stats["speakers"]:
            r["overlaps"] = validations["per_speaker_overlaps"].get(
                r["speaker_id"], 0)
        self.n_speakers = stats["n_speakers"]
        self.n_segments = stats["n_segments"]
        self.total_speech_ms = stats["total_speech_ms"]
        self.state = "done"
        self.finished_at = _now_iso()
        up = self.upload or {}

        # --- ASR: слова + атрибуция к спикерам. Для Nemotron —
        # трёхуровневое выравнивание speaker_alignment (L1 EXACT_OVERLAP /
        # L2 TEMPORAL_TOLERANCE / L3 CONTEXT_RECOVERY; per-word method+reason;
        # 1-based спикеры, 0=UNKNOWN; AMBIGUOUS/UNKNOWN без принудительных
        # назначений). Aварийный режим: env NEMOTRON_USE_OLD_ALIGNMENT=1 —
        # старый _attribute_words_nemotron (40ms).
        # diarization_test._attribute_words (50%) НЕ меняется — он остаётся
        # для /diarization-test. Исходные таймстемпы ASR НЕ изменяются
        # (абс. ms от начала файла); сдвигов шкалы нет — и сегменты, и слова
        # от 0.
        raw_words = list(self._asr_words) if self.asr_state == "done" else []
        if USE_NEW_ALIGNMENT:
            _ar = speaker_alignment.align_words(raw_words, segs_ms)
            attributed = _ar.words
            self.alignment_stats = _ar.diagnostics
            self.alignment_problems = _ar.problems
        else:
            attributed = _attribute_words_nemotron(raw_words, segs_ms)
            self.alignment_stats = None
            self.alignment_problems = None
        self.n_asr_words = len(attributed)
        self.n_asr_words_attributed = sum(
            1 for w in attributed if w["speaker_id"] > 0)

        # --- P0: идентификация сотрудников (post-hoc; никогда не падает)
        self.employee_identity = self._employee_identity(segs_ms)

        # --- unified payload: ТОТ ЖЕ формат, что у /diarization-test
        # (_unified_payload): speakers/transcript/diarization_segments/asr.
        spk_map = {}
        for x in segs_ms:
            e = spk_map.setdefault(
                x["speaker_id"], {"total_speech_ms": 0, "segments": 0})
            e["total_speech_ms"] += x["end_ms"] - x["start_ms"]
            e["segments"] += 1
        speakers = [{"speaker_id": k, **v,
                     "words": sum(1 for w in attributed
                                  if w["speaker_id"] == k)}
                    for k, v in sorted(spk_map.items())]
        unified = {
            "audio_file": self.filename,
            "duration_ms": audio_ms,
            "session_id": self.exp_id,
            "model_diarization": MODEL_NAME,
            "model_asr": ASR_MODEL_ONLINE,
            "sample_rate": SAMPLE_RATE,
            "state": self.state,
            "mode": self.mode,
            "chunk_sec": self.chunk_sec,
            "speakers": speakers,
            "transcript": attributed,
            "diarization_segments": segs_ms,
            "asr": self._asr_status(),
            "asr_words_total": self.n_asr_words,
            "asr_words_attributed": self.n_asr_words_attributed,
            # Диагностика 3-уровневого выравнивания (by_method-разбивка
            # EXACT_OVERLAP/TEMPORAL_TOLERANCE/CONTEXT_RECOVERY/AMBIGUOUS/
            # UNKNOWN) — UI показывает, почему конкретные слова остались
            # без спикера (аудит 2026-11-25: в offline unified.json этого
            # не было, хотя per-word method/reason присутствовали).
            "alignment_stats": self.alignment_stats,
            "alignment_module": (
                "stats_service.speaker_alignment" if USE_NEW_ALIGNMENT else
                "nemotron_offline._attribute_words_nemotron"),
            # P0 (2026-11-26): идентификация сотрудников по голосу —
            # per-speaker статус/имя/score; старые потребители не ломаются
            # (только новый ключ).
            "employee_identity": self.employee_identity,
        }

        # persist
        _atomic_write_text(
            self.dir_ / "diarization.json",
            json.dumps({
                "exp_id": self.exp_id,
                "session_id": self.model_session_id,
                "filename": self.filename,
                "format": self.fmt,
                "model": MODEL_NAME,
                "mode": self.mode,
                "chunk_sec": self.chunk_sec,
                "triton_url": self.triton_url,
                "audio": "prepared.wav",
                "original": f"original{self.ext}",
                "audio_ms": audio_ms,
                "duration_ms": audio_ms,
                "sha256_original": up.get("sha256_original"),
                "sha256_prepared": up.get("sha256_prepared"),
                "final_state": last_state,
                "segments": segs_ms,
                "stats": stats,
                "asr": self._asr_status(),
                "alignment": {
                    "module": ("stats_service.speaker_alignment"
                               if USE_NEW_ALIGNMENT else
                               "nemotron_offline._attribute_words_nemotron"),
                    "stats": self.alignment_stats,
                },
            }, ensure_ascii=False, indent=1))
        write_csv_files(self.dir_, segs_ms, stats)
        _atomic_write_text(
            self.dir_ / "asr_words.json",
            json.dumps({
                "exp_id": self.exp_id,
                "model_asr": ASR_MODEL_ONLINE,
                "triton_url": ASR_TRITON_URL,
                "state": self.asr_state,
                "error": self.asr_error,
                "n_words": len(raw_words),
                "note": "Абсолютные mс от начала файла (prepared.wav); "
                        "исходные таймстемпы ASR без изменений.",
                "words": [
                    {"start_ms": int(w.start_ms), "end_ms": int(w.end_ms),
                     "word": w.word, "confidence": round(float(w.confidence), 3)}
                    for w in raw_words
                ],
            }, ensure_ascii=False, indent=1))
        if USE_NEW_ALIGNMENT:
            attribution_note = (
                "3-уровневое выравнивание: L1 EXACT_OVERLAP (суммарное "
                "пересечение; margin между спикерами >= 20ms, иначе "
                "AMBIGUOUS); L2 TEMPORAL_TOLERANCE (адаптивный допуск "
                "80ms + 0.3*длина слова, потолок 350ms, +150ms continuity "
                "у того же спикера; «ничья» по зазору -> AMBIGUOUS); "
                "L3 CONTEXT_RECOVERY (слово в гэпе между словами одного "
                "спикера, без чужих сегментов, <=1500ms до его сегмента); "
                "иначе UNKNOWN; per-word method+reason; принудительных "
                "назначений нет; алгоритм — "
                "stats_service.speaker_alignment; спикеры модели "
                "0-based -> 1-based (+1)")
        else:
            attribution_note = (
                "любое положительное пересечение (сумма по сегментам "
                "спикера), максимум суммарного пересечения побеждает; "
                "иначе граничное совпадение (допуск 40 ms); иначе UNKNOWN "
                "(speaker_id=0); алгоритм — "
                "nemotron_offline._attribute_words_nemotron; спикеры "
                "модели 0-based -> 1-based (+1)")
        _atomic_write_text(
            self.dir_ / "transcript_attributed.json",
            json.dumps({
                "exp_id": self.exp_id,
                "model_diarization": MODEL_NAME,
                "model_asr": ASR_MODEL_ONLINE,
                "attribution": attribution_note,
                "asr_state": self.asr_state,
                "asr_error": self.asr_error,
                "n_words": len(attributed),
                "n_attributed": self.n_asr_words_attributed,
                "alignment_stats": self.alignment_stats,
                "words": attributed,
            }, ensure_ascii=False, indent=1))
        if self.alignment_problems is not None:
            # проблемные интервалы (AMBIGUOUS/UNKNOWN) с ближайшими
            # сегментами — для разбора причин и отчётов
            _atomic_write_text(
                self.dir_ / "problem_intervals.json",
                json.dumps({
                    "exp_id": self.exp_id,
                    "note": "Слова без честного назначения (AMBIGUOUS/"
                            "UNKNOWN) с 3 ближайшими сегментами. "
                            "UNKNOWN не «закрывается» принудительными "
                            "назначениями.",
                    "count": len(self.alignment_problems),
                    "problems": self.alignment_problems,
                }, ensure_ascii=False, indent=1))
        _atomic_write_text(
            self.dir_ / "unified.json",
            json.dumps(unified, ensure_ascii=False, indent=1))
        if _unified_txt_from is not None:
            _atomic_write_text(self.dir_ / "unified.txt",
                               _unified_txt_from(unified))
        _atomic_write_text(
            self.dir_ / "experiment.json",
            json.dumps({
                "exp_id": self.exp_id,
                "model": MODEL_NAME,
                "mode": self.mode,
                "session_id": self.model_session_id,
                "chunk_sec": self.chunk_sec,
                "triton_url": self.triton_url,
                "asr_triton_url": ASR_TRITON_URL,
                "filename": self.filename,
                "format": self.fmt,
                "duration_ms": audio_ms,
                "sha256_original": up.get("sha256_original"),
                "sha256_prepared": up.get("sha256_prepared"),
                "state": self.state,
                "error": self.error,
                "created_at": self.created_at,
                "run_started_at": self.run_started_at,
                "finished_at": self.finished_at,
                "n_chunks_sent": len(latencies),
                "inference_wall_sec": self.inference_wall_sec,
                "speedup_vs_realtime": self.speedup_vs_realtime,
                "latency_ms": self.latency_ms,
                "final_state": last_state,
                "stats": stats,
                "validations": validations,
                "asr_state": self.asr_state,
                "asr_error": self.asr_error,
                "asr_started_at": self.asr_started_at,
                "asr_finished_at": self.asr_finished_at,
                "cancel_reason": self.cancel_reason,
                "n_asr_words": self.n_asr_words,
                "n_asr_words_attributed": self.n_asr_words_attributed,
                "alignment_stats": self.alignment_stats,
                "employee_identity": self.employee_identity,
                "upload": up,
            }, ensure_ascii=False, indent=1))
        _atomic_write_text(
            self.dir_ / "timeline.html",
            build_timeline_html(self.exp_id, audio_ms, stats["speakers"],
                                segs_ms, self.model_session_id))
        _atomic_write_text(
            self.dir_ / "report.md",
            build_report_md(self, stats, validations, last_state, unified))
        self._pcm = None  # освобождаем память
        self.set_progress(stage="done")
        logger.info(
            "nemotron-offline: %s DONE spks=%d segs=%d speech=%.1fs "
            "asr=%s words=%d attributed=%d",
            self.exp_id, self.n_speakers, self.n_segments,
            self.total_speech_ms / 1000, self.asr_state,
            self.n_asr_words, self.n_asr_words_attributed)

    def _finish(self, state: str, error: Optional[str]):
        self.state = state
        self.error = error
        self.finished_at = _now_iso()
        # ASR-ветка помечается «cancelled» ТОЛЬКО при отмене пользователем
        # (cancel_event). При ошибке Nemotron-ветки ASR (отдельный gRPC-
        # контейнер triton-asr) НЕ отменяется — _fail() дожидается её
        # завершения, чтобы результат (asr_state/asr_words) сохранить.
        if self.cancel_event.is_set() and \
                self.asr_state in ("running", "idle"):
            self.asr_state = "cancelled"
            reason = self.cancel_reason or "(причина не зафиксирована)"
            self.asr_error = f"остановлена вместе с прогоном: {reason}"
        self.set_progress(stage=state, error=error,
                          asr_state=self.asr_state, asr_error=self.asr_error)

    def _fail(self, error: str):
        """Ошибка прогона — ТОЛЬКО локальная очистка этой сессии:
        (1) освободить состояние Nemotron-модели (если открыто,
        streaming-режим), (2) дождаться завершения НЕЗАВИСИМОЙ ASR-ветки
        (отдельный gRPC-контейнер triton-asr) и сохранить её результат,
        (3) persist состояния (в т.ч. asr_state/asr_words).

        Политика ошибок (фикс 2026-11-18, инцидент с OOM-киллом):
        cancel_event НЕ устанавливаем — его сёт только отмена
        пользователем (api_cancel). Ошибка одной ветки не отменяет
        другую и НИКАКИХ инфраструктурных действий (load/unload/restart
        моделей, перезапуск Triton) не выполняет: HTTP/модельные ошибки
        не должны касаться остальной инфраструктуры."""
        # Аудит: если пользователь УЖЕ отменил прогон (гонка cancel+error),
        # его причину не перетираем — она первична.
        if not (self.cancel_reason or "").startswith("отмена пользователем"):
            self.cancel_reason = f"error: {error[:300]}"
        logger.warning(
            "nemotron-offline: %s: ERROR (worker): %s — локальная очистка "
            "(release model state + дождаться ASR); cancel_event не трогаем",
            self.exp_id, self.cancel_reason)
        if self.mode == "streaming" and \
                self.progress.get("chunks_sent", 0) > 0:
            try:
                triton = TritonHTTP(self.triton_url)
                sent = int(self.progress.get("chunks_sent", 0))
                self._close_model_state(triton, sent, "error")
            except Exception as e:  # noqa: BLE001
                logger.warning("nemotron-offline: %s: release on fail: %s",
                               self.exp_id, e)
        # ASR-ветка живёт на отдельном Triton (triton-asr) и не зависит
        # от ошибки Nemotron-ветки: доводим её до результата, чтобы
        # experiment.json сохранил asr_state/asr_words (декоплинг).
        if self._asr_thread is not None and \
                not self.cancel_event.is_set():
            try:
                self._wait_asr(int(self.progress.get("audio_ms", 0) or 0))
            except Exception as e:  # noqa: BLE001
                logger.warning("nemotron-offline: %s: wait-asr on fail: %s",
                               self.exp_id, e)
        self._finish("error", error)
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
                    "mode": self.mode,
                    "session_id": self.model_session_id,
                    "chunk_sec": self.chunk_sec,
                    "triton_url": self.triton_url,
                    "asr_triton_url": ASR_TRITON_URL,
                    "filename": self.filename, "format": self.fmt,
                    "state": self.state, "error": error,
                    "created_at": self.created_at,
                    "run_started_at": self.run_started_at,
                    "finished_at": self.finished_at,
                    "asr_state": self.asr_state,
                    "asr_error": self.asr_error,
                    "asr_started_at": self.asr_started_at,
                    "asr_finished_at": self.asr_finished_at,
                    "cancel_reason": self.cancel_reason,
                    "progress": dict(self.progress),
                    "upload": self.upload,
                }, ensure_ascii=False, indent=1))
        except Exception as e:  # noqa: BLE001
            logger.warning("nemotron-offline: fail-persist: %s", e)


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
# Артефакты: timeline.html и report.md (самодостаточные файлы эксперимента)
# ---------------------------------------------------------------------------

def build_timeline_html(exp_id: str, window_ms: int, speakers: list,
                        segs_ms: list, session_id: str) -> str:
    """Статичный timeline (как у bench): per-speaker lanes, абсолютные
    позиции ОТ НАЧАЛА ФАЙЛА, tooltips, <audio> + playhead."""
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
    audio_url = f"/nemotron-offline/api/experiments/{exp_id}/audio/wav"
    return f"""<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<title>Nemotron Offline Diarization — {exp_id}</title>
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
  <h1>Nemotron Offline Diarization — {session_id}</h1>
  <div class="muted">Файл: {exp_id} ({_ms_fmt(window_ms)} от начала файла),
    {len(speakers)} спикеров, {len(segs_ms)} сегментов. Клик по блоку —
    перемотка. Таймстемпы — от начала загруженного файла.</div>
  <div class="tl">
    <div class="ruler" id="ruler"></div>
    <div id="ph"></div>
    {''.join(rows)}
  </div>
  <audio id="pl" controls preload="metadata" src="{audio_url}"></audio>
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


def build_report_md(exp: "OfflineExperiment", stats: dict, validations: dict,
                    final_state: dict, unified: dict = None) -> str:
    """Отчёт эксперимента (report.md): файл, параметры, результат, по спикерам,
    ASR-транскрипция и атрибуция, валидации, тайминги."""
    up = exp.upload or {}
    oi = up.get("original_info") or {}
    dur_ms = up.get("duration_ms") or 0
    lat = exp.latency_ms or {}
    lines = [
        f"# Nemotron Offline Diarization — {exp.exp_id}",
        "",
        f"- **Модель:** `{MODEL_NAME}` (Triton `{exp.triton_url}`, HTTP, без gRPC)",
        f"- **Режим:** `{exp.mode}`"
        + (f", chunk: {exp.chunk_sec} s" if exp.mode == "streaming"
           else " (весь файл одним вызовом)"),
        f"- **session_id модели:** `{exp.model_session_id}`",
        f"- **Создан:** {exp.created_at}, **прогон:** "
        f"{exp.run_started_at or '—'} → {exp.finished_at or '—'}",
        "",
        "## Файл (загружен с PC; без S3/магазина/окна)",
        f"- имя: `{exp.filename}` (формат: {exp.fmt}, "
        f"{(up.get('size_bytes') or 0) / 1048576:.1f} МБ)",
        f"- исходные параметры: {oi.get('channels', '?')} ch, "
        f"{oi.get('sample_rate', '?')} Hz, "
        f"{oi.get('sample_width_bytes', '?')} байт/сэмпл",
        f"- конвертация: 16 kHz mono PCM16 "
        f"(resampled={oi.get('resampled', False)}, "
        f"mixed_to_mono={oi.get('mixed_to_mono', False)}, "
        f"{oi.get('decode', 'wave module')})",
        f"- длительность: {dur_ms / 1000:.2f} s "
        f"({dur_ms} ms; prepared.wav: {dur_ms // 1000 * 1000} ms сетки 16 kHz)",
        f"- SHA256 original: `{up.get('sha256_original', '—')}`",
        f"- SHA256 prepared: `{up.get('sha256_prepared', '—')}`",
        "",
        "## Результат (таймстемпы — от начала файла)",
        f"- спикеров: **{stats['n_speakers']}** "
        f"(id: {', '.join(map(str, stats['speaker_ids'])) or '—'})",
        f"- сегментов: **{stats['n_segments']}**",
        f"- речь: **{stats['total_speech_ms'] / 1000:.1f} s** "
        f"({stats['speech_share_of_window_pct']}% файла), "
        f"тишина {stats['silence_share_of_window_pct']}%",
        f"- средний/медианный сегмент: "
        f"{(stats['mean_seg_ms'] or 0) / 1000:.2f} / "
        f"{(stats['median_seg_ms'] or 0) / 1000:.2f} s; "
        f"коротких (<0.3 s): {stats['short_lt_03s']}",
        f"- скорость: **{exp.speedup_vs_realtime}× realtime**, "
        f"wall {exp.inference_wall_sec} s",
        f"- латенция чанка, ms: min {lat.get('min')} / mean {lat.get('mean')} / "
        f"median {lat.get('median')} / max {lat.get('max')}",
        f"- final_state модели: `{json.dumps(final_state, ensure_ascii=False)[:200]}`",
        "",
        "## По спикерам",
        "| spk | сегм. | речь, s | % файла | % речи | first | last | "
        "mean, s | median, s | <0.3 s | overlaps |",
        "|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for r in stats["speakers"]:
        lines.append(
            f"| {r['speaker_id']} | {r['n_segments']} | "
            f"{r['total_speech_ms'] / 1000:.1f} | "
            f"{r['share_of_window_pct']}% | {r['share_of_labeled_pct']}% | "
            f"{_ms_fmt(r['first_ms'])} | {_ms_fmt(r['last_ms'])} | "
            f"{r['mean_seg_ms'] / 1000:.2f} | {r['median_seg_ms'] / 1000:.2f} | "
            f"{r['short_lt_03s']} | {r['overlaps']} |")
    # P0 (2026-11-26): идентификация сотрудников (post-hoc enrichment)
    ei = (unified or {}).get("employee_identity")
    if ei is not None:
        lines += ["", "## Идентификация сотрудников (P0, post-hoc)",
                  f"- embedder: `{ei.get('embedder_url')}` "
                  f"(WavLM-Large + ECAPA-TDNN, GPU 1)"]
        th = (ei.get("references") or {}).get("thresholds") or {}
        if th:
            lines.append(
                f"- пороги STAGE7: T_HIGH={th.get('t_high')} / "
                f"T_LOW={th.get('t_low')} / margin>={th.get('margin_min')}")
        if ei.get("error"):
            lines.append(f"- **ошибка шага:** {ei['error']} "
                         "(все спикеры UNKNOWN, диаризация не пострадала)")
        spks = ei.get("speakers") or {}
        if spks:
            lines += ["", "| spk | статус | сотрудник | score1 | "
                      "2-й кандидат | margin | причина |",
                      "|---|---|---|---|---|---|---|"]
            for sid in sorted(spks, key=lambda x: int(x)):
                r = spks[sid]
                name = (r.get("employee_name")
                        or "—" + (" (" + r["employee_key"] + ")"
                                  if r.get("employee_key") else ""))
                c2 = r.get("candidate2") or {}
                c2s = (f"{c2.get('employee_name')} ({c2.get('score')})"
                       if c2 else "—")
                lines.append(
                    f"| {sid} | `{r.get('status')}` | {name} | "
                    f"{r.get('score1') if r.get('score1') is not None else '—'}"
                    f" | {c2s} | "
                    f"{r.get('margin') if r.get('margin') is not None else '—'}"
                    f" | {r.get('reason') or '—'} |")
        sm = ei.get("summary") or {}
        if sm:
            lines.append(
                f"- итог: {sm.get('n_employee_match', 0)} EMPLOYEE_MATCH, "
                f"{sm.get('n_ambiguous', 0)} AMBIGUOUS, "
                f"{sm.get('n_unknown', 0)} UNKNOWN, "
                f"{sm.get('n_no_match', 0)} NO_MATCH, "
                f"{sm.get('n_insufficient_audio', 0)} INSUFFICIENT_AUDIO; "
                f"embedder-запросы: {sm.get('embedder_requests', 0)}, "
                f"шаг: {sm.get('elapsed_sec', 0)} s")
    asr_st = (unified or {}).get("asr") or {"state": exp.asr_state,
                                            "error": exp.asr_error}
    asr_note = {
        "done": "word-level таймстемпы — абсолютные мс от начала файла "
                "(без сдвигов); слова не потеряны и не изменены",
        "error": f"ошибка: {asr_st.get('error') or '—'} (текст НЕ "
                 f"подменяется догадками)",
        "cancelled": "ветка остановлена вместе с прогоном",
        "missing": "эксперимент создан до добавления ASR-ветки — "
                   "транскрипции нет",
        "idle": "ASR не запускалась",
    }
    lines += [
        "",
        "## ASR (word-level, тот же контур, что в /diarization-test)",
        f"- модель: `{ASR_MODEL_ONLINE}` (Triton `{ASR_TRITON_URL}`, gRPC, "
        f"без изменений модели и её конфигурации)",
        f"- состояние: **{asr_st.get('state', '—')}** — {asr_note.get(
            str(asr_st.get('state')), '—')}",
        f"- распознано слов: **{exp.n_asr_words if exp.n_asr_words is not None else '—'}**",
        f"- привязано к спикеру: **{exp.n_asr_words_attributed if exp.n_asr_words_attributed is not None else '—'}**",
    ]
    if exp.alignment_stats:
        # трёхуровневое выравнивание (2026-11-20): по методам + проблемы
        d = exp.alignment_stats
        bm = d.get("by_method") or {}
        lines += [
            f"- выравнивание `speaker_alignment` (3 уровня): "
            f"EXACT_OVERLAP={bm.get('EXACT_OVERLAP', 0)}, "
            f"TEMPORAL_TOLERANCE={bm.get('TEMPORAL_TOLERANCE', 0)}, "
            f"CONTEXT_RECOVERY={bm.get('CONTEXT_RECOVERY', 0)}, "
            f"AMBIGUOUS={bm.get('AMBIGUOUS', 0)}, "
            f"UNKNOWN={bm.get('UNKNOWN', 0)}",
            f"- coverage: только L1 (до) = {d.get('l1_only_pct', '—')}%, "
            f"с допуском и контекстом (после) = {d.get('assigned_pct', '—')}%",
            f"- проблемные интервалы: "
            f"{len(exp.alignment_problems or [])} "
            f"(`problem_intervals.json`)",
            "- алгоритм: `stats_service.speaker_alignment` "
            "(L1 суммарное пересечение + margin; L2 адаптивный допуск; "
            "L3 контекстное восстановление; AMBIGUOUS/UNKNOWN — без "
            "принудительных назначений; спикеры 1-based, 0=UNKNOWN; "
            "спикеры модели 0-based переведены через +1)",
        ]
    else:
        lines += [
            "- атрибуция: `nemotron_offline._attribute_words_nemotron` "
            "(любое положительное пересечение; сумма по сегментам "
            "спикера; максимум побеждает; иначе граничный допуск 40 ms; "
            "иначе UNKNOWN; спикеры 1-based, 0=UNKNOWN; спикеры модели "
            "0-based переведены через +1)",
        ]
    lines += [
        "",
        "## Валидации",
        f"- сегментов: {validations['n_segments']}, "
        f"негативные start: {not validations['no_negative_starts']}, "
        f"вне файла: {not validations['within_audio']}, "
        f"не отсортированы: {not validations['sorted']}, "
        f"нулевые/отрицательные: {not validations['positive_duration']}",
        f"- пересечения между спикерами: {validations['cross_speaker_overlaps']}",
        "",
        "## Файлы эксперимента",
        "- `original" + exp.ext + "` — исходный файл (как загружен)",
        "- `prepared.wav` — 16 kHz mono PCM16 (вход модели и ASR)",
        "- `diarization.json` / `diarization.csv` — сегменты",
        "- `speaker_statistics.csv` — статистика по спикерам",
        "- `asr_words.json` — сырые слова ASR (абс. мс от начала файла)",
        "- `transcript_attributed.json` — слова с привязкой к спикеру",
        "- `unified.json` / `unified.txt` — единый отчёт (формат "
        "/diarization-test: сегменты + транскрипт + спикеры + ASR)",
        "- `timeline.html` — статичный таймлайн (самодостаточный)",
        "- `upload.json` / `experiment.json` / `progress.json` — метаданные",
        "",
        "Сравнимость: тот же файл можно загрузить в /diarization-test — "
        "конвертация WAV-входа идентична (SHA256 prepared совпадает).",
        "",
    ]
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Реестр экспериментов (память + rehydrate с диска)
# ---------------------------------------------------------------------------

REGISTRY: dict = {}
_registry_lock = threading.Lock()
_registry_loaded = False


def _scan_experiment_dirs():
    """Эксперимент = подкаталог OFFLINE_ROOT с upload.json."""
    if not OFFLINE_ROOT.exists():
        return []
    return [d for d in sorted(OFFLINE_ROOT.iterdir())
            if d.is_dir() and (d / "upload.json").exists()]


def _rehydrate_exp(d: Path) -> Optional[OfflineExperiment]:
    try:
        up = json.loads((d / "upload.json").read_text(encoding="utf-8"))
    except Exception as e:  # noqa: BLE001
        logger.warning("nemotron-offline: skip %s (upload.json): %s",
                       d.name, e)
        return None
    exp = OfflineExperiment(
        exp_id=d.name,
        filename=up.get("filename", d.name),
        fmt=up.get("format", "wav"),
        dir_=d,
    )
    exp.upload = up
    exp.chunk_sec = up.get("chunk_sec")
    exp.mode = up.get("mode")
    exp.state = "uploaded"
    ep = d / "experiment.json"
    if ep.exists():
        try:
            m = json.loads(ep.read_text(encoding="utf-8"))
            exp.state = m.get("state", "error")
            exp.error = m.get("error")
            exp.created_at = m.get("created_at", exp.created_at)
            exp.run_started_at = m.get("run_started_at")
            exp.finished_at = m.get("finished_at")
            exp.chunk_sec = m.get("chunk_sec", exp.chunk_sec)
            exp.mode = m.get("mode", exp.mode)
            exp.inference_wall_sec = m.get("inference_wall_sec")
            exp.speedup_vs_realtime = m.get("speedup_vs_realtime")
            exp.latency_ms = m.get("latency_ms")
            st = m.get("stats") or {}
            exp.n_speakers = st.get("n_speakers")
            exp.n_segments = st.get("n_segments")
            exp.total_speech_ms = st.get("total_speech_ms")
            # ASR-состояние (2026-11-18): восстанавливается с диска —
            # после рестарта сервиса транскрипция открывается БЕЗ
            # повторного запуска ASR/диаризации.
            exp.asr_state = m.get("asr_state",
                                   "missing" if exp.state == "done"
                                   else "idle")
            exp.asr_error = m.get("asr_error")
            exp.asr_started_at = m.get("asr_started_at")
            exp.asr_finished_at = m.get("asr_finished_at")
            exp.n_asr_words = m.get("n_asr_words")
            exp.n_asr_words_attributed = m.get("n_asr_words_attributed")
            # выравнивание (2026-11-20): stats — из experiment.json;
            # проблемные интервалы — из problem_intervals.json (отдельно,
            # чтобы не раздувать experiment.json)
            exp.alignment_stats = m.get("alignment_stats")
            pi = d / "problem_intervals.json"
            if pi.exists():
                try:
                    exp.alignment_problems = json.loads(
                        pi.read_text(encoding="utf-8")).get("problems")
                except Exception as e:  # noqa: BLE001
                    logger.warning("nemotron-offline: %s: "
                                   "problem_intervals.json: %s", d.name, e)
        except Exception as e:  # noqa: BLE001
            logger.warning("nemotron-offline: %s: experiment.json: %s",
                           d.name, e)
    # 'running' без experiment.json — прервано перезапуском сервиса
    if exp.state == "running":
        exp.state = "error"
        exp.error = exp.error or "прервано перезапуском сервиса"
    # Атрибутированные слова с диска (только для завершённых прогонов;
    # для старых экспериментов до 2026-11-18 файла нет — asr_state
    # остаётся 'missing', страница показывает явный статус «нет ASR»).
    if exp.state == "done":
        ta = d / "transcript_attributed.json"
        if ta.exists():
            try:
                m = json.loads(ta.read_text(encoding="utf-8"))
                exp._attributed_disk = m.get("words", [])
                if exp.asr_state in ("missing", "idle"):
                    exp.asr_state = "done"
                if exp.n_asr_words is None:
                    exp.n_asr_words = m.get("n_words")
                if exp.n_asr_words_attributed is None:
                    exp.n_asr_words_attributed = m.get("n_attributed")
            except Exception as e:  # noqa: BLE001
                logger.warning("nemotron-offline: %s: "
                               "transcript_attributed.json: %s", d.name, e)
    return exp


def load_registry(force: bool = False):
    global _registry_loaded
    with _registry_lock:
        if _registry_loaded and not force:
            return
        REGISTRY.clear()
        for d in _scan_experiment_dirs():
            e = _rehydrate_exp(d)
            if e:
                REGISTRY[e.exp_id] = e
        _registry_loaded = True
        logger.info("nemotron-offline: registry: %d experiments",
                    len(REGISTRY))


def get_exp(exp_id: str) -> Optional[OfflineExperiment]:
    load_registry()
    with _registry_lock:
        return REGISTRY.get(exp_id)


def _attributed_words(exp: OfflineExperiment, result: Optional[dict]):
    """Word-level транскрипт (слова + speaker_id) для страницы.

    Источник в приоритете:
      1) память (живой эксперимент: сырые AsrWord + сегменты ->
         атрибуция _attribute_words_nemotron, 1-based, 0=UNKNOWN);
      2) диск (rehydrate: transcript_attributed.json, сохранено при
         finalize — после рестарта сервиса ASR повторно НЕ запускается).
    Возвращает (words|None, source|None).
    """
    segs = (result or {}).get("segments") or []
    if exp._asr_words:
        try:
            if USE_NEW_ALIGNMENT:
                return speaker_alignment.attribute(
                    exp._asr_words, segs), "memory"
            return _attribute_words_nemotron(exp._asr_words, segs), "memory"
        except Exception as e:  # noqa: BLE001
            logger.warning("nemotron-offline: %s: live attribution: %s",
                           exp.exp_id, e)
    if exp._attributed_disk:
        return exp._attributed_disk, "disk"
    return None, None


def _public_status(exp: OfflineExperiment) -> dict:
    """JSON-вид эксперимента для страницы."""
    result = None
    dp = exp.dir_ / "diarization.json"
    if dp.exists():
        try:
            result = json.loads(dp.read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001
            result = None
    files = []
    if exp.dir_.exists():
        for f in sorted(exp.dir_.iterdir()):
            if f.is_file() and not f.name.endswith(".tmp"):
                files.append(f.name)
    transcript, tr_source = _attributed_words(exp, result)
    return {
        "id": exp.exp_id,
        "state": exp.state,
        "error": exp.error,
        "filename": exp.filename,
        "format": exp.fmt,
        "mode": exp.mode,
        "chunk_sec": exp.chunk_sec,
        "session_id": exp.model_session_id,
        "triton_url": exp.triton_url,
        "created_at": exp.created_at,
        "run_started_at": exp.run_started_at,
        "finished_at": exp.finished_at,
        "progress": dict(exp.progress),
        "upload": exp.upload,
        "result": result,
        "asr": exp._asr_status(),
        "transcript": transcript,
        "transcript_source": tr_source,
        "n_asr_words": exp.n_asr_words,
        "n_asr_words_attributed": exp.n_asr_words_attributed,
        "files": files,
    }


def _create_experiment(data: bytes, filename: str, fmt: str) -> OfflineExperiment:
    """Общая часть upload/repeat: каталог, файлы, upload.json.
    Декод сначала: при ошибке декода не остаётся «голого» эксперимента."""
    pcm, info = _decode_upload(data, fmt)
    if info["duration_ms"] > MAX_DURATION_SEC * 1000:
        raise HTTPException(
            400, f"длительность {info['duration_ms'] / 1000:.0f} s превышает "
                 f"лимит {MAX_DURATION_SEC} s")
    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    load_registry()  # вне _registry_lock (load_registry сама берёт лок)
    with _registry_lock:
        exp_id = f"{ts}_{uuid.uuid4().hex[:8]}"
        while exp_id in REGISTRY:
            exp_id = f"{ts}_{uuid.uuid4().hex[:8]}"
        exp = OfflineExperiment(exp_id=exp_id, filename=filename, fmt=fmt)
        REGISTRY[exp_id] = exp
    exp.dir_.mkdir(parents=True, exist_ok=True)
    ext = os.path.splitext(filename)[1].lower()
    (exp.dir_ / f"original{ext}").write_bytes(data)
    write_wav(exp.dir_ / "prepared.wav", pcm)
    exp.upload = {
        "filename": filename,
        "format": fmt,
        "size_bytes": len(data),
        "sha256_original": _sha256(data),
        "sha256_prepared": _sha256(_pcm_to_wav_bytes(pcm)),
        "original_info": info,
        "duration_ms": info["duration_ms"],
        "created_at": _now_iso(),
    }
    _atomic_write_text(exp.dir_ / "upload.json",
                       json.dumps(exp.upload, ensure_ascii=False, indent=1))
    exp.set_progress(stage="uploaded", audio_ms=info["duration_ms"])
    logger.info("nemotron-offline: created %s (%s, %.2f s, %s)",
                exp_id, filename, info["duration_ms"] / 1000, fmt)
    return exp


# ---------------------------------------------------------------------------
# Страница и API
# ---------------------------------------------------------------------------

def page() -> HTMLResponse:
    """Страница стенда. `Cache-Control: no-store` — страница динамическая
    (режимы/лимиты/эксперименты меняются при каждом деплое); без no-store
    пользователь мог видеть СТАЛУЮ версию вкладки (без Pseudo-Offline),
    хотя сервер уже отдавал новую (аудит 2026-11-25)."""
    from stats_service import nemotron_offline_page
    return HTMLResponse(
        nemotron_offline_page.PAGE_HTML,
        headers={"Cache-Control": "no-store"})


@router.get("/api/status")
def api_status():
    """Состояние стенда: Triton/модель/декодеры/ASR-ветка."""
    triton = TritonHTTP(TRITON_HTTP_URL)
    return {
        "model": MODEL_NAME,
        "triton_url": TRITON_HTTP_URL,
        "triton_live": triton.live(),
        "model_state": triton.model_state(),
        "soundfile_available": SOUNDFILE_AVAILABLE,
        "asr_available": (ASR_IMPORT_ERROR is None
                          and _attribute_words is not None),
        "asr_error": (ASR_IMPORT_ERROR or _DT_IMPORT_ERROR),
        "asr_model": ASR_MODEL_ONLINE,
        "asr_triton_url": ASR_TRITON_URL,
        "allowed_formats": sorted(ALLOWED_EXT.values()),
        "allowed_chunks": list(ALLOWED_CHUNKS),
        "run_modes": list(RUN_MODES),
        "max_upload_mb": MAX_UPLOAD_BYTES // (1024 * 1024),
        "max_duration_sec": MAX_DURATION_SEC,
        "offline_max_duration_sec": OFFLINE_MAX_DURATION_SEC,
        # P0 (2026-11-26): идентификация сотрудников
        "employee_identity_enabled": EMPLOYEE_IDENTITY_ENABLED,
        "employee_identity_embedder_url": EMPLOYEE_EMBEDDER_URL,
    }


@router.post("/api/upload")
async def api_upload(file: UploadFile = File(...)):
    """Загрузка файла с PC -> новый эксперимент (uploaded)."""
    chunks = []
    total = 0
    while True:
        b = await file.read(1024 * 1024)
        if not b:
            break
        total += len(b)
        if total > MAX_UPLOAD_BYTES:
            raise HTTPException(
                413, f"файл больше {MAX_UPLOAD_BYTES // (1024 * 1024)} МБ")
        chunks.append(b)
    data = b"".join(chunks)
    if not data:
        raise HTTPException(400, "пустой файл")
    name = re.sub(r"[^\w.\- ()\[\]]", "_",
                  os.path.basename(file.filename or "audio")).strip()
    if not name:
        name = "audio"
    ext = os.path.splitext(name)[1].lower()
    if ext not in ALLOWED_EXT:
        raise HTTPException(
            400, f"неподдерживаемый формат {ext or '(нет расширения)'}; "
                 f"допустимо: WAV, MP3, FLAC, OGG")
    fmt = ALLOWED_EXT[ext]
    if fmt != "wav" and not SOUNDFILE_AVAILABLE:
        raise HTTPException(
            501, f"формат {fmt.upper()}: soundfile не установлен в образе "
                 "(пересоберите образ: soundfile в requirements.txt) — "
                 "пока доступен только WAV")
    exp = _create_experiment(data, name, fmt)
    return _public_status(exp)


@router.get("/api/experiments")
def api_experiments():
    load_registry()
    with _registry_lock:
        items = list(REGISTRY.values())
    items.sort(key=lambda e: (e.created_at, e.exp_id), reverse=True)
    return {"experiments": [_public_status(e) for e in items]}


@router.get("/api/experiments/{exp_id}")
def api_experiment(exp_id: str):
    exp = get_exp(exp_id)
    if not exp:
        raise HTTPException(404, f"эксперимент {exp_id} не найден")
    return _public_status(exp)


def _check_offline_duration(upload: dict, mode: str):
    """Защита production-контейнера Triton от OOM-kill: offline-режим
    отправляет весь файл одним запросом, и каждый длинный запрос
    дополнительно ПОСТОЯННО поднимает базовую память контейнера (замер
    20.11.2026: ~1.0 GiB anon на 1031 s, рост не возвращается). Модель
    сама длины не ограничивает — лимит программный (env
    NEMO_OFFLINE_MAX_SEC, по умолчанию 1500 s). Более длинные файлы —
    только streaming (запросы по 1-8 с, пиковая память ограничена чанком)."""
    if mode != "offline":
        return
    dur_ms = int(upload.get("duration_ms", 0) or 0)
    if dur_ms > OFFLINE_MAX_DURATION_SEC * 1000:
        raise HTTPException(
            400,
            f"offline-режим: файл {dur_ms / 1000:.0f} s длиннее лимита "
            f"{OFFLINE_MAX_DURATION_SEC} s. Весь файл ушёл бы одним "
            "запросом в production-контейнер Triton (16 GiB) и дополнительно "
            "постоянно поднял бы его базовую память (замер: ~1 GiB anon на "
            "1031 s; повторные длинные запросы исчерпывают запас и ведут к "
            "OOM-kill). Запустите в streaming-режиме (чанки 1/2/4/8 с) — тот "
            "же стенд, запросы по частям, пиковая память ограничена чанком.")


def _validate_run_params(payload: dict, require_chunk: bool):
    mode = str(payload.get("mode", "streaming"))
    if mode not in RUN_MODES:
        raise HTTPException(400, f"mode: {mode!r} (допустимо: "
                                 + ", ".join(RUN_MODES) + ")")
    chunk = None
    if mode == "streaming":
        try:
            chunk = float(payload.get("chunk_sec", DEFAULT_CHUNK_SEC))
        except (TypeError, ValueError):
            raise HTTPException(400, "chunk_sec: не число")
        if chunk not in ALLOWED_CHUNKS:
            raise HTTPException(400, f"chunk_sec: допустимо "
                                     f"{[c for c in ALLOWED_CHUNKS]}")
    return mode, chunk


@router.post("/api/experiments/{exp_id}/run")
def api_run(exp_id: str, payload: dict = {}):
    """Запуск инференса только для свежего (uploaded) эксперимента.
    Повторный прогон — /repeat (новый эксперимент, чужие результаты
    не перезаписываются)."""
    exp = get_exp(exp_id)
    if not exp:
        raise HTTPException(404, f"эксперимент {exp_id} не найден")
    with _registry_lock:
        if exp.state == "running":
            raise HTTPException(409, "эксперимент уже выполняется")
        if exp.state != "uploaded":
            raise HTTPException(
                409, "эксперимент уже прогонялся (state=" + exp.state +
                     ") — повтор: POST /api/experiments/" + exp_id +
                     "/repeat (новый эксперимент)")
        mode, chunk = _validate_run_params(payload, require_chunk=True)
        _check_offline_duration(exp.upload, mode)
        exp.mode = mode
        exp.chunk_sec = chunk
        exp.set_progress(stage="queued", mode=mode, chunk_sec=chunk)
        threading.Thread(target=exp.run_worker, daemon=True,
                         name=f"nemo-off-{exp.exp_id}").start()
    return _public_status(exp)


@router.post("/api/experiments/{exp_id}/cancel")
def api_cancel(exp_id: str):
    exp = get_exp(exp_id)
    if not exp:
        raise HTTPException(404, f"эксперимент {exp_id} не найден")
    if exp.state != "running":
        raise HTTPException(409, "не выполняется (state=" + exp.state + ")")
    exp.cancel_reason = "отмена пользователем (POST /cancel)"
    exp.cancel_event.set()
    logger.warning("nemotron-offline: %s: CANCEL_EVENT set: %s",
                   exp.exp_id, exp.cancel_reason)
    return _public_status(exp)


@router.post("/api/experiments/{exp_id}/repeat")
def api_repeat(exp_id: str, payload: dict = {}):
    """Повтор того же файла как НОВЫЙ эксперимент (своими или прежними
    параметрами). Исходный файл берётся с диска исходного эксперимента."""
    src = get_exp(exp_id)
    if not src:
        raise HTTPException(404, f"эксперимент {exp_id} не найден")
    orig = src.dir_ / f"original{src.ext}"
    if not orig.exists():
        raise HTTPException(
            404, f"исходный файл original{src.ext} не найден на диске "
                 "— повтор невозможен, загрузите файл заново")
    data = orig.read_bytes()
    mode, chunk = _validate_run_params(payload, require_chunk=False)
    _check_offline_duration(src.upload, mode)
    if mode == "streaming" and chunk is None:
        chunk = src.chunk_sec if src.chunk_sec in ALLOWED_CHUNKS \
            else DEFAULT_CHUNK_SEC
    new_exp = _create_experiment(data, src.filename, src.fmt)
    new_exp.mode = mode
    new_exp.chunk_sec = chunk
    new_exp.set_progress(stage="queued", mode=mode, chunk_sec=chunk)
    threading.Thread(target=new_exp.run_worker, daemon=True,
                     name=f"nemo-off-{new_exp.exp_id}").start()
    return _public_status(new_exp)


def _get_dir(exp_id: str) -> Path:
    exp = get_exp(exp_id)
    if not exp:
        raise HTTPException(404, f"эксперимент {exp_id} не найден")
    if not exp.dir_.exists():
        raise HTTPException(404, f"каталог {exp_id} отсутствует на диске")
    return exp.dir_


@router.get("/api/experiments/{exp_id}/audio/original")
def api_audio_original(exp_id: str):
    """Исходный файл (как загружен) — для плеера оригинала."""
    d = _get_dir(exp_id)
    exp = get_exp(exp_id)
    p = d / f"original{exp.ext}"
    if not p.exists():
        raise HTTPException(404, f"original{exp.ext} не найден")
    return FileResponse(
        p, media_type=ORIG_CONTENT_TYPES.get(exp.ext, "application/octet-stream"),
        filename=p.name)


@router.get("/api/experiments/{exp_id}/audio/wav")
def api_audio_wav(exp_id: str):
    """Подготовленный 16 kHz mono PCM16 (вход модели) — для плеера/seek."""
    d = _get_dir(exp_id)
    p = d / "prepared.wav"
    if not p.exists():
        raise HTTPException(404, "prepared.wav не найден")
    return FileResponse(p, media_type="audio/wav",
                        filename=f"{exp_id}_prepared.wav")


@router.get("/api/experiments/{exp_id}/files/{name}")
def api_file(exp_id: str, name: str):
    """Экспорт артефактов эксперимента (JSON/CSV/report/timeline)."""
    safe = os.path.basename(name)
    if safe not in EXPORTABLE_FILES and safe != "timeline.html":
        raise HTTPException(
            400, f"файл {name!r} не экспортируется; доступно: "
                 + ", ".join(sorted(list(EXPORTABLE_FILES) + ["timeline.html"])))
    d = _get_dir(exp_id)
    p = d / safe
    if not p.exists():
        raise HTTPException(404, f"{safe} ещё не создан")
    return FileResponse(
        p, media_type=EXPORTABLE_FILES.get(safe,
                                           "text/html; charset=utf-8"),
        filename=safe)


@router.get("/api/experiments/{exp_id}/speakers")
def api_speakers(exp_id: str):
    """Сегменты по спикерам (для «воспроизвести все сегменты спикера N»)."""
    d = _get_dir(exp_id)
    p = d / "diarization.json"
    if not p.exists():
        raise HTTPException(404, "diarization.json не найден (нет результата)")
    try:
        res = json.loads(p.read_text(encoding="utf-8"))
    except Exception as e:  # noqa: BLE001
        raise HTTPException(500, f"diarization.json повреждён: {e}")
    by_spk = {}
    for s in res.get("segments", []):
        by_spk.setdefault(s["speaker_id"], []).append(s)
    return {
        "exp_id": exp_id,
        "audio_ms": res.get("audio_ms"),
        "speakers": [
            {
                "speaker_id": spk,
                "n_segments": len(ss),
                "total_speech_ms": sum(x["duration_ms"] for x in ss),
                "segments": ss,
            }
            for spk, ss in sorted(by_spk.items())
        ],
    }
