"""daily_diarization.config — ВСЕ настройки из environment (DD_*).

ВАРИАНТ original_no_filter, 24/7, ВСЕ магазины (DD_STORE отсутствует
намеренно — scope определяется S3-дискривером).

Зафиксированные правила (не переисследовать, см. AGENTS.md):
* технический аудиочанк — 150 мс (инфраструктура, не трогать);
* VAD-сессия ~30 с; единица анализа непрерывности — VAD-сессия;
* длительность VAD-сессии = total_pcm_bytes // 32 (16 kHz s16 mono,
  32 байта/мс); чанки в S3 — WAV переменной длины;
* разрыв между СОСЕДНИМИ VAD-сессиями (timestamp из ID): СТРОГО >
  DD_GAP_THRESHOLD_MS (5000) => новая непрерывная (Nemotron) сессия;
* конец дня — DD_DAY_IDLE_MS (30 мин) БЕЗ нового S3-аудио (не
  календарное время);
* источник — ТОЛЬКО исходный S3 DD_S3_SRC_BUCKET (audio-sessions);
  SE-AGCNet/MossFormer2/обработанное аудио в конвейере отсутствуют.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo


def _s(name: str, default: str | None = None) -> str | None:
    v = os.environ.get(name)
    return v if v not in (None, "") else default


def _i(name: str, default: int) -> int:
    v = _s(name)
    return int(v) if v is not None else default


def _f(name: str, default: float) -> float:
    v = _s(name)
    return float(v) if v is not None else default


def now_in(tz: ZoneInfo) -> datetime:
    return datetime.now(tz)


def today_day(tz: ZoneInfo) -> str:
    """Сегодняшний день в DD_TIMEZONE, 'YYYY-MM-DD'."""
    return now_in(tz).strftime("%Y-%m-%d")


def day8(day: str) -> str:
    """'YYYY-MM-DD' -> 'YYYYMMDD' (префикс S3/ID)."""
    return day.replace("-", "")


def day_start_ms(day: str, tz: ZoneInfo) -> int:
    d = datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=tz)
    return int(d.timestamp() * 1000)


def day_end_ms(day: str, tz: ZoneInfo) -> int:
    d = datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=tz) + \
        timedelta(days=1)
    return int(d.timestamp() * 1000)


@dataclass(frozen=True)
class Config:
    # --- режим ---
    one_shot: bool                    # DD_ONE_SHOT: бэкилл одного дня, exit
    target_day: str | None            # 'YYYY-MM-DD' (one-shot scope)
    target_store: str | None          # (one-shot scope; None=все)
    force_refinalize: bool            # DD_FORCE_REFINALIZE: пересобрать JSON
                                      # уже финализированных store+day (без
                                      # inference; JSON строится из БД)
    tz: ZoneInfo                      # DD_TIMEZONE

    # --- правила (зафиксированные) ---
    gap_threshold_ms: int             # > 5000 => новая Nemotron-сессия
    day_idle_ms: int                  # 30 мин тишины => конец дня
    block_cap_ms: int                 # 3_600_000 ms аудио на часовой блок
    frag_s: int                       # 60 — техническая минута (Parakeet)
    nem_request_s: float              # 60.0 — размер Nemotron-запроса (проверено)
    nem_chunk_s: float                # 2.0 — внутренний чанк модели (референс)
    vad_session_max_ms: int           # ~30 с — максимум длины VAD-сессии
    latest_close_ms: int              # newest-сессия закрыта через N ms от старта
    corrupt_grace_ms: int             # несовместные чанки: ждём N ms, потом corrupt

    # --- S3 ---
    s3_key: str
    s3_secret: str
    s3_src_endpoint: str
    s3_src_bucket: str                # audio-sessions (read-only)
    s3_src_prefix: str                # 'audio'
    s3_art_endpoint: str
    s3_art_bucket: str                # артефакты (копия daily JSON); опц.

    # --- PG (ОДНА БД результатов) ---
    pg_host: str
    pg_port: int
    pg_user: str
    pg_password: str
    pg_db: str                        # daily_dd_nofilter
    pg_schema: str                    # nf

    # --- Triton ---
    triton_http: str
    parakeet_model: str
    nemotron_model: str
    triton_timeout_sec: float
    nemotron_timeout_sec: float
    max_retries: int
    # DD_NEMOTRON_SEQUENCE (2026-12-10): sequence-параметры
    # (sequence_id/start/end) в запросах Nemotron — ТОЛЬКО для моделей с
    # sequence_batching (nemotron_hist, 4 инстанса, historical-benchmark).
    # По умолчанию выкл — запрос как раньше (nemotron_diarization).
    nemotron_sequence: bool

    # --- циклы/тайминги ---
    discovery_poll_sec: float         # опрос S3 (все магазины текущего дня)
    worker_poll_sec: float            # опрос очередей воркерами
    merge_poll_sec: float
    finalize_poll_sec: float

    # --- S3-загрузка чанков (spool) ---
    spool_download_workers: int       # DD_SPOOL_DOWNLOAD_WORKERS:
                                      # ограниченный пул параллельных GET
                                      # чанков сессии (1 = серийно, как раньше)

    # --- пути/порты ---
    spool_dir: str
    metrics_dir: str
    reports_dir: str                  # host-путь reports (bind-маунт /reports)
    health_port: int                  # 8027 (8024 занят стендом)

    # --- replay-режим (байтовая воспроизводимость, валидация OneShot) ---
    fixed_generated_at_ms: int | None  # DD_FIXED_GENERATED_AT_MS: фиксированная
                                       # метка generated_at_ms (по умолчанию —
                                       # wall-clock; не меняет production-поведение)
    replay_compat: bool               # DD_REPLAY_COMPAT: не писать asr_reuse/
                                       # asr_inferred-события (поведение
                                       # pre-logging-сборок; для replay
                                       # исторических эталонов)
    one_shot_max_min: int             # DD_ONE_SHOT_MAX_MIN: жёсткий лимит
                                       # времени one-shot-ожидания в минутах
                                       # (0 = без лимита; по умолчанию 360)

    @property
    def reports_daily_dir(self) -> str:
        return os.path.join(self.reports_dir, "diarization_daily")

    def pg_dsn(self) -> str:
        return (f"postgresql://{self.pg_user}:{self.pg_password}"
                f"@{self.pg_host}:{self.pg_port}/{self.pg_db}")


def from_env() -> Config:
    return Config(
        one_shot=os.environ.get("DD_ONE_SHOT", "").strip()
        in ("1", "true", "yes"),
        target_day=_s("DD_TARGET_DATE"),
        target_store=_s("DD_TARGET_STORE"),
        force_refinalize=os.environ.get("DD_FORCE_REFINALIZE", "").strip()
        in ("1", "true", "yes"),
        tz=ZoneInfo(_s("DD_TIMEZONE", "Europe/Moscow")),
        gap_threshold_ms=_i("DD_GAP_THRESHOLD_MS", 5000),
        day_idle_ms=_i("DD_DAY_IDLE_MS", 30 * 60 * 1000),
        block_cap_ms=_i("DD_BLOCK_CAP_MS", 3_600_000),
        frag_s=_i("DD_FRAG_S", 60),
        nem_request_s=_f("DD_NEMOTRON_REQUEST_SEC", 60.0),
        nem_chunk_s=_f("DD_NEMOTRON_CHUNK_SEC", 2.0),
        vad_session_max_ms=_i("DD_VAD_SESSION_MAX_MS", 30_000),
        latest_close_ms=_i("DD_LATEST_CLOSE_MS", 120_000),
        corrupt_grace_ms=_i("DD_CORRUPT_GRACE_MS", 300_000),
        s3_key=_s("DD_S3_KEY", "minioadmin") or "",
        s3_secret=_s("DD_S3_SECRET", "minioadmin") or "",
        s3_src_endpoint=_s("DD_S3_SRC_ENDPOINT", "http://minio:9000"),
        s3_src_bucket=_s("DD_S3_SRC_BUCKET", "audio-sessions"),
        s3_src_prefix=_s("DD_S3_SRC_PREFIX", "audio"),
        s3_art_endpoint=_s("DD_S3_ART_ENDPOINT", "http://minio:9000"),
        s3_art_bucket=_s("DD_S3_ART_BUCKET", "diarization-daily"),
        pg_host=_s("DD_PG_HOST", "postgres"),
        pg_port=_i("DD_PG_PORT", 5432),
        pg_user=_s("DD_PG_USER", "speech"),
        pg_password=_s("DD_PG_PASSWORD", "speech"),
        pg_db=_s("DD_PG_DB", "daily_dd_nofilter"),
        pg_schema=_s("DD_PG_SCHEMA", "nf"),
        triton_http=_s("DD_TRITON_HTTP", "http://triton-audio-ai:8000"),
        parakeet_model=_s("DD_PARAKEET_MODEL", "parakeet_ultra"),
        nemotron_model=_s("DD_NEMOTRON_MODEL", "nemotron_diarization"),
        triton_timeout_sec=_f("DD_TRITON_TIMEOUT_SEC", 120.0),
        nemotron_timeout_sec=_f("DD_NEMOTRON_TIMEOUT_SEC", 300.0),
        max_retries=_i("DD_MAX_RETRIES", 3),
        nemotron_sequence=os.environ.get(
            "DD_NEMOTRON_SEQUENCE", "").strip() in ("1", "true", "yes"),
        discovery_poll_sec=_f("DD_DISCOVERY_POLL_SEC", 30.0),
        worker_poll_sec=_f("DD_WORKER_POLL_SEC", 5.0),
        merge_poll_sec=_f("DD_MERGE_POLL_SEC", 10.0),
        finalize_poll_sec=_f("DD_FINALIZE_POLL_SEC", 30.0),
        spool_download_workers=_i("DD_SPOOL_DOWNLOAD_WORKERS", 8),
        spool_dir=_s("DD_SPOOL_DIR", "/spool"),
        metrics_dir=_s("DD_METRICS_DIR", "/dd_metrics"),
        reports_dir=_s("DD_REPORTS_DIR", "/reports"),
        health_port=_i("DD_HEALTH_PORT", 8027),
        fixed_generated_at_ms=(int(os.environ["DD_FIXED_GENERATED_AT_MS"])
                               if _s("DD_FIXED_GENERATED_AT_MS") else None),
        replay_compat=os.environ.get("DD_REPLAY_COMPAT", "").strip()
        in ("1", "true", "yes"),
        one_shot_max_min=_i("DD_ONE_SHOT_MAX_MIN", 360),
    )
