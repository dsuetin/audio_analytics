"""live_dd.config — ВСЕ настройки из environment (live-diarization).

Always-on Kafka-driven Daily Diarization. Контур:
Kafka (audio_events) -> VAD-сессия -> S3 (read-only) -> Parakeet Ultra +
Nemotron (triton-audio-ai) -> СОБСТВЕННАЯ PG (live_dd, схема live) ->
Viewer-совместимые daily JSON.

Имена переменных — по ТЗ (задаются в docker-compose.yml):
  ASR_WORKER_ENABLED / DIARIZATION_WORKER_ENABLED — вкл. контуров;
  ASR_INTERVAL_SECONDS (60) — длительность ASR-минуты (Parakeet);
  DIARIZATION_INTERVAL_SECONDS (3600) — размер блока Nemotron (мс = *1000);
  ASR_WORKERS (1) — параллельные воркеры Parakeet;
  2026-12-12: DIARIZATION_WORKERS УБРАН — параллельных запусков Nemotron
    нет: один накопительный поток на ВСЕ магазины (блоки по мере закрытия,
    dispatch на 4 инстанса GPU1 по одному блоку на инстанс);
  LIVE_PARAKEET_HTTP — инстанс Parakeet (P, default 172.18.0.1:18203);
  LIVE_NEMOTRON_ENDPOINTS — 4 инстанса Nemotron через запятую
    (default 172.18.0.1:18203/18206/18209/18212);
  LIVE_STORE_ASSIGNMENT_YAML (2026-12-13) — фиксированное закрепление
    20 магазинов за 4 инстансами (5 на инстанс; гейт старта: файл
    не найден/невалиден — обработка не запускается);
  LIVE_DAY_HARD_END_HOUR (2026-12-13) — абсолютный конец дня (час
    LIVE_TIMEZONE, default 20 = 20:00 MSK): принудительная финализация
    дневных сессий; сервис не останавливается;
  LIVE_NEMOTRON_SEQUENCE_PARAMS (1) — sequence-batching headers
    (sequence_id/sequence_start/sequence_end), обязательны для
    sequence_batching-конфига nemotron_diarization (Triton 2.75 без них —
    400 «must specify a non-zero or non-empty correlation ID»);
  S3_RECONCILE_INTERVAL_SECONDS (300) — периодическая S3-ревизия
    (источник правды: восстановление пропущенных Kafka-событий,
    авто-детект магазинов, обработка существующих записей);
  KAFKA_* — topic/группа/брокеры/offset-политика;
  LIVE_RETRY_BACKOFF_* — backoff повторных попыток очередей.

Зафиксированные правила (AGENTS.md, не переисследовать):
* технический аудиочанк — 150 мс; VAD-сессия ~30 с; единица анализа
  непрерывности — VAD-сессия;
* разрыв между СОСЕДНИМИ VAD-сессиями > gap_threshold_ms (5000) => новая
  непрерывная (Nemotron) сессия;
* конец дня — day_idle_ms (30 мин) БЕЗ нового S3-аудио;
* источник — ТОЛЬКО исходный S3 audio-sessions (read-only).

Изоляция: СОБСТВЕННАЯ БД live_dd (схема live) — не daily_dd_nofilter,
не streaming_diarization/speech_db (чужой ASR-сервис не трогаем).
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from .store_assignment import (StoreAssignment, StoreAssignmentError,
                               load_store_assignment)


def _assignment_path() -> str:
    """Путь к файлу закрепления магазинов (2026-12-13).

    Приоритет:
      1. LIVE_STORE_ASSIGNMENT_YAML (явный);
      2. /app/config/live_diarization/store_assignment.yaml — контейнер
         (bind-маунт ./config);
      3. <repo>/config/live_diarization/store_assignment.yaml —
         dev-окружение (код bind-маунтится из репозитория).
    Ни одного нет — возвращаем production-путь: гейт (load_store_
    assignment) отклонит старт с понятной ошибкой."""
    p = _s("LIVE_STORE_ASSIGNMENT_YAML")
    if p:
        return p
    for cand in (
        "/app/config/live_diarization/store_assignment.yaml",
        str(Path(__file__).resolve().parents[2]
            / "config" / "live_diarization" / "store_assignment.yaml"),
    ):
        if os.path.isfile(cand):
            return cand
    return "/app/config/live_diarization/store_assignment.yaml"


def _s(name: str, default: str | None = None) -> str | None:
    v = os.environ.get(name)
    return v if v not in (None, "") else default


def _i(name: str, default: int) -> int:
    v = _s(name)
    return int(v) if v is not None else default


def _f(name: str, default: float) -> float:
    v = _s(name)
    return float(v) if v is not None else default


def _b(name: str, default: bool) -> bool:
    v = _s(name)
    if v is None:
        return default
    return v.strip().lower() in ("1", "true", "yes", "on")


def now_in(tz: ZoneInfo) -> datetime:
    return datetime.now(tz)


def today_day(tz: ZoneInfo) -> str:
    """Сегодняшний день в LIVE_TIMEZONE, 'YYYY-MM-DD'."""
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


def day_hard_end_ms(day: str, tz: ZoneInfo, hour: int) -> int:
    """Абсолютный конец дня: HH:00 в LIVE_TIMEZONE (2026-12-13: 20:00
    MSK). В этот момент дневные сессии завершаются ПРИНУДИТЕЛЬНО
    (sequence_end/JSON/checkpoint), независимо от idle-правила; сервис
    НЕ останавливается, следующий день — автоматически."""
    d = datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=tz) + \
        timedelta(hours=hour)
    return int(d.timestamp() * 1000)


@dataclass(frozen=True)
class Config:
    # --- режим ---
    one_shot: bool                    # LIVE_ONE_SHOT: бэкилл одного дня, exit
    target_day: str | None            # 'YYYY-MM-DD' (one-shot scope)
    target_store: str | None          # (one-shot scope; None=все)
    force_refinalize: bool            # LIVE_FORCE_REFINALIZE: пересобрать JSON
                                       # уже финализированных store+day (без
                                       # inference; JSON строится из БД)
    tz: ZoneInfo                      # LIVE_TIMEZONE
    live_priority_day: str | None     # LIVE_PRIORITY_DAY: ВТОРОЙ приоритет
                                       # в claim (после живого дня) и нижняя
                                       # грань планирования/ревизии: reconcile
                                       # не ставит задачи дням младше
                                       # min(live_day, live_priority_day)

    # --- вкл. контуров (ТЗ) ---
    asr_worker_enabled: bool          # ASR_WORKER_ENABLED
    diarization_worker_enabled: bool  # DIARIZATION_WORKER_ENABLED
    kafka_consumer_enabled: bool      # KAFKA_CONSUMER_ENABLED
    asr_workers: int                  # ASR_WORKERS
    # 2026-12-12: DIARIZATION_WORKERS УБРАН — параллельных воркеров
    # Nemotron нет: ОДИН накопительный поток на ВСЕ магазины (блоки
    # берутся по мере закрытия; см. nem_worker.NemotronPool).

    # --- закрепление магазинов (задача 2026-12-13, гейт старта) ---
    store_assignment: StoreAssignment  # LIVE_STORE_ASSIGNMENT_YAML:
                                       # 20 магазинов x 4 инстанса (по 5),
                                       # фиксированное (не меняется после
                                       # рестарта); при нарушении —
                                       # StoreAssignmentError, обработка
                                       # НЕ запускается

    # --- правила (зафиксированные) ---
    gap_threshold_ms: int             # > 5000 => новая Nemotron-сессия
    day_idle_ms: int                  # 30 мин тишины => конец дня
    day_hard_end_h: int               # LIVE_DAY_HARD_END_HOUR: абсолютный
                                       # конец дня (час LIVE_TIMEZONE,
                                       # 2026-12-13: 20:00 MSK) —
                                       # принудительная финализация
                                       # дневных сессий; сервис не
                                       # останавливается
    block_cap_ms: int                 # DIARIZATION_INTERVAL_SECONDS*1000
    frag_s: int                       # ASR_INTERVAL_SECONDS — ASR-минута
    nem_request_s: float              # 60.0 — ОКНО стриминг-запроса Nemotron:
                                       # размер ОДНОГО запроса внутри 60-минутного
                                       # блока (stateful-сессия per блок, segments
                                       # кумулятивны, is_last на границе блока).
                                       # НЕ длительность блока — та в block_cap_ms
                                       # (DIARIZATION_INTERVAL_SECONDS*1000).
    nem_chunk_s: float                # 2.0 — внутренний чанк модели Nemotron
                                       # (сторона Triton; не настраивается воркером)
    vad_session_max_ms: int           # ~30 с — максимум длины VAD-сессии
    latest_close_ms: int              # newest-сессия закрыта через N ms
    corrupt_grace_ms: int             # несовместные чанки: ждём, потом corrupt

    # --- S3 ---
    s3_key: str
    s3_secret: str
    s3_src_endpoint: str
    s3_src_bucket: str                # audio-sessions (read-only)
    s3_src_prefix: str                # 'audio'
    s3_art_endpoint: str
    s3_art_bucket: str                # артефакты (копия daily JSON); опц.
    s3_art_enabled: bool              # LIVE_S3_ART_ENABLED
    s3_reconcile_interval_sec: float  # S3_RECONCILE_INTERVAL_SECONDS
    reconcile_days: int               # LIVE_RECONCILE_DAYS: период. ревизия
                                      # покрывает N последних дней
    startup_reconcile_all: bool       # LIVE_STARTUP_RECONCILE_ALL: при старте
                                      # полная ревизия ВСЕХ дней S3 (обработка
                                      # существующих записей)

    # --- Kafka ---
    kafka_bootstrap_servers: str
    kafka_topic: str                  # audio_events
    kafka_group_id: str               # live-dd-v1 (собственная группа)
    kafka_auto_offset_reset: str      # latest (пропуск — ревизия S3)
    kafka_max_poll_records: int
    kafka_session_timeout_ms: int
    kafka_heartbeat_ms: int

    # --- PG (СОБСТВЕННАЯ БД: live_dd / live) ---
    pg_host: str
    pg_port: int
    pg_user: str
    pg_password: str
    pg_db: str                        # live_dd
    pg_schema: str                    # live

    # --- Triton (HTTP binary) ---
    # 2026-12-12: архитектура 4 инстансов GPU1 (1+3: P+N+N+N;
    # benchmark/nemotron_3replicas_2026-12-11/docker-compose.nemotron3.yml;
    # порты 18203/18206/18209/18212; из контейнера — через gateway
    # сети speech 172.18.0.1, как и LLM 172.18.0.1:11434).
    triton_http: str                  # legacy LIVE_TRITON_HTTP (фолбэк)
    parakeet_http: str                # LIVE_PARAKEET_HTTP (Parakeet —
                                       # инстанс P, nemotron-triton-1)
    nemotron_endpoints: tuple         # LIVE_NEMOTRON_ENDPOINTS
                                       # (4 инстанса Nemotron, запятая)
    nemotron_sequence_params: bool    # LIVE_NEMOTRON_SEQUENCE_PARAMS
                                       # (1 — sequence-batching headers;
                                       # обязательны для sequence_batching)
    parakeet_model: str
    nemotron_model: str
    triton_timeout_sec: float
    nemotron_timeout_sec: float
    max_retries: int
    retry_backoff_base_sec: float     # LIVE_RETRY_BACKOFF_BASE_SEC
    retry_backoff_cap_sec: float      # LIVE_RETRY_BACKOFF_CAP_SEC

    # --- циклы/тайминги ---
    discovery_poll_sec: float         # опрос S3 (текущий день)
    worker_poll_sec: float            # опрос очередей воркерами
    merge_poll_sec: float
    finalize_poll_sec: float

    # --- S3-загрузка чанков (spool) ---
    spool_download_workers: int       # ограниченный пул параллельных GET
    discovery_store_workers: int      # параллельное планирование по магазинам
    spool_gc_interval_sec: float      # GC кэша spool (finalized-дни)

    # --- пути/порты ---
    spool_dir: str
    metrics_dir: str
    reports_dir: str                  # DIARIZATION_REPORTS_DIR (/app/reports)
    health_port: int                  # 8028

    # --- replay/валидация ---
    fixed_generated_at_ms: int | None
    replay_compat: bool
    one_shot_max_min: int

    @property
    def reports_daily_dir(self) -> str:
        return os.path.join(self.reports_dir, "diarization_daily")

    def pg_dsn(self) -> str:
        return (f"postgresql://{self.pg_user}:{self.pg_password}"
                f"@{self.pg_host}:{self.pg_port}/{self.pg_db}")

    def pg_admin_dsn(self, admin_db: str = "postgres") -> str:
        """DSN на служебную БД (создание live_dd, если её нет)."""
        return (f"postgresql://{self.pg_user}:{self.pg_password}"
                f"@{self.pg_host}:{self.pg_port}/{admin_db}")


def retry_backoff(attempts: int, base_sec: float, cap_sec: float) -> float:
    """Экспоненциальный backoff: base * 2^(attempts-1), не более cap."""
    if attempts <= 1:
        return float(base_sec)
    return min(cap_sec, float(base_sec) * (2.0 ** (attempts - 1)))


def from_env() -> Config:
    asr_interval_sec = _i("ASR_INTERVAL_SECONDS", 60)
    diarization_interval_sec = _i("DIARIZATION_INTERVAL_SECONDS", 3600)
    nemotron_endpoints = tuple(
        e.strip() for e in (
            _s("LIVE_NEMOTRON_ENDPOINTS")
            or "http://172.18.0.1:18203,http://172.18.0.1:18206,"
               "http://172.18.0.1:18209,http://172.18.0.1:18212"
        ).split(",") if e.strip())
    # ГЕЙТ СТАРТА (задача 2026-12-13): фиксированное закрепление 20
    # магазинов за 4 инстансами. Файл не найден/невалиден/число инстансов
    # != числу endpoints — StoreAssignmentError, обработка не запускается.
    store_assignment = load_store_assignment(_assignment_path())
    if len(store_assignment.instance_stores) != len(nemotron_endpoints):
        raise StoreAssignmentError(
            f"закрепление: инстансов {len(store_assignment.instance_stores)}, "
            f"LIVE_NEMOTRON_ENDPOINTS — {len(nemotron_endpoints)} "
            f"(индекс инстанса == индекс endpoint'а)")
    return Config(
        one_shot=_b("LIVE_ONE_SHOT", False),
        target_day=_s("LIVE_TARGET_DATE"),
        target_store=_s("LIVE_TARGET_STORE"),
        force_refinalize=_b("LIVE_FORCE_REFINALIZE", False),
        tz=ZoneInfo(_s("LIVE_TIMEZONE", "Europe/Moscow")),
        live_priority_day=_s("LIVE_PRIORITY_DAY"),
        asr_worker_enabled=_b("ASR_WORKER_ENABLED", True),
        diarization_worker_enabled=_b("DIARIZATION_WORKER_ENABLED", True),
        kafka_consumer_enabled=_b("KAFKA_CONSUMER_ENABLED", True),
        asr_workers=max(1, _i("ASR_WORKERS", 1)),
        store_assignment=store_assignment,
        gap_threshold_ms=_i("LIVE_GAP_THRESHOLD_MS", 5000),
        day_idle_ms=_i("LIVE_DAY_IDLE_MS", 30 * 60 * 1000),
        day_hard_end_h=max(0, min(23, _i("LIVE_DAY_HARD_END_HOUR", 20))),
        block_cap_ms=max(1000, diarization_interval_sec * 1000),
        frag_s=max(1, asr_interval_sec),
        nem_request_s=_f("LIVE_NEMOTRON_REQUEST_SEC", 60.0),
        nem_chunk_s=_f("LIVE_NEMOTRON_CHUNK_SEC", 2.0),
        vad_session_max_ms=_i("LIVE_VAD_SESSION_MAX_MS", 30_000),
        latest_close_ms=_i("LIVE_LATEST_CLOSE_MS", 120_000),
        corrupt_grace_ms=_i("LIVE_CORRUPT_GRACE_MS", 300_000),
        s3_key=_s("LIVE_S3_KEY", "minioadmin") or "",
        s3_secret=_s("LIVE_S3_SECRET", "minioadmin") or "",
        s3_src_endpoint=_s("LIVE_S3_ENDPOINT", "http://minio:9000"),
        s3_src_bucket=_s("LIVE_S3_BUCKET", "audio-sessions"),
        s3_src_prefix=_s("LIVE_S3_SRC_PREFIX", "audio"),
        s3_art_endpoint=_s("LIVE_S3_ART_ENDPOINT", "http://minio:9000"),
        s3_art_bucket=_s("LIVE_S3_ART_BUCKET", "live-dd-daily"),
        s3_art_enabled=_b("LIVE_S3_ART_ENABLED", True),
        s3_reconcile_interval_sec=_f("S3_RECONCILE_INTERVAL_SECONDS", 300.0),
        reconcile_days=max(1, _i("LIVE_RECONCILE_DAYS", 2)),
        startup_reconcile_all=_b("LIVE_STARTUP_RECONCILE_ALL", True),
        kafka_bootstrap_servers=_s(
            "KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092"),
        kafka_topic=_s("KAFKA_EVENTS_TOPIC", "audio_events"),
        kafka_group_id=_s("KAFKA_GROUP_ID", "live-dd-v1"),
        kafka_auto_offset_reset=_s("KAFKA_AUTO_OFFSET_RESET", "latest"),
        kafka_max_poll_records=_i("KAFKA_MAX_POLL_RECORDS", 50),
        kafka_session_timeout_ms=_i("KAFKA_SESSION_TIMEOUT_MS", 30_000),
        kafka_heartbeat_ms=_i("KAFKA_HEARTBEAT_MS", 10_000),
        pg_host=_s("LIVE_PG_HOST", "postgres"),
        pg_port=_i("LIVE_PG_PORT", 5432),
        pg_user=_s("LIVE_PG_USER", "speech"),
        pg_password=_s("LIVE_PG_PASSWORD", "speech"),
        pg_db=_s("LIVE_PG_DATABASE", "live_dd"),
        pg_schema=_s("LIVE_PG_SCHEMA", "live"),
        triton_http=_s("LIVE_TRITON_HTTP") or "",
        parakeet_http=(_s("LIVE_PARAKEET_HTTP")
                       or _s("LIVE_TRITON_HTTP")
                       or "http://172.18.0.1:18203"),
        nemotron_endpoints=nemotron_endpoints,
        nemotron_sequence_params=_b("LIVE_NEMOTRON_SEQUENCE_PARAMS", True),
        parakeet_model=_s("LIVE_PARAKEET_MODEL", "parakeet_ultra"),
        nemotron_model=_s("LIVE_NEMOTRON_MODEL", "nemotron_diarization"),
        triton_timeout_sec=_f("LIVE_TRITON_TIMEOUT_SEC", 120.0),
        nemotron_timeout_sec=_f("LIVE_NEMOTRON_TIMEOUT_SEC", 300.0),
        max_retries=_i("LIVE_MAX_RETRIES", 3),
        retry_backoff_base_sec=_f("LIVE_RETRY_BACKOFF_BASE_SEC", 5.0),
        retry_backoff_cap_sec=_f("LIVE_RETRY_BACKOFF_CAP_SEC", 300.0),
        discovery_poll_sec=_f("LIVE_DISCOVERY_POLL_SEC", 30.0),
        worker_poll_sec=_f("LIVE_WORKER_POLL_SEC", 5.0),
        merge_poll_sec=_f("LIVE_MERGE_POLL_SEC", 10.0),
        finalize_poll_sec=_f("LIVE_FINALIZE_POLL_SEC", 30.0),
        spool_download_workers=_i("LIVE_SPOOL_DOWNLOAD_WORKERS", 8),
        discovery_store_workers=_i("LIVE_DISCOVERY_STORE_WORKERS", 6),
        spool_gc_interval_sec=_f("LIVE_SPOOL_GC_INTERVAL_SEC", 600.0),
        spool_dir=_s("LIVE_SPOOL_DIR", "/spool"),
        metrics_dir=_s("LIVE_METRICS_DIR", "/live_metrics"),
        reports_dir=_s("DIARIZATION_REPORTS_DIR", "/app/reports"),
        health_port=_i("LIVE_HEALTH_PORT", 8028),
        fixed_generated_at_ms=(int(os.environ["LIVE_FIXED_GENERATED_AT_MS"])
                               if _s("LIVE_FIXED_GENERATED_AT_MS") else None),
        replay_compat=_b("LIVE_REPLAY_COMPAT", False),
        one_shot_max_min=_i("LIVE_ONE_SHOT_MAX_MIN", 360),
    )
