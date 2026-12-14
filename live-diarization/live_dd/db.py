"""live_dd.db — СОБСТВЕННАЯ БД результатов `live_dd` (схема `live`).

Требование: единая персистентная БД диаризации для ОБЕИХ моделей
(Nemotron + Parakeet) + состояние обработки, очередь задач, checkpoint,
статусы VAD-сессий, информация для восстановления и дедупликация Kafka.

Изоляция (обязательное требование ТЗ):
  * СВОЯ БД `live_dd` (схема `live`) на существующем PG-контейнере
    (юзер speech, CREATEDB — БД создаётся сервисом сам, ensure_database);
  * НЕ daily_dd_nofilter (старый сервис daily-diarization);
  * НЕ streaming_diarization / speech_db (БД чужого ASR-сервиса —
    ни чтение, ни запись, проверено тестом test_isolation).

Состав схемы {s}:
  store_days    — жизненный цикл магазин+день (active/finalized, idle-правило);
  sessions      — непрерывные (Nemotron) сессии дня;
  vad_sessions  — исходные VAD-сессии (S3-идентичность, spool-статус);
  blocks        — часовые блоки (<= 3600000 ms, целые сессии);
  minutes       — 60-s минуты Parakeet (fragments + слова + identity);
  nemotron_blocks — полные результаты блоков Nemotron (segments + raw state);
  word_map      — слова -> speaker (align_words, глобальные ID в пределах сессии);
  speakers      — спикеры блока (model_id + глобальный ID);
  q_asr / q_nemotron — ДВЕ НЕЗАВИСИМЫЕ транзакционные очереди;
  events        — журнал событий (state-переходы, финализации, ошибки);
  kv            — ключ/значение (курсоры discovery, checkpoint'ы).

Идемпотентность — на уровне PK (upsert) + identity-проверки reuse.
Соединения — per-thread (psycopg2 не thread-safe), самоисцеление
мёртвого/отравленного соединения (инцидент 2026-12-03, старый сервис).
"""
from __future__ import annotations

import logging
import re
import threading
from contextlib import contextmanager
from typing import Any, Dict, List, Optional

import psycopg2
import psycopg2.extras

from .config import Config

log = logging.getLogger("ld.db")

DDL_STATEMENT = """
CREATE SCHEMA IF NOT EXISTS {s};

CREATE TABLE IF NOT EXISTS {s}.store_days (
    store_id            TEXT NOT NULL,
    day                 TEXT NOT NULL,
    day_processing_id   TEXT NOT NULL,
    status              TEXT NOT NULL,        -- active|finalized
    first_audio_wall_ms BIGINT,
    last_audio_wall_ms  BIGINT,
    n_vad_sessions      INT  NOT NULL DEFAULT 0,
    n_sessions          INT  NOT NULL DEFAULT 0,
    n_blocks            INT  NOT NULL DEFAULT 0,
    finalized_at        TIMESTAMPTZ,
    json_path           TEXT,
    json_sha256         TEXT,
    n_words             INT,
    n_segments          INT,
    n_speakers          INT,
    coverage_pct        DOUBLE PRECISION,
    meta                JSONB,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (store_id, day)
);

CREATE TABLE IF NOT EXISTS {s}.sessions (
    store_id          TEXT NOT NULL,
    day               TEXT NOT NULL,
    session_seq       INT  NOT NULL,          -- 1-based внутри дня
    day_processing_id TEXT NOT NULL,
    wall_start_ms     BIGINT NOT NULL,
    wall_end_ms       BIGINT NOT NULL,        -- конец последнего VAD
    audio_ms          BIGINT NOT NULL,        -- сумма dur (без тишины)
    n_vad_sessions    INT  NOT NULL,
    first_sid         TEXT NOT NULL,
    last_sid          TEXT NOT NULL,
    gap_before_ms     BIGINT,                 -- разрыв до пред. сессии (>5000)
    status            TEXT NOT NULL,          -- open|finalized
    finalized_at      TIMESTAMPTZ,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (store_id, day, session_seq)
);

CREATE TABLE IF NOT EXISTS {s}.vad_sessions (
    store_id        TEXT NOT NULL,
    day             TEXT NOT NULL,
    session_seq     INT,                      -- назначает планировщик
    vad_sid         TEXT NOT NULL,
    mic             TEXT,
    wall_start_ms   BIGINT NOT NULL,          -- timestamp из ID (MSK)
    dur_ms          BIGINT NOT NULL,          -- total_pcm_bytes // 32
    n_chunks        INT  NOT NULL,
    total_pcm_bytes BIGINT NOT NULL,
    pcm_sha256      TEXT,                     -- sha256 сконкатенированного PCM
    chunks_json     JSONB NOT NULL,           -- [{chunk_id,s3_key,size_bytes}]
    state           TEXT NOT NULL DEFAULT 'listed',
                                              -- listed|closed|corrupt|missing
                                              -- missing — ТЕРМИНАЛЬНО:
                                              -- S3-аудио стёрто retention
                                              -- (NoSuchKey/нет директории);
                                              -- retry отсутствует (2026-12-09)
    state_log       JSONB,                    -- state-переходы приложения
    origin          TEXT NOT NULL DEFAULT 's3',
                                               -- s3|kafka: как сессия узнана
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (store_id, day, vad_sid)
);
CREATE INDEX IF NOT EXISTS {s}_vad_seq_idx ON {s}.vad_sessions
    (store_id, day, wall_start_ms);

CREATE TABLE IF NOT EXISTS {s}.blocks (
    store_id        TEXT NOT NULL,
    day             TEXT NOT NULL,
    session_seq     INT  NOT NULL,
    block_seq       INT  NOT NULL,            -- 1-based внутри сессии
    stream_start_ms BIGINT NOT NULL,          -- позиция в audio-потоке сессии
    stream_end_ms   BIGINT NOT NULL,
    audio_ms        BIGINT NOT NULL,
    wall_start_ms   BIGINT NOT NULL,
    wall_end_ms     BIGINT NOT NULL,
    n_vad_sessions  INT  NOT NULL,
    vad_sids        JSONB NOT NULL,           -- ordered list sid
    nem_session_id  TEXT NOT NULL,
    n_minutes       INT  NOT NULL DEFAULT 0,
    minute_lo       INT  NOT NULL,            -- глобальные номера минут сессии
    minute_hi       INT  NOT NULL,
    open            BOOLEAN NOT NULL DEFAULT true,
    status          TEXT NOT NULL DEFAULT 'planned',
                                              -- planned|ready|merged
    identity        JSONB,                      -- reuse-идентичность блока
                                              -- (нем_worker: reuse ДО inference)
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (store_id, day, session_seq, block_seq)
);

CREATE TABLE IF NOT EXISTS {s}.minutes (
    store_id      TEXT NOT NULL,
    day           TEXT NOT NULL,
    session_seq   INT  NOT NULL,
    minute_no     INT  NOT NULL,              -- глобально в сессии, 1-based
    block_seq     INT  NOT NULL,
    wall_start_ms BIGINT NOT NULL,
    wall_end_ms   BIGINT NOT NULL,
    duration_ms   INT  NOT NULL,
    partial       BOOLEAN NOT NULL DEFAULT false,
    fragments     JSONB NOT NULL,             -- build_fragments (verbatim)
    status        TEXT NOT NULL DEFAULT 'planned',
                                              -- planned|completed|failed
    n_words       INT,
    words         JSONB,                      -- abs wall-ms слова Parakeet
    model_version TEXT,
    identity      JSONB,
    error         TEXT,
    completed_at  TIMESTAMPTZ,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (store_id, day, session_seq, minute_no)
);

CREATE TABLE IF NOT EXISTS {s}.nemotron_blocks (
    store_id         TEXT NOT NULL,
    day              TEXT NOT NULL,
    session_seq      INT  NOT NULL,
    block_seq        INT  NOT NULL,
    nem_session_id   TEXT NOT NULL,
    status           TEXT NOT NULL DEFAULT 'planned',
                     -- planned|processing|completed|failed
    audio_ms         BIGINT,
    wall_start_ms    BIGINT,
    wall_end_ms      BIGINT,
    n_requests       INT,
    n_segments       INT,
    segments_json    JSONB,                   -- abs wall-ms + speaker + conf
    raw_stream_state JSONB,
    req_log          JSONB,
    identity         JSONB,
    error            TEXT,
    completed_at     TIMESTAMPTZ,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (store_id, day, session_seq, block_seq)
);

CREATE TABLE IF NOT EXISTS {s}.word_map (
    store_id      TEXT NOT NULL,
    day           TEXT NOT NULL,
    session_seq   INT  NOT NULL,
    block_seq     INT  NOT NULL,
    word_idx      INT  NOT NULL,              -- позиция в словах блока
    abs_start_ms  BIGINT NOT NULL,
    abs_end_ms    BIGINT NOT NULL,
    word          TEXT NOT NULL,
    speaker_id    INT  NOT NULL,              -- глобальный в пределах сессии
    method        TEXT,
    reason        TEXT,
    vad_sid       TEXT,
    PRIMARY KEY (store_id, day, session_seq, block_seq, word_idx)
);

CREATE TABLE IF NOT EXISTS {s}.speakers (
    store_id         TEXT NOT NULL,
    day              TEXT NOT NULL,
    session_seq      INT  NOT NULL,
    block_seq        INT  NOT NULL,
    speaker_id       INT  NOT NULL,           -- глобальный в пределах сессии
    model_id         INT  NOT NULL,           -- локальный ID Nemotron блока
    n_segments       INT,
    total_speech_ms  BIGINT,
    first_ms         BIGINT,
    last_ms          BIGINT,
    PRIMARY KEY (store_id, day, session_seq, block_seq, speaker_id)
);

CREATE TABLE IF NOT EXISTS {s}.q_asr (
    item_id     BIGSERIAL PRIMARY KEY,
    store_id    TEXT NOT NULL,
    day         TEXT NOT NULL,
    session_seq INT  NOT NULL,
    minute_no   INT  NOT NULL,
    status      TEXT NOT NULL DEFAULT 'pending',
               -- pending|active|done|failed
    attempts    INT  NOT NULL DEFAULT 0,
    error       TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    claimed_at  TIMESTAMPTZ,
    next_retry_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    UNIQUE (store_id, day, session_seq, minute_no)
);
CREATE INDEX IF NOT EXISTS {s}_q_asr_status_idx ON {s}.q_asr (status, item_id);

CREATE TABLE IF NOT EXISTS {s}.q_nemotron (
    item_id     BIGSERIAL PRIMARY KEY,
    store_id    TEXT NOT NULL,
    day         TEXT NOT NULL,
    session_seq INT  NOT NULL,
    block_seq   INT  NOT NULL,
    status      TEXT NOT NULL DEFAULT 'pending',
    attempts    INT  NOT NULL DEFAULT 0,
    error       TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    claimed_at  TIMESTAMPTZ,
    next_retry_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    UNIQUE (store_id, day, session_seq, block_seq)
);
CREATE INDEX IF NOT EXISTS {s}_q_nem_status_idx
    ON {s}.q_nemotron (status, item_id);

CREATE TABLE IF NOT EXISTS {s}.events (
    id     BIGSERIAL PRIMARY KEY,
    store_id TEXT,
    day      TEXT,
    ts       TIMESTAMPTZ NOT NULL DEFAULT now(),
    event    TEXT NOT NULL,
    detail   JSONB
);

CREATE TABLE IF NOT EXISTS {s}.kv (
    k          TEXT PRIMARY KEY,
    v          JSONB,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS {s}.kafka_events (
    topic        TEXT NOT NULL,
    partition    INT  NOT NULL,
    kafka_offset BIGINT NOT NULL,
    event_type   TEXT,
    session_id   TEXT,
    chunk_id     INT,
    s3_key       TEXT,
    is_end       BOOLEAN,
    payload_ms   BIGINT,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (topic, partition, kafka_offset)
);
CREATE INDEX IF NOT EXISTS {s}_kafka_sid_idx
    ON {s}.kafka_events (session_id, processed_at);

"""


def ensure_database(cfg: Config) -> None:
    """Создать СОБСТВЕННУЮ БД cfg.pg_db, если её ещё нет (CREATEDB).

    Изоляция ТЗ: сервис работает ТОЛЬКО со своей БД live_dd — не
    daily_dd_nofilter и не БД чужого ASR-сервиса (streaming_diarization/
    speech_db). Подключение на служебную БД `postgres` — только для
    CREATE DATABASE; данных других БД не читает и не пишет."""
    conn = psycopg2.connect(cfg.pg_admin_dsn(), connect_timeout=10)
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_database WHERE datname=%s",
                        (cfg.pg_db,))
            if cur.fetchone() is None:
                cur.execute("CREATE DATABASE " + re.escape(cfg.pg_db))
                log.info("db: создана собственная БД %s", cfg.pg_db)
    finally:
        conn.close()


class DB:
    """Один thread-local psycopg2-коннект к ОДНОЙ БД (schema {s})."""

    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.dsn = cfg.pg_dsn()
        self.s = cfg.pg_schema
        self._local = threading.local()
        self._open_lock = threading.Lock()
        self._open_n = 0

    def open_connections(self) -> int:
        """Открытых thread-local соединений (health). Рост во времени =
        утечка/churn (регрессия 2026-12-09: ~585 conn/s к postgres)."""
        with self._open_lock:
            return self._open_n

    # ---------------- соединения ----------------
    def _drop_conn(self) -> None:
        """Явно закрыть соединение потока (без ожидания GC): GC-close
        ставит локальный порт в TIME_WAIT на 60 с — при churn это и
        истощает ephemeral-порты (регрессия 2026-12-09)."""
        c = getattr(self._local, "conn", None)
        self._local.conn = None
        if c is not None:
            with self._open_lock:
                self._open_n = max(0, self._open_n - 1)
            try:
                if c.closed == 0:
                    c.close()
            except Exception:  # noqa: BLE001
                pass

    def conn(self):
        """Thread-local соединение: создаётся ОДИН раз на поток и
        переиспользуется. Регрессия 2026-12-09 (crash-loop сервиса):
        c.ping() НЕ СУЩЕСТВУЕТ в psycopg2 2.9 (AttributeError на каждом
        вызове) -> except сбрасывал кэш -> НОВОЕ TCP-соединение на КАЖДЫЙ
        SQL-оператор + утечка старых сокетов -> ~585 conn/s ->
        EADDRNOTAVAIL (исчерпание ephemeral-портов) -> смерть main-потока.
        Теперь: локальная проверка состояния (без сети); мёртвый/закрытый
        сокет закрывается явно и заменяется ОДНИМ новым соединением."""
        def _new():
            c = psycopg2.connect(self.dsn, connect_timeout=10)
            c.autocommit = False
            self._local.conn = c
            with self._open_lock:
                self._open_n += 1
            return c
        c = getattr(self._local, "conn", None)
        if c is None or c.closed != 0:
            if c is not None:  # закрыто сервером — освободить счётчик
                with self._open_lock:
                    self._open_n = max(0, self._open_n - 1)
            return _new()
        try:
            # локальное состояние (без сети): сбросить несостоявшуюся
            # транзакцию, чтобы она не отравила следующий оператор
            if c.get_transaction_status() == getattr(
                    psycopg2.extensions, "TRANSACTION_STATUS_INERROR", 3):
                c.rollback()
            return c
        except Exception:  # noqa: BLE001 — мёртвый сокет
            self._local.conn = None
            with self._open_lock:
                self._open_n = max(0, self._open_n - 1)
            return _new()

    def tx(self, sql: str, params: tuple = ()):
        """Один statement в транзакции; commit; fetchall при наличии.
        Регрессия 2026-12-09: мёртвый сокет (рестарт/сеть) — соединение
        сбрасывается ЯВНО (без слепого retry оператора); все циклы сервиса
        опрашивающие (5-30 c) самоисцеляются следующим опросом."""
        try:
            return self._tx_once(sql, params)
        except (psycopg2.OperationalError,
                psycopg2.InterfaceError):
            self._drop_conn()
            raise

    def _tx_once(self, sql: str, params: tuple = ()):
        conn = self.conn()
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) \
                as cur:
            cur.execute(sql, params)
            rows = cur.fetchall() if cur.description else None
        conn.commit()
        return rows

    def tx_count(self, sql: str, params: tuple = ()) -> int:
        """Один statement в транзакции; commit; rowcount (claim-UPDATE)."""
        try:
            conn = self.conn()
            with conn.cursor() as cur:
                cur.execute(sql, params)
                n = cur.rowcount
            conn.commit()
            return n
        except (psycopg2.OperationalError,
                psycopg2.InterfaceError):
            self._drop_conn()
            raise

    def tx_many(self, sql: str, seq_params: List[tuple]) -> None:
        try:
            conn = self.conn()
            with conn.cursor() as cur:
                psycopg2.extras.execute_batch(cur, sql, seq_params,
                                              page_size=200)
            conn.commit()
        except (psycopg2.OperationalError,
                psycopg2.InterfaceError):
            self._drop_conn()
            raise

    def tx_multi(self, stmts: List[tuple]) -> None:
        """Несколько statements в ОДНОЙ транзакции (commit в конце)."""
        conn = self.conn()
        try:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) \
                    as cur:
                for sql, params in stmts:
                    cur.execute(sql, params)
            conn.commit()
        except (psycopg2.OperationalError,
                psycopg2.InterfaceError):
            self._drop_conn()
            raise
        except Exception:
            try:
                conn.rollback()
            except Exception:  # noqa: BLE001 — сокет мог умереть
                self._drop_conn()
            raise

    @contextmanager
    def transaction(self):
        """ОДНА транзакция на произвольную последовательность statements
        (включая execute_batch); commit в конце, rollback при ошибке."""
        conn = self.conn()
        try:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) \
                    as cur:
                yield cur
            conn.commit()
        except (psycopg2.OperationalError,
                psycopg2.InterfaceError):
            self._drop_conn()
            raise
        except Exception:
            try:
                conn.rollback()
            except Exception:  # noqa: BLE001 — сокет мог умереть
                self._drop_conn()
            raise

    def fetch(self, sql: str, params: tuple = ()) -> List[Dict[str, Any]]:
        rows = self.tx(sql, params)
        return rows or []

    def fetch_one(self, sql: str, params: tuple = ()):
        rows = self.fetch(sql, params)
        return rows[0] if rows else None

    # ---------------- init ----------------
    def init_schema(self) -> None:
        ddl = DDL_STATEMENT.replace("{s}", self.s)
        ddl = re.sub(r"--[^\n]*", "", ddl)
        conn = self.conn()
        conn.autocommit = True
        try:
            with conn.cursor() as cur:
                for stmt in ddl.split(";"):
                    stmt = stmt.strip()
                    if stmt:
                        cur.execute(stmt)
                # миграции для БД, созданных до появления колонки
                # (CREATE TABLE IF NOT EXISTS не добавляет новые колонки):
                cur.execute(
                    f"ALTER TABLE {self.s}.blocks "
                    f"ADD COLUMN IF NOT EXISTS identity JSONB")
                cur.execute(
                    f"ALTER TABLE {self.s}.vad_sessions "
                    f"ADD COLUMN IF NOT EXISTS origin TEXT "
                    f"NOT NULL DEFAULT 's3'")
                for q in ("q_asr", "q_nemotron"):
                    cur.execute(
                        f"ALTER TABLE {self.s}.{q} "
                        f"ADD COLUMN IF NOT EXISTS next_retry_at "
                        f"TIMESTAMPTZ")
        finally:
            conn.autocommit = False
        log.info("db: схема %s готова (БД %s)", self.s, self.cfg.pg_db)

    # ---------------- helpers ----------------
    def event(self, event: str, store_id: str | None = None,
              day: str | None = None, **detail) -> None:
        """Диагностическое событие. Регрессия 2026-12-09: НЕ БРОСАЕТ —
        вызывается из except-обработчиков ВСЕХ потоков (kafka, merge,
        asr/nem, discovery, main); ошибка БД внутри обработчика ронила
        поток kafka-consumer и main (crash-loop сервиса). Событие —
        диагностика: потерять запись допустимо, умереть — нет."""
        import json
        try:
            self.tx(
                f"INSERT INTO {self.s}.events (store_id, day, event, detail) "
                f"VALUES (%s,%s,%s,%s)",
                (store_id, day, event, json.dumps(detail, ensure_ascii=False)))
        except Exception as e:  # noqa: BLE001
            log.warning("db.event %s: событие не записано: %s",
                        event, str(e)[:200])

    def kv_get(self, k: str) -> Optional[Any]:
        r = self.fetch_one(f"SELECT v FROM {self.s}.kv WHERE k=%s", (k,))
        return r["v"] if r else None

    def kv_set(self, k: str, v: Any) -> None:
        import json
        self.tx(
            f"INSERT INTO {self.s}.kv (k, v, updated_at) VALUES (%s,%s,now()) "
            f"ON CONFLICT (k) DO UPDATE SET v=EXCLUDED.v, updated_at=now()",
            (k, json.dumps(v, ensure_ascii=False)))
