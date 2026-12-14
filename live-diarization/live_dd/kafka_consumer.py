"""live_dd.kafka_consumer — Kafka-консумер audio_events (быстрый путь).

Контур ТЗ: Kafka (обнаружение новой записи) -> VAD-сессия -> S3 -> модели.
Аудио из Kafka НЕ читается: событие говорит только «чанк записан в S3»,
сами данные берём из S3 (audio-sessions, read-only) — источник правды.

Схема события (storage_worker/events.py):
    {"type": "audio_chunk_saved",
     "session_id": "YYYYMMDD-HHMMSS-store-mic-uuid",
     "timestamp_ms": <epoch ms UTC>,
     "payload": {"s3_key": "audio/<sid>/<chunk:06d>.wav",
                 "size_bytes": <pcm bytes>, "chunk_id": <int>,
                 "is_end": <bool>}}
Ключ партиции = session_id (порядок чанков сессии гарантирован).

Надёжность (ТЗ):
  * собственная consumer-группа KAFKA_GROUP_ID (live-dd-v1) — не влияет
    на другие консумеры (asr-worker-v1);
  * enable_auto_commit=False: коммит ТОЛЬКО после успешной обработки
    (Kafka-красная доставка -> идемпотентный повтор);
  * дедупликация: таблица kafka_events, PK (topic, partition, kafka_offset) —
    повтор события не меняет состояние (INSERT ... ON CONFLICT DO NOTHING);
  * временная недоступность Kafka: reconnect с экспоненциальным backoff
    (5..300 c); пропущенные события восстанавливает S3-ревизия
    (источник правды, S3_RECONCILE_INTERVAL_SECONDS);
  * событие НЕ означает завершённость сессии в S3 (у производителя S3-запись
    асинхронная): закрытие/планирование делает discovery по факту
    непрерывных чанков 1..N в S3.
"""
from __future__ import annotations

import asyncio
import json
import logging
import threading
import time
from typing import Any, Dict, Optional

from .config import Config
from .db import DB
from .sidutil import sid_day, sid_store
from .store_assignment import TEST_STORES

log = logging.getLogger("ld.kafka")


def parse_event(value: Any) -> Optional[dict]:
    """Чистый парсер события -> {'type','session_id','timestamp_ms','payload'}
    или None (некорректное событие — пропускается и фиксируется)."""
    if isinstance(value, (bytes, bytearray)):
        try:
            value = json.loads(bytes(value).decode("utf-8"))
        except Exception:  # noqa: BLE001
            return None
    if not isinstance(value, dict):
        return None
    sid = value.get("session_id")
    etype = value.get("type")
    if not isinstance(etype, str) or not isinstance(sid, str):
        return None
    payload = value.get("payload")
    if not isinstance(payload, dict):
        payload = {}
    ts = value.get("timestamp_ms")
    if not isinstance(ts, int):
        try:
            ts = int(ts)
        except (TypeError, ValueError):
            ts = None
    return {"type": etype, "session_id": sid, "timestamp_ms": ts,
            "payload": payload}


class KafkaProcessor:
    """Идемпотентная обработка одного события (без Kafka/asyncio —
    unit-testable). Состояние — только в БД (live_dd)."""

    def __init__(self, cfg: Config, db: DB):
        self.cfg = cfg
        self.db = db
        # статистика для health/state (in-memory)
        self.n_processed = 0
        self.n_dedup = 0
        self.n_skipped = 0
        self.n_test_stores = 0      # события тестовых стендов (решение
                                    # 2026-12-13): зафиксированы в
                                    # kafka_events, в индекс НЕ попадают
        self.last_event_ts: Optional[float] = None
        self.last_session: Optional[str] = None
        self.last_error: Optional[str] = None
        self.connected_since: Optional[float] = None
        # лог «первого события сессии тестового стенда» (ограничен)
        self._test_logged: set = set()

    # ---------------- обработка ----------------
    def process_message(self, topic: str, partition: int, offset: int,
                        value: Any) -> str:
        """Обработать одно событие. Возвращает 'processed'|'dedup'|'skipped'.
        Не бросает исключений на уровне парсинга; БД-ошибки пробрасывает
        (консумер НЕ закоммитит offset -> редоставка)."""
        ev = parse_event(value)
        if ev is None:
            self.n_skipped += 1
            self.last_error = "некорректное событие"
            log.warning("kafka %s/%d@%d: некорректное событие — skip",
                        topic, partition, offset)
            return "skipped"
        sid = ev["session_id"]
        etype = ev["type"]

        store = sid_store(sid)
        if store in TEST_STORES:
            # Тестовые стенды (решение 2026-12-13: main_store и др. — не
            # магазины, один физический микрофон/состояние приложения):
            # событие ЗАФИКСИРОВАНО в kafka_events (аудит + дедуп), но
            # строка vad_sessions НЕ создаётся — в индекс не попадает.
            # Offset коммитится (обработка завершена, не ошибка).
            first = self._record_kafka_event(topic, partition, offset, ev)
            if not first:
                return "dedup"
            self.n_test_stores += 1
            self.n_skipped += 1
            if sid not in self._test_logged:
                self._test_logged.add(sid)
                if len(self._test_logged) > 8192:
                    self._test_logged = set(
                        list(self._test_logged)[-4096:])
                log.info("kafka %s/%d@%d: тестовый стенд %s (sid=%s) — "
                         "зафиксирован, не индексируется",
                         topic, partition, offset, store, sid[:48])
            self.last_event_ts = time.time()
            self.last_session = sid
            self.last_error = None
            return "skipped"

        # дедупликация: PK (topic, partition, kafka_offset)
        if not self._record_kafka_event(topic, partition, offset, ev):
            self.n_dedup += 1
            return "dedup"

        if etype == "audio_chunk_saved":
            self._upsert_vad_session(sid, ev["payload"])
        else:
            log.info("kafka: неизвестный тип события %r (sid=%s) — "
                     "зафиксировано в kafka_events", etype, sid)

        self.n_processed += 1
        self.last_event_ts = time.time()
        self.last_session = sid
        self.last_error = None
        return "processed"

    def _record_kafka_event(self, topic: str, partition: int, offset: int,
                            ev: dict) -> bool:
        """INSERT в kafka_events (дедуп: PK (topic, partition,
        kafka_offset)). True — первая доставка, False — уже зафиксировано
        (редоставка). Поля извлекаются в Python (payload уже распарсен
        parse_event): SQL-парсинг jsonb из текстового параметра падал с
        "operator is not unique: unknown ->> unknown"."""
        pl = ev["payload"] or {}
        try:
            chunk_id = int(pl.get("chunk_id"))
        except (TypeError, ValueError):
            chunk_id = None
        rows = self.db.tx(
            f"""INSERT INTO {self.db.s}.kafka_events
                     (topic, partition, kafka_offset, event_type, session_id,
                      chunk_id, s3_key, is_end, payload_ms)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (topic, partition, kafka_offset) DO NOTHING
                RETURNING 1""",
            (topic, partition, offset, ev["type"], ev["session_id"],
             chunk_id, pl.get("s3_key"),
             str(pl.get("is_end", "")).lower() in ("true", "1", "t"),
             ev["timestamp_ms"]))
        return bool(rows)

    def _upsert_vad_session(self, sid: str, payload: dict) -> None:
        """Событие -> строка vad_sessions (state='listed', origin='kafka').

        Закрытие/спул/планирование — НЕ здесь: делает discovery по факту
        непрерывных чанков 1..N в S3 (источник правды)."""
        from .sidutil import sid_mic, sid_start_ms
        store = sid_store(sid)
        day = sid_day(sid)
        chunk_id = payload.get("chunk_id")
        try:
            chunk_id = int(chunk_id)
        except (TypeError, ValueError):
            chunk_id = 0
        self.db.tx(
            f"""INSERT INTO {self.db.s}.vad_sessions
                     (store_id, day, vad_sid, mic, wall_start_ms, dur_ms,
                      n_chunks, total_pcm_bytes, chunks_json, state, origin)
                VALUES (%s,%s,%s,%s,%s,0,%s,0,'[]','listed','kafka')
                ON CONFLICT (store_id, day, vad_sid) DO UPDATE
                     SET n_chunks = GREATEST(vad_sessions.n_chunks,
                                             EXCLUDED.n_chunks),
                         updated_at = now()""",
            (store, day, sid, sid_mic(sid), sid_start_ms(sid), chunk_id))

    # ---------------- health ----------------
    def state(self) -> dict:
        return {
            "n_processed": self.n_processed,
            "n_dedup": self.n_dedup,
            "n_skipped": self.n_skipped,
            "n_test_stores": self.n_test_stores,
            "last_event_ts": self.last_event_ts,
            "last_session": self.last_session,
            "last_error": self.last_error,
            "connected_since": self.connected_since,
            "group_id": self.cfg.kafka_group_id,
            "topic": self.cfg.kafka_topic,
        }


def run_kafka_consumer(cfg: Config, db: DB, stop: threading.Event,
                       holder: Optional[Dict[str, Any]] = None) -> None:
    """Точка входа потока: asyncio-цикл с reconnect + manual commit.

    holder — словарь; если передан, туда кладётся процессор
    (holder['processor']) для health/state."""
    if not isinstance(cfg, Config) or not isinstance(db, DB):
        # защита от перепутанного порядка аргументов (регрессия 2026-12-08:
        # main.py запускал поток с (db, cfg) — AttributeError внутри потока)
        raise TypeError(
            "run_kafka_consumer(cfg: Config, db: DB, stop, holder=None)")
    asyncio.run(_kafka_loop(cfg, db, stop, holder))


async def _kafka_loop(cfg: Config, db: DB, stop: threading.Event,
                      holder: Optional[Dict[str, Any]] = None) -> None:
    from aiokafka import AIOKafkaConsumer

    proc = KafkaProcessor(cfg, db)
    if holder is not None:
        holder["processor"] = proc
    BACKOFF_0, BACKOFF_CAP = 5.0, 300.0
    backoff = BACKOFF_0
    while not stop.is_set():
        consumer = AIOKafkaConsumer(
            cfg.kafka_topic,
            bootstrap_servers=cfg.kafka_bootstrap_servers,
            group_id=cfg.kafka_group_id,
            auto_offset_reset=cfg.kafka_auto_offset_reset,
            enable_auto_commit=False,
            max_poll_records=cfg.kafka_max_poll_records,
            session_timeout_ms=cfg.kafka_session_timeout_ms,
            heartbeat_interval_ms=cfg.kafka_heartbeat_ms,
        )
        try:
            await consumer.start()
            backoff = BACKOFF_0
            proc.connected_since = time.time()
            log.info("kafka: подключено (topic=%s group=%s servers=%s)",
                     cfg.kafka_topic, cfg.kafka_group_id,
                     cfg.kafka_bootstrap_servers)
            db.event("kafka_connected", None, None,
                     topic=cfg.kafka_topic, group=cfg.kafka_group_id)
            async for msg in consumer:
                if stop.is_set():
                    break
                try:
                    proc.process_message(
                        msg.topic, msg.partition, msg.offset, msg.value)
                except Exception as e:  # noqa: BLE001 — БД/внутр.
                    # НЕ коммитим: offset будет редоставлен; дедупликация
                    # (kafka_events) исключает двойную обработку.
                    proc.last_error = str(e)[:300]
                    db.event("kafka_process_error", None, None,
                             offset=msg.offset, error=str(e)[:300])
                    log.warning("kafka %s@%d: обработка: %s "
                                "(без коммита, редоставка)",
                                msg.topic, msg.offset, e)
                    continue
                try:
                    await consumer.commit()
                except Exception as e:  # noqa: BLE001
                    # коммит упал, но событие обработано: при редоставке
                    # сработает дедупликация (kafka_events).
                    proc.last_error = f"commit: {str(e)[:200]}"
                    db.event("kafka_commit_error", None, None,
                             offset=msg.offset, error=str(e)[:300])
                    log.warning("kafka: commit %s@%d: %s (дедуп "
                                "защитит)", msg.topic, msg.offset, e)
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001 — брокер упал/сеть/таймаут
            proc.last_error = str(e)[:300]
            db.event("kafka_reconnect", None, None, error=str(e)[:300],
                     backoff_s=backoff)
            log.warning("kafka: недоступен (%s) — reconnect через %.0f c; "
                        "пропущенное восстановит S3-ревизия", e, backoff)
            await _astop(stop, backoff)
        finally:
            try:
                await consumer.stop()
            except Exception:  # noqa: BLE001
                pass
            proc.connected_since = None
            if not stop.is_set():
                backoff = min(backoff * 2, BACKOFF_CAP)


async def _astop(stop: threading.Event, sec: float) -> None:
    """Асинхронный сон с выходом по stop."""
    end = time.monotonic() + sec
    while not stop.is_set():
        left = end - time.monotonic()
        if left <= 0:
            return
        await asyncio.sleep(min(1.0, left))
