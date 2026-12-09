"""live_dd.main — оркестратор always-on Kafka-driven Daily Diarization.

Контур (ТЗ):
  Kafka (audio_events, audio_chunk_saved)  — БЫСТРЫЙ ПУТЬ (новый чанк
      в S3) -> строка vad_sessions (origin='kafka');
  S3-ревизия (S3_RECONCILE_INTERVAL_SECONDS) — ИСТОЧНИК ПРАВДЫ:
      восстановление пропущенных Kafka-событий, авто-детект магазинов,
      обработка существующих записей (при старте — все дни S3);
  discovery (LIVE_DISCOVERY_POLL_SEC) — текущий день;
  planner -> q_asr / q_nemotron -> воркеры (Parakeet x ASR_WORKERS,
      Nemotron x DIARIZATION_WORKERS, изоляция per store+date,
      retry/backoff, store-баланс) -> merge -> finalize -> daily JSON
      (DIARIZATION_REPORTS_DIR, Viewer-совместимый).

Надёжность (ТЗ): рестарт/крэш (crash-recovery + stale-claims),
Kafka-потеря/редоставка (manual commit + kafka_events дедупликация),
Kafka/S3/PG недоступность (reconnect/backoff, идемпотентные проходы),
ошибка одного магазина не блокирует другие (per-store задачи + backoff).

Особые режимы: LIVE_ONE_SHOT=1 LIVE_TARGET_DATE=YYYY-MM-DD — бэкилл
одного дня и exit (для тестов/регрессий).
"""
from __future__ import annotations

import faulthandler
import logging
import os
import signal
import sys
import threading
import time
from typing import Callable

from . import __version__
from .asr_worker import run_worker as run_asr
from .config import Config, from_env, today_day
from .db import DB, ensure_database
from .discovery import discover_day, reconcile
from .finalize import finalize_poll, finalize_store_day
from .health import HealthServer
from .kafka_consumer import run_kafka_consumer
from .merge import run_merge
from .metrics import Metrics
from .nem_worker import run_worker as run_nem
from .s3io import S3IO

log = logging.getLogger("ld.main")


def _crash_recovery(db: DB, cfg: Config) -> None:
    """Застрявшие после крэша/рестарта: q 'active' -> 'pending', блоки
    'processing' -> 'ready' (пере-инференс только НЕГОТОВОГО; готовые
    блоки/минуты — reuse по identity).

    Integrity-репар (баг v5, 2026-12-05): q-строка 'done' БЕЗ
    сохранённого результата — результат потерян: возврат в 'pending'.
    Scope: one-shot-процесс восстанавливает только свой день[, магазин];
    24/7 при старте — всё (запускается один)."""
    conds: list[str] = []
    params: list = []
    if cfg.one_shot and cfg.target_day:
        conds.append("q.day=%s")
        params.append(cfg.target_day)
        if cfg.target_store:
            conds.append("q.store_id=%s")
            params.append(cfg.target_store)
    scope = (" AND " + " AND ".join(conds)) if conds else ""
    db.tx(f"""UPDATE {db.s}.q_asr q SET status='pending', claimed_at=NULL
              WHERE q.status='active'{scope}""", tuple(params))
    db.tx(f"""UPDATE {db.s}.q_nemotron q SET status='pending',
                          claimed_at=NULL
              WHERE q.status='active'{scope}""", tuple(params))
    bscope = scope.replace("q.", "b.")
    db.tx(f"""UPDATE {db.s}.blocks b SET status='ready', updated_at=now()
              WHERE b.status='processing'{bscope}""", tuple(params))
    # --- integrity: 'done' без сохранённого результата -> pending ---
    n_nem = int(db.fetch_one(
        f"""SELECT count(*) AS n FROM {db.s}.q_nemotron q
            WHERE q.status='done'
              AND NOT EXISTS (SELECT 1 FROM {db.s}.nemotron_blocks nb
                              WHERE nb.store_id=q.store_id
                                AND nb.day=q.day
                                AND nb.session_seq=q.session_seq
                                AND nb.block_seq=q.block_seq)
              {scope}""", tuple(params))["n"])
    if n_nem:
        db.tx(f"""UPDATE {db.s}.q_nemotron q SET status='pending',
                          claimed_at=NULL, attempts=0
                 WHERE q.status='done'
                   AND NOT EXISTS (SELECT 1
                                   FROM {db.s}.nemotron_blocks nb
                                   WHERE nb.store_id=q.store_id
                                     AND nb.day=q.day
                                     AND nb.session_seq=q.session_seq
                                     AND nb.block_seq=q.block_seq)
                   {scope}""", tuple(params))
        log.warning("crash-recovery: %d nem-строк 'done' БЕЗ результата "
                    "— возвращены в pending (пере-инференс)", n_nem)
    n_asr = int(db.fetch_one(
        f"""SELECT count(*) AS n FROM {db.s}.q_asr q
            WHERE q.status='done'
              AND NOT EXISTS (SELECT 1 FROM {db.s}.minutes m
                              WHERE m.store_id=q.store_id
                                AND m.day=q.day
                                AND m.session_seq=q.session_seq
                                AND m.minute_no=q.minute_no
                                AND m.status='completed')
              {scope}""", tuple(params))["n"])
    if n_asr:
        db.tx(f"""UPDATE {db.s}.q_asr q SET status='pending',
                          claimed_at=NULL, attempts=0
                 WHERE q.status='done'
                   AND NOT EXISTS (SELECT 1 FROM {db.s}.minutes m
                                   WHERE m.store_id=q.store_id
                                     AND m.day=q.day
                                     AND m.session_seq=q.session_seq
                                     AND m.minute_no=q.minute_no
                                     AND m.status='completed')
                   {scope}""", tuple(params))
        log.warning("crash-recovery: %d asr-строк 'done' БЕЗ результата "
                    "— возвращены в pending (пере-инференс)", n_asr)
    log.info("crash-recovery: выполнено (scope=%s)",
             "one-shot" if (cfg.one_shot and cfg.target_day) else "global")


def make_state_fn(db: DB, cfg: Config, mode: str, started: float,
                  kafka_state: Callable = None,
                  last_reconcile: list | None = None):
    def state() -> dict:
        out: dict = {
            "ok": True, "service": "live-diarization",
            "variant": "kafka-driven-v1", "version": __version__,
            "mode": mode, "day": today_day(cfg.tz),
            "uptime_s": round(time.monotonic() - started, 1),
            "asr_worker_enabled": cfg.asr_worker_enabled,
            "diarization_worker_enabled": cfg.diarization_worker_enabled,
            "kafka_consumer_enabled": cfg.kafka_consumer_enabled,
            "asr_workers": cfg.asr_workers,
            "diarization_workers": cfg.diarization_workers,
            "asr_interval_s": cfg.frag_s,
            "diarization_interval_s": cfg.block_cap_ms,
            "s3_reconcile_interval_s": cfg.s3_reconcile_interval_sec,
            "pg_db": cfg.pg_db, "pg_schema": cfg.pg_schema,
        }
        if kafka_state is not None:
            try:
                out["kafka"] = kafka_state()
            except Exception as e:  # noqa: BLE001
                out["kafka"] = {"error": str(e)[:200]}
        if last_reconcile is not None:
            out["last_reconcile"] = last_reconcile[0]
        try:
            days = db.fetch(
                f"""SELECT store_id, day, status, n_vad_sessions,
                           n_sessions, n_blocks, last_audio_wall_ms,
                           finalized_at, json_path
                    FROM {db.s}.store_days ORDER BY store_id, day""")
            now_ms = int(time.time() * 1000)
            per = []
            for d in days:
                q = db.fetch_one(
                    f"""SELECT
                        (SELECT count(*) FROM {db.s}.minutes m
                          WHERE m.store_id=%s AND m.day=%s) AS mn_total,
                        (SELECT count(*) FROM {db.s}.minutes m
                          WHERE m.store_id=%s AND m.day=%s
                          AND m.status='completed') AS mn_done,
                        (SELECT count(*) FROM {db.s}.blocks b
                          WHERE b.store_id=%s AND b.day=%s) AS nb_total,
                        (SELECT count(*) FROM {db.s}.blocks b
                          WHERE b.store_id=%s AND b.day=%s
                          AND b.status='merged') AS nb_merged,
                        (SELECT count(*) FROM {db.s}.nemotron_blocks nb
                          WHERE nb.store_id=%s AND nb.day=%s
                          AND nb.status='completed') AS nb_nem_done,
                        (SELECT count(*) FROM {db.s}.q_asr
                          WHERE store_id=%s AND day=%s
                          AND status IN ('pending','active')) AS q_asr,
                        (SELECT count(*) FROM {db.s}.q_nemotron
                          WHERE store_id=%s AND day=%s
                          AND status IN ('pending','active')) AS q_nem
                        """,
                    (d["store_id"], d["day"], d["store_id"], d["day"],
                     d["store_id"], d["day"], d["store_id"], d["day"],
                     d["store_id"], d["day"], d["store_id"], d["day"],
                     d["store_id"], d["day"]))
                last = d.get("last_audio_wall_ms")
                per.append({
                    "store_id": d["store_id"], "day": d["day"],
                    "status": d["status"],
                    "n_vad_sessions": d["n_vad_sessions"],
                    "n_sessions": d["n_sessions"],
                    "n_blocks": d["n_blocks"],
                    "minutes_done": q["mn_done"],
                    "minutes_total": q["mn_total"],
                    "blocks_merged": q["nb_merged"],
                    "blocks_total": q["nb_total"],
                    "nem_blocks_done": q["nb_nem_done"],
                    "q_asr": q["q_asr"], "q_nemotron": q["q_nem"],
                    "last_audio_wall_ms": (int(last) if last else None),
                    "idle_ms": (now_ms - int(last) if last else None),
                    "finalized_at": (d["finalized_at"].isoformat()
                                     if d.get("finalized_at") else None),
                    "json_path": d.get("json_path"),
                })
            out["store_days"] = per
        except Exception as e:  # noqa: BLE001
            out["ok"] = False
            out["db_error"] = str(e)[:300]
        return out
    return state


def _sleep(stop: threading.Event, sec: float) -> bool:
    """Сон до sec с пробуждением по stop. True — остановлен."""
    end = time.monotonic() + sec
    while not stop.is_set():
        left = end - time.monotonic()
        if left <= 0:
            return False
        stop.wait(min(1.0, left))
    return True


def run_24x7(db: DB, cfg: Config, s3: S3IO, metrics: Metrics,
             stop: threading.Event, last_reconcile: list) -> int:
    """24/7-цикл: discovery текущего дня + периодическая S3-ревизия +
    finalize. Воркеры/Kafka — в потоках (запущены до вызова).

    При старте — ПОЛНАЯ S3-ревизия (все дни): обработка существующих
    записей, авто-детект магазинов, восстановление сессий без
    Kafka-событий (ТЗ)."""
    # --- startup: обработка существующих записей (все дни S3) ---
    if cfg.startup_reconcile_all:
        log.info("24x7: startup reconcile — ПОЛНАЯ инвентаризация S3 "
                 "(все дни/магазины; обработка существующих записей)")
        try:
            st = reconcile(s3, db, cfg, all_days=True)
            last_reconcile[0] = st
        except Exception as e:  # noqa: BLE001 — не роняем сервис
            log.warning("24x7: startup reconcile: %s", e)
            db.event("reconcile_error", None, None,
                     error=str(e)[:500], all_days=True)
    elif not cfg.one_shot:
        st = reconcile(s3, db, cfg, all_days=False)
        last_reconcile[0] = st

    next_reconcile = time.monotonic() + cfg.s3_reconcile_interval_sec
    while not stop.is_set():
        day = today_day(cfg.tz)
        t0 = time.monotonic()
        try:
            discover_day(s3, db, cfg, day)
            for _sd in finalize_poll(db, cfg, s3):
                pass
        except Exception as e:  # noqa: BLE001
            log.warning("24x7: %s", e)
            db.event("poll_error", None, day, error=str(e)[:500])
        metrics.stage("discovery_poll", time.monotonic() - t0, entity=day)
        # --- периодическая S3-ревизия (источник правды) ---
        if time.monotonic() >= next_reconcile:
            try:
                st = reconcile(s3, db, cfg, all_days=False)
                last_reconcile[0] = st
            except Exception as e:  # noqa: BLE001
                log.warning("24x7: reconcile: %s", e)
                db.event("reconcile_error", None, None, error=str(e)[:500])
            next_reconcile = time.monotonic() + \
                cfg.s3_reconcile_interval_sec
        if _sleep(stop, cfg.discovery_poll_sec):
            break
    return 0


def run_one_shot(db: DB, cfg: Config, s3: S3IO, metrics: Metrics,
                 stop: threading.Event) -> int:
    """Бэкилл LIVE_TARGET_DATE (все магазины или LIVE_TARGET_STORE):
    catch-up -> обработка до готовности -> финализация (force) -> exit."""
    day = cfg.target_day
    if not day:
        log.error("one-shot: LIVE_TARGET_DATE не задан")
        return 2
    log.info("one-shot: день=%s store=%s", day, cfg.target_store or "ALL")

    # catch-up: проходы до стабилизации (прошлый день — за 1 проход)
    for i in range(200):
        if stop.is_set():
            return 1
        t0 = time.monotonic()
        stats = discover_day(s3, db, cfg, day)
        metrics.stage("discovery_poll", time.monotonic() - t0,
                      entity=day, pass_=i + 1)
        if stats["planned"] == 0 and stats["errors"] == 0:
            break
        _sleep(stop, 10.0)

    # Скоуп (ТЗ): LIVE_TARGET_STORE — ждём/финализируем ТОЛЬКО целевой
    # магазин: чужие store-дни того же дня (например, параллельный
    # бэкилл другого магазина) не должны держать этот one-shot.
    extra = " AND store_id=%s" if cfg.target_store else ""
    ex = (cfg.target_store,) if cfg.target_store else ()
    t0 = time.monotonic()
    iter_n = 0
    while not stop.is_set():
        if (cfg.one_shot_max_min > 0
                and time.monotonic() - t0 > cfg.one_shot_max_min * 60.0):
            log.error(
                "one-shot: превышен лимит времени %d мин — аборт "
                "(день не финализирован; диагностика: q_asr/q_nemotron/"
                "blocks/minutes в БД %s, события live.events)",
                cfg.one_shot_max_min, cfg.pg_db)
            return 3
        iter_n += 1
        days = db.fetch(
            f"SELECT store_id, status FROM {db.s}.store_days "
            f"WHERE day=%s{extra}", (day,) + ex)
        if not days:
            log.warning("one-shot: S3-данных за %s нет", day)
            return 0
        pending = [d for d in days
                   if d["status"] != "finalized" or cfg.force_refinalize]
        if not pending:
            log.warning(
                "one-shot: %s: все store-дни уже finalized и "
                "LIVE_FORCE_REFINALIZE не задан — пересборка/инференс "
                "НЕ выполнялись (exit 0)", day)
        for d in pending:
            try:
                finalize_store_day(db, cfg, s3, d["store_id"], day,
                                   force=True)
            except Exception as e:  # noqa: BLE001
                log.warning("one-shot finalize %s: %s", d["store_id"], e)
                db.event("finalize_error", d["store_id"], day,
                         error=str(e)[:300])
        if not pending or all(
                d["status"] == "finalized" for d in db.fetch(
                    f"SELECT store_id, status FROM {db.s}.store_days "
                    f"WHERE day=%s{extra}", (day,) + ex)):
            break
        if pending and iter_n % 4 == 0:
            w = db.fetch_one(f"""SELECT
                (SELECT count(*) FROM {db.s}.q_asr
                 WHERE day=%s{extra} AND status IN ('pending','active'))
                    AS qa,
                (SELECT count(*) FROM {db.s}.q_nemotron
                 WHERE day=%s{extra} AND status IN ('pending','active'))
                    AS qn,
                (SELECT count(*) FROM {db.s}.blocks
                 WHERE day=%s{extra} AND status <> 'merged') AS un,
                (SELECT count(*) FROM {db.s}.minutes
                 WHERE day=%s{extra} AND status IN ('planned','failed'))
                    AS mp
            """, (day,) + ex + (day,) + ex + (day,) + ex + (day,) + ex)
            log.info("one-shot: жду (t=%.0f c): q_asr=%s q_nem=%s "
                     "unmerged=%s minutes_open=%s",
                     time.monotonic() - t0, w["qa"], w["qn"], w["un"],
                     w["mp"])
        _sleep(stop, 15.0)
    return 0 if not stop.is_set() else 1


def main(argv=None) -> int:
    cfg = from_env()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
        stream=sys.stdout)

    # --- СОБСТВЕННАЯ БД (изолирована от всех других БД) ---
    ensure_database(cfg)
    db = DB(cfg)
    db.init_schema()
    _crash_recovery(db, cfg)
    s3 = S3IO(cfg)
    s3.ping()
    metrics = Metrics("orchestrator", cfg.metrics_dir)
    stop = threading.Event()

    def _sig(signum, frame):  # noqa: ARG001
        log.info("signal %d — остановка", signum)
        stop.set()
    signal.signal(signal.SIGTERM, _sig)
    signal.signal(signal.SIGINT, _sig)
    # диагностика зависаний: kill -USR1 <pid> -> дампы стеков потоков
    faulthandler.register(signal.SIGUSR1, all_threads=True)

    mode = "one-shot" if cfg.one_shot else "24x7"
    started = time.monotonic()

    # --- Kafka-консумер (быстрый путь) ---
    _kstate_holder: dict = {}

    def _kafka_state() -> dict:
        p = _kstate_holder.get("processor")
        if p is None:
            return {"enabled": cfg.kafka_consumer_enabled,
                    "connected": False}
        st = p.state()
        st["connected"] = p.connected_since is not None
        return st

    last_reconcile: list = [None]
    health = HealthServer(cfg.health_port,
                          make_state_fn(db, cfg, mode, started,
                                        _kafka_state, last_reconcile),
                          metrics.summary, db=db, cfg=cfg)
    health.start()
    log.info("pid=%d", os.getpid())

    if cfg.kafka_consumer_enabled:
        threading.Thread(
            target=run_kafka_consumer,
            kwargs={"cfg": cfg, "db": db, "stop": stop,
                    "holder": _kstate_holder},
            name="kafka-consumer", daemon=True).start()
    n_asr = cfg.asr_workers if cfg.asr_worker_enabled else 0
    n_nem = cfg.diarization_workers if cfg.diarization_worker_enabled else 0
    for i in range(n_asr):
        threading.Thread(target=run_asr, args=(db, cfg, stop.is_set),
                         name=f"asr-worker-{i}", daemon=True).start()
    for i in range(n_nem):
        threading.Thread(target=run_nem, args=(db, cfg, stop.is_set),
                         name=f"nem-worker-{i}", daemon=True).start()
    threading.Thread(target=run_merge, args=(db, cfg, stop.is_set),
                     name="merge", daemon=True).start()
    log.info("live-diarization v%s: %s (kafka=%s group=%s, asr=%dx%d, "
             "nem=%dx%d, asr_interval=%ds, diar_interval=%ds, "
             "reconcile=%.0fs, gap>%d ms, idle=%d ms, db=%s/%s)",
             __version__, mode, cfg.kafka_consumer_enabled,
             cfg.kafka_group_id, n_asr, cfg.frag_s, n_nem,
             cfg.block_cap_ms, cfg.frag_s, cfg.block_cap_ms // 1000,
             cfg.s3_reconcile_interval_sec, cfg.gap_threshold_ms,
             cfg.day_idle_ms, cfg.pg_db, cfg.pg_schema)

    try:
        if cfg.one_shot:
            rc = run_one_shot(db, cfg, s3, metrics, stop)
        else:
            rc = run_24x7(db, cfg, s3, metrics, stop, last_reconcile)
    finally:
        health.stop()
        metrics.close()
    log.info("live-diarization: exit %d", rc)
    return rc


if __name__ == "__main__":
    sys.exit(main())
