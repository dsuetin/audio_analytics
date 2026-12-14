"""live_dd.main — оркестратор always-on Kafka-driven Daily Diarization.

Контур (ТЗ):
  Kafka (audio_events, audio_chunk_saved)  — БЫСТРЫЙ ПУТЬ (новый чанк
      в S3) -> строка vad_sessions (origin='kafka');
  S3-ревизия (S3_RECONCILE_INTERVAL_SECONDS) — ИСТОЧНИК ПРАВДЫ:
      восстановление пропущенных Kafka-событий, авто-детект магазинов,
      обработка существующих записей (при старте — все дни S3);
  discovery (LIVE_DISCOVERY_POLL_SEC) — текущий день;
  planner -> q_asr / q_nemotron -> воркеры (Parakeet x ASR_WORKERS;
      Nemotron — ОДИН накопительный поток на ВСЕ магазины,
      DIARIZATION_WORKERS убран 2026-12-12; dispatch на 4 инстанса
      GPU1 по одному блоку на инстанс, sequence-batching headers;
      retry/backoff) -> merge -> finalize -> daily JSON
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
from .store_assignment import StoreAssignmentError, TEST_STORES
from .db import DB, ensure_database
from .discovery import discover_day, reconcile
from .finalize import finalize_poll, finalize_store_day
from .health import HealthServer
from .kafka_consumer import run_kafka_consumer
from .merge import run_merge
from .metrics import Metrics
from .nem_worker import run_worker as run_nem
from .s3io import S3IO
from .spool_gc import spool_gc_poll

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
            # 2026-12-12: DIARIZATION_WORKERS убран — единый накопительный
            # поток + пул 4 инстансов (endpoints/sequence-params в /health)
            "nemotron_stream": "accumulator",
            "nemotron_endpoints": list(cfg.nemotron_endpoints),
            "nemotron_sequence_params": cfg.nemotron_sequence_params,
            "parakeet_http": cfg.parakeet_http,
            "asr_interval_s": cfg.frag_s,
            "block_cap_ms": cfg.block_cap_ms,
            "s3_reconcile_interval_s": cfg.s3_reconcile_interval_sec,
            "pg_db": cfg.pg_db, "pg_schema": cfg.pg_schema,
            # регрессия 2026-12-09: счётчик живых thread-local соединений
            # (должен быть ~постоянным, = числу потоков; рост = утечка)
            "db_open_conns": db.open_connections(),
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
    """24/7-цикл: discovery текущего дня + finalize + периодическая
    S3-ревизия последних LIVE_RECONCILE_DAYS дней. Воркеры/Kafka — в
    потоках (запущены до вызова).

    При старте (ТЗ: обработка существующих записей, авто-детект
    магазинов) — ПОЛНАЯ S3-ревизия ВСЕХ ДНЕЙ.

    Регрессия 2026-12-09: прежний БЛОКИРУЮЩИЙ startup-реконсил всех
    дней выполнялся в основном потоке ДО цикла (30+ часов: на 12-09
    07:06 всё ещё планировался 12-03) — цикл так и не стартовал:
    discovery текущего дня, finalize_poll и периодическая ревизия не
    работали, 12-08/12-09 не обрабатывались, пока S3-retention не стёр
    11-30/12-01. Теперь:
      * catch-up всех ПРОШЛЫХ дней — фоновый демон, ХРОНОЛОГИЧЕСКИЙ
        порядок (сначала СТАРЫЕ дни): retention стирает S3 от старых
        к новым (11-30/12-01 уже стёрты, 12-02 стирается), поэтому
        под угрозой именно старые неспуленные дни — их спулим первыми;
        12-07/12-08 (самые новые) retention достигает последними и
        добираются в том же catch-up + периодической ревизией;
      * периодическая S3-ревизия — ОТДЕЛЬНЫЙ фоновый поток (не в
        основном: тяжёлый первый проход по вчерашнему дню не должен
        голодать discovery/finalize текущего дня);
      * каждый день обрабатывает ТОЛЬКО один поток (атомарный claim
        через busy_days) — двойное планирование одного дня
        небезопасно (listed->closed не атомарно); сегодняшний день
        принадлежит основному циклу (skip_live_day).
    Воркеры/merge/Kafka уже работают (запущены до вызова), поэтому
    во время catch-up инференс текущих очередей идёт параллельно."""
    busy_days: set = set()   # дни, которые сейчас обрабатываются
    if cfg.startup_reconcile_all:
        def _catch_up() -> None:
            log.info("24x7: startup catch-up (фоновый поток): ПОЛНАЯ "
                     "инвентаризация S3, ХРОНОЛОГИЧЕСКИЙ порядок "
                     "(сначала старые дни — retention стирает от "
                     "старых к новым), дни старше сегодня")
            try:
                st = reconcile(s3, db, cfg, all_days=True, reverse=False,
                               skip_live_day=True, busy=busy_days)
                last_reconcile[0] = st
            except Exception as e:  # noqa: BLE001 — не роняем сервис
                log.warning("24x7: catch-up reconcile: %s", e)
                try:
                    db.event("reconcile_error", None, None,
                             error=str(e)[:500], all_days=True)
                except Exception:  # noqa: BLE001
                    pass
        threading.Thread(target=_catch_up, name="startup-catchup",
                         daemon=True).start()
    # (startup_reconcile_all=0: блокирующего startup-реконсила нет —
    #  первая периодическая ревизия отработает через
    #  S3_RECONCILE_INTERVAL_SECONDS в фоновом потоке ниже)

    def _periodic_reconcile() -> None:
        """Периодическая S3-ревизия (источник правды) — фоновый поток:
        каждые S3_RECONCILE_INTERVAL_SECONDS — последние
        LIVE_RECONCILE_DAYS дней БЕЗ сегодняшнего (ему владеет
        основной цикл). Тяжёлый первый проход (вчерашний день с
        неспуленными сессиями) не блокирует основной цикл
        (регрессия 2026-12-09: блокирующая ревизия в основном потоке
        не пускала discovery/finalize 30+ часов)."""
        next_due = time.monotonic() + cfg.s3_reconcile_interval_sec
        while not stop.is_set():
            if _sleep(stop, max(1.0, next_due - time.monotonic())):
                return
            try:
                st = reconcile(s3, db, cfg, all_days=False,
                               skip_live_day=True, busy=busy_days)
                last_reconcile[0] = st
            except Exception as e:  # noqa: BLE001
                log.warning("24x7: reconcile: %s", e)
                try:
                    db.event("reconcile_error", None, None,
                             error=str(e)[:500])
                except Exception:  # noqa: BLE001
                    pass
            next_due = time.monotonic() + cfg.s3_reconcile_interval_sec
    threading.Thread(target=_periodic_reconcile, name="s3-reconcile",
                     daemon=True).start()

    def _spool_gc_loop() -> None:
        """GC кэша spool (finalized store-дни, день < живой): без него
        спул (~40 ГБ/день) заполнит том за ~неделю и discovery сломается
        (регрессия 2026-12-09: спул 303 ГБ без механизма очистки)."""
        next_due = time.monotonic() + cfg.spool_gc_interval_sec
        while not stop.is_set():
            if _sleep(stop, max(1.0, next_due - time.monotonic())):
                return
            try:
                st = spool_gc_poll(db, cfg, s3)
                if st["removed"]:
                    log.info("24x7: spool_gc: %s", st)
            except Exception as e:  # noqa: BLE001
                log.warning("24x7: spool_gc: %s", e)
            next_due = time.monotonic() + cfg.spool_gc_interval_sec
    threading.Thread(target=_spool_gc_loop, name="spool-gc",
                     daemon=True).start()

    while not stop.is_set():
        day = None
        # Регрессия 2026-12-09: ЛЮБОЕ исключение итерации — не смерть
        # процесса (до фикса: db.event("poll_error") в обработчике падало
        # тем же EADDRNOTAVAIL -> exception уходил из run_24x7 -> main()
        # -> exit -> контейнер рестартит раз в ~9 минут).
        try:
            day = today_day(cfg.tz)
            busy_days.add(day)  # сегодняшний день — за основным циклом
            t0 = time.monotonic()
            try:
                discover_day(s3, db, cfg, day)
            except Exception as e:  # noqa: BLE001
                log.warning("24x7: discovery %s: %s", day, e)
                db.event("poll_error", None, day, error=str(e)[:500])
            # Регрессия 2026-12-09 (minutes_pkey): планирование сегодня
            # за этот проход кончилось — отпускаем день ДО finalize_poll
            # (иначе finalize либо вечно пропускал бы сегодняшний день,
            # либо, без busy-фильтра, гонялся бы с catch-up за днями).
            # finalize_poll сам пропускает дни из busy_days (catch-up/
            # reconcile), за которые планирование идёт параллельно.
            busy_days.discard(day)
            try:
                for _sd in finalize_poll(db, cfg, s3, busy=busy_days):
                    pass
            except Exception as e:  # noqa: BLE001
                log.warning("24x7: finalize_poll: %s", e)
                db.event("poll_error", None, day, error=str(e)[:500])
            metrics.stage("discovery_poll", time.monotonic() - t0,
                          entity=day)
        except Exception as e:  # noqa: BLE001 — страховка: цикл живёт
            log.error("24x7: ошибка основной итерации: %s", e)
        finally:
            if day is not None:
                busy_days.discard(day)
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
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
        stream=sys.stdout)
    # ГЕЙТ СТАРТА (задача 2026-12-13): фиксированное закрепление 20
    # магазинов за 4 инстансами (store_assignment.yaml). Файл не найден
    # / невалиден / инстансов != endpoints — обработка НЕ запускается.
    try:
        cfg = from_env()
    except StoreAssignmentError as e:
        log.error("гейт старта (store-assignment): %s — обработка НЕ "
                  "запускается. Исправьте %s (или "
                  "LIVE_STORE_ASSIGNMENT_YAML)",
                  e, os.environ.get(
                      "LIVE_STORE_ASSIGNMENT_YAML")
                  or "/app/config/live_diarization/store_assignment.yaml")
        return 2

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
    # 2026-12-12: DIARIZATION_WORKERS убран — ЕДИНЫЙ накопительный поток
    # Nemotron на ВСЕ магазины (блоки по мере закрытия; dispatch на 4
    # инстанса GPU1 внутри nem_worker.NemotronPool).
    n_nem = 1 if cfg.diarization_worker_enabled else 0
    for i in range(n_asr):
        threading.Thread(target=run_asr, args=(db, cfg, stop.is_set),
                         name=f"asr-worker-{i}", daemon=True).start()
    for i in range(n_nem):
        threading.Thread(target=run_nem, args=(db, cfg, stop.is_set),
                         name="nem-accumulator", daemon=True).start()
    threading.Thread(target=run_merge, args=(db, cfg, stop.is_set),
                     name="merge", daemon=True).start()
    log.info("live-diarization v%s: %s (kafka=%s group=%s, asr=%dx%ds, "
             "nem=%dx%ds (endpoints=%d seq=%s), asr_interval=%ds, "
             "diar_interval=%ds, reconcile=%.0fs, gap>%d ms, idle=%d ms, "
             "db=%s/%s)",
             __version__, mode, cfg.kafka_consumer_enabled,
             cfg.kafka_group_id, n_asr, cfg.frag_s, n_nem,
             cfg.block_cap_ms // 1000, len(cfg.nemotron_endpoints),
             cfg.nemotron_sequence_params, cfg.frag_s,
             cfg.block_cap_ms // 1000,
             cfg.s3_reconcile_interval_sec, cfg.gap_threshold_ms,
             cfg.day_idle_ms, cfg.pg_db, cfg.pg_schema)
    log.info("store-assignment: %d магазинов x %d инстансов (sha256=%s), "
             "day_hard_end=%d:00 %s; test-stands (не индексируются): %s",
             len(cfg.store_assignment.store_to_inst),
             len(cfg.store_assignment.instance_stores),
             cfg.store_assignment.sha256[:12], cfg.day_hard_end_h,
             cfg.tz.key, ", ".join(sorted(TEST_STORES)))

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
