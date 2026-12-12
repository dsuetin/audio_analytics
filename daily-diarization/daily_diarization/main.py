"""daily_diarization.main — точка входа сервиса (24/7 или one-shot).

Один процесс = один жизненный цикл (см. STAGE1_AUDIT_REPORT.md):

  S3 `audio-sessions` (все магазины) -> discovery (planner: сессии/блоки/
  минуты в PG) -> spool (pcm.wav, verify sha256) -> ДВЕ НЕЗАВИСИМЫЕ
  транзакционные очереди:
     q_asr      -> Parakeet worker (60-s минуты, 1 запрос/минута);
     q_nemotron -> Nemotron worker (60-min блоки, stateful, 60-s запросы,
                   финализация is_last на границе блока);
  -> merge (align_words ОТДЕЛЬНО на каждом блоке, speaker-offset в
  пределах непрерывной сессии) -> day-finalize (30 мин БЕЗ нового
  S3-аудио) -> daily JSON (reports/diarization_daily/<store31>/<date>.json
  + S3-копия).

РЕЖИМЫ:
  24/7 (по умолчанию): день = сегодня в DD_TIMEZONE. Первый проход —
  catch-up всего дня с нуля (discovery инкрементален: новые сессии
  прилепляются без разрывов и дублей, пере-инференс сохранённых
  валидных результатов НЕ выполняется — reuse-проверка identity ДО
  inference по каждой модели независимо).
  one-shot (DD_ONE_SHOT=1): бэкилл DD_TARGET_DATE (опц. DD_TARGET_STORE) —
  catch-up + обработка до конца + финализация (force) + exit.

Крэш-восстановление: state живёт в БД (state-файлов нет); при старте
застрявшие q-строки 'active' -> 'pending' (блок в полёте пере-инференсируется
целиком; готовые блоки/минуты — нет, reuse).
"""
from __future__ import annotations

import faulthandler
import logging
import os
import signal
import sys
import threading
import time

from . import __version__
from .asr_worker import run_worker as run_asr
from .config import Config, from_env, today_day
from .db import DB
from .discovery import discover_day
from .finalize import finalize_poll, finalize_store_day
from .health import HealthServer
from .merge import run_merge
from .metrics import Metrics
from .nem_worker import run_worker as run_nem
from .s3io import S3IO

log = logging.getLogger("dd.main")


def _crash_recovery(db: DB, cfg: Config) -> None:
    """Застрявшие после крэша: q 'active' -> 'pending', блоки
    'processing' -> 'ready' (блок уже ЗАКРЫТ — пере-инференс только
    НЕГОТОВого; готовые блоки/минуты не затрагиваются — reuse).

    Integrity-репар (баг v5, 2026-12-05): q-строка 'done' БЕЗ
    сохранённой строки результата (nemotron_blocks / minutes
    completed) — результат фактически потерян: строка возвращается
    в 'pending' на пере-инференс. Валидные 'done' (результат есть в
    БД) НЕ трогаются — повторный прогон идёт по reuse.

    Scope: one-shot-запущенный дочерний процесс (API /api/run)
    восстанавливает ТОЛЬКО свой (день[, магазин]) — строки в полёте
    24/7-процесса не трогаем (и наоборот: 24/7 при старте
    восстанавливает всё — он запускается один)."""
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


def make_state_fn(db: DB, cfg: Config, mode: str,
                  started: float):
    def state() -> dict:
        out: dict = {
            "ok": True, "service": "daily-diarization",
            "variant": "original_no_filter", "version": __version__,
            "mode": mode, "day": today_day(cfg.tz),
            "uptime_s": round(time.monotonic() - started, 1),
        }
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
                    "minutes_done": q["mn_done"], "minutes_total": q["mn_total"],
                    "blocks_merged": q["nb_merged"], "blocks_total": q["nb_total"],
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
             stop: threading.Event) -> int:
    """24/7: discovery + finalize по текущему дню; воркеры — в потоках.
    Первый проход — catch-up дня с нуля (discovery инкрементален)."""
    cur_day = None
    while not stop.is_set():
        day = today_day(cfg.tz)
        if day != cur_day:
            log.info("24x7: день -> %s (catch-up: полный скан дня "
                     "с начала; новые сессии будут прилепляться)", day)
            cur_day = day
        t0 = time.monotonic()
        try:
            discover_day(s3, db, cfg, day)
            for _sd in finalize_poll(db, cfg, s3):
                pass
        except Exception as e:  # noqa: BLE001
            log.warning("24x7: %s", e)
            db.event("poll_error", None, day, error=str(e)[:500])
        metrics.stage("discovery_poll", time.monotonic() - t0, entity=day)
        if _sleep(stop, cfg.discovery_poll_sec):
            break
    return 0


def run_one_shot(db: DB, cfg: Config, s3: S3IO, metrics: Metrics,
                 stop: threading.Event) -> int:
    """Бэкилл DD_TARGET_DATE (все магазины или DD_TARGET_STORE):
    catch-up -> обработка до готовности -> финализация (force) -> exit."""
    day = cfg.target_day
    if not day:
        log.error("one-shot: DD_TARGET_DATE не задан")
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

    # дождаться готовности всех store-дней и финализировать (force).
    # DD_FORCE_REFINALIZE=1 — пересобрать daily JSON уже финализированных
    # store+day (например, в другой results_dir); inference НЕ выполняется
    # (результаты в БД, JSON строится из БД).
    # DD_ONE_SHOT_MAX_MIN (по умолчанию 360) — жёсткий лимит времени
    # ожидания: вместо бесконечной тихой паузы (инцидент 12-04: сиротский
    # claim держал день 10 ч без единой строки в логе) — явный exit 3.
    t0 = time.monotonic()
    iter_n = 0
    while not stop.is_set():
        if (cfg.one_shot_max_min > 0
                and time.monotonic() - t0 > cfg.one_shot_max_min * 60.0):
            log.error(
                "one-shot: превышен лимит времени %d мин — аборт "
                "(день не финализирован; диагностика: q_asr/q_nemotron/"
                "blocks/minutes в БД, события %s)",
                cfg.one_shot_max_min, day)
            return 3
        iter_n += 1
        days = db.fetch(
            f"SELECT store_id, status FROM {db.s}.store_days "
            f"WHERE day=%s", (day,))
        if not days:
            log.warning("one-shot: S3-данных за %s нет", day)
            return 0
        pending = [d for d in days
                   if d["status"] != "finalized" or cfg.force_refinalize]
        if not pending:
            log.warning(
                "one-shot: %s: все store-дни уже finalized и "
                "DD_FORCE_REFINALIZE не задан — пересборка/инференс НЕ "
                "выполнялись (exit 0)", day)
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
                    f"WHERE day=%s", (day,))):
            break
        # 2026-12-11: dead-end детект (инцидент bench4s: failed-минута
        # вечно блокировала merge, one-shot молча выжидал лимит 360 мин).
        # Есть failed-минуты/блоки И очередей пустые — день НЕ финализуем:
        # явный exit 4 + диагностика (failed-состояние уже зафиксировано
        # в q_asr/q_nemotron + minutes/nemotron_blocks; store_days
        # намеренно остаётся 'active', чтобы RESUME после исправления
        # причины финализировал автоматически).
        pend_stores = [d["store_id"] for d in pending]
        dead = db.fetch_one(f"""
            SELECT (SELECT count(*) FROM {db.s}.q_asr
                     WHERE status='failed' AND store_id = ANY(%s)) AS af,
                   (SELECT count(*) FROM {db.s}.q_nemotron
                     WHERE status='failed' AND store_id = ANY(%s)) AS nf,
                   (SELECT count(*) FROM {db.s}.q_asr
                     WHERE status IN ('pending','active')
                       AND store_id = ANY(%s)) AS qp,
                   (SELECT count(*) FROM {db.s}.q_nemotron
                     WHERE status IN ('pending','active')
                       AND store_id = ANY(%s)) AS qnp""",
            (pend_stores, pend_stores, pend_stores, pend_stores))
        if (int(dead["af"]) + int(dead["nf"]) > 0
                and int(dead["qp"]) + int(dead["qnp"]) == 0):
            fails = db.fetch(f"""
                SELECT 'asr' AS q, store_id, day, session_seq,
                       minute_no, block_seq, attempts, left(error,160) AS e
                FROM {db.s}.q_asr
                WHERE status='failed' AND store_id = ANY(%s)
                UNION ALL
                SELECT 'nem', store_id, day, session_seq, NULL,
                       block_seq, attempts, left(error,160)
                FROM {db.s}.q_nemotron
                WHERE status='failed' AND store_id = ANY(%s)
                ORDER BY store_id, q, session_seq,
                         COALESCE(minute_no, block_seq)""",
                (pend_stores, pend_stores))
            detail = "; ".join(
                f"{f['q']} {f['store_id'][:24]} {f['day']} "
                f"s{f['session_seq']}"
                f"{('m' + str(f['minute_no'])) if f['minute_no'] is not None else ('b' + str(f['block_seq']))}"
                f" att={f['attempts']}: {f['e']}"
                for f in fails)
            log.error("one-shot: DEAD-END: %d failed-строк(и), очереди "
                      "пустые — день не финализуем (exit 4). "
                      "Диагностика: %s. Лечение: исправить причину, "
                      "сбросить failed-минуты в pending, повторить "
                      "RESUME.", len(fails), detail)
            db.event("one_shot_dead_end", None, day,
                     n_failed=len(fails), detail=detail[:1000])
            return 4
        # диагностика ожидания: каждые ~60 c — фактическое состояние
        # очередей (раньше ожидание было бесконечным и ТИХИМ)
        if pending and iter_n % 4 == 0:
            w = db.fetch_one(f"""SELECT
                (SELECT count(*) FROM {db.s}.q_asr
                 WHERE status IN ('pending','active')) AS qa,
                (SELECT count(*) FROM {db.s}.q_nemotron
                 WHERE status IN ('pending','active')) AS qn,
                (SELECT count(*) FROM {db.s}.blocks
                 WHERE status <> 'merged') AS un,
                (SELECT count(*) FROM {db.s}.minutes
                 WHERE status IN ('planned','failed')) AS mp
            """)
            log.info("one-shot: жду (t=%.0f c): q_asr=%s q_nem=%s "
                     "unmerged=%s minutes_open=%s",
                     time.monotonic() - t0, w["qa"], w["qn"],
                     w["un"], w["mp"])
        _sleep(stop, 15.0)
    return 0 if not stop.is_set() else 1


def main(argv=None) -> int:
    cfg = from_env()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
        stream=sys.stdout)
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
    # диагностика зависаний: kill -USR1 <pid> -> дампы стеков всех потоков
    faulthandler.register(signal.SIGUSR1, all_threads=True)

    mode = "one-shot" if cfg.one_shot else "24x7"
    started = time.monotonic()
    health = HealthServer(cfg.health_port, make_state_fn(db, cfg, mode,
                                                         started),
                          metrics.summary, db=db, cfg=cfg)
    health.start()
    log.info("pid=%d", os.getpid())

    for name, fn in (("asr-worker", run_asr), ("nem-worker", run_nem),
                     ("merge", run_merge)):
        threading.Thread(target=fn, args=(db, cfg, stop.is_set),
                         name=name, daemon=True).start()
    log.info("daily-diarization v%s: %s (gap>%d ms, idle=%d ms, "
             "block<=%d ms, frag=%ds, nem-req=%.1fs)", __version__, mode,
             cfg.gap_threshold_ms, cfg.day_idle_ms, cfg.block_cap_ms,
             cfg.frag_s, cfg.nem_request_s)

    try:
        if cfg.one_shot:
            rc = run_one_shot(db, cfg, s3, metrics, stop)
        else:
            rc = run_24x7(db, cfg, s3, metrics, stop)
    finally:
        health.stop()
        metrics.close()
    log.info("daily-diarization: exit %d", rc)
    return rc


if __name__ == "__main__":
    sys.exit(main())
