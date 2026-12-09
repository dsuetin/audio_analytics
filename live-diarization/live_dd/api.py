"""live_dd.api — HTTP-API сервиса (порт LIVE_HEALTH_PORT, 8028).

Эндпоинты (обслуживает health.py):
  GET  /health                          — состояние (healthcheck, как было)
  GET  /metrics                         — счётчики (как было)
  GET  /api/store-days                  — все store+day с статусами
  GET  /api/progress?date=YYYY-MM-DD[&store=<store_id>]
                                         — РЕАЛЬНЫЙ прогресс обработки дня
  GET  /api/daily?date=YYYY-MM-DD&store=<store_id>
                                         — готовый daily JSON (если есть)
  POST /api/run  {"date": "YYYY-MM-DD",
                  "store": "<store_id>" (опц., по умолчанию все),
                  "results_dir": "/reports_..." (опц. — отдельное
                                         пространство результатов),
                  "force_refinalize": true (опц. — пересобрать JSON
                                         уже финализированного дня,
                                         inference НЕ выполняется)}
                                         — запуск one-shot-обработки
                                         УКАЗАННОЙ ДАТЫ дочерним процессом
                                         (те же алгоритмы, что в 24/7;
                                         24/7-цикл текущего дня не
                                         прерывается — общий пул очередей)

Прогресс строится ТОЛЬКО из состояния БД (nf.*), а не из таймера:
  * обнаружено/считано (spool)/обработано/в обработке/осталось по
    VAD-сессиям, минутам (Parakeet) и блокам (Nemotron);
  * этап: discovery -> asr -> nemotron -> merge -> finalize -> done;
  * процент = доля завершённых единиц работы (минуты + nem-блоки);
  * ошибки (plan_error/discovery_error/asr_error/nem_error) с последней
    причиной;
  * reuse — сколько результатов ВЗЯТО ИЗ ХРАНИЛИЩА без пере-инференса
    (события asr_reuse/asr_inferred, nem_reuse/nem_inferred) — отдельно
    от нового inference.
"""
from __future__ import annotations

import json
import logging
import os
import re
import subprocess
import sys
import time
from typing import Optional

from .config import Config, day8
from .db import DB
from .spool import store31

log = logging.getLogger("ld.api")

_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _run_key(date: str, store: Optional[str]) -> str:
    return f"run:{date}:{store31(store) if store else 'ALL'}"


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(int(pid), 0)
        return True
    except (OSError, ValueError):
        return False


# ---------------------------------------------------------------------------
# store-days
# ---------------------------------------------------------------------------
def store_days_list(db: DB, cfg: Config) -> list:
    rows = db.fetch(
        f"""SELECT store_id, day, status, day_processing_id,
                   first_audio_wall_ms, last_audio_wall_ms,
                   n_vad_sessions, n_sessions, n_blocks,
                   n_words, n_segments, n_speakers, coverage_pct,
                   json_path, json_sha256, finalized_at,
                   created_at, updated_at
            FROM {db.s}.store_days ORDER BY day, store_id""")
    out = []
    for r in rows:
        out.append({
            "store_id": r["store_id"], "day": r["day"], "status": r["status"],
            "day_processing_id": r["day_processing_id"],
            "first_audio_wall_ms": (int(r["first_audio_wall_ms"])
                                    if r["first_audio_wall_ms"] else None),
            "last_audio_wall_ms": (int(r["last_audio_wall_ms"])
                                   if r["last_audio_wall_ms"] else None),
            "n_vad_sessions": int(r["n_vad_sessions"]),
            "n_sessions": int(r["n_sessions"]),
            "n_blocks": int(r["n_blocks"]),
            "n_words": (int(r["n_words"]) if r["n_words"] is not None
                        else None),
            "n_segments": (int(r["n_segments"]) if r["n_segments"] is not None
                           else None),
            "n_speakers": (int(r["n_speakers"])
                           if r["n_speakers"] is not None else None),
            "coverage_pct": (round(float(r["coverage_pct"]), 2)
                             if r["coverage_pct"] is not None else None),
            "json_path": r["json_path"], "json_sha256": r["json_sha256"],
            "finalized_at": (r["finalized_at"].isoformat()
                             if r["finalized_at"] else None),
        })
    return out


# ---------------------------------------------------------------------------
# progress
# ---------------------------------------------------------------------------
def progress_for_day(db: DB, cfg: Config, date: str,
                     store: Optional[str] = None) -> dict:
    """Реальный прогресс обработки `date` (все магазины или `store`)."""
    if not _DATE_RE.match(date or ""):
        raise ValueError(f"некорректная дата: {date!r} (нужно YYYY-MM-DD)")

    s = db.s
    st = store or None
    cond = [f"day=%s"] + (["store_id=%s"] if st else [])
    cparams: list = [date] + ([st] if st else [])

    # --- VAD-сессии ---
    r = db.fetch_one(
        f"""SELECT
             count(*) AS n_vad,
             count(*) FILTER (WHERE state='listed') AS n_listed,
             count(*) FILTER (WHERE state='closed') AS n_spooled,
             count(*) FILTER (WHERE state='corrupt') AS n_corrupt
            FROM {s}.vad_sessions WHERE {' AND '.join(cond)}""",
        tuple(cparams))
    n_vad = int(r["n_vad"])
    n_listed = int(r["n_listed"])
    n_spooled = int(r["n_spooled"])
    n_corrupt = int(r["n_corrupt"])

    # --- непрерывные сессии / блоки ---
    r2 = db.fetch_one(
        f"""SELECT
             count(*) AS n_sessions,
             count(*) FILTER (WHERE status='open') AS n_open
            FROM {s}.sessions WHERE {' AND '.join(cond)}""",
        tuple(cparams))
    r3 = db.fetch_one(
        f"""SELECT
             count(*) AS n_blocks,
             count(*) FILTER (WHERE status='merged') AS n_merged,
             count(*) FILTER (WHERE status IN ('planned','ready','processing',
                                               'completed'))
                 AS n_unmerged,
             count(*) FILTER (WHERE status IN ('completed','merged'))
                 AS n_nem_done,
             count(*) FILTER (WHERE status='processing') AS n_processing,
             count(*) FILTER (WHERE status IN ('planned','ready'))
                 AS n_pending
            FROM {s}.blocks WHERE {' AND '.join(cond)}""",
        tuple(cparams))

    # --- минуты (Parakeet) ---
    r4 = db.fetch_one(
        f"""SELECT
             count(*) AS n_minutes,
             count(*) FILTER (WHERE status='completed') AS n_minutes_done,
             count(*) FILTER (WHERE status='failed') AS n_minutes_failed,
             coalesce(sum(n_words) FILTER (WHERE status='completed'), 0)
                 AS n_words
            FROM {s}.minutes WHERE {' AND '.join(cond)}""",
        tuple(cparams))
    r5 = db.fetch_one(
        f"""SELECT
             count(*) FILTER (WHERE status='pending') AS n_pending,
             count(*) FILTER (WHERE status='active') AS n_active,
             count(*) FILTER (WHERE status='failed') AS n_failed
            FROM {s}.q_asr WHERE {' AND '.join(cond)}""",
        tuple(cparams))

    # --- Nemotron-блоки ---
    r6 = db.fetch_one(
        f"""SELECT
             count(*) AS n_nb,
             count(*) FILTER (WHERE status='completed') AS n_nb_done,
             count(*) FILTER (WHERE status='failed') AS n_nb_failed,
             coalesce(sum(n_segments)
                      FILTER (WHERE status='completed'), 0) AS n_segments
            FROM {s}.nemotron_blocks WHERE {' AND '.join(cond)}""",
        tuple(cparams))
    r7 = db.fetch_one(
        f"""SELECT
             count(*) FILTER (WHERE status='pending') AS n_pending,
             count(*) FILTER (WHERE status='active') AS n_active,
             count(*) FILTER (WHERE status='failed') AS n_failed
            FROM {s}.q_nemotron WHERE {' AND '.join(cond)}""",
        tuple(cparams))

    # --- store_days + JSON ---
    sd_rows = db.fetch(
        f"""SELECT store_id, status, first_audio_wall_ms, last_audio_wall_ms,
                   n_vad_sessions, n_sessions, n_blocks, json_path,
                   json_sha256, finalized_at, coverage_pct
            FROM {s}.store_days WHERE {' AND '.join(cond)}
            ORDER BY store_id""", tuple(cparams))

    # --- ошибки ---
    r8 = db.fetch_one(
        f"""SELECT
             count(*) FILTER (WHERE event='plan_error') AS n_plan,
             count(*) FILTER (WHERE event='discovery_error') AS n_disc,
             count(*) FILTER (WHERE event='asr_error') AS n_asr,
             count(*) FILTER (WHERE event='nem_error') AS n_nem
            FROM {s}.events WHERE day=%s{
                ' AND store_id=%s' if st else ''}""",
        (date, st) if st else (date,))
    last_err = db.fetch_one(
        f"""SELECT event, detail->>'error' AS err, ts
            FROM {s}.events
            WHERE day=%s AND event IN ('plan_error','discovery_error',
                                       'asr_error','nem_error',
                                       'finalize_error')
                  {('AND store_id=%s') if st else ''}
            ORDER BY ts DESC LIMIT 1""",
        (date, st) if st else (date,))

    # --- reuse (события, пишутся воркерами с v2.1) ---
    r9 = db.fetch_one(
        f"""SELECT
             count(*) FILTER (WHERE event='asr_reuse') AS asr_reuse,
             count(*) FILTER (WHERE event='asr_inferred') AS asr_inferred,
             count(*) FILTER (WHERE event='nem_reuse') AS nem_reuse,
             count(*) FILTER (WHERE event='nem_inferred') AS nem_inferred
            FROM {s}.events WHERE day=%s{
                ' AND store_id=%s' if st else ''}""",
        (date, st) if st else (date,))

    # --- запущенный через API run (если есть) ---
    run_rec = None
    rk = _run_key(date, st)
    raw = db.kv_get(rk)
    if raw:
        alive = _pid_alive(int(raw.get("pid") or 0))
        finalized = bool(sd_rows) and all(
            d["status"] == "finalized" for d in sd_rows)
        run_rec = {
            "pid": int(raw.get("pid") or 0),
            "started_at": raw.get("started_at"),
            "log": raw.get("log"),
            "results_dir": raw.get("results_dir"),
            "status": ("finished" if (alive or finalized) else
                       ("running" if alive else "exited")),
            "alive": alive,
        }
        if not alive:
            run_rec["status"] = "finished" if finalized else "exited"

    # --- этап и процент (из состояния, не таймер) ---
    n_minutes = int(r4["n_minutes"])
    n_minutes_done = int(r4["n_minutes_done"])
    n_minutes_failed = int(r4["n_minutes_failed"])
    n_minutes_pending = int(r5["n_pending"])
    n_minutes_active = int(r5["n_active"])
    n_blocks = int(r3["n_blocks"])
    n_merged = int(r3["n_merged"])
    n_unmerged = int(r3["n_unmerged"])
    # nem-единицы считаются по BLOCKS (канонический набор часовых
    # блоков): nemotron_blocks строится воркером по мере готовности,
    # поэтому на раннем этапе его count() занижает объём.
    n_nem_total = n_blocks
    n_nem_done = int(r3["n_nem_done"])
    n_nem_processing = int(r3["n_processing"])
    n_nem_pending = int(r3["n_pending"])
    n_nb_pending = int(r7["n_pending"])
    n_nb_active = int(r7["n_active"])

    all_finalized = bool(sd_rows) and all(
        d["status"] == "finalized" for d in sd_rows)
    if not sd_rows:
        stage = "discovery"
    elif n_blocks == 0:
        stage = "discovery"
    elif n_minutes_pending + n_minutes_active > 0:
        stage = "asr"
    elif n_nem_pending + n_nem_processing > 0:
        stage = "nemotron"
    elif n_unmerged > 0:
        stage = "merge"
    elif all_finalized:
        stage = "done"
    else:
        stage = "finalize"

    total_units = n_minutes + n_nem_total
    done_units = n_minutes_done + n_nem_done
    percent = round(100.0 * done_units / total_units, 1) if total_units else 0.0
    if stage == "done":
        percent = 100.0

    # --- хвост лога запущенного через API run (причина ошибки) ---
    log_tail: Optional[list] = None
    if run_rec and run_rec.get("log"):
        try:
            with open(run_rec["log"], "rb") as f:
                f.seek(0, os.SEEK_END)
                size = f.tell()
                f.seek(max(0, size - 6000))
                tail = f.read().decode("utf-8", "replace")
            log_tail = tail.splitlines()[-15:]
        except OSError:
            log_tail = None

    return {
        "date": date,
        "store": st,
        "stage": stage,
        "percent": percent,
        "counts": {
            "vad_sessions_discovered": n_vad,
            "vad_sessions_listed": n_listed,      # ещё не спланированы
            "vad_sessions_spooled": n_spooled,    # считаны + верифицированы
            "vad_sessions_corrupt": n_corrupt,
            "sessions_continuous": int(r2["n_sessions"]),
            "sessions_open": int(r2["n_open"]),
            "blocks_total": n_blocks,
            "blocks_merged": n_merged,
            "blocks_unmerged": n_unmerged,
            "minutes_total": n_minutes,
            "minutes_done": n_minutes_done,
            "minutes_failed": n_minutes_failed,
            "minutes_processing": n_minutes_active,
            "minutes_pending": n_minutes_pending,
            "minutes_left": (n_minutes - n_minutes_done -
                             n_minutes_failed),
            "nem_blocks_total": n_nem_total,
            "nem_blocks_done": n_nem_done,
            "nem_blocks_failed": int(r7["n_failed"]),
            "nem_blocks_processing": n_nem_processing,
            "nem_blocks_pending": n_nem_pending,
            "nem_blocks_left": n_nem_total - n_nem_done,
            "queue": {
                "asr_pending": int(r5["n_pending"]),
                "asr_active": int(r5["n_active"]),
                "asr_failed": int(r5["n_failed"]),
                "nem_pending": n_nb_pending,
                "nem_active": n_nb_active,
                "nem_failed": int(r7["n_failed"]),
            },
            "n_words": int(r4["n_words"]),
            "n_segments": int(r6["n_segments"]),
        },
        "errors": {
            "plan": int(r8["n_plan"]), "discovery": int(r8["n_disc"]),
            "asr": int(r8["n_asr"]), "nem": int(r8["n_nem"]),
            "last": ({
                "event": last_err["event"], "error": last_err.get("err"),
                "at": last_err["ts"].isoformat(),
            } if last_err else None),
        },
        "reuse": {
            "asr_minutes_reused": int(r9["asr_reuse"]),
            "asr_minutes_inferred": int(r9["asr_inferred"]),
            "nem_blocks_reused": int(r9["nem_reuse"]),
            "nem_blocks_inferred": int(r9["nem_inferred"]),
        },
        "store_days": [{
            "store_id": d["store_id"], "status": d["status"],
            "n_vad_sessions": int(d["n_vad_sessions"]),
            "n_sessions": int(d["n_sessions"]),
            "n_blocks": int(d["n_blocks"]),
            "first_audio_wall_ms": (int(d["first_audio_wall_ms"])
                                    if d["first_audio_wall_ms"] else None),
            "last_audio_wall_ms": (int(d["last_audio_wall_ms"])
                                   if d["last_audio_wall_ms"] else None),
            "coverage_pct": (round(float(d["coverage_pct"]), 2)
                             if d["coverage_pct"] is not None else None),
            "json_path": d["json_path"],
            "finalized_at": (d["finalized_at"].isoformat()
                             if d["finalized_at"] else None),
        } for d in sd_rows],
        "run": run_rec,
        "log_tail": log_tail,
        "updated_at_ms": int(time.time() * 1000),
    }


def daily_json_file(cfg: Config, store: str, date: str) -> Optional[str]:
    path = os.path.join(cfg.reports_daily_dir, store31(store), f"{date}.json")
    return path if os.path.isfile(path) else None


def daily_json_payload(cfg: Config, store: str, date: str) -> Optional[dict]:
    path = daily_json_file(cfg, store, date)
    if path is None:
        return None
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


# ---------------------------------------------------------------------------
# launch one-shot run для указанной даты
# ---------------------------------------------------------------------------
def launch_one_shot(cfg: Config, date: str, store: Optional[str] = None,
                    results_dir: Optional[str] = None,
                    force_refinalize: bool = False,
                    db: Optional[DB] = None) -> dict:
    """Запуск one-shot-обработки `date` ДОЧЕРНИМ процессом (те же
    алгоритмы 24/7-сервиса). Текущий 24/7-цикл не прерывается:
    очереди общие (транзакционные), планирование пер-(store, day).

    - store=None — все магазины дня;
    - results_dir — отдельное пространство результатов (JSON пишется
      туда; БД результатов одна — повторные результаты пере-
      инференсируются только если identity не совпала);
    - force_refinalize — пересобрать daily JSON уже финализированных
      store+day (inference НЕ выполняется).
    """
    if not _DATE_RE.match(date or ""):
        raise ValueError(f"некорректная дата: {date!r} (нужно YYYY-MM-DD)")
    if store is not None and not store.strip():
        raise ValueError("store: пустая строка")
    store = (store or "").strip() or None
    if results_dir is not None:
        results_dir = results_dir.strip()
        if not results_dir.startswith("/reports"):
            raise ValueError(
                "results_dir должен быть абсолютным путём /reports* "
                "(отдельное пространство результатов)")
        if os.path.dirname(results_dir) and not os.path.isdir(
                os.path.dirname(results_dir)):
            os.makedirs(os.path.dirname(results_dir), exist_ok=True)
        os.makedirs(results_dir, exist_ok=True)
    else:
        results_dir = None

    # уже активный run для того же (date, store)?
    if db is not None:
        raw = db.kv_get(_run_key(date, store))
        if raw and _pid_alive(int(raw.get("pid") or 0)):
            return {
                "ok": False,
                "error": (f"уже запущена обработка {date} "
                          f"({store or 'ALL'}), pid={raw.get('pid')}; "
                          f"ждите завершения (прогресс: /api/progress)"),
                "running": raw,
            }

    env = dict(os.environ)
    env["LIVE_ONE_SHOT"] = "1"
    env["LIVE_TARGET_DATE"] = date
    env["LIVE_HEALTH_PORT"] = "0"        # дочерний процесс без HTTP-порта
    if store:
        env["LIVE_TARGET_STORE"] = store
    else:
        env.pop("LIVE_TARGET_STORE", None)
    if results_dir:
        env["DIARIZATION_REPORTS_DIR"] = results_dir
    else:
        env.pop("DIARIZATION_REPORTS_DIR", None)
    if force_refinalize:
        env["LIVE_FORCE_REFINALIZE"] = "1"
    else:
        env.pop("LIVE_FORCE_REFINALIZE", None)

    ts = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    tag = store31(store) if store else "ALL"
    log_dir = os.path.join(cfg.metrics_dir, "runs")
    os.makedirs(log_dir, exist_ok=True)
    log_path = os.path.join(log_dir, f"{date}_{tag}_{ts}.log")
    fh = open(log_path, "ab")
    app_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    proc = subprocess.Popen(
        [sys.executable, "-m", "live_dd.main"],
        env=env, stdout=fh, stderr=subprocess.STDOUT,
        start_new_session=True, cwd=app_dir)
    fh.close()

    rec = {
        "pid": proc.pid, "date": date, "store": store,
        "started_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "log": log_path, "results_dir": results_dir,
        "force_refinalize": bool(force_refinalize),
    }
    if db is not None:
        db.kv_set(_run_key(date, store), rec)
        db.event("api_run_launched", store, date,
                 pid=proc.pid, log=log_path,
                 results_dir=results_dir,
                 force_refinalize=bool(force_refinalize))
    log.info("api: запуск one-shot %s store=%s pid=%d log=%s "
             "results_dir=%s", date, store or "ALL", proc.pid, log_path,
             results_dir or "(default)")
    return {
        "ok": True, "pid": proc.pid, "date": date, "store": store,
        "log": log_path, "results_dir": results_dir,
        "progress": f"/api/progress?date={date}"
                    + (f"&store={store}" if store else ""),
        "note": ("обработка идёт дочерним процессом; 24/7-цикл текущего "
                 "дня продолжается (общие очереди, reuse без "
                 "пере-инференса)"),
    }
