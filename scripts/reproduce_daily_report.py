#!/usr/bin/env python3
"""reproduce_daily_report — побайтовое воспроизведение эталонного daily JSON.

Запускает ИСХОДНЫЙ алгоритм, которым был получен эталонный отчёт за
2026-12-01 (OneShot `daily-diarization` v2.1, первоначальный лог
/tmp/opencode/oneshot_20261201_v6b.log, финализация 2026-12-05 20:42 MSK):

  S3 audio-sessions -> discovery (planner: сессии/блоки/минуты в PG)
  -> spool (PCM, verify sha256) -> q_asr Parakeet Ultra (60-s минуты)
  -> q_nemotron Nemotron (часовые блоки)
  -> merge (align_words ОТДЕЛЬНО на каждом блоке + глобальный
     speaker-offset в пределах непрерывной сессии)
  -> finalize -> daily JSON <reports_dir>/diarization_daily/<store31>/<date>.json
     (+ копия в S3 art-бакет).

Merge — НЕ добавленная стадия: это часть исходного алгоритма. В логе
первоначального формирования эталона (v6b) ровно 13 строк dd.merge по
одной на блок; 62 глобальных speaker ID эталонного JSON (48+10+4 по
трём непрерывным сессиям) — именно результат merge (model_id + offset
суммы max(model_id) предыдущих блоков сессии). Без merge JSON не может
сознательно совпасть с эталоном.

Определённость воспроизведения (replay) для побайтового совпадения
с историческим эталоном (см. docs/diarization_service/
ONE_SHOT_BYTE_VALIDATION_20261201.md):
  * СВЕЖАЯ scratch-БД -> processing.n_finalizations=1 и
    processing.finalized_at=null (как у эталона, финализация #1);
  * пред-заполнение nf.store_days эталонным day_processing_id
    (planner.py:_ensure_store_day берёт UUID из существующей строки,
    иначе создаёт новый uuid4);
  * DD_FIXED_GENERATED_AT_MS = generated_at_ms эталона (у эталона это
    wall-clock момента его финализации; без фикса любое другое время);
  * DD_REPLAY_COMPAT=1 — не писать события asr_reuse/asr_inferred
    (эталон собран сборкой ДО ASR-логирования; его processing.reuse
    = 0/0; текущий код без флага дал бы asr_minutes_inferred=690).
Слова/сегменты/таймстемпы/спикеры/покрытие — детерминированы
аудио + моделями + кодом (доказано byteval-прогоном 2026-12-06:
cmp IDENTICAL).

Изоляция: отдельная scratch-БД (daily_dd_nofilter_repro_<date>),
отдельный каталог результатов (reports/diarization_repro_<date>/),
отдельный S3 art-бакет (diarization-daily-repro<date>). Production-БД,
production-отчёты и production art-бакет НЕ трогаются. Aудио берётся
только из существующего S3 audio-sessions (read-only).

Запуск (ручной):
  python3 scripts/reproduce_daily_report.py \
      --date 2026-12-01 --store 'г_Минеральные_Воды_ул_Московская_д_29_6'
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import threading
import time

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOG_DIR = "/tmp/opencode"
PROD_DB = "daily_dd_nofilter"          # production-БД — НЕ трогаем
PROD_ART = "diarization-daily"         # production art-бакет — НЕ трогаем
REPRO_DB_PREFIX = "daily_dd_nofilter_repro_"
PSQL = ["docker", "exec", "postgres", "psql", "-U", "speech",
        "-d", PROD_DB, "-v", "ON_ERROR_STOP=1"]


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def psql(sql: str, quiet: bool = True) -> str:
    cmd = PSQL + (["-t", "-A"] if quiet else []) + ["-c", sql]
    r = subprocess.run(cmd, capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(f"psql failed: {r.stderr.strip()}")
    return r.stdout


def db_exists(name: str) -> bool:
    return psql(
        f"SELECT 1 FROM pg_database WHERE datname={name!r}", True) == "1"


def db_has_data(name: str) -> bool:
    r = subprocess.run(
        PSQL + ["-d", name, "-t", "-A", "-c",
                "SELECT count(*) FROM nf.store_days"],
        capture_output=True, text=True)
    if r.returncode != 0:
        return False  # схемы нет -> пусто
    return r.stdout.strip() not in ("", "0")


def ensure_scratch_db(name: str, recreate: bool) -> None:
    if db_exists(name):
        if db_has_data(name):
            if not recreate:
                sys.exit(f"ОШИБКА: БД {name} существует и НЕ пуста. "
                         f"Повторный прогон в чистом виде невозможен; "
                         f"для сброса используйте --recreate-db.")
            psql(f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                 f"WHERE datname={name!r}", True)
            psql(f'DROP DATABASE "{name}"', True)
            print(f"[db] {name}: сброшена (--recreate-db)")
        else:
            print(f"[db] {name}: существует, пустая — использую")
            return
    psql(f'CREATE DATABASE "{name}"', True)
    print(f"[db] {name}: создана")


PRESEED_SQL = """
CREATE SCHEMA IF NOT EXISTS nf;
CREATE TABLE IF NOT EXISTS nf.store_days (
    store_id            TEXT NOT NULL,
    day                 TEXT NOT NULL,
    day_processing_id   TEXT NOT NULL,
    status              TEXT NOT NULL,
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
INSERT INTO nf.store_days (store_id, day, day_processing_id, status)
VALUES ({store!r}, {day!r}, {proc_id!r}, 'active')
ON CONFLICT (store_id, day) DO NOTHING;
"""


def field_diff(a: dict, b: dict) -> list[str]:
    out: list[str] = []

    def walk(x, y, path=""):
        if type(x) is not type(y):
            out.append(f"{path}: TYPE {type(x).__name__} vs {type(y).__name__}")
            return
        if isinstance(x, dict):
            for k in sorted(set(x) | set(y)):
                if k not in x:
                    out.append(f"{path}/{k}: ONLY_NEW {str(y[k])[:90]!r}")
                elif k not in y:
                    out.append(f"{path}/{k}: ONLY_REF {str(x[k])[:90]!r}")
                else:
                    walk(x[k], y[k], f"{path}/{k}")
        elif isinstance(x, list):
            if len(x) != len(y):
                out.append(f"{path}: LEN {len(x)} vs {len(y)}")
            for i, (p, q) in enumerate(zip(x, y)):
                if p != q:
                    walk(p, q, f"{path}[{i}]")
        elif x != y:
            out.append(f"{path}: REF={x!r} NEW={y!r}")

    walk(a, b)
    return out


def next_log(date8: str) -> str:
    n = 1
    while os.path.exists(f"{LOG_DIR}/repro_{date8}_run{n}.log"):
        n += 1
    return f"{LOG_DIR}/repro_{date8}_run{n}.log"


# --- реальный прогресс: состояние scratch-БД (не таймер) -----------------

PROGRESS_SQL = """SELECT
  (SELECT count(*) FROM nf.minutes) || '|' ||
  (SELECT count(*) FROM nf.minutes WHERE status='completed') || '|' ||
  (SELECT count(*) FROM nf.minutes WHERE status='failed') || '|' ||
  (SELECT count(*) FROM nf.q_asr WHERE status IN ('pending','active')) || '|' ||
  (SELECT count(*) FROM nf.q_asr WHERE status='failed') || '|' ||
  (SELECT coalesce(max(attempts), 0) FROM nf.q_asr) || '|' ||
  (SELECT count(*) FROM nf.blocks) || '|' ||
  (SELECT count(*) FROM nf.blocks WHERE status='merged') || '|' ||
  (SELECT count(*) FROM nf.nemotron_blocks WHERE status='completed') || '|' ||
  (SELECT count(*) FROM nf.q_nemotron WHERE status IN ('pending','active')) || '|' ||
  (SELECT count(*) FROM nf.q_nemotron WHERE status='failed') || '|' ||
  coalesce((SELECT status FROM nf.store_days
            WHERE store_id={store!r} AND day={day!r}), '-') || '|' ||
  coalesce((SELECT to_char(max(completed_at), 'HH24:MI:SS')
            FROM nf.minutes), '-')"""


def db_progress(dbname: str, store: str, day: str) -> list:
    """Один запрос: фактическое состояние конвейера в scratch-БД."""
    r = subprocess.run(
        PSQL + ["-d", dbname, "-t", "-A", "-c",
                PROGRESS_SQL.format(store=store, day=day)],
        capture_output=True, text=True)
    if r.returncode != 0:
        return []
    parts = r.stdout.strip().split("|")
    if len(parts) != 13:
        return []
    return [int(x) for x in parts[:11]] + [parts[11], parts[12]]


def _fmt_dur(s: float) -> str:
    s = max(0, int(s))
    return f"{s // 3600:d}:{s % 3600 // 60:02d}:{s % 60:02d}"


def _pump(proc, log: str, quiet: bool) -> None:
    """Поток: вывод контейнера -> лог-файл (+консоль, если не --quiet)."""
    with open(log, "wb") as lf:
        for raw in iter(proc.stdout.readline, b""):
            lf.write(raw)
            lf.flush()
            if not quiet:
                sys.stdout.write(raw.decode(errors="replace"))
                sys.stdout.flush()


def _stop_proc(proc) -> None:
    proc.terminate()
    try:
        proc.wait(timeout=60)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=60)


def run_with_progress(cmd: list, log: str, dbname: str, store: str,
                      day: str, stall_min: int, max_min: int,
                      quiet: bool) -> int:
    """Запуск OneShot с мониторингом ФАКТИЧЕСКОГО прогресса из
    scratch-БД: фаза, % (минуты + nem-блоки + finalize), elapsed, ETA
    (скользящее окно 10 мин), ошибки/retry, последняя активность.
    Контролируемые лимиты: stall (нет новых результатов) и общий
    лимит времени — явный аборт с кодом 2/3, а не бесконечный вис."""
    t0 = time.time()
    proc = subprocess.Popen(cmd, cwd=REPO, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT)
    threading.Thread(target=_pump, args=(proc, log, quiet),
                     daemon=True).start()
    history: list[tuple[float, int]] = []
    last_units, last_change = -1, time.time()
    while proc.poll() is None:
        time.sleep(15)
        now = time.time()
        # --- жёсткие лимиты проверяются всегда (даже до появления БД) ---
        if max_min > 0 and now - t0 > max_min * 60:
            print(f"\n[progress] ПРЕВЫШЕН общий лимит времени "
                  f"{max_min} мин — аборт. Лог: {log}", flush=True)
            _stop_proc(proc)
            return 3
        p = db_progress(dbname, store, day)
        if len(p) != 13:
            print(f"[progress {time.strftime('%H:%M:%S')}] "
                  f"ожидание БД (discovery) | elapsed {_fmt_dur(now - t0)}",
                  flush=True)
            continue
        (mn_total, mn_done, mn_failed, qa_open, qa_failed, qa_max_att,
         nb_total, nb_merged, nb_nem_done, qn_open, qn_failed,
         sd_status, last_mn) = p
        units = (mn_done + nb_nem_done
                 + (1 if sd_status == "finalized" else 0))
        total = mn_total + nb_total + 1
        history.append((now, units))
        history = [h for h in history if now - h[0] <= 600]
        if units != last_units:
            last_units, last_change = units, now
        if len(history) >= 2 and units > history[0][1]:
            rate = (units - history[0][1]) / max(1.0, now - history[0][0])
            eta = (total - units) / rate
        else:
            rate, eta = 0.0, None
        if mn_total == 0:
            phase = "discovery"
        elif mn_done < mn_total:
            phase = "ASR"
        elif nb_nem_done < nb_total:
            phase = "Nemotron"
        elif nb_merged < nb_total:
            phase = "merge"
        elif sd_status != "finalized":
            phase = "finalize"
        else:
            phase = "done"
        pct = 100.0 * units / total if total else 0.0
        errs = mn_failed + qa_failed + qn_failed
        print(f"[progress {time.strftime('%H:%M:%S')}] {phase} {pct:5.1f}% "
              f"| ASR {mn_done}/{mn_total} (open {qa_open}, "
              f"max_att {qa_max_att}) | Nem {nb_nem_done}/{nb_total} "
              f"| merged {nb_merged}/{nb_total} | elapsed "
              f"{_fmt_dur(now - t0)} | ETA "
              f"{'~' + _fmt_dur(eta) if eta is not None else '—'} | "
              f"err {errs} | last {last_mn}", flush=True)
        if total > 1 and units < total:
            stall = now - last_change
            if stall_min > 0 and stall > stall_min * 60:
                print(f"\n[progress] STALL: {stall / 60:.0f} мин без новых "
                      f"результатов (лимит {stall_min} мин) — аборт. "
                      f"Состояние: ASR {mn_done}/{mn_total}, Nem "
                      f"{nb_nem_done}/{nb_total}, err={errs}. Лог: {log}",
                      flush=True)
                _stop_proc(proc)
                return 2
    return int(proc.returncode)


def register_viewer(port: int, root: str) -> None:
    """Добавить каталог результатов корнем в viewer (безопасный POST
    /api/roots: только внутри области сканирования, только каталоги с
    >=1 <store31>/<дата>.json). Корни живут до перезапуска viewer."""
    import urllib.request
    url = f"http://127.0.0.1:{port}/api/roots"
    req = urllib.request.Request(
        url, data=json.dumps({"path": root}).encode(),
        headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            body = json.load(r)
        print(f"[viewer] корень добавлен в viewer :{port}: {body['path']}")
        print(f"[viewer] активные корни: "
              f"{', '.join(body.get('roots', []))}")
    except Exception as e:  # noqa: BLE001
        print(f"[viewer] ВНИМАНИЕ: не удалось добавить корень в viewer "
              f":{port}: {e}. JSON готов; корень: {root}", flush=True)


def main() -> int:
    ap = argparse.ArgumentParser(
        description=__doc__.split("\n")[0],
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__.split("Запуск (ручной):", 1)[-1])
    ap.add_argument("--date", default="2026-12-01")
    ap.add_argument("--store",
                    default="г_Минеральные_Воды_ул_Московская_д_29_6")
    ap.add_argument("--ref", default=None,
                    help="эталонный JSON для побайтового сравнения "
                         "(по умолчанию reports/diarization_daily/"
                         "<store31>/<date>.json)")
    ap.add_argument("--db", default=None,
                    help=f"scratch-БД (по умолчанию "
                         f"{REPRO_DB_PREFIX}<YYYYMMDD>)")
    ap.add_argument("--reports-dir", default=None,
                    help="host-каталог результатов (по умолчанию "
                         "reports/diarization_repro_<YYYYMMDD>)")
    ap.add_argument("--art-bucket", default=None,
                    help="S3 art-бакет копии JSON (по умолчанию "
                         "diarization-daily-repro<YYYYMMDD>)")
    ap.add_argument("--recreate-db", action="store_true",
                    help="сбросить scratch-БД, если она существует и не пуста")
    ap.add_argument("--no-pin-generated-at", action="store_true",
                    help="не фиксировать generated_at_ms эталоном "
                         "(wall-clock; побайтовое совпадение невозможно)")
    ap.add_argument("--no-replay-compat", action="store_true",
                    help="писать события asr_reuse/asr_inferred "
                         "(текущее логирование; counters будут не как у эталона)")
    ap.add_argument("--dry-run", action="store_true",
                    help="показать план и команду, не запуская")
    ap.add_argument("--stall-min", type=int, default=30,
                    help="аборт, если НОВЫХ результатов (минуты/блоки) "
                         "нет дольше N минут (по умолчанию 30, 0=выкл)")
    ap.add_argument("--max-runtime-min", type=int, default=360,
                    help="общий лимит времени прогона в минутах "
                         "(по умолчанию 360, 0=выкл)")
    ap.add_argument("--quiet", action="store_true",
                    help="не печатать поток контейнера в консоль "
                         "(только строки [progress])")
    ap.add_argument("--register-viewer", type=int, default=None,
                    metavar="PORT",
                    help="после успешного прогона добавить каталог "
                         "результатов корнем в viewer (POST /api/roots "
                         "http://127.0.0.1:PORT); корни viewer живут до "
                         "его перезапуска")
    args = ap.parse_args()

    date, store = args.date, args.store
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date):
        sys.exit("ОШИБКА: --date в формате YYYY-MM-DD")
    date8 = date.replace("-", "")
    s31 = store[:31]

    # --- эталон ---
    ref_rel = args.ref or f"reports/diarization_daily/{s31}/{date}.json"
    ref = os.path.join(REPO, ref_rel)
    ref_meta = None
    if os.path.exists(ref):
        ref_sha_before = sha256_file(ref)
        rd = json.load(open(ref))
        ref_meta = {
            "path": ref,
            "sha256": ref_sha_before,
            "size": os.path.getsize(ref),
            "generated_at_ms": int(rd["generated_at_ms"]),
            "day_processing_id": rd["day_processing_id"],
        }
        print(f"[ref] {ref_rel}")
        print(f"[ref] size={ref_meta['size']} sha256={ref_meta['sha256']}")
        print(f"[ref] generated_at_ms={ref_meta['generated_at_ms']} "
              f"day_processing_id={ref_meta['day_processing_id']}")
    else:
        print(f"[ref] эталон НЕ НАЙДЕН: {ref_rel} — прогон без "
              f"побайтовой сверки (новая дата)")

    # --- параметры изоляции ---
    db = args.db or f"{REPRO_DB_PREFIX}{date8}"
    if db == PROD_DB or not db.startswith(REPRO_DB_PREFIX):
        sys.exit(f"ОШИБКА: --db должен начинаться с {REPRO_DB_PREFIX!r} "
                 f"(production-БД {PROD_DB} не трогаем)")
    reports_dir = args.reports_dir or f"reports/diarization_repro_{date8}"
    if reports_dir.rstrip("/") == "reports/diarization_daily":
        sys.exit("ОШИБКА: нельзя писать в production-каталог "
                 "reports/diarization_daily")
    if not reports_dir.startswith("reports/"):
        sys.exit("ОШИБКА: --reports-dir должен быть под reports/ "
                 "(bind-маунт /reports в контейнере)")
    art = args.art_bucket or f"diarization-daily-repro{date8}"
    if art == PROD_ART:
        sys.exit(f"ОШИБКА: нельзя использовать production art-бакет {PROD_ART}")

    env: dict[str, str] = {
        "DD_ONE_SHOT": "1",
        "DD_TARGET_DATE": date,
        "DD_TARGET_STORE": store,
        "DD_PG_DB": db,
        "DD_REPORTS_DIR": "/" + reports_dir,   # контейнер: /reports = host reports/
        "DD_S3_ART_BUCKET": art,
    }
    if ref_meta and not args.no_pin_generated_at:
        env["DD_FIXED_GENERATED_AT_MS"] = str(ref_meta["generated_at_ms"])
    if not args.no_replay_compat:
        env["DD_REPLAY_COMPAT"] = "1"

    print(f"[iso] scratch-БД   = {db}")
    print(f"[iso] результаты   = {reports_dir}/diarization_daily/{s31}/{date}.json")
    print(f"[iso] S3 art-бакет = {art} (копия; аудио — read-only из audio-sessions)")
    if "DD_FIXED_GENERATED_AT_MS" in env:
        print(f"[replay] DD_FIXED_GENERATED_AT_MS={env['DD_FIXED_GENERATED_AT_MS']} "
              f"(= generated_at_ms эталона)")
    else:
        print("[replay] generated_at_ms — wall-clock (без пина)")
    print(f"[replay] DD_REPLAY_COMPAT={env.get('DD_REPLAY_COMPAT', '0')}")

    if args.dry_run:
        cmd = ["docker", "compose", "run", "--rm"]
        for k, v in env.items():
            cmd += ["-e", f"{k}={v}"]
        cmd.append("daily-diarization")
        print("\n[dry-run] команда:")
        print("  " + " \\\n    ".join(cmd))
        if ref_meta:
            print("\n[dry-run] пред-заполнение nf.store_days: "
                  f"day_processing_id={ref_meta['day_processing_id']}")
        return 0

    # --- scratch-БД + пред-заполнение UUID эталона ---
    ensure_scratch_db(db, args.recreate_db)
    if ref_meta:
        subprocess.run(
            PSQL + ["-d", db, "-c", PRESEED_SQL.format(
                store=store, day=date,
                proc_id=ref_meta["day_processing_id"])],
            check=True, capture_output=True, text=True)
        got = subprocess.run(
            PSQL + ["-d", db, "-t", "-A", "-c",
                    f"SELECT day_processing_id FROM nf.store_days "
                    f"WHERE store_id={store!r} AND day={date!r}"],
            capture_output=True, text=True).stdout.strip()
        assert got == ref_meta["day_processing_id"], got
        print(f"[seed] nf.store_days: day_processing_id="
              f"{ref_meta['day_processing_id']} (эталонный UUID)")

    # --- запуск (тот же OneShot daily-diarization, изолированный env) ---
    log = next_log(date8)
    cmd = ["docker", "compose", "run", "--rm"]
    for k, v in env.items():
        cmd += ["-e", f"{k}={v}"]
    cmd.append("daily-diarization")
    print(f"\n[run] {time.strftime('%Y-%m-%d %H:%M:%S')} старт: "
          f"{' '.join(cmd)}\n[run] лог: {log}\n")
    t0 = time.time()
    rc = run_with_progress(cmd, log, db, store, date,
                           stall_min=args.stall_min,
                           max_min=args.max_runtime_min,
                           quiet=args.quiet)
    dur = time.time() - t0
    print(f"\n[run] exit={rc} за {dur:.0f} c (лог: {log})")
    if rc in (2, 3):
        print(f"[run] ОШИБКА: аборт по лимиту времени (код {rc}); "
              f"состояние — в scratch-БД {db}; лог: {log}")
        return rc
    if rc != 0:
        print(f"[run] ОШИБКА: процесс завершился с кодом {rc}; "
              f"см. хвост лога: {log}")
        return 1

    # --- проверка результата ---
    new = os.path.join(REPO, reports_dir, "diarization_daily", s31,
                       f"{date}.json")
    if not os.path.exists(new):
        print(f"[check] НЕТ результата: {new} — FAIL (пустой exit 0 "
              f"запрещён)")
        return 1
    new_sha, new_size = sha256_file(new), os.path.getsize(new)
    print(f"[new] {os.path.relpath(new, REPO)}")
    print(f"[new] size={new_size} sha256={new_sha}")
    # защита от «exit 0 без финализации» (сиротские очереди/блоки)
    st = db_progress(db, store, date)
    if len(st) != 13 or st[11] != "finalized":
        print(f"[check] FAIL: store_days.status = "
              f"{st[11] if len(st) == 13 else 'н/д'} (ожидается "
              f"'finalized') — расчёт не завершён, пустой exit 0 "
              f"запрещён")
        return 1
    print("[check] store_days.status = finalized")

    if args.register_viewer:
        register_viewer(args.register_viewer,
                        os.path.join(REPO, reports_dir,
                                     "diarization_daily"))

    if not ref_meta:
        print("[check] эталона нет — сравнение невозможно; "
              "прогон завершён успешно (exit 0)")
        return 0

    ref_sha_after = sha256_file(ref)
    if ref_sha_after != ref_meta["sha256"]:
        print(f"[check] ЭТАЛОН ИЗМЕНИЛСЯ В ХОДЕ ПРОГОНА: {ref_meta['sha256']}"
              f" -> {ref_sha_after} — FAIL (критично)")
        return 1
    print(f"[check] эталон неизменён: sha256={ref_sha_after[:16]}… "
          f"(как до прогона)")

    same_size = ref_meta["size"] == new_size
    same_sha = ref_meta["sha256"] == new_sha
    cmp_r = subprocess.run(["cmp", "-s", ref, new])
    cmp_ok = cmp_r.returncode == 0
    print(f"[cmp] size: ref={ref_meta['size']} new={new_size} "
          f"{'OK' if same_size else 'DIFFER'}")
    print(f"[cmp] sha256: {'IDENTICAL' if same_sha else 'DIFFER'}")
    print(f"[cmp] cmp:    {'IDENTICAL (0 различий)' if cmp_ok else 'DIFFER'}")
    if not cmp_ok:
        out = subprocess.run(["cmp", "-l", ref, new],
                             capture_output=True, text=True)
        first = out.stdout.splitlines()[:5]
        print("[cmp] первые различия (байт: octal octal):")
        for line in first:
            print("   " + line)
        ra, na = json.load(open(ref)), json.load(open(new))
        diffs = field_diff(ra, na)
        print(f"[cmp] полевых различий в JSON: {len(diffs)}")
        for d in diffs[:20]:
            print("   " + d)
        print("\n[check] FAIL: файлы НЕ побайтово идентичны")
        return 1

    print("\n[check] PASS: новый JSON побайтово идентичен эталону "
          "(size + SHA-256 + cmp), эталон не изменён")
    return 0


if __name__ == "__main__":
    sys.exit(main())
