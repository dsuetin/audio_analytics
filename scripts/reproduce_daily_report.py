#!/usr/bin/env python3
"""reproduce_daily_report — побайтовое воспроизведение эталонного daily JSON
(+ изолированные historical-прогоны / benchmark).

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
production-отчёты и production art-бакет НЕ трогаются. Аудио берётся
только из существующего S3 audio-sessions (read-only).

=== РЕЖИМЫ (2026-12-10, фикс повторного запуска) =========================

Повторный запуск — штатный сценарий. Скрипт проверяет принадлежность
scratch-БД (store+day+processing_id+конфигурация, meta в nf.kv) и
выбирает действие:

  --mode auto (по умолчанию):
    * БД нет / пустая           -> новый прогон (NEW RUN);
    * прогон завершён (finalized + JSON) -> идемпотентный exit 0,
      повторной обработки НЕТ;
    * прогон не завершён        -> RESUME (перезапуск того же one-shot;
      готовый блоки/минуты — reuse по identity БЕЗ пере-инференса,
      в полёте — пере-инференс через catch-up сервиса);
    * БД принадлежит другому прогону -> диагностическая ошибка (exit 4)
      + безопасные следующие действия.
  --mode resume: только RESUME существующего совместимого прогона.
  --mode new:      новый изолированный прогон; если имя занято —
      автоматически уникальное имя <db>_r2, <db>_r3, … (старый прогон
      не трогается).
  --mode recreate: пересоздание scratch-БД ТОЛЬКО после pg_dump-бэкапа
      (backups/reproduce_db_backups/). Защищённые БД (см. ниже) —
      запрещены (exit 5).

Защищённые БД (удалять/пересоздавать ЗАПРЕЩЕНО):
  daily_dd_nofilter_repro_20261208
  daily_dd_nofilter_repro_20261209
(данные эталонных repro-прогонов; только RESUME/чтение).

Каждый новый прогон записывает meta (nf.kv k='repro_meta'): date, store,
model, sequence, replay-флаги, processing_id, created_at — источник
совместимости для RESUME. Прогон, запущенный до введения meta,
признаётся совместимым по store+day из nf.store_days.

Запуск (ручной):
  python3 scripts/reproduce_daily_report.py \
      --date 2026-12-01 --store 'г_Минеральные_Воды_ул_Московская_д_29_6'

Параллельные прогон/4-инстансный benchmark (4 магазина, nemotron_hist):
  python3 scripts/reproduce_daily_report.py --date 2026-12-04 \\
      --store '<store_i>' --mode new --no-publish \\
      --nemotron-model nemotron_hist --sequence-params \\
      --db daily_dd_nofilter_bench4_<store31>_20261204 \\
      --reports-dir reports/diarization_bench4_<store31>_20261204 \\
      --art-bucket diarization-daily-bench4-<store31>-20261204 \\
      --no-replay-compat --stall-min 0 --max-runtime-min 0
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
# 2026-12-10: защищённые scratch-БД — удаление/пересоздание запрещено
# (данные эталонных repro-прогонов; RESUME/чтение разрешены).
PROTECTED_DBS = {
    "daily_dd_nofilter_repro_20261208",
    "daily_dd_nofilter_repro_20261209",
}
META_KEY = "repro_meta"
BACKUP_DIR = os.path.join(REPO, "backups", "reproduce_db_backups")
PSQL = ["docker", "exec", "postgres", "psql", "-U", "speech",
        "-d", PROD_DB, "-v", "ON_ERROR_STOP=1"]

EXIT_INCOMPATIBLE = 4
EXIT_PROTECTED = 5


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def psql(sql: str, quiet: bool = True) -> str:
    cmd = PSQL + (["-t", "-A"] if quiet else []) + ["-c", sql]
    r = subprocess.run(cmd, capture_output=True, text=True,
                       encoding="utf-8", errors="replace")
    if r.returncode != 0:
        raise RuntimeError(f"psql failed: {r.stderr.strip()}")
    return r.stdout


def db_exists(name: str) -> bool:
    # 2026-12-10 фикс: psql -t -A отдаёт "1\n"; без .strip() сравнение
    # "== '1'" ВСЕГДА ложно -> скрипт упирался в
    # 'ERROR: database ... already exists' при любом повторном запуске.
    return psql(
        f"SELECT 1 FROM pg_database WHERE datname={name!r}",
        True).strip() == "1"


def db_has_data(name: str) -> bool:
    r = subprocess.run(
        PSQL + ["-d", name, "-t", "-A", "-c",
                "SELECT count(*) FROM nf.store_days"],
        capture_output=True, text=True,
                       encoding="utf-8", errors="replace")
    if r.returncode != 0:
        return False  # схемы нет -> пусто
    return r.stdout.strip() not in ("", "0")


def _psql_db(dbname: str, sql: str) -> tuple[int, str, str]:
    r = subprocess.run(PSQL + ["-d", dbname, "-t", "-A", "-c", sql],
                       capture_output=True, text=True,
                       encoding="utf-8", errors="replace")
    return r.returncode, r.stdout, r.stderr


def db_probe(dbname: str, store: str, day: str) -> dict | None:
    """Снимок состояния scratch-БД: строки store_days + meta (nf.kv).
    None — БД не существует."""
    if not db_exists(dbname):
        return None
    rc, out, _ = _psql_db(
        dbname,
        "SELECT store_id || '|' || day || '|' || day_processing_id || '|'"
        " || status || '|' || coalesce(finalized_at::text, '') || '|'"
        " || coalesce(n_blocks, 0) || '|' || coalesce(json_sha256, '') "
        "FROM nf.store_days ORDER BY store_id, day")
    rows: list[list[str]] = []
    if rc == 0 and out.strip():
        rows = [line.split("|") for line in out.strip().splitlines()
                if line.strip()]
    meta: dict | None = None
    rc, out, _ = _psql_db(dbname, f"SELECT v FROM nf.kv WHERE k={META_KEY!r}")
    if rc == 0 and out.strip():
        try:
            meta = json.loads(out.strip())
        except json.JSONDecodeError:
            meta = None
    return {"rows": rows, "meta": meta}


def _target_row(probe: dict, store: str, day: str) -> list | None:
    for r in probe["rows"]:
        if len(r) >= 5 and r[0] == store and r[1] == day:
            return r
    return None


def classify(probe: dict | None, store: str, day: str,
             model: str | None, sequence: bool,
             json_exists: bool) -> tuple[str, str]:
    """(state, detail): state ∈ fresh|empty|partial|complete|incompatible."""
    if probe is None:
        return "fresh", "БД не существует"
    target = _target_row(probe, store, day)
    meta = probe["meta"]
    if target is None:
        if not probe["rows"] and meta is None:
            return "empty", "БД существует, данных нет"
        if meta is not None and meta.get("store") == store \
                and meta.get("date") == day:
            return "empty", ("meta совпадает, строк store_days ещё нет "
                             "(крэш до discovery) — продолжение безопасно")
        return "incompatible", ("БД принадлежит другому прогону: "
                                + _fmt_rows(probe, store, day))
    # target найден
    if meta is not None:
        if meta.get("store") != store or meta.get("date") != day:
            return "incompatible", ("meta не совпадает с запрошенным: "
                                    + _fmt_rows(probe, store, day))
        m_model = meta.get("model")
        if m_model and model and m_model != model:
            return "incompatible", (
                f"конфигурация несовместима: model в БД={m_model!r}, "
                f"запрошен {model!r}")
        m_seq = bool(meta.get("sequence", False))
        if m_seq != bool(sequence):
            return "incompatible", (
                f"конфигурация несовместима: sequence в БД={m_seq}, "
                f"запрошен {sequence}")
    status = target[3]
    if status == "finalized":
        if json_exists:
            return "complete", "прогон завершён (finalized, JSON на месте)"
        return "partial", ("finalized, НО JSON-файл не найден — "
                           "пересоберём финализацию (force)")
    return "partial", (f"прогон не завершён (status={status}, "
                       f"n_blocks={target[5]})")


def _fmt_rows(probe: dict, store: str, day: str) -> str:
    parts = []
    for r in probe["rows"][:8]:
        parts.append(f"store={r[0]!r} day={r[1]!r} proc_id={r[2]} "
                     f"status={r[3]}")
    m = probe["meta"]
    if m is not None:
        parts.append(f"meta: store={m.get('store')!r} "
                     f"day={m.get('date')!r} model={m.get('model')} "
                     f"seq={m.get('sequence')}")
    if not parts:
        parts.append("store_days пуста")
    return "; ".join(parts) + f" (запрошено store={store!r} day={day!r})"


def ensure_kv(dbname: str) -> None:
    rc, out, err = _psql_db(dbname, f"""
CREATE SCHEMA IF NOT EXISTS nf;
CREATE TABLE IF NOT EXISTS nf.kv (
    k          TEXT NOT NULL,
    v          JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (k)
);
SELECT 1 FROM nf.kv WHERE k={META_KEY!r};""")
    if rc != 0:
        raise RuntimeError(f"ensure_kv: {err.strip()}")


def write_meta(dbname: str, date: str, store: str, model: str | None,
               sequence: bool, replay_compat: bool,
               fixed_generated_at_ms: int | None, mode: str,
               processing_id: str | None) -> dict:
    """Создать/обновить meta. created_at сохраняется между RESUME."""
    ensure_kv(dbname)
    rc, out, _ = _psql_db(dbname,
                          f"SELECT v FROM nf.kv WHERE k={META_KEY!r}")
    old: dict = {}
    if rc == 0 and out.strip():
        try:
            old = json.loads(out.strip())
        except json.JSONDecodeError:
            old = {}
    now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    v = {
        "script": "reproduce_daily_report.py",
        "script_version": "2026-12-10",
        "date": date,
        "store": store,
        "model": model,
        "sequence": bool(sequence),
        "replay_compat": bool(replay_compat),
        "fixed_generated_at_ms": fixed_generated_at_ms,
        "processing_id": processing_id,
        "created_at": old.get("created_at", now),
        "last_run_at": now,
        "last_mode": mode,
        "runs": int(old.get("runs", 0)) + (1 if old else 1),
    }
    vj = json.dumps(v)
    v_sql = "'" + vj.replace("'", "''") + "'"   # SQL-stringLiteral
    subprocess.run(
        PSQL + ["-d", dbname, "-v", "ON_ERROR_STOP=1", "-c",
                f"INSERT INTO nf.kv (k, v) VALUES ({META_KEY!r}, {v_sql}) "
                f"ON CONFLICT (k) DO UPDATE SET v=EXCLUDED.v, "
                f"updated_at=now()"],
        check=True, capture_output=True, text=True,
                       encoding="utf-8", errors="replace")
    return v


def new_unique_db(base: str) -> str:
    n = 2
    while db_exists(f"{base}_r{n}"):
        n += 1
    return f"{base}_r{n}"


def backup_db(dbname: str) -> str:
    os.makedirs(BACKUP_DIR, exist_ok=True)
    ts = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    path = os.path.join(BACKUP_DIR, f"pre_recreate_{dbname}_{ts}.sql")
    with open(path, "wb") as f:
        subprocess.run(["docker", "exec", "postgres", "pg_dump",
                        "-U", "speech", dbname],
                       stdout=f, check=True)
    return path


def drop_db(dbname: str) -> None:
    psql(f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
         f"WHERE datname={dbname!r}", True)
    psql(f'DROP DATABASE "{dbname}"', True)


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
        capture_output=True, text=True,
                       encoding="utf-8", errors="replace")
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


def diag_incompatible(db: str, probe: dict | None, store: str, day: str,
                      model: str | None, detail: str = "") -> None:
    print(f"\nОШИБКА (exit {EXIT_INCOMPATIBLE}): scratch-БД {db} "
          f"несовместима с запрошенным прогоном.", flush=True)
    if detail:
        print(f"  причина:   {detail}", flush=True)
    print(f"  запрошено: store={store!r} day={day!r} "
          f"model={model or '(по умолчанию)'}", flush=True)
    if probe is not None:
        print(f"  в БД:      {_fmt_rows(probe, store, day)}", flush=True)
    else:
        print(f"  в БД:      (нет данных)", flush=True)
    print("  безопасные следующие действия:", flush=True)
    print(f"   1) новый изолированный прогон (старый не трогать): "
          f"--mode new  (имя: {db}_r2)", flush=True)
    if db not in PROTECTED_DBS:
        print(f"   2) сброс с pg_dump-бэкапом: --mode recreate "
          f"(бэкап: {BACKUP_DIR}/)", flush=True)
    else:
        print("   2) recreate: ЗАПРЕЩЕНО (БД в защищённом списке)",
              flush=True)
    print(flush=True)


def build_env(date: str, store: str, db: str, reports_dir: str, art: str,
              model: str | None, sequence: bool,
              replay_compat: bool, fixed_generated_at_ms: int | None,
              extra_env: list[str]) -> dict[str, str]:
    env: dict[str, str] = {
        "DD_ONE_SHOT": "1",
        "DD_TARGET_DATE": date,
        "DD_TARGET_STORE": store,
        "DD_PG_DB": db,
        "DD_REPORTS_DIR": "/" + reports_dir,   # контейнер: /reports = host reports/
        "DD_S3_ART_BUCKET": art,
    }
    if model:
        env["DD_NEMOTRON_MODEL"] = model
    if sequence:
        env["DD_NEMOTRON_SEQUENCE"] = "1"
    if fixed_generated_at_ms is not None:
        env["DD_FIXED_GENERATED_AT_MS"] = str(fixed_generated_at_ms)
    if replay_compat:
        env["DD_REPLAY_COMPAT"] = "1"
    for kv in extra_env:
        if "=" not in kv:
            raise SystemExit(f"ОШИБКА: --extra-env формат KEY=VALUE: {kv!r}")
        k, v = kv.split("=", 1)
        env[k] = v
    return env


def build_cmd(env: dict[str, str], no_publish: bool) -> list:
    cmd = ["docker", "compose", "run", "--rm", "--no-deps"]
    # docker compose v5.5 (2026-12-10): флага --no-publish БОЛЬШЕ НЕТ
    # ("unknown flag: --no-publish"); по умолчанию `run` НЕ публикует
    # порты сервиса (только с -P/--service-ports), а у daily-diarization
    # в compose нет блока ports — параллельные run-ы не конфликтуют.
    # (В compose v2.x здесь передавался флаг --no-publish.)
    # --no-deps (2026-12-10, обязателен): `run` с depends_on в этом
    # окружении пересоздаёт triton-audio-ai (depends_on: minio, postgres,
    # triton-audio-ai — все уже запущены; пересоздание = потеря состояния
    # и нарушение safe window). Проверять StartedAt после каждого запуска.
    _ = no_publish
    for k, v in env.items():
        cmd += ["-e", f"{k}={v}"]
    cmd.append("daily-diarization")
    return cmd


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
    ap.add_argument("--mode", choices=["auto", "resume", "new", "recreate"],
                    default="auto",
                    help="auto (по умолчанию): безопасное действие "
                         "(новый прогон / идемпотентный exit 0 / RESUME / "
                         "ошибка несовместимости); resume: продолжить "
                         "существующий совместимый прогон; new: новый "
                         "изолированный прогон (занятое имя -> <db>_r2); "
                         "recreate: пересоздать БД (обязателен pg_dump-"
                         "бэкап; защищённые БД запрещены)")
    ap.add_argument("--recreate-db", action="store_true",
                    help="устаревший алиас: эквивалент --mode recreate")
    ap.add_argument("--nemotron-model", default=None,
                    help="модель Nemotron (по умолчанию не задаётся -> "
                         "nemotron_diarization; для 4-инстансного "
                         "benchmark: nemotron_hist)")
    ap.add_argument("--sequence-params", action="store_true",
                    help="sequence_id/start/end в запросах Nemotron "
                         "(ТОЛЬКО для моделей с sequence_batching — "
                         "nemotron_hist; по умолчанию выкл — запрос как "
                         "до 2026-12-10)")
    ap.add_argument("--no-publish", action="store_true",
                    help="docker compose run --no-publish (для ПАРАЛЛЕЛЬНЫХ "
                         "прогонов: не резервировать хост-порт 8027)")
    ap.add_argument("--extra-env", action="append", default=[],
                    metavar="KEY=VALUE",
                    help="дополнительная DD_* переменная контейнера "
                         "(можно много раз)")
    ap.add_argument("--no-pin-generated-at", action="store_true",
                    help="не фиксировать generated_at_ms эталоном "
                         "(wall-clock; побайтовое совпадение невозможно)")
    ap.add_argument("--no-replay-compat", action="store_true",
                    help="писать события asr_reuse/asr_inferred "
                         "(текущее логирование; counters будут не как у эталона)")
    ap.add_argument("--no-compare", action="store_true",
                    help="не искать эталон и не делать побайтового "
                         "сравнения (benchmark/historical-прогоны без "
                         "эталона: результат не сравнивается, exit 0 при "
                         "finalized + JSON)")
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

    if args.recreate_db and args.mode != "recreate":
        print("[mode] --recreate-db -> --mode recreate", flush=True)
    if args.recreate_db:
        args.mode = "recreate"

    date, store = args.date, args.store
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date):
        sys.exit("ОШИБКА: --date в формате YYYY-MM-DD")
    date8 = date.replace("-", "")
    s31 = store[:31]

    # --- эталон ---
    ref = None
    if args.no_compare:
        print("[ref] --no-compare: эталон и побайтовое сравнение "
              "отключены (benchmark/historical-прогон)", flush=True)
    else:
        ref_rel = args.ref or (
            f"reports/diarization_daily/{s31}/{date}.json")
        ref = os.path.join(REPO, ref_rel)
    ref_meta = None
    if ref is not None:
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
            print(f"[ref] size={ref_meta['size']} "
                  f"sha256={ref_meta['sha256']}")
            print(f"[ref] generated_at_ms={ref_meta['generated_at_ms']} "
                  f"day_processing_id={ref_meta['day_processing_id']}")
        else:
            print(f"[ref] эталон НЕ НАЙДЕН: {ref_rel} — прогон без "
                  f"побайтовой сверки (новая дата)")

    # --- параметры изоляции ---
    base_db = args.db or f"{REPRO_DB_PREFIX}{date8}"
    if base_db == PROD_DB or not base_db.startswith(REPRO_DB_PREFIX):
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

    # --- конфигурация прогона (для meta/совместимости) ---
    cli_model = args.nemotron_model
    cli_seq = bool(args.sequence_params)
    replay_compat = not args.no_replay_compat
    fixed_ms = None
    if ref_meta and not args.no_pin_generated_at:
        fixed_ms = ref_meta["generated_at_ms"]

    # --- снимок состояния scratch-БД + решение по режиму ---
    db = base_db
    probe = db_probe(db, store, date)
    new_json_path = os.path.join(REPO, reports_dir, "diarization_daily",
                                 s31, f"{date}.json")
    state, detail = classify(probe, store, date, cli_model, cli_seq,
                             os.path.exists(new_json_path))

    if db in PROTECTED_DBS:
        if args.mode in ("recreate",) or (args.mode == "new"
                                          and db_exists(db)):
            print(f"ОШИБКА (exit {EXIT_PROTECTED}): {db} — ЗАЩИЩЁННАЯ БД "
                  f"(данные эталонного repro-прогона). "
                  f"Пересоздание/новый прогон в ней запрещены.", flush=True)
            print(f"  доступные действия: --mode auto / --mode resume "
                  f"(продолжить/проверить существующий прогон)", flush=True)
            return EXIT_PROTECTED

    # решение (db, action)
    action = "run-new"
    if state == "incompatible":
        if args.mode == "new":
            db = new_unique_db(db)
            probe = None
            state = "fresh"
            print(f"[mode] новое имя: {db} (старое занято "
                  f"несовместимым прогоном — не трогается)", flush=True)
        else:
            diag_incompatible(db, probe, store, date, cli_model, detail)
            return EXIT_INCOMPATIBLE
    elif state == "complete":
        if args.mode == "new":
            db = new_unique_db(db)
            probe = None
            state = "fresh"
            print(f"[mode] прогон в {base_db} завершён; новый прогон: "
                  f"{db} (старые результаты не трогаются)", flush=True)
        elif args.mode == "recreate":
            action = "run-recreate"
        else:
            action = "already-complete"
    elif state == "partial":
        if args.mode == "new":
            db = new_unique_db(db)
            probe = None
            state = "fresh"
            print(f"[mode] в {base_db} есть незавершённый прогон; новый "
                  f"изолированный прогон: {db} (старый можно продолжить "
                  f"отдельно: --mode resume --db {base_db})", flush=True)
        elif args.mode == "recreate":
            action = "run-recreate"
        else:  # auto / resume
            action = "run-resume"
    elif state == "empty":
        if args.mode == "recreate":
            action = "run-recreate"
        else:
            action = "run-new"  # пустая БД — используем как новую
    elif state == "fresh":
        action = "run-new" if args.mode != "resume" else None

    if action is None:
        print(f"ОШИБКА (exit {EXIT_INCOMPATIBLE}): --mode resume: в "
              f"{db} нет прогона для возобновления (БД не существует).",
              flush=True)
        return EXIT_INCOMPATIBLE

    # --- конфигурация прогона: RESUME берёт её из meta (совместимость) ---
    run_model, run_seq, run_replay, run_fixed = (
        cli_model, cli_seq, replay_compat, fixed_ms)
    if action == "run-resume":
        meta = probe["meta"] if probe else None
        if meta:
            run_model = meta.get("model")
            run_seq = bool(meta.get("sequence", False))
            run_replay = bool(meta.get("replay_compat", False))
            run_fixed = meta.get("fixed_generated_at_ms")
            if cli_model and cli_model != run_model:
                diag_incompatible(db, probe, store, date, cli_model,
                                  f"RESUME: model в meta={run_model!r}, "
                                  f"запрошен {cli_model!r}")
                return EXIT_INCOMPATIBLE
            if cli_seq != run_seq:
                diag_incompatible(db, probe, store, date, cli_model,
                                  f"RESUME: sequence в meta={run_seq}, "
                                  f"запрошен {cli_seq}")
                return EXIT_INCOMPATIBLE
            print(f"[resume] конфигурация из meta: model="
                  f"{run_model or '(по умолчанию)'} sequence={run_seq} "
                  f"replay_compat={run_replay} "
                  f"fixed_ms={run_fixed}", flush=True)
        else:
            print("[resume] meta в БД нет (прогон запущен до "
                  "2026-12-10) — конфигурация по значениям по "
                  "умолчанию (nemotron_diarization, без sequence, без "
                  "replay-флагов)", flush=True)

    print(f"[iso] scratch-БД   = {db}")
    print(f"[iso] результаты   = {reports_dir}/diarization_daily/{s31}/{date}.json")
    print(f"[iso] S3 art-бакет = {art} (копия; аудио — read-only из audio-sessions)")
    print(f"[mode] state={state} ({detail}); действие: {action}")
    if run_fixed is not None:
        print(f"[replay] DD_FIXED_GENERATED_AT_MS={run_fixed} "
              f"(= generated_at_ms эталона)")
    else:
        print("[replay] generated_at_ms — wall-clock (без пина)")
    print(f"[replay] DD_REPLAY_COMPAT={1 if run_replay else 0}")
    if run_model:
        print(f"[nem] DD_NEMOTRON_MODEL={run_model} "
              f"DD_NEMOTRON_SEQUENCE={1 if run_seq else 0}")

    if args.dry_run:
        env = build_env(date, store, db, reports_dir, art, run_model,
                        run_seq, run_replay, run_fixed, args.extra_env)
        cmd = build_cmd(env, args.no_publish)
        print("\n[dry-run] команда:")
        print("  " + " \\\n    ".join(cmd))
        if ref_meta and action == "run-new":
            print("\n[dry-run] пред-заполнение nf.store_days: "
                  f"day_processing_id={ref_meta['day_processing_id']}")
        return 0

    # --- идемпотентное завершение: ничего не запускаем ---
    if action == "already-complete":
        st = db_progress(db, store, date)
        row = _target_row(probe, store, date) if probe else None
        print(f"[check] прогон УЖЕ завершён: status="
              f"{row[3] if row else 'н/д'} finalized_at="
              f"{row[4] if row else 'н/д'} json_sha256="
              f"{row[6] if row and len(row) > 6 else 'н/д'}", flush=True)
        if os.path.exists(new_json_path):
            sha, size = sha256_file(new_json_path), os.path.getsize(
                new_json_path)
            print(f"[check] JSON: {os.path.relpath(new_json_path, REPO)} "
                  f"size={size} sha256={sha}", flush=True)
            if row and len(row) > 6 and row[6] and row[6] != sha:
                print("[check] ВНИМАНИЕ: sha256 в store_days не совпадает "
                      "с файлом — проверьте вручную", flush=True)
        print("[check] повторная обработка НЕ выполняется (идемпотентно). "
              "Для нового прогона: --mode new", flush=True)
        return 0

    # --- подготовка БД под действие ---
    if action == "run-recreate":
        if db in PROTECTED_DBS:
            print(f"ОШИБКА (exit {EXIT_PROTECTED}): {db} — ЗАЩИЩЁННАЯ БД, "
                  f"пересоздание запрещено.", flush=True)
            return EXIT_PROTECTED
        bpath = backup_db(db)
        print(f"[db] бэкап: {bpath}", flush=True)
        drop_db(db)
        psql(f'CREATE DATABASE "{db}"', True)
        print(f"[db] {db}: пересоздана (recreate)", flush=True)
    elif action == "run-new" and not db_exists(db):
        psql(f'CREATE DATABASE "{db}"', True)
        print(f"[db] {db}: создана", flush=True)
    elif action == "run-new" and db_has_data(db):
        # недостижимо (классификатор): страховка от гонок
        diag_incompatible(db, db_probe(db, store, date), store, date,
                          cli_model)
        return EXIT_INCOMPATIBLE

    # --- пред-заполнение UUID эталона (только для НОВОГО прогона) ---
    if ref_meta and action in ("run-new", "run-recreate"):
        subprocess.run(
            PSQL + ["-d", db, "-c",
                    "CREATE SCHEMA IF NOT EXISTS nf; "
                    "CREATE TABLE IF NOT EXISTS nf.store_days ("
                    "store_id TEXT NOT NULL, day TEXT NOT NULL, "
                    "day_processing_id TEXT NOT NULL, "
                    "status TEXT NOT NULL, "
                    "first_audio_wall_ms BIGINT, "
                    "last_audio_wall_ms BIGINT, "
                    "n_vad_sessions INT NOT NULL DEFAULT 0, "
                    "n_sessions INT NOT NULL DEFAULT 0, "
                    "n_blocks INT NOT NULL DEFAULT 0, "
                    "finalized_at TIMESTAMPTZ, json_path TEXT, "
                    "json_sha256 TEXT, n_words INT, n_segments INT, "
                    "n_speakers INT, coverage_pct DOUBLE PRECISION, "
                    "meta JSONB, "
                    "created_at TIMESTAMPTZ NOT NULL DEFAULT now(), "
                    "updated_at TIMESTAMPTZ NOT NULL DEFAULT now(), "
                    "PRIMARY KEY (store_id, day)); "
                    "INSERT INTO nf.store_days (store_id, day, "
                    "day_processing_id, status) VALUES "
                    f"({store!r}, {date!r}, "
                    f"{ref_meta['day_processing_id']!r}, 'active') "
                    "ON CONFLICT (store_id, day) DO NOTHING;"],
            check=True, capture_output=True, text=True,
                       encoding="utf-8", errors="replace")
        got = subprocess.run(
            PSQL + ["-d", db, "-t", "-A", "-c",
                    f"SELECT day_processing_id FROM nf.store_days "
                    f"WHERE store_id={store!r} AND day={date!r}"],
            capture_output=True, text=True,
                       encoding="utf-8", errors="replace").stdout.strip()
        assert got == ref_meta["day_processing_id"], got
        print(f"[seed] nf.store_days: day_processing_id="
              f"{ref_meta['day_processing_id']} (эталонный UUID)")

    # --- meta (новое: создать; resume: обновить last_run_at) ---
    proc_id = None
    if probe:
        trow = _target_row(probe, store, date)
        if trow:
            proc_id = trow[2]
    write_meta(db, date, store, run_model, run_seq, run_replay, run_fixed,
               action, proc_id)

    # --- запуск (тот же OneShot daily-diarization, изолированный env) ---
    ts = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    log = f"{LOG_DIR}/repro_{db}_{ts}.log"
    os.makedirs(LOG_DIR, exist_ok=True)
    env = build_env(date, store, db, reports_dir, art, run_model, run_seq,
                    run_replay, run_fixed, args.extra_env)
    cmd = build_cmd(env, args.no_publish)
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
              f"состояние — в scratch-БД {db}; лог: {log}; "
              f"возобновление: --mode resume", flush=True)
        return rc
    if rc != 0:
        print(f"[run] ОШИБКА: процесс завершился с кодом {rc}; "
              f"см. хвост лога: {log}", flush=True)
        return 1

    # --- проверка результата ---
    new = new_json_path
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
                             capture_output=True, text=True,
                       encoding="utf-8", errors="replace")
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
                    walk(x[k], y[k], f"{path}[{k}]")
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


if __name__ == "__main__":
    sys.exit(main())
