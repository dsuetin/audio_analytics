"""Ночной OAD-прогон: отчёты за вчера (+ catch-up) из daily-JSON.

Cron (crontab пользователя developer):
  0 21 * * *  — основной прогон (см. ниже, почему 21:00);
  30 0 * * *  — страховочный: батч resumable (готовые SKIP, FAILED-магазины
               пересобираются), если основной умер или не отработал.
  Команда:
  cd /home/developer/devbox/audio_analytics && ./.venv/bin/python3 \
      -m offline_analysis_with_diarization.nightly \
      >> /home/developer/devbox/audio_analytics/.var/oad_nightly/cron.log 2>&1
  Для прогона ТЕКУЩЕГО дня (не «вчера») — явная дата:
  .venv/bin/python3 -m offline_analysis_with_diarization.nightly --date YYYY-MM-DD

Почему 21:00 (задача от 2026-12-14, уточнение 14.12 20:15 MSK: отчёты
появляются вечером того же дня, а не после полуночи):
  * live-diarization завершает день в 20:00 MSK (LIVE_DAY_HARD_END_HOUR,
    зафиксировано 2026-12-13) либо через 30 мин тишины (LIVE_DAY_IDLE_MS);
  * daily-JSON (reports/diarization_daily/<store31>/<date>.json) становятся
    final в районе 19:20–20:05 MSK — ДО полуночи; эмпирика 12-10…12-14:
    последнее аудио 18:30–19:36 MSK;
  * 21:00 = 20:00 + 35 мин зрелости (READY_AGE_MIN) + буфер на позднюю
    финализацию;
  * gate ниже всё равно проверяет готовость и ждёт, если день был
    «переоткрыт» (day_reopened) поздним аудио (store_days -> 'active').

Логика:
  1. Кандидатные дни: вчерашний (MSK) + --catchup предыдущих дней
     (default 7), у которых есть хотя бы один daily-JSON (тестовые стенды
     исключены — см. batch_run.TEST_STORES).
  2. Readiness-gate на каждый день: для КАЖДОГО магазина, у которого есть
     daily-JSON, строка live.store_days status='finalized' (или 'skipped' —
     тестовый стенд) И finalized_at не новее READY_AGE_MIN (default 35 =
     30 мин тишины + запас). День, переоткрытый поздним аудио, ждёт
     повторной финализации; магазин БЕЗ JSON не блокирует день (нечего
     прогонять — категория «без записей»).
  3. Пока не готовы — повторные проверки каждые --wait-sec (default 900)
     до --deadline (default 05:30 MSK). Дни, не ставшие готовы к deadline,
     НЕ прогоняются (частичный JSON не должен стать канонической версией
     на 8026); в log — явная ошибка и команда ручного допрогона
     (батч resumable: валидные result.json пропускаются, FAILED
     пересобираются).
  4. batch_run.main(["--dates", ...]) — штатный механизм (собственный lock:
     один batch одновременно; rc=3 = работает другой batch -> повторные
     попытки до deadline). Даты передаются от новых к старым (base первой):
     отчёт за свежий день появляется сразу, catch-up — далее.

Результаты — offline_analysis_with_diarization/output/<date>_<store31>/;
Viewer 8026 подхватывает автоматически (read-only скан, опрос 60 с).
Состояние последнего запуска — .var/oad_nightly/last_run.json (внутри
проекта: переживает ребут, в отличие от /tmp на tmpfs).
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import time
from datetime import datetime, timedelta
from pathlib import Path

from . import batch_run

PSQL = ["docker", "exec", "-i", "postgres", "psql",
        "-U", "speech", "-d", "live_dd", "-t", "-A", "-c"]
# Состояние — ВНУТРИ проекта (.var/), не в /tmp: tmpfs стирается при ребуте
# (сбой ночного прогона 23.12: cron.log/lock потеряны). 2026-12-24.
# Переопределение: OAD_NIGHTLY_STATE_FILE.
STATE_FILE = Path(os.environ.get(
    "OAD_NIGHTLY_STATE_FILE",
    str(Path(__file__).resolve().parent.parent / ".var" / "oad_nightly" /
         "last_run.json")))
READY_AGE_MIN = 35  # finalized_at должен быть старше (30-мин тишина + запас)


def _log(msg: str) -> None:
    print(f"[nightly {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {msg}",
          flush=True)


def day_ready(day: str, roots: list[Path],
              ready_age_min: int = READY_AGE_MIN) -> tuple[bool, str]:
    """Готов ли день D: для КАЖДОГО магазина, у которого есть daily-JSON
    <D>.json, строка live.store_days 'finalized' (или 'skipped' — тестовый
    стенд, терминальный статус) И финализация не «свежая» (старее
    ready_age_min). Магазин БЕЗ JSON не блокирует день — прогонять для него
    нечего (категория «без записей»).

    Возврат (ok, why). Сбой psql трактуется как NOT READY (безопасная
    сторона: лучше подождать/слогать, чем прогнать частичный JSON).
    """
    inputs = batch_run.discover_inputs(roots, [day])
    if not inputs:
        return False, "нет daily-JSON"
    stores = [s for _, s, _ in inputs]
    # БД хранит ПОЛНЫЙ store_id (32+ зн.), каталог — store31 (truncation,
    # см. AGENTS.md): сопоставление по первым 31 символам (конвенция store31).
    elems = ",".join("'" + s.replace("'", "''") + "'" for s in stores)
    q = (f"SELECT LEFT(store_id, 31) AS store_id, status, "
         f"(status = 'finalized' "
         f"AND finalized_at > now() - interval '{int(ready_age_min)} minutes') "
         f"FROM live.store_days WHERE day='{day}' "
         f"AND LEFT(store_id, 31) = ANY(ARRAY[{elems}])")
    try:
        out = subprocess.run(PSQL + [q], capture_output=True, text=True,
                             timeout=60)
    except (subprocess.SubprocessError, OSError) as exc:
        return False, f"psql: {exc}"
    if out.returncode != 0:
        return False, f"psql rc={out.returncode}: {out.stderr.strip()[:200]}"
    got: dict[str, tuple[str, bool]] = {}
    for line in out.stdout.strip().splitlines():
        if not line:
            continue
        parts = line.split("|")
        if len(parts) != 3:
            return False, f"неожиданный ответ psql: {line[:100]!r}"
        sid, status, fresh = parts
        got[sid] = (status, fresh.strip() == "t")
    problems: list[str] = []
    for s in stores:
        if s not in got:
            problems.append(f"{s[:24]}: нет строки store_days (JSON есть)")
            continue
        status, fresh = got[s]
        if status == "skipped":
            continue  # тестовый стенд — терминальный статус (AGENTS.md)
        if status != "finalized":
            problems.append(f"{s[:24]}: status={status}")
        elif fresh:
            problems.append(f"{s[:24]}: finalized_at новее "
                            f"{ready_age_min} мин")
    if problems:
        shown = "; ".join(problems[:4])
        more = f" (+{len(problems) - 4})" if len(problems) > 4 else ""
        return False, shown + more
    return True, f"{len(stores)} магазинов"


def dates_with_json(roots: list[Path], days: list[str]) -> list[str]:
    """Дни, у которых есть хотя бы один daily-JSON (без тестовых стендов)."""
    return [d for d in days if batch_run.discover_inputs(roots, [d])]


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        description="Ночной OAD: отчёты за вчера + catch-up (resumable)")
    p.add_argument("--date", default=None,
                   help="явная дата YYYY-MM-DD (по умолчанию: вчера по MSK)")
    p.add_argument("--catchup", type=int, default=7,
                   help="окно catch-up: предыдущие дни с daily-JSON (0 = выкл)")
    p.add_argument("--root", default="reports/diarization_daily",
                   help="корень daily-JSON")
    p.add_argument("--deadline", default="05:30",
                   help="последнее время ожидания готовности (ЧЧ:ММ MSK)")
    p.add_argument("--wait-sec", type=int, default=900,
                   help="интервал повторных проверок, сек")
    p.add_argument("--check-only", action="store_true",
                   help="только проверить готовость кандидатов и выйти")
    args = p.parse_args(argv)

    now = datetime.now()  # host TZ = Europe/Moscow
    base = args.date or (now - timedelta(days=1)).strftime("%Y-%m-%d")
    base_dt = datetime.strptime(base, "%Y-%m-%d")
    days = [base] + [(base_dt - timedelta(days=i)).strftime("%Y-%m-%d")
                     for i in range(1, max(0, args.catchup) + 1)]

    try:
        dl_h, dl_m = args.deadline.split(":")
        deadline = now.replace(hour=int(dl_h), minute=int(dl_m),
                               second=0, microsecond=0)
        if deadline <= now:
            deadline += timedelta(days=1)  # ручной прогон днём — ждём до завтра
    except ValueError:
        _log(f"FATAL: --deadline {args.deadline!r} — ожидается ЧЧ:ММ")
        return 2

    roots = [Path(args.root)]
    _log(f"базовая дата {base}; кандидаты: {days}")
    with_json = dates_with_json(roots, days)
    _log(f"даты с daily-JSON: {with_json}")
    if not with_json:
        _log("ВХОДОВ НЕТ — выход (1)")
        return 1

    if args.check_only:
        rc = 0
        for day in with_json:
            ok, why = day_ready(day, roots)
            _log(f"{day}: {'READY' if ok else 'NOT READY (' + why + ')'}")
            rc = rc or (0 if ok else 1)
        _log(f"check-only: {'все готовы' if rc == 0 else 'есть неготовые дни'}")
        return rc

    ready: list[str] = []
    waiting: list[str] = list(with_json)
    while waiting:
        still: list[str] = []
        for day in waiting:
            ok, why = day_ready(day, roots)
            if ok:
                ready.append(day)
                _log(f"{day}: READY")
            else:
                still.append(day)
                _log(f"{day}: NOT READY ({why})")
        waiting = still
        if not waiting or datetime.now() >= deadline:
            break
        _log(f"ожидание {args.wait_sec} с: {waiting}")
        time.sleep(args.wait_sec)

    skipped = [d for d in with_json if d not in ready]
    if base in skipped:
        _log(f"ОШИБКА: {base} не готова к {args.deadline} — НЕ прогоняю "
             f"эту дату (частичный JSON не должен стать канонической "
             f"версией). Ручной допрогон после появления полного JSON: "
             f".venv/bin/python3 -m offline_analysis_with_diarization."
             f"batch_run --dates {base}")
    if not ready:
        _log("ГОТОВЫХ ДАТ НЕТ — выход (1)")
        return 1

    # Самая свежая дата (base) первой: отчёт за текущий/вчерашний день
    # появляется вечером, а не после всего catch-up'а (уточнение 14.12).
    ready = sorted(ready, reverse=True)
    _log(f"запускаю batch: --dates {','.join(ready)}")
    rc = batch_run.main(["--dates", ",".join(ready), "--root", args.root])
    while rc == 3 and datetime.now() < deadline:
        # Работает другой batch (ручной) — ждём, пока освободится.
        _log("другой batch работает (lock) — повтор через "
             f"{args.wait_sec} с")
        time.sleep(args.wait_sec)
        rc = batch_run.main(["--dates", ",".join(ready), "--root", args.root])

    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    STATE_FILE.write_text(json.dumps({
        "base_date": base,
        "ready_dates": ready,
        "skipped_not_ready": skipped,
        "batch_rc": rc,
        "finished_at": datetime.now().isoformat(),
    }, ensure_ascii=False, indent=2), encoding="utf-8")
    _log(f"ИТОГ: batch rc={rc}, ready={ready}, skipped={skipped} "
         f"(состояние: {STATE_FILE})")
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
