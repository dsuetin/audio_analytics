"""Резюмируемый последовательный batch-лаунчер offline_analysis_with_diarization.

Отчёты за 2026-12-09 и 2026-12-10 (все магазины, у которых есть daily-JSON)
формируются ШТАТНЫМ механизмом: run.py -> run_pipeline -> result.json /
result.xlsx / debug.json в output/<date>_<store31>/. Viewer на 8026 подхватывает
новые версии автоматически (read-only скан OUTPUT_DIR на каждый запрос).

Свойства:
  * последовательный (LLM llama-server-8081, np=1);
  * резюмируемый: прогон с валидным result.json пропускается (SKIP);
  * «упавший» каталог (result.json отсутствует/битый) сохраняется как
    <dir>.retry-<ts> и прогон перезапускается с нуля (исходное состояние
    результата остаётся восстановимым);
  * после каждого успешного прогона — снапшот промптов
    (prompt_snapshot/prompts.py + prompt_manifest.json) и prompt_sha256 /
    prompt_version в meta result.json и debug.json (постоянное правило
    версионирования промптов от 2026-12-08);
  * ошибки прогона не останавливают batch (статус FAILED, далее по списку);
  * статусы — batch_status.json в OUTPUT_DIR.

Запуск (из корня репозитория):
  .venv/bin/python3 -m offline_analysis_with_diarization.batch_run \
      --dates 2026-12-09,2026-12-10 --root reports/diarization_daily

Без LLM (валидация всех входных JSON + чанкинг):
  .venv/bin/python3 -m offline_analysis_with_diarization.batch_run --dry-run
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

from . import config, run as run_module

# Тестовые стенды — НЕ магазины: в отчёты/батч не включаются (постоянное
# правило от 2026-12-13; канонический список — live_dd/store_assignment.py,
# но OAD намеренно не импортирует live_dd).
TEST_STORES = {"main_store", "first_store", "test_PC", "test_store"}

REPO_ROOT = Path(__file__).resolve().parent.parent
PROMPTS_PATH = Path(__file__).resolve().parent / "prompts.py"
STATUS_FILE = Path(config.DEFAULT_OUTPUT_DIR) / "batch_status.json"
# Стабильный lock (2026-12-14): общий для ручных прогонов и ночного cron
# (offline_analysis_with_diarization.nightly) — один batch одновременно.
# 2026-12-24: ВНУТРИ проекта (.var/), не в /tmp — tmpfs стирается при
# ребуте (сбой ночного прогона 23.12). Исторически:
# /tmp/opencode/oad_batch_0910/batch.lock (задача 8026).
LOCK_FILE = Path(os.environ.get(
    "OAD_BATCH_LOCK", str(REPO_ROOT / ".var" / "oad_batch" / "batch.lock")))


def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def _is_valid_result(out_dir: Path) -> bool:
    """Прогон считается завершённым, если есть читаемый result.json с meta/dialogs."""
    p = out_dir / "result.json"
    if not p.is_file():
        return False
    try:
        d = json.loads(p.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return False
    return isinstance(d, dict) and "meta" in d and "dialogs" in d


def discover_inputs(roots: list[Path], dates: list[str]) -> list[tuple[str, str, Path]]:
    """(date, store31, json_path) по корням; тестовые стенды исключены.

    Каталог-магазин = имя директории (store31, truncation 31 — см. AGENTS.md).
    """
    found: list[tuple[str, str, Path]] = []
    for date in dates:
        for root in roots:
            if not root.is_dir():
                continue
            for store_dir in sorted(root.iterdir()):
                if not store_dir.is_dir():
                    continue
                store31 = store_dir.name
                if store31 in TEST_STORES or store31.startswith("."):
                    continue
                jf = store_dir / f"{date}.json"
                if jf.is_file():
                    found.append((date, store31, jf))
    # дедупликация по (date, store31) при нескольких корнях
    seen: set[tuple[str, str]] = set()
    uniq = []
    for date, store31, path in found:
        if (date, store31) in seen:
            continue
        seen.add((date, store31))
        uniq.append((date, store31, path))
    return uniq


def snapshot_prompts(out_dir: Path) -> str:
    """Снапшот фактического текста промптов + manifest + prompt_sha256 в meta.

    Правило: версия промпта = SHA256 текста; ранее использованные промпты
    не перезаписываются (снапшот в каталоге run неизменяем).
    """
    text = PROMPTS_PATH.read_text(encoding="utf-8")
    sha = hashlib.sha256(text.encode("utf-8")).hexdigest()
    snap = out_dir / "prompt_snapshot"
    snap.mkdir(exist_ok=True)
    (snap / "prompts.py").write_text(text, encoding="utf-8")
    manifest = {
        "name": "oad-prompts",
        "version": sha[:16],
        "sha256": sha,
        "source": "offline_analysis_with_diarization/prompts.py",
        "created_at": _utcnow(),
        "parent_version": None,
        "changes": "batch 2026-12-09/2026-12-10 (штатный механизм run.py)",
    }
    (snap / "prompt_manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    for name in ("result.json", "debug.json"):
        p = out_dir / name
        if not p.is_file():
            continue
        try:
            d = json.loads(p.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            continue
        meta = d.setdefault("meta", {})
        meta["prompt_sha256"] = sha
        meta.setdefault("params", {})["prompt_version"] = sha[:16]
        p.write_text(json.dumps(d, ensure_ascii=False, indent=2), encoding="utf-8")
    return sha


def _load_status() -> list[dict]:
    if STATUS_FILE.is_file():
        try:
            d = json.loads(STATUS_FILE.read_text(encoding="utf-8"))
            if isinstance(d, list):
                return d
        except (json.JSONDecodeError, OSError):
            pass
    return []


def _save_status(rows: list[dict]) -> None:
    STATUS_FILE.parent.mkdir(parents=True, exist_ok=True)
    STATUS_FILE.write_text(
        json.dumps(rows, ensure_ascii=False, indent=2), encoding="utf-8"
    )


def _upsert_status(rows: list[dict], key: tuple[str, str], row: dict) -> None:
    for i, r in enumerate(rows):
        if r.get("key") == key:
            rows[i] = {**r, **row}
            break
    else:
        rows.append({**row, "key": key})
    _save_status(rows)


def _acquire_lock() -> bool:
    """Один batch одновременно: живой PID в lock-файле -> отказ."""
    LOCK_FILE.parent.mkdir(parents=True, exist_ok=True)
    if LOCK_FILE.is_file():
        try:
            old_pid = int(LOCK_FILE.read_text().strip() or 0)
            if old_pid > 0 and os.kill(old_pid, 0) is None:
                print(f"[batch] УЖЕ РАБОТАЕТ batch (PID {old_pid} в {LOCK_FILE}) — выход.")
                return False
        except (ValueError, OSError, ProcessLookupError):
            pass
    LOCK_FILE.write_text(str(os.getpid()))
    return True


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Resumable OAD batch (штатный механизм run.py)")
    parser.add_argument("--dates", default="2026-12-09,2026-12-10",
                        help="список дат YYYY-MM-DD через запятую")
    parser.add_argument("--root", default="reports/diarization_daily",
                        help="корень daily-JSON (по умолчанию reports/diarization_daily)")
    parser.add_argument("--dry-run", action="store_true",
                        help="без LLM: валидация всех входных JSON + чанкинг (run.py --dry-run)")
    parser.add_argument("--limit", type=int, default=0,
                        help="debug: только первые N магазинов (0 = все)")
    args = parser.parse_args(argv)

    dates = [d.strip() for d in args.dates.split(",") if d.strip()]
    roots = [Path(args.root)]
    inputs = discover_inputs(roots, dates)
    if args.limit > 0:
        inputs = inputs[: args.limit]

    print(f"[batch] дат: {dates}, root={args.root}, входов: {len(inputs)}")
    for date, store31, path in inputs:
        print(f"  {date}  {store31}  ({path.stat().st_size / 1e6:.1f} МБ)")
    if not inputs:
        print("[batch] ВХОДОВ НЕТ — выход (1)")
        return 1

    if args.dry_run:
        dry_root = REPO_ROOT / ".var" / "oad_batch" / "dry"
        failed = 0
        for date, store31, path in inputs:
            out = dry_root / f"{date}_{store31}"
            rc = run_module.main(["--json", str(path), "--date", date,
                                  "--output", str(out), "--dry-run"])
            if rc != 0:
                failed += 1
                print(f"[batch] DRY-RUN FAIL {date}/{store31} rc={rc}")
        print(f"[batch] dry-run: {len(inputs) - failed}/{len(inputs)} валидно")
        return 0 if failed == 0 else 2

    if not _acquire_lock():
        return 3

    rows = _load_status()
    n_done = n_skip = n_fail = 0
    t_batch = time.monotonic()
    try:
        for i, (date, store31, path) in enumerate(inputs, 1):
            key = f"{date}/{store31}"
            out_dir = Path(config.DEFAULT_OUTPUT_DIR) / f"{date}_{store31}"
            if _is_valid_result(out_dir):
                n_skip += 1
                print(f"[batch] ({i}/{len(inputs)}) SKIP {key} — result.json уже есть")
                _upsert_status(rows, key, {"status": "SKIP", "out_dir": str(out_dir),
                                           "updated_at": _utcnow()})
                continue

            # «упавший» каталог: сохраняем исходное состояние, стартуем с нуля
            if out_dir.exists() and any(out_dir.iterdir()):
                retry_dir = out_dir.with_name(f"{out_dir.name}.retry-{datetime.now().strftime('%Y%m%d%H%M%S')}")
                out_dir.rename(retry_dir)
                print(f"[batch] ({i}/{len(inputs)}) RETRY {key}: прежний каталог -> {retry_dir.name}")

            t0 = time.monotonic()
            print(f"\n[batch] ({i}/{len(inputs)}) START {key} -> {out_dir}")
            try:
                rc = run_module.main(["--json", str(path), "--date", date,
                                      "--output", str(out_dir)])
            except Exception as exc:  # noqa: BLE001 — batch не останавливается на прогоне
                rc = -1
                print(f"[batch] EXCEPTION {key}: {type(exc).__name__}: {exc}")
            dt = time.monotonic() - t0

            if rc == 0 and _is_valid_result(out_dir):
                sha = snapshot_prompts(out_dir)
                n_done += 1
                print(f"[batch] ({i}/{len(inputs)}) DONE {key} за {dt / 60:.1f} мин "
                      f"(prompt_sha256={sha[:16]})")
                _upsert_status(rows, key, {"status": "DONE", "out_dir": str(out_dir),
                                           "duration_min": round(dt / 60, 1),
                                           "prompt_sha256": sha, "updated_at": _utcnow()})
            else:
                n_fail += 1
                print(f"[batch] ({i}/{len(inputs)}) FAILED {key} rc={rc} за {dt / 60:.1f} мин — продолжаю")
                _upsert_status(rows, key, {"status": "FAILED", "rc": rc,
                                           "out_dir": str(out_dir),
                                           "duration_min": round(dt / 60, 1),
                                           "updated_at": _utcnow()})
    finally:
        try:
            LOCK_FILE.unlink()
        except OSError:
            pass

    total_min = (time.monotonic() - t_batch) / 60
    print(f"\n[batch] ИТОГ: done={n_done} skip={n_skip} failed={n_fail} "
          f"за {total_min:.0f} мин; статусы: {STATUS_FILE}")
    return 0 if n_fail == 0 else 4


if __name__ == "__main__":
    raise SystemExit(main())
