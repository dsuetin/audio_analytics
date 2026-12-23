"""Повторный прогон ТОЛЬКО классификации по сохранённым сегментам.

Для итераций промпта (см. docs/offline_analysis_with_diarization/
WORK_PROGRESS.md, Этап 11): сегментация/resplit/merge/rescan НЕ
пересчитываются — сегменты восстанавливаются из debug.json предыдущего
прогона (start/end = индексы реплик), затем classify_dialogs прогоняется
с ТЕКУЩИМ промптом из prompts.py.

Запуск:
  python3 -m offline_analysis_with_diarization.reclassify \
      --json "reports/diarization_repro_20261206/diarization_daily/г_Минеральные_Воды_ул_Московска/2026-12-06.json" \
      --prev offline_analysis_with_diarization/output/2026-12-06_minvody_moskovskaya \
      --output offline_analysis_with_diarization/output/2026-12-06_minvody_moskovskaya_prompt_v2 \
      --prompt-version v2

Вывод: result.json / result.xlsx / debug.json в --output (свой каталог,
предыдущий не трогается).
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path
from zoneinfo import ZoneInfo

from . import config
from .adapter import load_daily_json, ValidationError
from .llm import LLMClient
from .pipeline import (
    PipelineMetrics,
    Seg,
    build_groups,
    classify_dialogs,
)
from .report import build_result, write_json, write_xlsx
from .utterances import build_stream, utterances_of


def _load_segs(debug_path: Path) -> list[Seg]:
    db = json.loads(debug_path.read_text(encoding="utf-8"))
    segs = []
    for s in db["segments"]:
        segs.append(
            Seg(
                start=int(s["start"]),
                end=int(s["end"]),
                type=str(s["type"]),
                confidence=float(s.get("confidence") or 0.5),
                reason=str(s.get("reason") or ""),
                source=str(s.get("source") or "segmentation"),
                role=s.get("role"),
                mission=s.get("mission"),
                is_sale=bool(s.get("is_sale")),
                loss_reason=s.get("loss_reason"),
                class_confidence=s.get("class_confidence"),
                class_reason=s.get("class_reason"),
                exclude=[(int(r[0]), int(r[1])) for r in (s.get("exclude") or [])],
            )
        )
    return segs


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Re-run classification only (prompt iteration)")
    ap.add_argument("--json", required=True, help="путь к daily-JSON")
    ap.add_argument("--prev", required=True,
                    help="каталог предыдущего прогона (нужен debug.json)")
    ap.add_argument("--output", required=True, help="каталог результата (создаётся)")
    ap.add_argument("--prompt-version", required=True, help="тег версии промпта (v1, v2, ...)")
    ap.add_argument("--store", default=None, help="валидация магазина файла")
    ap.add_argument("--date", default=None, help="валидация даты файла")
    args = ap.parse_args(argv)

    path = Path(args.json)
    if not path.is_file():
        print(f"[reclassify] ВХОД: ОШИБКА: файл не найден: {path}")
        return 2
    try:
        day = load_daily_json(path, date=args.date, store=args.store)
    except ValidationError as exc:
        print(f"[reclassify] ВХОД: ОШИБКА: {exc}")
        return 2
    print(f"[reclassify] вход: {day.source_path}")
    print(f"[reclassify] store={day.store} (store31={day.store31}) date={day.date}")

    tz = ZoneInfo(day.timezone_name)
    stream = build_stream(day.sessions, tz=tz)
    utes = utterances_of(stream)
    groups = build_groups(stream)
    print(f"[reclassify] реплик: {len(utes)}")

    prev_dir = Path(args.prev)
    segs = _load_segs(prev_dir / "debug.json")
    n_dialog = sum(1 for s in segs if s.type == "dialog")
    idxs = [u.idx for u in utes]
    if not (segs and min(i for s in segs for i in (s.start, s.end)) >= min(idxs)
            and max(i for s in segs for i in (s.start, s.end)) <= max(idxs)):
        print("[reclassify] ОШИБКА: индексы сегментов не совпадают со стримом")
        return 2
    print(f"[reclassify] сегментов из {prev_dir.name}: {len(segs)} (dialog={n_dialog})")
    print(f"[reclassify] промпт: {args.prompt_version} "
          f"(host={config.LLM_HOST}, model={config.LLM_MODEL})")

    client = LLMClient()
    metrics = PipelineMetrics()
    t0 = time.time()
    segs = classify_dialogs(client, day, groups, utes, segs, tz, metrics)
    metrics.duration_s = time.time() - t0

    params = {
        "mode": "reclassify-only",
        "prompt_version": args.prompt_version,
        "source_run": prev_dir.name,
        "num_ctx": config.PIPELINE_NUM_CTX,
        "num_predict": config.PIPELINE_NUM_PREDICT,
        "seed": config.PIPELINE_SEED,
        "temperature": config.PIPELINE_TEMPERATURE,
        "retries": config.PIPELINE_RETRIES,
        "confidence_min": config.CONFIDENCE_MIN,
        "steps": {"resplit": False, "merge": False, "rescan": False,
                  "classification": True},
    }
    out_dir = Path(args.output)
    result = build_result(day, stream, segs, metrics, tz,
                          llm_host=client.host, llm_model=client.model, params=params)
    write_json(result, out_dir / "result.json")
    write_xlsx(result, utes, segs, out_dir / "result.xlsx", tz, gaps=day.gaps)
    debug = {
        "meta": result["meta"],
        "metrics": metrics.as_dict(),
        "errors": metrics.errors,
        "segments": [
            {
                "start": s.start, "end": s.end, "type": s.type, "confidence": s.confidence,
                "source": s.source, "reason": s.reason, "role": s.role, "mission": s.mission,
                "is_sale": s.is_sale, "loss_reason": s.loss_reason,
                "class_confidence": s.class_confidence, "class_reason": s.class_reason,
                "exclude": [list(r) for r in s.exclude],
            }
            for s in segs
        ],
    }
    write_json(debug, out_dir / "debug.json")

    dialogs = [s for s in segs if s.type == "dialog"]
    sales = [s for s in dialogs if s.is_sale]
    print(f"\n[reclassify] ИТОГ: dialog={len(dialogs)}, is_sale=true={len(sales)}, "
          f"LLM-вызовов={metrics.n_llm_calls}, ошибок={len(metrics.errors)}, "
          f"время={metrics.duration_s:.0f}с")
    for d in result["dialogs"]:
        flag = "SALE" if d["is_sale"] else "    "
        print(f"  {d['dialog_id']} {d['start_at']}–{d['end_at']} {flag} "
              f"mission={d['mission']} conf={d['class_confidence']}")
    print(f"[reclassify] отчёты: {out_dir / 'result.json'}, {out_dir / 'result.xlsx'}, "
          f"{out_dir / 'debug.json'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
