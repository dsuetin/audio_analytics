"""Entrypoint offline_analysis_with_diarization.

Запуск (эксперимент, одна дата/один магазин):

  python3 -m offline_analysis_with_diarization.run \
      --json reports/diarization_repro_20261206/diarization_daily/г_Минеральные_Воды_ул_Московска/2026-12-06.json \
      --date 2026-12-06 \
      --output offline_analysis_with_diarization/output/2026-12-06_minvody_moskovskaya/

Без LLM (проверка адаптера/чанкинга):  --dry-run
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from zoneinfo import ZoneInfo

from . import config
from .adapter import ValidationError, find_daily_json, load_daily_json
from .llm import LLMClient
from .pipeline import run_pipeline
from .prompts import build_chunks, estimate_line_tokens, render_lines
from .report import build_result, write_json, write_xlsx
from .utterances import build_stream, stream_stats, utterances_of


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Offline analysis with diarization (isolated experiment)")
    parser.add_argument("--json", default=None,
                        help="путь к daily-JSON (diarization_daily/v1) или фрагмент store31/YYYY-MM-DD")
    parser.add_argument("--store", default=None,
                        help="имя магазина (полное или 31-символьное); с --date — поиск по --root; "
                             "с --json — только валидация магазина файла")
    parser.add_argument("--date", default=None,
                        help="дата YYYY-MM-DD; с --store — поиск; с --json — только валидация даты файла")
    parser.add_argument("--root", default=None, help="корень daily-JSON (по умолчанию config.DEFAULT_JSON_ROOTS)")
    parser.add_argument("--output", default=None, help="каталог результата (default: output/<date>_<store31>)")
    parser.add_argument("--no-resplit", action="store_true", help="отключить re-split длинных dialog")
    parser.add_argument("--no-merge", action="store_true", help="отключить LLM-merge соседних dialog")
    parser.add_argument("--no-rescan", action="store_true", help="отключить rescan non-dialog блоков")
    parser.add_argument("--target-chunk-tokens", type=int, default=config.TARGET_CHUNK_TOKENS)
    parser.add_argument("--limit", type=int, default=0, help="debug: только первые N реплик (0 = всё)")
    parser.add_argument("--dry-run", action="store_true", help="без LLM: валидация + статистика + чанки")
    args = parser.parse_args(argv)

    # --- входной файл -------------------------------------------------------
    # --json: путь к файлу (или фрагмент store31/YYYY-MM-DD — поиск по корням);
    # --store/--date при --json — только валидация содержимого файла.
    roots = [args.root] if args.root else config.DEFAULT_JSON_ROOTS
    try:
        store_check, date_check = args.store, args.date
        if args.json:
            p = Path(args.json)
            if p.is_file():
                path = p
            else:
                store_part, date_part = None, None
                if "/" in args.json:
                    store_part, _, date_part = args.json.rpartition("/")
                    if date_part.endswith(".json"):
                        date_part = date_part[: -len(".json")]
                if not (args.store and args.date):
                    store_check, date_check = args.store or store_part, args.date or date_part
                if not (store_check and date_check):
                    raise ValidationError(f"--json: файл не найден: {p} "
                                          f"(нужен путь либо store31/YYYY-MM-DD)")
                path = find_daily_json(roots, store_check, date_check)
        else:
            if not (args.store and args.date):
                parser.error("нужно --json ИЛИ (--store + --date)")
            path = find_daily_json(roots, args.store, args.date)
        day = load_daily_json(path, date=date_check, store=store_check)
    except ValidationError as exc:
        print(f"[run] ВХОД: ОШИБКА: {exc}")
        return 2
    print(f"[run] вход: {day.source_path}")
    print(f"[run] store={day.store} (store31={day.store31}) date={day.date} status={day.status}")

    # --- стрим реплик --------------------------------------------------------
    tz = ZoneInfo(day.timezone_name)
    stream = build_stream(day.sessions, tz=tz)
    if args.limit > 0:
        utes = utterances_of(stream)
        if not utes:
            print("[run] ВХОД: ОШИБКА: в файле нет реплик")
            return 2
        last_idx = utes[args.limit - 1].idx
        # маркеры после обрезанной последней реплики не нужны
        stream = [item for item in stream if item[0] != "utterance" or item[1].idx <= last_idx]
    stats = stream_stats(stream)
    print(f"[run] реплик: {stats['total_utterances']} (слов: {stats['total_words']}, "
          f"неопределено: {stats['unknown_share'] * 100:.1f}%), "
          f"сессий: {stats['n_sessions']}, маркеров пауз: {stats['n_pause_markers']}")

    chunks = build_chunks(stream, args.target_chunk_tokens)
    print(f"[run] чанков сегментации: {len(chunks)} (target={args.target_chunk_tokens} токенов)")

    if args.dry_run:
        out_dir = Path(args.output or "offline_analysis_with_diarization/output/dry_run")
        out_dir.mkdir(parents=True, exist_ok=True)
        with open(out_dir / "dry_run.json", "w", encoding="utf-8") as f:
            json.dump(
                {
                    "source": day.source_path,
                    "sha256": day.sha256,
                    "store": day.store,
                    "store31": day.store31,
                    "date": day.date,
                    "stats": stats,
                    "n_chunks": len(chunks),
                    "chunk_sizes_chars": [
                        sum(len(l) for l in render_lines(c, tz)) for c in chunks
                    ],
                    "chunk_est_tokens": [
                        sum(estimate_line_tokens(l) for l in render_lines(c, tz)) for c in chunks
                    ],
                },
                f, ensure_ascii=False, indent=2,
            )
        print(f"[run] dry-run готов: {out_dir / 'dry_run.json'}")
        return 0

    # --- LLM-пайплайн ---------------------------------------------------------
    client = LLMClient()
    params = {
        "num_ctx": config.PIPELINE_NUM_CTX,
        "num_predict": config.PIPELINE_NUM_PREDICT,
        "seed": config.PIPELINE_SEED,
        "temperature": config.PIPELINE_TEMPERATURE,
        "retries": config.PIPELINE_RETRIES,
        "confidence_min": config.CONFIDENCE_MIN,
        "chunk_tokens": args.target_chunk_tokens,
        "pause_ms": config.PAUSE_MS,
        "gap_hint_ms": config.GAP_HINT_MS,
        "steps": {
            "resplit": not args.no_resplit,
            "merge": not args.no_merge,
            "rescan": not args.no_rescan,
        },
    }
    result_pipeline = run_pipeline(
        client, day, stream, tz,
        do_resplit=not args.no_resplit,
        do_merge=not args.no_merge,
        do_rescan=not args.no_rescan,
    )
    segs = result_pipeline["segments"]
    metrics = result_pipeline["metrics"]

    # --- отчёты ---------------------------------------------------------------
    out_dir = Path(args.output) if args.output else Path(
        config.DEFAULT_OUTPUT_DIR
    ) / f"{day.date}_{day.store31}"
    result = build_result(
        day, stream, segs, metrics, tz,
        llm_host=client.host, llm_model=client.model, params=params,
    )
    write_json(result, out_dir / "result.json")
    write_xlsx(result, utterances_of(stream), segs, out_dir / "result.xlsx", tz, gaps=day.gaps)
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
            }
            for s in segs
        ],
    }
    write_json(debug, out_dir / "debug.json")

    # --- сводка ----------------------------------------------------------------
    dialogs = [s for s in segs if s.type == "dialog"]
    sales = [s for s in dialogs if s.is_sale]
    print(f"\n[run] ИТОГ: сегментов={len(segs)}, dialog={len(dialogs)}, "
          f"is_sale=true={len(sales)}")
    for d in result["dialogs"]:
        flag = "SALE" if d["is_sale"] else "    "
        print(
            f"  {d['dialog_id']} {d['start_at']}–{d['end_at']} "
            f"({d['duration_s'] / 60:.0f}м) {d['dialog_type']:<12} "
            f"{flag} conf={d['class_confidence']} "
            f"spk={ {k: round(v, 2) for k, v in list(d['speakers'].items())[:3]} }"
        )
    print(f"[run] отчёты: {out_dir / 'result.json'}, {out_dir / 'result.xlsx'}, {out_dir / 'debug.json'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
