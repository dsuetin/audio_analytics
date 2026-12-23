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
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from . import config
from .adapter import ValidationError, find_daily_json, load_daily_json
from .llm import LLMClient
from .pipeline import run_pipeline
from .prompts import build_chunks, estimate_line_tokens, render_lines
from .report import build_result, write_json, write_xlsx
from .seller_identity import run_seller_identity
from .utterances import build_stream, stream_stats, utterances_of
from offline_analysis.sales_gt import (
    SalesRecord,
    assign_store_ids,
    load_sales_ground_truth,
)

PROMPTS_PATH = Path(__file__).resolve().parent / "prompts.py"


def _utcnow() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def snapshot_prompts(out_dir: Path) -> str:
    """Снапшот фактического текста промптов + manifest + prompt_sha256 в meta.

    Правило версионирования (2026-12-08): версия промпта = SHA256 текста;
    снапшот в каталоге run неизменяем, ранее использованные промпты не
    перезаписываются (parent_version — версия уже сохранённого снапшота,
    если каталог переиспользуется).
    """
    text = PROMPTS_PATH.read_text(encoding="utf-8")
    sha = hashlib.sha256(text.encode("utf-8")).hexdigest()
    snap = out_dir / "prompt_snapshot"
    snap.mkdir(exist_ok=True)
    parent = None
    if (snap / "prompt_manifest.json").is_file():
        try:
            parent = json.loads(
                (snap / "prompt_manifest.json").read_text(encoding="utf-8")
            ).get("version")
        except (json.JSONDecodeError, OSError):
            parent = None
    (snap / "prompts.py").write_text(text, encoding="utf-8")
    manifest = {
        "name": "oad-prompts",
        "version": sha[:16],
        "sha256": sha,
        "source": "offline_analysis_with_diarization/prompts.py",
        "created_at": _utcnow(),
        "parent_version": parent,
        "changes": "run.py: штатный снапшот (v2-multi: [S?✓] = подтверждённый продавец)",
    }
    (snap / "prompt_manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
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


def _sod(dt: datetime) -> int:
    return dt.hour * 3600 + dt.minute * 60 + dt.second


def _one_c_expected_type(op_kind: str) -> str:
    """Ожидаемый dialog_type для операции 1С (type-aware контроль)."""
    s = (op_kind or "").lower()
    if "сервис" in s or "услуга" in s:
        return "service"
    if "возврат" in s:
        return "return"
    return "buy"


def _one_c_post_check(
    records: list[SalesRecord],
    result: dict,
    out_dir: Path,
    day,
    xlsx_path: str,
) -> None:
    """1С-контроль: POST-проверка — жёсткое type-aware сопоставление операций
    1С с финальными dialog.

    Расширение offline_analysis.sales_gt.match_sales_to_dialogs для СЕРВИС
    (референс ищет только buy/is_sale):
      * ПРОДАЖА -> candidate dialog с is_sale=true / dialog_type=buy;
      * СЕРВИС  -> candidate dialog с dialog_type=service;
      * window  -> sale_time ∈ [start-600s, end+600s] (как в референсе).
    Статусы: MATCHED / AMBIGUOUS / WRONG_TYPE / NOT_FOUND.
    1С — нижняя граница истины: recall обязан быть 100%. Лишние is_sale-диалоги
    (без операции в 1С) — не ошибка (1С неполная), но перечисляются.
    """
    base_date = datetime.strptime(day.date, "%Y-%m-%d")
    rows = []
    for dlg in result.get("dialogs", []):
        try:
            st = datetime.combine(
                base_date, datetime.strptime(dlg["start_at"], "%H:%M:%S").time())
            en = datetime.combine(
                base_date, datetime.strptime(dlg["end_at"], "%H:%M:%S").time())
        except (KeyError, ValueError):
            continue
        rows.append({
            "client_id": dlg["dialog_id"],
            "dialog_type": dlg.get("dialog_type"),
            "is_sale": bool(dlg.get("is_sale")),
            "dialog_start_at": st,
            "dialog_end_at": en,
            "model_reasoning": dlg.get("class_reason") or "",
        })

    window_sec = 600
    entries: list[dict] = []
    claimed_buys: set[str] = set()
    for r in sorted(records, key=lambda r: r.sale_time):
        exp = _one_c_expected_type(r.op_kind)
        ss = _sod(r.sale_time)
        cands = [row for row in rows
                 if _sod(row["dialog_start_at"]) - window_sec
                 <= ss <= _sod(row["dialog_end_at"]) + window_sec]
        typed = [row for row in cands
                 if (exp == "buy" and (row["is_sale"] or row["dialog_type"] == "buy"))
                 or (exp != "buy" and row["dialog_type"] == exp)]
        if not cands:
            status = "NOT_FOUND"
        elif len(typed) == 1:
            status = "MATCHED"
        elif len(typed) >= 2:
            status = "AMBIGUOUS"
        else:
            status = "WRONG_TYPE"
        def _gap(row):
            # 0, если sale_time внутри dialog; иначе — расстояние до ближайшего края
            st = _sod(row["dialog_start_at"])
            en = _sod(row["dialog_end_at"])
            return 0 if st <= ss <= en else min(abs(ss - st), abs(en - ss))
        # best — по минимальному gap (а не первый в списке): при AMBIGUOUS
        # несколько typed-кандидатов — показываем наиболее вероятный
        pool = typed or cands
        best = (min(pool, key=lambda row: (_gap(row), _sod(row["dialog_start_at"])))
                if pool else None)
        best_gap = _gap(best) if best else None
        if (best is not None and status in ("MATCHED", "AMBIGUOUS")
                and exp == "buy"):
            claimed_buys.add(best["client_id"])
        entries.append({
            "sale_id": r.id,
            "sale_time": r.sale_time.strftime("%H:%M:%S"),
            "op_kind": r.op_kind or "-",
            "expected_type": exp,
            "doc_id": r.doc_id,
            "status": status,
            "n_candidates": len(cands),
            "n_typed": len(typed),
            "matched_dialog": best["client_id"] if best else None,
            "matched_type": best["dialog_type"] if best else None,
            "matched_is_sale": bool(best["is_sale"]) if best else None,
            "matched_gap_sec": best_gap,
            "matched_window": (
                f"{best['dialog_start_at']:%H:%M:%S}-{best['dialog_end_at']:%H:%M:%S}"
                if best else None
            ),
            "candidates": [
                {"client_id": c["client_id"], "type": c["dialog_type"],
                 "is_sale": c["is_sale"],
                 "window": (f"{c['dialog_start_at']:%H:%M:%S}-"
                            f"{c['dialog_end_at']:%H:%M:%S}")}
                for c in cands[:8]
            ],
        })

    n_ok = sum(1 for e in entries if e["status"] == "MATCHED")
    extra = [
        {"dialog_id": dlg["dialog_id"],
         "window": f"{dlg['start_at']}-{dlg['end_at']}",
         "dialog_type": dlg.get("dialog_type"),
         "reason": (dlg.get("class_reason") or "")[:200]}
        for dlg in result.get("dialogs", [])
        if dlg.get("is_sale") and dlg["dialog_id"] not in claimed_buys
    ]
    metrics = {
        "ops_total": len(entries),
        "matched": n_ok,
        "ambiguous": sum(1 for e in entries if e["status"] == "AMBIGUOUS"),
        "wrong_type": sum(1 for e in entries if e["status"] == "WRONG_TYPE"),
        "not_found": sum(1 for e in entries if e["status"] == "NOT_FOUND"),
        "recall": round(n_ok / len(entries), 4) if entries else 1.0,
        "n_extra_sales": len(extra),
    }
    report = {
        "source": xlsx_path,
        "store": day.store,
        "date": day.date,
        "rule": ("1С — нижняя граница истины (recall обязан 100%); незавершённых "
                 "покупок в 1С нет; СЕРВИС проверяется по dialog_type=service"),
        "window_sec": window_sec,
        "entries": entries,
        "extra_sales": extra,
        "metrics": metrics,
    }
    with open(out_dir / "sales_gt_report.json", "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)

    print(f"\n[1C-POST] сопоставление {len(entries)} операций 1С с финальными dialog:")
    for e in entries:
        mark = "OK " if e["status"] == "MATCHED" else "!! "
        print(f"  {mark}1C[{e['sale_id']:03d}] {e['sale_time']} {e['op_kind']:<12} "
              f"-> {e['status']:<10} "
              f"{e['matched_dialog'] or '-'} "
              f"({e['matched_window'] or '-'}, type={e['matched_type'] or '-'})")
    print(f"[1C-POST] recall={n_ok}/{len(entries)} "
          f"(MATCHED={n_ok}, AMBIGUOUS={metrics['ambiguous']}, "
          f"WRONG_TYPE={metrics['wrong_type']}, NOT_FOUND={metrics['not_found']})")
    if extra:
        print("[1C-POST] EXTRA-SALE (is_sale-диалоги без операции в 1С — не ошибка, "
              "но на проверку; 1С неполная):")
        for x in extra:
            print(f"  {x['dialog_id']} {x['window']} type={x['dialog_type']}")
    print(f"[1C-POST] отчёт: {out_dir / 'sales_gt_report.json'}")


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
    # --- seller identity (Speaker Similarity, CPU-only; 2026-12-16) ----------
    parser.add_argument("--no-seller-identity", action="store_true",
                        help="отключить стадию seller identity (по умолчанию ON)")
    parser.add_argument("--seller-identity", action="store_true",
                        help="включить стадию seller identity в --dry-run (по умолчанию там OFF)")
    parser.add_argument("--seller-ref", default=None,
                        help="ручной эталон продавца (WAV 16k mono) — максимальный приоритет")
    parser.add_argument("--seller-name", default=None,
                        help="имя продавца (обязательно с --seller-ref; для refs/ без sidecar)")
    parser.add_argument("--seller-refs-root", default=None,
                        help="корень эталонов (default: config.SELLER_REFS_ROOT)")
    parser.add_argument("--seller-identity-audio-dir", default=None,
                        help="локальный каталог <vad_sid>.wav (S3 НЕ используется)")
    # --- 1С / sales ground-truth (жёсткий контроль, EXPERIMENT) ---------------
    parser.add_argument("--sales-ground-truth", default=None, metavar="XLSX",
                        help="1С-выгрузка (Магазин/Дата/Документ/ВидОперации): ДО прогона — "
                             "список обязательных операций (включая СЕРВИС), ПОСЛЕ — жёсткое "
                             "type-aware сопоставление с финальными dialog (sales_gt_report.json). "
                             "Без флага пайплайн не меняется.")
    parser.add_argument("--t-high", type=float, default=config.SELLER_SIM_HIGH)
    parser.add_argument("--t-low", type=float, default=config.SELLER_SIM_LOW)
    parser.add_argument("--margin-min", type=float, default=config.SELLER_MARGIN_MIN)
    parser.add_argument("--min-seg-sec", type=float, default=config.SELLER_MIN_SEG_SEC)
    parser.add_argument("--min-seg-sec-fallback", type=float,
                        default=config.SELLER_MIN_SEG_SEC_FALLBACK)
    parser.add_argument("--max-seg-sec", type=float, default=config.SELLER_MAX_SEG_SEC)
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

    # --- 1С-контроль: PRE-проверка (до прогона: обязательные операции) --------
    # 1С — нижняя граница истины: ВСЁ, что в выгрузке, должно быть найдено в
    # финальных dialog (recall 100%). Незавершённых покупок в 1С нет — поэтому
    # лишние is_sale-диалоги в результате НЕ ошибка (они перечисляются в
    # POST-отчёте как EXTRA-SALE). СЕРВИСные операции проверяются ТОЖЕ —
    # референсный offline_analysis._sales_for_store фильтровал только
    # is_purchase, здесь покрываются все виды операций.
    sales_mine: list[SalesRecord] = []
    if args.sales_ground_truth:
        sgt_day = datetime.strptime(day.date, "%Y-%m-%d")
        sgt_records, sgt_meta = load_sales_ground_truth(args.sales_ground_truth, day=sgt_day)
        # Мульти-кандидатная привязка: ВСЕ store31, у которых есть daily-JSON,
        # + store текущего прогона. С одним кандидатом записи ЧУЖИХ магазинов
        # из того же файла ошибочно приписывались бы этому магазину.
        candidates = [day.store]
        for root in config.DEFAULT_JSON_ROOTS:
            p = Path(root)
            if p.is_dir():
                candidates.extend(d.name for d in p.iterdir() if d.is_dir())
        assign_store_ids(sgt_records, candidates)
        # магазин текущего прогона — полный id ИЛИ его 31-символьная обрезка
        mine_ids = {day.store, day.store[:31]}
        sales_mine = [r for r in sgt_records if r.store_id in mine_ids]
        n_other = len(sgt_records) - len(sales_mine)
        n_buy = sum(1 for r in sales_mine if "продаж" in (r.op_kind or "").lower())
        n_svc = sum(1 for r in sales_mine
                    if any(k in (r.op_kind or "").lower() for k in ("сервис", "услуга")))
        print(f"[1C-PRE] {args.sales_ground_truth}: всего={sgt_meta['n_records']}, "
              f"store={day.store}: ops={len(sales_mine)} (продаж={n_buy}, сервис={n_svc}), "
              f"чужие магазины отфильтровано={n_other}")
        # Аудит привязки: каждое название из 1С -> какой store_id получил.
        # Ошибочная привязка (напр. "..._378" -> "..._17") видна сразу.
        mapping: dict[tuple[str, str | None], int] = {}
        for r in sgt_records:
            key = (r.store_raw, r.store_id)
            mapping[key] = mapping.get(key, 0) + 1
        for (raw, sid), n in sorted(mapping.items(),
                                    key=lambda kv: (kv[0][1] or "", kv[0][0])):
            mark = "" if sid in mine_ids else "  (чужой)"
            print(f"  [map] '{raw}' -> {sid or 'UNMAPPED'} (n={n}){mark}")
        for r in sorted(sales_mine, key=lambda r: r.sale_time):
            print(f"  1C[{r.id:03d}] {r.sale_time.strftime('%H:%M:%S')} "
                  f"kind={r.op_kind or '-'} check={r.doc_id}  <- ОБЯЗАТЕЛЬНО НАЙТИ")
        if not sales_mine:
            print("[1C-PRE] ВНИМАНИЕ: операций этого магазина в 1С-выгрузке нет")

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
        # identity ДО LLM (в dry-run — по явному флагу --seller-identity):
        # маркер [S?✓] сразу виден в строках чанков dry_run.json.
        identity = None
        if args.seller_identity:
            identity = run_seller_identity(
                day, enabled=True, out_dir=out_dir,
                audio_dir=args.seller_identity_audio_dir,
                manual_ref=args.seller_ref, manual_name=args.seller_name,
                refs_root=args.seller_refs_root,
                t_high=args.t_high, t_low=args.t_low, margin=args.margin_min,
                min_seg_sec=args.min_seg_sec,
                min_seg_sec_fallback=args.min_seg_sec_fallback,
                max_seg_sec=args.max_seg_sec,
            )
        dry_lines = [render_lines(c, tz, identity=identity) for c in chunks]
        payload = {
            "source": day.source_path,
            "sha256": day.sha256,
            "store": day.store,
            "store31": day.store31,
            "date": day.date,
            "stats": stats,
            "n_chunks": len(chunks),
            "chunk_sizes_chars": [sum(len(l) for l in ls) for ls in dry_lines],
            "chunk_est_tokens": [
                sum(estimate_line_tokens(l) for l in ls) for ls in dry_lines
            ],
            "n_seller_marked_lines": sum(
                1 for ls in dry_lines for l in ls if config.SELLER_PROMPT_MARK in l),
        }
        if identity is not None:
            payload["seller_identity"] = identity.to_meta()
            print(f"[run] seller identity: enabled={identity.enabled} "
                  f"n_sellers={len(identity.sellers)} "
                  f"(legacy seller={identity.seller_name}) "
                  f"disabled_reason={identity.disabled_reason}")
        with open(out_dir / "dry_run.json", "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)
        print(f"[run] dry-run готов: {out_dir / 'dry_run.json'}")
        return 0

    # --- отчёты: каталог результата -------------------------------------------
    out_dir = Path(args.output) if args.output else Path(
        config.DEFAULT_OUTPUT_DIR
    ) / f"{day.date}_{day.store31}"

    # --- seller identity (CPU-only; ДО LLM-пайплайна, 2026-12-17) -------------
    # Карта зависит ТОЛЬКО от daily-JSON (не от LLM), поэтому считается
    # ПЕРЕД пайплайном и передаётся во ВСЕ LLM-шаги: CONFIRMED-реплики
    # подтверждённых продавцов (v2-multi: может быть НЕСКОЛЬКО разных
    # подтверждённых продавцов в записи) помечаются [S?✓]. Имя в промпт не
    # передаётся — только пометка ✓ (личность определена голосом).
    identity = run_seller_identity(
        day, enabled=not args.no_seller_identity, out_dir=out_dir,
        audio_dir=args.seller_identity_audio_dir,
        manual_ref=args.seller_ref, manual_name=args.seller_name,
        refs_root=args.seller_refs_root,
        t_high=args.t_high, t_low=args.t_low, margin=args.margin_min,
        min_seg_sec=args.min_seg_sec,
        min_seg_sec_fallback=args.min_seg_sec_fallback,
        max_seg_sec=args.max_seg_sec,
    )
    if identity.enabled:
        imeta = identity.to_meta()
        by = imeta["entries_by_status"]
        src = identity.reference["source"] if identity.reference else "?"
        print(f"[run] seller identity: ON, {imeta['n_sellers']} продавца(ов) "
              f"(пригодных эталонов: {imeta['n_sellers_ok']}; legacy source={src}), "
              f"entries={by}, embed_calls={identity.n_embed_calls}")
        for sl in identity.sellers:
            print(f"  {sl.get('seller_id')}: {sl.get('name') or '(имя неизвестно)'} "
                  f"[{sl.get('source')}] status={sl.get('status')} "
                  f"dur={sl.get('duration_sec')}s sha256={str(sl.get('sha256'))[:12]}…")
        act = [b for b in imeta["blocks"] if b.get("active_sellers")]
        print("[run] active_sellers per block (подтверждённые продавцы, "
              "говорящие в блоке — НЕ «владелец микрофона»): "
              + (", ".join(
                  f"{b['block']}: "
                  + "; ".join(f"S{a['speaker_id']}->{a['seller_id']}"
                              + (f"({a['name']})" if a.get("name") else "")
                              for a in b["active_sellers"])
                  for b in act) or "—"))
        for nc in identity.name_conflicts:
            print(f"  NAME_CONFLICT: {nc['name']!r} sim={nc['similarity']} "
                  f"< T_HIGH={nc['t_high']} — разные люди (проверить вручную)")
    else:
        print(f"[run] seller identity: OFF ({identity.disabled_reason})")

    # --- LLM-пайплайн (identity внутри: маркер [S?✓] в каждом шаге) -----------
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
        "seller_identity": {
            "enabled": identity.enabled,
            "algo_version": config.SELLER_IDENTITY_ALGO_VERSION,
            "prompt_mark": config.SELLER_PROMPT_MARK,
        },
        "sales_ground_truth": (
            {"source": args.sales_ground_truth, "n_ops": len(sales_mine)}
            if args.sales_ground_truth else None
        ),
    }
    result_pipeline = run_pipeline(
        client, day, stream, tz,
        do_resplit=not args.no_resplit,
        do_merge=not args.no_merge,
        do_rescan=not args.no_rescan,
        identity=identity,
    )
    segs = result_pipeline["segments"]
    metrics = result_pipeline["metrics"]

    result = build_result(
        day, stream, segs, metrics, tz,
        llm_host=client.host, llm_model=client.model, params=params,
        identity=identity,
    )
    write_json(result, out_dir / "result.json")
    write_xlsx(result, utterances_of(stream), segs, out_dir / "result.xlsx", tz,
               gaps=day.gaps, identity=identity)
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

    # --- снапшот промптов (правило версионирования 2026-12-08) -----------------
    sha = snapshot_prompts(out_dir)
    print(f"[run] prompt snapshot: {sha[:16]} (sha256={sha}) "
          f"-> {out_dir / 'prompt_snapshot'}")

    # --- сводка ----------------------------------------------------------------
    dialogs = [s for s in segs if s.type == "dialog"]
    sales = [s for s in dialogs if s.is_sale]
    print(f"\n[run] ИТОГ: сегментов={len(segs)}, dialog={len(dialogs)}, "
          f"is_sale=true={len(sales)}")
    for d in result["dialogs"]:
        flag = "SALE" if d["is_sale"] else "    "
        attr = ""
        if d["is_sale"]:
            a = d["sale_attribution"]
            if a["allowed"]:
                seller_lbl = a.get("seller_name") or "(имя неизвестно)"
                attr = f" ATTRIB[{a.get('sale_seller_id') or 'anchor'}]({seller_lbl})"
            else:
                attr = f" UNATTRIB({a['reason'][:34]})"
        print(
            f"  {d['dialog_id']} {d['start_at']}–{d['end_at']} "
            f"({d['duration_s'] / 60:.0f}м) {d['dialog_type']:<12} "
            f"{flag} conf={d['class_confidence']}{attr} "
            f"spk={ {k: round(v, 2) for k, v in list(d['speakers'].items())[:3]} }"
        )
    ss = result["sales_split"]
    print(f"[run] продажи: attributed={ss['attributed_count']} "
          f"({', '.join(ss['attributed']) or '—'}), "
          f"unattributed={ss['unattributed_count']} ({', '.join(ss['unattributed']) or '—'})")

    # --- 1С-контроль: POST-проверка (жёсткое type-aware сопоставление) --------
    if args.sales_ground_truth:
        _one_c_post_check(sales_mine, result, out_dir, day, args.sales_ground_truth)

    print(f"[run] отчёты: {out_dir / 'result.json'}, {out_dir / 'result.xlsx'}, {out_dir / 'debug.json'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
