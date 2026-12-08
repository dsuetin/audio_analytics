"""Сравнение нового результата (offline_analysis_with_diarization) со старым
final-отчётом (baseline) за ту же дату/магазин.

Читает:
  --baseline  reports/final_transcript_report_YYYY-MM-DD.xlsx (sheet "report",
              store_id = store31; файл ЧТЕНИЕ-ТОЛЬКО);
  --new       result.xlsx из каталога эксперимента (свой формат, те же колонки
              базовой части).

Метод сопоставления (без client_id — он debug-нумерация, не источник истины):
  временное перекрытие: baseline-диалог «найден», если есть новый диалог с
  overlap_ratio = пересечение / минимальная длительность >= 0.5 (брать лучший).

Выход: таблица в stdout + (по умолчанию) gt_candidates.xlsx — шаблон для ручной
GT-разметки (все диалоги обоих источников, колонки под исправление).
"""
from __future__ import annotations

import argparse
import sys
from datetime import datetime
from pathlib import Path

from openpyxl import Workbook, load_workbook

DEFAULT_OVERLAP = 0.5


def _parse_dt(v) -> datetime | None:
    """dialog_start_at/end_at: datetime (baseline XLSX) или 'HH:MM:SS' (наш XLSX)."""
    if isinstance(v, datetime):
        return v
    if not v:
        return None
    s = str(v).strip()
    for fmt in ("%H:%M:%S", "%H:%M"):
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            continue
    return None


def load_dialogs(path: Path, sheet: str = "report", store31: str | None = None) -> list[dict]:
    wb = load_workbook(path, read_only=True)
    ws = wb[sheet] if sheet in wb.sheetnames else wb.active
    rows = list(ws.iter_rows(values_only=True))
    if not rows:
        return []
    header = [str(c) if c is not None else "" for c in rows[0]]
    out = []
    for r in rows[1:]:
        d = {header[i]: r[i] for i in range(min(len(header), len(r)))}
        sid = d.get("store_id")
        if store31 and sid and str(sid) != store31 and str(sid)[:31] != store31:
            continue
        start = _parse_dt(d.get("dialog_start_at"))
        end = _parse_dt(d.get("dialog_end_at"))
        if start is None or end is None:
            continue
        out.append(
            {
                "id": d.get("client_id"),
                "start": start,
                "end": end,
                "dur_s": max(1.0, (end - start).total_seconds()),
                "dialog_type": d.get("dialog_type"),
                "is_sale": bool(d.get("is_sale")),
                "loss_reason": d.get("loss_reason"),
                "reason": str(d.get("model_reasoning") or "")[:300],
                "class_conf": d.get("class_confidence"),
                "source": "baseline" if path.name.startswith("final_") else "new",
            }
        )
    return out


def _seconds_of_day(dt: datetime) -> float:
    """Время суток в секундах (дата игнорируется: сопоставление в рамках одного дня;
    baseline-датetimes несут реальную дату, а 'HH:MM:SS' из нового XLSX парсится
    с датой 1900-01-01 — сравнивать полные datetime нельзя)."""
    return dt.hour * 3600 + dt.minute * 60 + dt.second + dt.microsecond / 1e6


def overlap_ratio(a: dict, b: dict) -> float:
    inter = min(_seconds_of_day(a["end"]), _seconds_of_day(b["end"])) - max(
        _seconds_of_day(a["start"]), _seconds_of_day(b["start"]))
    if inter <= 0:
        return 0.0
    return inter / min(a["dur_s"], b["dur_s"])


def match(baseline: list[dict], new: list[dict], thr: float) -> dict[str, dict | None]:
    """Каждый baseline-диалог -> лучший новый (overlap >= thr)."""
    m: dict[str, dict | None] = {}
    for b in baseline:
        best, best_r = None, thr
        for n in new:
            r = overlap_ratio(b, n)
            if r >= best_r:
                best, best_r = n, r
        m[b["id"]] = best if best_r >= thr else None
    return m


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Сравнение нового результата с baseline final-отчётом")
    ap.add_argument("--baseline", required=True, help="final_transcript_report_*.xlsx (чтение)")
    ap.add_argument("--new", required=True, help="result.xlsx из каталога эксперимента")
    ap.add_argument("--store31", default=None, help="фильтр магазина (31-символьный store_id)")
    ap.add_argument("--overlap", type=float, default=DEFAULT_OVERLAP)
    ap.add_argument("--gt-out", default=None, help="куда писать gt_candidates.xlsx (default: рядом с --new)")
    args = ap.parse_args(argv)

    baseline = load_dialogs(Path(args.baseline), store31=args.store31)
    new = load_dialogs(Path(args.new), store31=args.store31)
    if args.store31:
        print(f"[compare] store31={args.store31}: baseline={len(baseline)}, new={len(new)}")
    else:
        print(f"[compare] baseline={len(baseline)}, new={len(new)} (без фильтра магазина)")

    m = match(baseline, new, args.overlap)
    matched_new_ids: set[str] = set()
    for b in baseline:
        n = m[b["id"]]
        matched_new_ids.add(n["id"]) if n else None

    new_unmatched = [n for n in new if n["id"] not in matched_new_ids]

    print(f"\n[compare] baseline: {len(baseline)} (is_sale=true: "
          f"{sum(1 for b in baseline if b['is_sale'])})")
    print(f"[compare] new:      {len(new)} (is_sale=true: "
          f"{sum(1 for n in new if n['is_sale'])})")
    print(f"[compare] найдено в new: {sum(1 for v in m.values() if v)}/{len(baseline)}, "
          f"новых (без baseline-аналога): {len(new_unmatched)}")

    print("\n--- baseline -> new ---")
    for b in baseline:
        n = m[b["id"]]
        if n:
            sale_flag = "SALE" if b["is_sale"] else "    "
            n_flag = "SALE" if n["is_sale"] else "    "
            same = "==" if b["is_sale"] == n["is_sale"] else "!="
            print(f"  {b['id']} {b['start']:%H:%M:%S}-{b['end']:%H:%M:%S} {sale_flag} "
                  f"{b['dialog_type']:<11} -> {n['id']} {n['start']:%H:%M:%S}-{n['end']:%H:%M:%S} "
                  f"{n_flag} {n['dialog_type']:<11} sale {same}")
        else:
            print(f"  {b['id']} {b['start']:%H:%M:%S}-{b['end']:%H:%M:%S} "
                  f"{'SALE' if b['is_sale'] else '    '} {str(b['dialog_type']):<11} -> НЕ НАЙДЕН")

    print("\n--- new без baseline-аналога ---")
    for n in new_unmatched:
        print(f"  {n['id']} {n['start']:%H:%M:%S}-{n['end']:%H:%M:%S} "
              f"{'SALE' if n['is_sale'] else '    '} {str(n['dialog_type']):<11} "
              f"conf={n.get('class_conf', '')}")

    # --- GT-кандидаты для ручной разметки -----------------------------------
    gt_out = Path(args.gt_out) if args.gt_out else Path(args.new).parent / "gt_candidates.xlsx"
    wb = Workbook()
    ws = wb.active
    ws.title = "gt"
    ws.append([
        "gt_id", "source", "orig_id", "start_at", "end_at", "duration_s",
        "mission", "dialog_type", "is_sale", "loss_reason", "comment",
        "manual_start_at", "manual_end_at", "manual_is_sale",
    ])
    order = {}
    for i, b in enumerate(baseline):
        order.setdefault(b["id"], i)
    for i, n in enumerate(new):
        order.setdefault(n["id"], i)
    all_items = sorted(
        baseline + new,
        key=lambda d: (d["start"], d["end"]),
    )
    gi = 0
    for d in all_items:
        gi += 1
        ws.append([
            f"gt_{gi:02d}",
            d["source"],
            d["id"],
            d["start"].strftime("%H:%M:%S"),
            d["end"].strftime("%H:%M:%S"),
            int(d["dur_s"]),
            None,  # mission — заполнить вручную (см. лист missions)
            d["dialog_type"],
            d["is_sale"],
            d["loss_reason"],
            d["reason"],
            None,  # manual_start_at
            None,  # manual_end_at
            None,  # manual_is_sale
        ])
    ws2 = wb.create_sheet("missions")
    ws2.append(["mission"])
    for mrow in [
        "Купить", "Сдать/Забрать АКБ/Сервисное обслуживание", "Узнать режим работы",
        "Корпоративный клиент", "Рекламация", "Помощь", "Заблудился", "Прочее",
        "Узнать о вакансии/собеседование",
    ]:
        ws2.append([mrow])
    ws3 = wb.create_sheet("loss_reasons")
    ws3.append(["loss_reason"])
    for lrow in [
        "Не устроила цена",
        "В магазине не оказалось нужного кол-ва или модели",
        "Получил консультацию/провел мониторинг цен/ассортимента и ушел",
    ]:
        ws3.append([lrow])
    gt_out.parent.mkdir(parents=True, exist_ok=True)
    wb.save(gt_out)
    print(f"\n[compare] GT-кандидаты (для ручной разметки): {gt_out} (строк: {gi})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
