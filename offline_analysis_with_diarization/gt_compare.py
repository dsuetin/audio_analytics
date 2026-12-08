"""Сравнение result.json с GT-файлом (ручная разметка видеооператоров).

GT-формат: sheet, строка заголовка содержит «Магазин», «Время покупки»,
«Мотив / миссия посетителя» и т.п. Поддерживается файл с ошибкой имени
`xl/SharedStrings.xml` (регламентный `sharedStrings.xml`) — починка имени
делается в памяти, исходный файл не изменяется.

Анкор GT-строки = время покупки (если есть), иначе время просмотра.
Dialog «кандидат» для GT-строки, если start−TOL <= анкор <= end+TOL.
Инструмент даёт ТОЛЬКО кандидатов; решение о дублях GT-строк (1 визит =
2 строки), неоднозначных совпадениях и «лишних» dialog — вручную, по отчёту.

Запуск:
  python3 -m offline_analysis_with_diarization.gt_compare \
      --result offline_analysis_with_diarization/output/<run>/result.json \
      --gt "history_data/минводы московская 06.12.2026.xlsx" \
      [--tol-min 3] [--out report.md]
"""
from __future__ import annotations

import argparse
import io
import json
import sys
import zipfile
from datetime import datetime, timedelta
from pathlib import Path

GT_MISSIONS = {
    "Купить": "Купить",
    "Сдать/Забрать АКБ/Сервисное обслуживание": "Сдать/Забрать АКБ/Сервисное обслуживание",
    "Получить консультацию": "Купить",
    "Корпоративный клиент": "Корпоративный клиент",
}


def _load_workbook_bytes(raw: bytes):
    import openpyxl
    try:
        return openpyxl.load_workbook(io.BytesIO(raw), data_only=True)
    except Exception:
        zin = zipfile.ZipFile(io.BytesIO(raw))
        buf = io.BytesIO()
        zout = zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED)
        for item in zin.infolist():
            name = "xl/sharedStrings.xml" if item.filename == "xl/SharedStrings.xml" else item.filename
            data = zin.read(item.filename)
            if name != item.filename:
                item.filename = name
            if name == "[Content_Types].xml":
                data = data.replace(b"SharedStrings.xml", b"sharedStrings.xml")
            if name == "xl/_rels/workbook.xml.rels":
                data = data.replace(b"SharedStrings.xml", b"sharedStrings.xml")
            zout.writestr(item, data)
        zout.close()
        return openpyxl.load_workbook(io.BytesIO(buf.getvalue()), data_only=True)


def _parse_dt(v, day: datetime) -> datetime | None:
    if v is None:
        return None
    if isinstance(v, datetime):
        return v
    s = str(v).strip()
    if not s:
        return None
    for fmt in ("%d.%m.%Y %H:%M:%S", "%d.%m.%Y %H:%M", "%H:%M:%S", "%H:%M"):
        try:
            p = datetime.strptime(s, fmt)
            return p.replace(year=day.year, month=day.month, day=day.day) \
                if "%Y" not in fmt else p
        except ValueError:
            continue
    return None


def load_gt_rows(gt_path: Path, run_date: str) -> list[dict]:
    """GT xlsx → список строк с временами и миссией."""
    raw = gt_path.read_bytes()
    wb = _load_workbook_bytes(raw)
    ws = wb.worksheets[0]
    day = datetime.strptime(run_date, "%Y-%m-%d")
    # строка заголовка
    hdr_row, colmap = None, {}
    for r in range(1, min(ws.max_row, 20) + 1):
        vals = [str(ws.cell(row=r, column=c).value or "").strip()
                for c in range(1, ws.max_column + 1)]
        if "Магазин" in vals and ("Мотив" in " ".join(vals) or "миссия" in " ".join(vals)):
            hdr_row = r
            for c, v in enumerate(vals, start=1):
                colmap[v] = c
            break
    if hdr_row is None:
        raise ValueError(f"заголовок GT не найден: {gt_path}")
    need = {
        "view": "Время", "buy": "Время покупки",
        "mission": "Мотив / миссия посетителя", "result": "Итог посещения",
        "bought": "Что куплено",
    }
    def find_col(alias):
        for key, c in colmap.items():
            if key == alias or (alias in key):
                return c
        return None
    cols = {k: find_col(a) for k, a in need.items()}
    rows = []
    for r in range(hdr_row + 1, ws.max_row + 1):
        def cell(c):
            return ws.cell(row=r, column=c).value if c else None
        mission_raw = str(cell(cols["mission"]) or "").strip()
        allvals = [ws.cell(row=r, column=c).value for c in range(1, ws.max_column + 1)]
        if all(v is None or str(v).strip() == "" for v in allvals):
            continue
        rows.append({
            "row": r, "gt_id": f"GT{len(rows)+1:02d}",
            "view": _parse_dt(cell(cols["view"]), day),
            "buy": _parse_dt(cell(cols["buy"]), day),
            "mission": mission_raw,
            "result": str(cell(cols["result"]) or "").strip(),
            "bought": str(cell(cols["bought"]) or "").strip(),
        })
    return rows


def load_dialogs(result_path: Path, run_date: str) -> list[dict]:
    day = datetime.strptime(run_date, "%Y-%m-%d")
    d = json.loads(result_path.read_text(encoding="utf-8"))
    out = []
    for s in d["dialogs"]:
        out.append({
            "id": s["id"],
            "start": datetime.strptime(s["start_at"], "%H:%M:%S").replace(
                year=day.year, month=day.month, day=day.day),
            "end": datetime.strptime(s["end_at"], "%H:%M:%S").replace(
                year=day.year, month=day.month, day=day.day),
            "is_sale": bool(s.get("is_sale")),
            "mission": s.get("mission"),
            "loss": s.get("loss_reason"),
            "conf": s.get("class_confidence"),
        })
    return out


def candidates(d: dict, dialogs: list[dict], tol: timedelta) -> list[str]:
    anchor = d["buy"] or d["view"]
    if anchor is None:
        return []
    out = [s["id"] for s in dialogs
           if s["start"] - tol <= anchor <= s["end"] + tol]
    return out or ["—"]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="GT vs result.json candidates")
    ap.add_argument("--result", required=True)
    ap.add_argument("--gt", required=True)
    ap.add_argument("--date", required=True, help="дата прогона YYYY-MM-DD")
    ap.add_argument("--tol-min", type=float, default=3.0)
    ap.add_argument("--out", default=None, help="markdown-отчёт (иначе stdout)")
    args = ap.parse_args(argv)
    tol = timedelta(minutes=args.tol_min)

    result_path = Path(args.result)
    run_date = args.date
    rows = load_gt_rows(Path(args.gt), run_date)
    dialogs = load_dialogs(result_path, run_date)

    lines = [
        f"# GT-candidates: {result_path.parent.name}",
        f"GT: {args.gt} ({len(rows)} строк) | tol=±{args.tol_min}мин",
        f"Dialogs: {len(dialogs)} (is_sale=true: "
        f"{sum(1 for s in dialogs if s['is_sale'])})",
        "",
        "| GT | анкор | миссия(GT) | GT-результат | кандидаты | ",
        "|----|-------|------------|--------------|-----------|",
    ]
    n_matched = 0
    for d in rows:
        anchor = d["buy"] or d["view"]
        anchor_s = anchor.strftime("%H:%M:%S") if anchor else "—"
        cand = candidates(d, dialogs, tol)
        if cand != ["—"]:
            n_matched += 1
        mission = d["mission"] or "—"
        if mission in GT_MISSIONS and mission != GT_MISSIONS[mission]:
            mission += f"→{GT_MISSIONS[mission]}"
        lines.append(
            f"| {d['gt_id']} (стр{d['row']}) | {anchor_s} "
            f"{'(покупка)' if d['buy'] else ''} | {mission} "
            f"| {d['result'][:30] or '—'} | {', '.join(cand)} |"
        )
    used = set()
    for d in rows:
        used.update(candidates(d, dialogs, tol))
    extra = [s["id"] for s in dialogs if s["id"] not in used]
    lines += [
        "",
        f"Соответствие: {n_matched}/{len(rows)} GT-строк нашли кандидата(ов).",
        f"Dialog без GT-кандидата: {', '.join(extra) or '—'}",
    ]
    text = "\n".join(lines)
    if args.out:
        Path(args.out).write_text(text, encoding="utf-8")
        print(f"[gt_compare] отчёт: {args.out}")
    else:
        print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
