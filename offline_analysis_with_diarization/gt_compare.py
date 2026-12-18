"""Сравнение result.json с GT-файлом (ручная разметка видеооператоров).

GT-формат: sheet, строка заголовка содержит «Магазин», «Время покупки»,
«Мотив / миссия посетителя» и т.п. Поддерживается файл с ошибкой имени
`xl/SharedStrings.xml` (регламентный `sharedStrings.xml`) — починка имени
делается в памяти, исходный файл не изменяется.

Анкор GT-строки = время покупки (если есть), иначе время просмотра.
Dialog «кандидат» для GT-строки, если start−TOL <= анкор <= end+TOL.
Инструмент даёт ТОЛЬКО кандидатов; решение о дублях GT-строк (1 визит =
2 строки), неоднозначных совпадениях и «лишних» dialog — вручную, по отчёту.

Дополнительный GT-канал — выгрузка 1C (`--gt-1c`, файл «1C DD.MM.YYYY.xlsx»
с колонками Дата/Склад/ВидОперации/Ответственный): пост-хок проверка
is_sale по фактическим операциям магазина (recall продаж, FP is_sale).
1C — ТОЛЬКО канал проверки после прогона, никогда не вход в LLM-конвейер.

Запуск:
  python3 -m offline_analysis_with_diarization.gt_compare \
      --result offline_analysis_with_diarization/output/<run>/result.json \
      --gt "history_data/минводы московская 06.12.2026.xlsx" \
      [--gt-1c "history_data/1C 09.12.2026.xlsx"] [--tol-min 3] [--out report.md]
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


def _norm_store(name: str) -> str:
    import re
    return re.sub(r"[^0-9a-zа-яё]", "", str(name).lower())


def load_1c_rows(path: Path, run_date: str, store: str) -> list[dict]:
    """1C xlsx (Дата/Склад/ВидОперации/Ответственный) → строки магазина.

    1C — ТОЛЬКО пост-хок GT-канал; никогда не вход в LLM-конвейер."""
    raw = path.read_bytes()
    wb = _load_workbook_bytes(raw)
    ws = wb.worksheets[0]
    day = datetime.strptime(run_date, "%Y-%m-%d")
    hdr_row, colmap = None, {}
    for r in range(1, min(ws.max_row, 20) + 1):
        vals = [str(ws.cell(row=r, column=c).value or "").strip()
                for c in range(1, ws.max_column + 1)]
        if "Дата" in vals and "Склад" in vals:
            hdr_row = r
            for c, v in enumerate(vals, start=1):
                colmap[v] = c
            break
    if hdr_row is None:
        raise ValueError(f"заголовок 1C не найден: {path}")
    want = _norm_store(store)
    rows = []
    for r in range(hdr_row + 1, ws.max_row + 1):
        def cell(key):
            return ws.cell(row=r, column=colmap[key]).value if key in colmap else None
        if _norm_store(str(cell("Склад") or "")) != want:
            continue
        t = _parse_dt(cell("Дата"), day)
        if t is None:
            continue
        rows.append({
            "id": f"1C{len(rows)+1:02d}",
            "time": t,
            "type": str(cell("ВидОперации") or "").strip(),
            "resp": str(cell("Ответственный") or "").strip(),
        })
    rows.sort(key=lambda x: x["time"])
    return rows


def _section_1c(path_s: str, result_path: Path, run_date: str,
                dialogs: list[dict], tol: timedelta) -> str:
    meta = json.loads(result_path.read_text(encoding="utf-8")).get("meta", {})
    store = meta.get("store", "")
    rows = load_1c_rows(Path(path_s), run_date, store)

    def nearest_isale(t: datetime):
        best, bd = None, None
        for s in dialogs:
            if not s["is_sale"]:
                continue
            d = ((t - s["end"]).total_seconds() if t >= s["end"]
                 else (s["start"] - t).total_seconds())
            if bd is None or d < bd:
                best, bd = s, d
        return best, bd

    L = ["", f"## 1C (post-hoc): {path_s} (магазин: {store or '—'}, {len(rows)} строк)"]
    if not rows:
        L.append("В 1C-файле нет строк для этого магазина!")
        return "\n".join(L)
    L += ["", "| 1C | время | операция | ответственный | покрыт диалогом | is_sale |",
          "|----|------|-----------|---------------|-----------------|---------|"]
    n_sale = n_cov = n_isale = 0
    missed = []
    for c in rows:
        cands = [s for s in dialogs
                 if s["start"] - tol <= c["time"] <= s["end"] + tol]
        cov = ", ".join(s["id"] for s in cands) or "—"
        has_sale = any(s["is_sale"] for s in cands)
        isale = ("✓" if has_sale else "✗") if cands else "—"
        if "ПРОДАЖА" in c["type"]:
            n_sale += 1
            if cands:
                n_cov += 1
                if has_sale:
                    n_isale += 1
                else:
                    missed.append(c)
            else:
                missed.append(c)
        L.append(f"| {c['id']} | {c['time'].strftime('%H:%M:%S')} | {c['type']} "
                 f"| {c['resp']} | {cov} | {isale} |")
    L += ["", f"1C-продажи: {n_sale} | покрыты диалогом: {n_cov} "
             f"| с is_sale: {n_isale}",
          "(кандидаты — диалоги в окне ±tol; сдвиг времени 1C относительно "
          "фактической оплаты виден в списке ниже)"]
    if missed:
        L.append("1C-продажи без is_sale-кандидата (требуют разбора):")
        for c in missed:
            cands = [s for s in dialogs
                     if s["start"] - tol <= c["time"] <= s["end"] + tol]
            if cands:
                s0 = cands[0]
                note = (f"только диалог(и) без is_sale: "
                        f"{', '.join(s['id'] for s in cands)} "
                        f"(напр. {s0['id']} {s0['start'].strftime('%H:%M:%S')}–"
                        f"{s0['end'].strftime('%H:%M:%S')} "
                        f"{s0['mission'] or '—'})")
            else:
                note = "нет диалога в окне ±tol"
            s2, d2 = nearest_isale(c["time"])
            if s2:
                note += (f"; ближайший is_sale: {s2['id']} "
                         f"({s2['start'].strftime('%H:%M:%S')}–{s2['end'].strftime('%H:%M:%S')}) "
                         f"Δ={int(d2 // 60)}мин")
            L.append(f"  - {c['time'].strftime('%H:%M:%S')} ({c['resp']}): {note}")
    sale_t = [c["time"] for c in rows if "ПРОДАЖА" in c["type"]]
    fp = []
    for s in dialogs:
        if s["is_sale"] and not any(s["start"] - tol <= t <= s["end"] + tol
                                    for t in sale_t):
            best, bd = None, None
            for t in (c["time"] for c in rows):
                d = ((t - s["end"]).total_seconds() if t >= s["end"]
                     else (s["start"] - t).total_seconds())
                if bd is None or d < bd:
                    best, bd = t, d
            fp.append((s, best, bd))
    if fp:
        L.append("is_sale без 1C-ПРОДАЖИ в окне (кандидат FP или сдвиг времени 1C):")
        for s, best, bd in fp:
            L.append(f"  - {s['id']} ({s['start'].strftime('%H:%M:%S')}–{s['end'].strftime('%H:%M:%S')})"
                     + (f"; ближайший 1C: {best.strftime('%H:%M:%S')} Δ={int(bd // 60)}мин"
                        if best else ""))
    return "\n".join(L)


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
    ap.add_argument("--gt", default=None,
                    help="GT xlsx (ручной формат); можно опустить, если задан --gt-1c")
    ap.add_argument("--gt-1c", default=None,
                    help="1C xlsx (Дата/Склад/ВидОперации/Ответственный) — пост-хок проверка")
    ap.add_argument("--date", required=True, help="дата прогона YYYY-MM-DD")
    ap.add_argument("--tol-min", type=float, default=3.0)
    ap.add_argument("--out", default=None, help="markdown-отчёт (иначе stdout)")
    args = ap.parse_args(argv)
    if not args.gt and not args.gt_1c:
        ap.error("нужен --gt и/или --gt-1c")
    tol = timedelta(minutes=args.tol_min)

    result_path = Path(args.result)
    run_date = args.date
    rows = load_gt_rows(Path(args.gt), run_date) if args.gt else []
    dialogs = load_dialogs(result_path, run_date)

    lines = [f"# GT-candidates: {result_path.parent.name}"]
    if args.gt:
        lines.append(f"GT: {args.gt} ({len(rows)} строк) | tol=±{args.tol_min}мин")
    lines += [
        f"Dialogs: {len(dialogs)} (is_sale=true: "
        f"{sum(1 for s in dialogs if s['is_sale'])})",
        "",
    ]
    if rows:
        lines += [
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
    if rows:
        used = set()
        for d in rows:
            used.update(candidates(d, dialogs, tol))
        extra = [s["id"] for s in dialogs if s["id"] not in used]
        lines += [
            "",
            f"Соответствие: {n_matched}/{len(rows)} GT-строк нашли кандидата(ов).",
            f"Dialog без GT-кандидата: {', '.join(extra) or '—'}",
        ]
    if args.gt_1c:
        lines.append(_section_1c(args.gt_1c, result_path, run_date, dialogs, tol))
    text = "\n".join(lines)
    if args.out:
        Path(args.out).write_text(text, encoding="utf-8")
        print(f"[gt_compare] отчёт: {args.out}")
    else:
        print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
