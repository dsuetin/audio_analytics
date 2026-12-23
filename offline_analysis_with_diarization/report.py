"""Вывод offline_analysis_with_diarization: JSON (своя схема) + XLSX + debug.

Всё пишется в каталог результата (по умолчанию offline_analysis_with_diarization/
output/<date>_<store31>/). Production-отчёты в reports/ НЕ затрагиваются.

XLSX (sheet "report") использует те же имена колонок, что старый final-отчёт,
чтобы сравнение «новый vs старый» делалось напрямую.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from .adapter import DayData
from .pipeline import PipelineMetrics, Seg, seg_ranges
from .prompts import MISSION_TO_DIALOG_TYPE_LOCAL
from .seller_identity import IdentityMap, attribute_sale
from .utterances import Utterance


def _fmt_hms(ms: int, tz: ZoneInfo) -> str:
    return datetime.fromtimestamp(ms / 1000.0, tz=tz).strftime("%H:%M:%S")


def _display_label(u: Utterance, identity: IdentityMap | None) -> str:
    """Display-лейбл реплики: имя продавца ТОЛЬКО для CONFIRMED
    (session_seq, block_seq, speaker_id); иначе — технический лейбл.

    v2-multi: имя конкретного продавца именно этого speaker ID в данном
    блоке (в диалоге могут быть реплики разных подтверждённых продавцов).
    Подтверждён, но имя неизвестно (эталон без имени) — технический ID +
    пометка. Технический ID нигде не заменяется — имя только в отчёте."""
    if identity is not None and identity.is_confirmed(
            u.session_seq, u.block_seq, u.speaker_id):
        name = identity.seller_name_of(u.session_seq, u.block_seq,
                                       u.speaker_id)
        if name:
            return name
        return f"{u.speaker_label} (подтв. продавец, имя неизвестно)"
    return u.speaker_label


def _speaker_identity_detail(seg_utes: list[Utterance],
                             identity: IdentityMap | None) -> list[dict]:
    """Трассировка: какие (session, block, speaker_id) в dialog и их статусы."""
    if identity is None:
        return []
    out = []
    seen: set[tuple] = set()
    for u in seg_utes:
        if u.speaker_id == 0:
            continue
        key = (u.session_seq, u.block_seq, u.speaker_id)
        if key in seen:
            continue
        seen.add(key)
        v = identity.verdict(*key)
        out.append({
            "session_seq": key[0], "block_seq": key[1], "speaker_id": key[2],
            "status": v.status if v else "NOT_EVALUATED",
            "similarity": v.similarity if v else None,
            "seller_id": (v.seller_id if v else None),
            "scores": (v.scores if v else None),
            "selected_segment": v.selected_segment if v else None,
            "reason": v.reason if v else (identity.disabled_reason or ""),
        })
    return out


def build_result(
    day: DayData,
    stream: list[tuple],
    segs: list[Seg],
    metrics: PipelineMetrics,
    tz: ZoneInfo,
    llm_host: str,
    llm_model: str,
    params: dict,
    identity: IdentityMap | None = None,
) -> dict:
    """Собирает итоговую структуру (схема — в WORK_PROGRESS.md §4).

    ``identity`` — карта seller identity (может быть None/отключена).
    Технический ``speakers`` не меняется; добавляются display-лейблы
    (``speakers_display``), трассировка (``speaker_identity``) и
    атрибуция продажи (``sale_attribution``) + split sales."""
    utes = [item[1] for item in stream if item[0] == "utterance"]
    utte_by_idx = {u.idx: u for u in utes}
    stats = {
        "total_utterances": len(utes),
        "total_words": sum(u.n_words for u in utes),
        "unknown_share": round(
            sum(u.n_words for u in utes if not u.speaker_known) / max(1, sum(u.n_words for u in utes)), 4
        ),
        "n_sessions": len({u.session_seq for u in utes}),
    }

    dialogs = []
    non_dialog = []
    dlg_no = 0
    # covered — СОВОКНОСТЬ (union) покрытых индексов: bridge-merge-диалог
    # перекрывает свой employee-звонок, реплики звонка считаем один раз.
    covered_idx: set[int] = set()
    for seg in segs:
        covered_idx.update(range(seg.start, seg.end + 1))
    covered = len(covered_idx)
    for i, seg in enumerate(segs):
        u_start = utte_by_idx[seg.start]
        u_end = utte_by_idx[seg.end]
        if seg.type == "dialog":
            # Сквозная нумерация dialog'ов: d01..dNN по хронологии,
            # non-dialog-сегменты (employee/background/unknown) номера НЕ
            # расходуют. Идентификатор non-dialog — позиция в полном
            # списке сегментов (x-префикс).
            dlg_no += 1
            seg_id = f"d{dlg_no:02d}"
        else:
            seg_id = f"x{i + 1:02d}"
        base = {
            "id": seg_id,
            "start_ms": u_start.start_ms,
            "end_ms": u_end.end_ms,
            "start_at": _fmt_hms(u_start.start_ms, tz),
            "end_at": _fmt_hms(u_end.end_ms, tz),
            "duration_s": round((u_end.end_ms - u_start.start_ms) / 1000.0, 1),
            "sessions": sorted({u.session_seq for u in utes if seg.start <= u.idx <= seg.end}),
            "utterance_range": [seg.start, seg.end],
            "excluded_ranges": [[e1, e2] for e1, e2 in seg.exclude],
            "type": seg.type,
            "confidence": seg.confidence,
            "source": seg.source,
            "reason": seg.reason,
        }
        if seg.type == "dialog":
            # bridge-merge: реплики звонка-вставки (excluded_ranges) в текст
            # и статистику диалога НЕ входят
            _ranges = seg_ranges(seg)
            seg_utes = [u for u in utes if any(f <= u.idx <= l for f, l in _ranges)]
            by_spk: dict[str, int] = {}
            total_w = sum(u.n_words for u in seg_utes) or 1
            for u in seg_utes:
                by_spk[u.speaker_label] = by_spk.get(u.speaker_label, 0) + u.n_words
            speakers = {k: round(v / total_w, 3) for k, v in sorted(by_spk.items(), key=lambda kv: -kv[1])}
            # display-лейблы: имя продавца только для CONFIRMED-реплик
            disp_by: dict[str, int] = {}
            for u in seg_utes:
                lbl = _display_label(u, identity)
                disp_by[lbl] = disp_by.get(lbl, 0) + u.n_words
            speakers_display = {k: round(v / total_w, 3)
                                for k, v in sorted(disp_by.items(), key=lambda kv: -kv[1])}
            dialogs.append(
                {
                    **base,
                    "dialog_id": seg_id,
                    "role": seg.role,
                    "mission": seg.mission,
                    "dialog_type": MISSION_TO_DIALOG_TYPE_LOCAL.get(seg.mission or "", "other"),
                    "is_sale": seg.is_sale,
                    "loss_reason": seg.loss_reason,
                    "class_confidence": seg.class_confidence,
                    "class_reason": seg.class_reason,
                    "speakers": speakers,
                    "speakers_display": speakers_display,
                    "speaker_identity": _speaker_identity_detail(seg_utes, identity),
                    "sale_attribution": (attribute_sale(seg_utes, identity)
                                         if seg.is_sale
                                         else {"allowed": False, "reason": "not_a_sale"}),
                    "n_utterances": len(seg_utes),
                    "text_len": sum(len(u.text) for u in seg_utes),
                }
            )
        else:
            non_dialog.append(base)

    all_first = utes[0].idx if utes else 0
    all_last = utes[-1].idx if utes else 0
    coverage = {
        "total_utterances": len(utes),
        "covered": covered,
        "unassigned": len(utes) - covered,
        "index_range": [all_first, all_last],
    }

    # Split продаж: attributed (доказанная связь события продажи с голосом
    # продавца — R1; payment anchor: спикер в момент оплаты) / unattributed
    # (сохраняются, из статистики продавца исключены; не угадываем).
    attributed = [d["dialog_id"] for d in dialogs
                  if d["is_sale"] and d["sale_attribution"]["allowed"]]
    unattributed = [d["dialog_id"] for d in dialogs
                    if d["is_sale"] and not d["sale_attribution"]["allowed"]]
    # Per-seller статистика: продажи атрибутированы КОНКРЕТНОМУ продавцу
    # (sale_seller_id); payment anchor — отдельная строка (имя неизвестно).
    per_seller: dict[str, dict] = {}
    for d in dialogs:
        if not d["is_sale"]:
            continue
        a = d["sale_attribution"]
        if not a["allowed"]:
            continue
        key = a.get("sale_seller_id") or "payment_anchor"
        e = per_seller.setdefault(key, {
            "seller_id": a.get("sale_seller_id"),
            "seller_name": a.get("seller_name"),
            "attributed_sales": [],
            "attributed_count": 0,
        })
        e["attributed_sales"].append(d["dialog_id"])
        e["attributed_count"] += 1
    sales_split = {
        "attributed": attributed,
        "unattributed": unattributed,
        "attributed_count": len(attributed),
        "unattributed_count": len(unattributed),
        "per_seller": per_seller,
    }
    return {
        "meta": {
            "source_file": day.source_path,
            "sha256": day.sha256,
            "store": day.store,
            "store31": day.store31,
            "date": day.date,
            "status": day.status,
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "llm_host": llm_host,
            "llm_model": llm_model,
            "params": params,
            "chunk_count": metrics.segmentation_chunks,
            "n_llm_calls": metrics.n_llm_calls,
            "duration_s": round(metrics.duration_s, 1),
            "seller_identity": identity.to_meta() if identity is not None
            else {"enabled": False, "disabled_reason": "стадия не выполнялась"},
        },
        "utterance_stats": stats,
        "dialogs": dialogs,
        "non_dialog": non_dialog,
        "coverage": coverage,
        "metrics": metrics.as_dict(),
        "sales_split": sales_split,
    }


def write_json(result: dict, out_path: Path) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False, indent=2)


def write_debug(debug: dict, out_path: Path) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(debug, f, ensure_ascii=False, indent=2)


def _gaps_in_range(gaps: list[dict], start_ms: int, end_ms: int) -> list[dict]:
    """Gaps daily-JSON, чей интервал [wall_after_ms - gap_before_ms, wall_after_ms]
    пересекает [start_ms, end_ms]."""
    out = []
    for g in gaps:
        try:
            after = int(g["wall_after_ms"])
            before = int(g["gap_before_ms"])
        except (KeyError, TypeError, ValueError):
            continue
        if after >= start_ms and after - before <= end_ms:
            out.append(g)
    return out


def write_xlsx(
    result: dict,
    utes: list[Utterance],
    segs: list[Seg],
    out_path: Path,
    tz: ZoneInfo,
    gaps: list[dict] | None = None,
    identity: IdentityMap | None = None,
) -> None:
    """XLSX со sheet 'report' (колонки 1-в-1 со старым final-отчётом + доп.).

    v2-multi (2026-12-17):
    ``seller_id`` («Продавец») — подтверждённый автор ЭТОЙ конкретной
    продажи (sale_attribution R1 / payment anchor); для is_sale-строк без
    доказанной связи — ``UNATTRIBUTED``; для не-sale-строк пусто.
    ``speakers_display`` — display-лейблы реплик: имя конкретного продавца
    только для CONFIRMED-реплик этого speaker ID (в диалоге может быть
    несколько разных подтверждённых продавцов), остальные — техническими
    ID (S1, S?, …).
    ``sale_seller_id`` / ``sale_seller_name`` — seller_id и имя автора
    продажи (None/пусто, если UNATTRIBUTED; у payment anchor seller_id
    отсутствует — имя неизвестно)."""
    from openpyxl import Workbook

    gaps = gaps or []
    utte_by_idx = {u.idx: u for u in utes}
    wb = Workbook()
    ws = wb.active
    ws.title = "report"
    header = [
        "store_id",
        "seller_id",
        "client_id",
        "recognition_text",
        "dialog_type",
        "is_sale",
        "loss_reason",
        "is_alarm_triggered",
        "dialog_start_at",
        "dialog_end_at",
        "dialog_duration_sec",
        "timeline_span_sec",
        "session_ids",
        "audio_session_count",
        "audio_chunk_count",
        "recording_gap_duration_sec",
        "recording_gap_count",
        "recording_gap_reason",
        "recording_integrity_status",
        "model_reasoning",
        # дополнительные колонки нового контура:
        "segment_type",
        "segment_source",
        "segment_confidence",
        "class_confidence",
        "speakers",
        "utterance_range",
        # seller identity (2026-12-16): technical-лейблы выше не меняются,
        # имя продавца — только display label и только при CONFIRMED:
        "speakers_display",
        "sale_attribution_allowed",
        "sale_attribution_reason",
        "sale_event_anchor",
        # v2-multi (2026-12-17): конкретный автор ЭТОЙ продажи
        "sale_seller_id",
        "sale_seller_name",
    ]
    ws.append(header)
    client_no = 0
    for seg in segs:
        if seg.type != "dialog":
            continue
        client_no += 1
        u_start = utte_by_idx[seg.start]
        u_end = utte_by_idx[seg.end]
        # bridge-merge: реплики звонка-вставки в текст диалога НЕ входят
        _ranges = seg_ranges(seg)
        seg_utes = [u for u in utes if any(f <= u.idx <= l for f, l in _ranges)]
        text = " ".join(u.text for u in seg_utes)
        by_spk: dict[str, int] = {}
        total_w = sum(u.n_words for u in seg_utes) or 1
        for u in seg_utes:
            by_spk[u.speaker_label] = by_spk.get(u.speaker_label, 0) + u.n_words
        speakers = "; ".join(f"{k}:{100.0 * v / total_w:.0f}%" for k, v in sorted(by_spk.items(), key=lambda kv: -kv[1]))
        disp_by: dict[str, int] = {}
        for u in seg_utes:
            lbl = _display_label(u, identity)
            disp_by[lbl] = disp_by.get(lbl, 0) + u.n_words
        speakers_display = "; ".join(
            f"{k}:{100.0 * v / total_w:.0f}%" for k, v in sorted(disp_by.items(), key=lambda kv: -kv[1]))
        d = result["dialogs"][client_no - 1] if client_no - 1 < len(result["dialogs"]) else {}
        attribution = d.get("sale_attribution") or {"allowed": False, "reason": "n/a"}
        anchor = attribution.get("anchor") or {}
        # «Продавец» (seller_id): подтверждённый автор ЭТОЙ конкретной
        # продажи (sale_attribution R1 / payment anchor). Не-sale — пусто;
        # is_sale без доказанной связи — UNATTRIBUTED (не угадываем:
        # наличие CONFIRMED-реплики в dialog авторством не является).
        if seg.is_sale:
            if attribution.get("allowed"):
                row_seller = (attribution.get("seller_name")
                              or "(имя неизвестно, личность подтверждена голосом)")
            else:
                row_seller = "UNATTRIBUTED"
        else:
            row_seller = None
        session_ids = sorted({u.session_seq for u in seg_utes})
        seg_gaps = _gaps_in_range(gaps, u_start.start_ms, u_end.end_ms)
        ws.append(
            [
                result["meta"]["store31"],
                row_seller,
                f"client_{client_no}",
                text[:8000],
                _dialog_type(seg.mission),
                seg.is_sale,
                seg.loss_reason,
                False,
                _fmt_hms(u_start.start_ms, tz),
                _fmt_hms(u_end.end_ms, tz),
                int((u_end.end_ms - u_start.start_ms) // 1000),
                None,
                ",".join(str(s) for s in session_ids),
                len(session_ids),
                None,  # audio_chunk_count: вход — VAD-сессии, чанки не используются
                int(sum(int(g["gap_before_ms"]) for g in seg_gaps) // 1000),
                len(seg_gaps),
                "VAD-разрывы записи (diarization_daily)" if seg_gaps else None,
                "N/A (diarization daily JSON)",
                seg.class_reason or seg.reason or "",
                seg.type,
                seg.source,
                seg.confidence,
                seg.class_confidence,
                speakers,
                f"{seg.start}..{seg.end}",
                speakers_display,
                bool(attribution.get("allowed")),
                attribution.get("reason"),
                (f"{anchor.get('pattern')}@{anchor.get('idx')}" if anchor else None),
                # v2-multi: конкретный автор ЭТОЙ продажи (None, если не
                # is_sale или UNATTRIBUTED; payment anchor — seller_id отсутствует)
                (attribution.get("sale_seller_id")
                 if (seg.is_sale and attribution.get("allowed")) else None),
                (attribution.get("seller_name")
                 if (seg.is_sale and attribution.get("allowed")) else None),
            ]
        )
    out_path.parent.mkdir(parents=True, exist_ok=True)
    wb.save(out_path)


def _dialog_type(mission: str | None) -> str:
    if not mission or mission == "unknown":
        return "other"
    return MISSION_TO_DIALOG_TYPE_LOCAL.get(mission, "other")
