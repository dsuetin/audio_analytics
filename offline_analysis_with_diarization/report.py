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
from .pipeline import PipelineMetrics, Seg
from .prompts import MISSION_TO_DIALOG_TYPE_LOCAL
from .utterances import Utterance


def _fmt_hms(ms: int, tz: ZoneInfo) -> str:
    return datetime.fromtimestamp(ms / 1000.0, tz=tz).strftime("%H:%M:%S")


def build_result(
    day: DayData,
    stream: list[tuple],
    segs: list[Seg],
    metrics: PipelineMetrics,
    tz: ZoneInfo,
    llm_host: str,
    llm_model: str,
    params: dict,
) -> dict:
    """Собирает итоговую структуру (схема — в WORK_PROGRESS.md §4)."""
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
    covered = 0
    for i, seg in enumerate(segs):
        u_start = utte_by_idx[seg.start]
        u_end = utte_by_idx[seg.end]
        covered += seg.span
        base = {
            "id": f"{'d' if seg.type == 'dialog' else 'x'}{i + 1:02d}",
            "start_ms": u_start.start_ms,
            "end_ms": u_end.end_ms,
            "start_at": _fmt_hms(u_start.start_ms, tz),
            "end_at": _fmt_hms(u_end.end_ms, tz),
            "duration_s": round((u_end.end_ms - u_start.start_ms) / 1000.0, 1),
            "sessions": sorted({u.session_seq for u in utes if seg.start <= u.idx <= seg.end}),
            "utterance_range": [seg.start, seg.end],
            "type": seg.type,
            "confidence": seg.confidence,
            "source": seg.source,
            "reason": seg.reason,
        }
        if seg.type == "dialog":
            seg_utes = [u for u in utes if seg.start <= u.idx <= seg.end]
            by_spk: dict[str, int] = {}
            total_w = sum(u.n_words for u in seg_utes) or 1
            for u in seg_utes:
                by_spk[u.speaker_label] = by_spk.get(u.speaker_label, 0) + u.n_words
            speakers = {k: round(v / total_w, 3) for k, v in sorted(by_spk.items(), key=lambda kv: -kv[1])}
            dialogs.append(
                {
                    **base,
                    "dialog_id": f"d{i + 1:02d}",
                    "role": seg.role,
                    "mission": seg.mission,
                    "dialog_type": MISSION_TO_DIALOG_TYPE_LOCAL.get(seg.mission or "", "other"),
                    "is_sale": seg.is_sale,
                    "loss_reason": seg.loss_reason,
                    "class_confidence": seg.class_confidence,
                    "class_reason": seg.class_reason,
                    "speakers": speakers,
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
        },
        "utterance_stats": stats,
        "dialogs": dialogs,
        "non_dialog": non_dialog,
        "coverage": coverage,
        "metrics": metrics.as_dict(),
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
) -> None:
    """XLSX со sheet 'report' (колонки 1-в-1 со старым final-отчётом + доп.)."""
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
    ]
    ws.append(header)
    client_no = 0
    for seg in segs:
        if seg.type != "dialog":
            continue
        client_no += 1
        u_start = utte_by_idx[seg.start]
        u_end = utte_by_idx[seg.end]
        seg_utes = [u for u in utes if seg.start <= u.idx <= seg.end]
        text = " ".join(u.text for u in seg_utes)
        by_spk: dict[str, int] = {}
        total_w = sum(u.n_words for u in seg_utes) or 1
        for u in seg_utes:
            by_spk[u.speaker_label] = by_spk.get(u.speaker_label, 0) + u.n_words
        speakers = "; ".join(f"{k}:{100.0 * v / total_w:.0f}%" for k, v in sorted(by_spk.items(), key=lambda kv: -kv[1]))
        session_ids = sorted({u.session_seq for u in seg_utes})
        seg_gaps = _gaps_in_range(gaps, u_start.start_ms, u_end.end_ms)
        ws.append(
            [
                result["meta"]["store31"],
                None,  # seller_id: в daily-JSON нет авторизованного консультанта (состояние приложения)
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
            ]
        )
    out_path.parent.mkdir(parents=True, exist_ok=True)
    wb.save(out_path)


def _dialog_type(mission: str | None) -> str:
    if not mission or mission == "unknown":
        return "other"
    return MISSION_TO_DIALOG_TYPE_LOCAL.get(mission, "other")
