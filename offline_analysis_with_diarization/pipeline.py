"""Пайплайн offline_analysis_with_diarization.

Порядок (см. WORK_PROGRESS.md §4):
  1. segmentation (LLM, по чанкам, глобальные индексы реплик, strict coverage);
  2. re-split длинных dialog (LLM; триггер: длительность >= REVIEW_LONG_SEC
     ИЛИ >= 2 приветствия в сегменте) — защита от «несколько покупок в одном
     сегменте» (ключевой GT-риск из AGENTS.md);
  3. merge соседних dialog (LLM, порог разрыва MERGE_GAP_SEC=180, как
     production scheduler; прикуривание — до 1800с);
  4. rescan non-dialog блоков (LLM; блоки >= RESCAN_MIN_SEC) — поиск
     «спрятанных» клиентских обращений;
  5. classification (LLM) каждого dialog: role/mission/is_sale/loss_reason.

Все шаги детерминированно воспроизводимы (seed, temp=0, thinking off).
"""
from __future__ import annotations

import json
import re
import time
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

from . import config
from .adapter import DayData
from .llm import LLMClient, extract_json
from .prompts import (
    BRIDGE_MERGE_SYSTEM_PROMPT,
    CLASSIFICATION_SYSTEM_PROMPT,
    MERGE_SYSTEM_PROMPT,
    RESEGMENT_LONG_SYSTEM_PROMPT,
    RESCAN_NONDIALOG_SYSTEM_PROMPT,
    SEGMENTATION_SYSTEM_PROMPT,
    build_bridge_merge_user_prompt,
    build_chunks,
    build_classification_user_prompt,
    build_long_dialog_resegment_prompt,
    build_merge_user_prompt,
    build_rescan_nondialog_prompt,
    build_segmentation_user_prompt,
    count_client_marks,
    render_lines,
    SEGMENT_TYPES,
)
from .utterances import Utterance, stream_stats, utterances_of

# Пороги (по умолчанию — как production)
REVIEW_LONG_SEC = 30 * 60
VERY_LONG_SEC = 60 * 60
MERGE_GAP_SEC = 180.0
MERGE_GAP_BOOST_SEC = 1800.0  # прикуривание/бустер
RESCAN_MIN_SEC = 120.0
_BOOST_RE = re.compile(r"(прикур\w*|бустер\w*)", re.IGNORECASE)
# Маркеры телефонного разговора (gate для bridge-merge: тройка
# dialog → employee(звонок) → dialog; окончательное решение — LLM).
PHONE_RE = re.compile(
    r"алло\b|\bтелефон|\bзвонок|вызывающ|перезвон|наберит\w*|набираю"
    r"|соединя\w*|торговая сеть|сервисная сеть|группа компаний"
    r"|вас слушаю|я вас слушаю|слушаю вас|на линии|вас слышно|меня слышно"
    r"|привез(ё|е)м|заезжайт\w*|доставк\w*",
    re.IGNORECASE,
)

SEGMENT_TYPE_SYNONYMS = {
    "client": "dialog", "customer": "dialog", "client_dialog": "dialog",
    "staff": "employee", "staff_to_staff": "employee",
    "noise": "background", "irrelevant": "background",
    "unclear": "unknown",
}


@dataclass
class Seg:
    start: int          # глобальный idx первой реплики (инклюзив)
    end: int            # глобальный idx последней реплики (инклюзив)
    type: str
    confidence: float
    reason: str
    source: str = "segmentation"
    # bridge-merge (2026-12-19): диапазоны реплик ВНУТРИ сегмента,
    # исключённые из текста диалога (звонок-вставка — остаётся отдельным
    # employee-сегментом, в текст dialog не входит).
    exclude: list[tuple[int, int]] = field(default_factory=list)
    # классификация (заполняется на шаге 5)
    role: str | None = None
    mission: str | None = None
    is_sale: bool = False
    loss_reason: str | None = None
    class_confidence: float | None = None
    class_reason: str | None = None

    @property
    def span(self) -> int:
        return self.end - self.start + 1


@dataclass
class PipelineMetrics:
    n_llm_calls: int = 0
    duration_s: float = 0.0
    segmentation_chunks: int = 0
    resplit_candidates: int = 0
    resplit_done: int = 0
    merge_pairs_checked: int = 0
    merge_done: int = 0
    bridge_candidates: int = 0
    bridge_done: int = 0
    # bridge_decisions: вердикты LLM по каждой тройке (аудит: почему не склеили)
    bridge_decisions: list[str] = field(default_factory=list)
    rescan_blocks: int = 0
    rescan_found: int = 0
    classified_dialogs: int = 0
    errors: list[str] = field(default_factory=list)

    def as_dict(self) -> dict:
        return {
            "n_llm_calls": self.n_llm_calls,
            "duration_s": round(self.duration_s, 1),
            "segmentation_chunks": self.segmentation_chunks,
            "resplit": {"candidates": self.resplit_candidates, "done": self.resplit_done},
            "merge": {"pairs_checked": self.merge_pairs_checked, "done": self.merge_done},
            "bridge_merge": {"candidates": self.bridge_candidates, "done": self.bridge_done,
                             "decisions": self.bridge_decisions},
            "rescan": {"blocks": self.rescan_blocks, "found": self.rescan_found},
            "classified_dialogs": self.classified_dialogs,
            "errors": self.errors,
        }


# ---------------------------------------------------------------------------
# Индексы стрима
# ---------------------------------------------------------------------------
def build_groups(stream: list[tuple]) -> list[list[tuple]]:
    """Стрим → группы [маркеры..., utterance]. Маркер привязан к следующей
    реплике (стыковой контекст идёт со следующей репликой)."""
    groups: list[list[tuple]] = []
    pending: list[tuple] = []
    for item in stream:
        if item[0] == "utterance":
            groups.append(pending + [item])
            pending = []
        else:
            pending.append(item)
    return groups


def groups_for_range(groups: list[list[tuple]], first: int, last: int) -> list[list[tuple]]:
    out = []
    for g in groups:
        utt = g[-1][1]
        if first <= utt.idx <= last:
            out.append(g)
    return out


def render_range(groups: list[list[tuple]], first: int, last: int, tz: ZoneInfo,
                 identity=None) -> list[str]:
    lines: list[str] = []
    for g in groups_for_range(groups, first, last):
        lines.extend(render_lines(g, tz, identity=identity))
    return lines


def fmt_duration(start_ms: int, end_ms: int) -> str:
    total_s = max(0, int((end_ms - start_ms) // 1000))
    h, rem = divmod(total_s, 3600)
    m, s = divmod(rem, 60)
    if h:
        return f"{h}ч {m:02d}м"
    if m:
        return f"{m}м {s:02d}с"
    return f"{s}с"


def fmt_hms(ms: int, tz: ZoneInfo) -> str:
    return datetime.fromtimestamp(ms / 1000.0, tz=tz).strftime("%H:%M:%S")


# ---------------------------------------------------------------------------
# Парсинг/ремонт segmentation-ответа (порт logic из offline_analysis)
# ---------------------------------------------------------------------------
def _clean_type(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    v = value.strip().lower()
    if v in SEGMENT_TYPES:
        return v
    return SEGMENT_TYPE_SYNONYMS.get(v)


def _clean_confidence(value: Any, default: float = 0.5) -> float:
    try:
        c = float(value)
    except (TypeError, ValueError):
        return default
    return max(0.0, min(1.0, c))


def parse_segmentation_response(content: str, fallback_type: str = "unknown") -> list[dict]:
    obj = extract_json(content or "")
    if not obj:
        return []
    raw_segments = obj.get("segments")
    if not isinstance(raw_segments, list):
        return []
    out: list[dict] = []
    for item in raw_segments:
        if not isinstance(item, dict):
            continue
        try:
            start = int(item.get("start_row"))
            end = int(item.get("end_row"))
        except (TypeError, ValueError):
            continue
        if start < 0 or end < start:
            continue
        out.append(
            {
                "start_row": start,
                "end_row": end,
                "type": _clean_type(item.get("type")) or fallback_type,
                "confidence": _clean_confidence(item.get("confidence"), 0.5),
                "reason": item.get("reason") if isinstance(item.get("reason"), str) else None,
            }
        )
    return out


def repair_segments(raw: list[dict], first: int, last: int, fallback_type: str = "unknown") -> list[dict]:
    """Приводит сырые сегменты к strict coverage [first..last] (порт)."""
    total = last - first + 1
    if total <= 0:
        return []
    norm: list[dict] = []
    for s in sorted(raw, key=lambda x: (x["start_row"], -x["end_row"])):
        start = max(first, int(s["start_row"]))
        end = min(last, int(s["end_row"]))
        if end < start:
            continue
        norm.append(
            {
                "start_row": start,
                "end_row": end,
                "type": s.get("type") or fallback_type,
                "confidence": s.get("confidence", 0.4),
                "reason": s.get("reason"),
            }
        )
    dedup: list[dict] = []
    for s in norm:
        if dedup and dedup[-1]["start_row"] <= s["start_row"] <= dedup[-1]["end_row"]:
            if s["end_row"] > dedup[-1]["end_row"]:
                dedup[-1]["end_row"] = s["end_row"]
            continue
        dedup.append(s)
    dedup[:] = [s for s in dedup if s["end_row"] >= s["start_row"]]

    merged: list[dict] = []
    for s in dedup:
        if merged and s["start_row"] <= merged[-1]["end_row"]:
            if s["end_row"] > merged[-1]["end_row"]:
                merged[-1]["end_row"] = s["end_row"]
            merged[-1]["confidence"] = min(merged[-1]["confidence"], s["confidence"])
            if s.get("type") in ("dialog", "employee") and merged[-1].get("type") in ("unknown", "background"):
                merged[-1]["type"] = s["type"]
            if not merged[-1].get("reason") and s.get("reason"):
                merged[-1]["reason"] = s["reason"]
        else:
            merged.append(dict(s))

    final: list[dict] = []
    cursor = first
    for s in merged:
        if s["start_row"] > cursor:
            final.append(
                {
                    "start_row": cursor,
                    "end_row": s["start_row"] - 1,
                    "type": fallback_type,
                    "confidence": 0.0,
                    "reason": "rows not covered by LLM segmentation — placeholder",
                }
            )
        final.append(dict(s))
        cursor = s["end_row"] + 1
    if cursor <= last:
        final.append(
            {
                "start_row": cursor,
                "end_row": last,
                "type": fallback_type,
                "confidence": 0.0,
                "reason": "rows not covered by LLM segmentation — placeholder",
            }
        )
    prev_end = first - 1
    for s in final:
        assert s["start_row"] == prev_end + 1, (prev_end, s)
        assert first <= s["start_row"] and s["end_row"] <= last
        prev_end = s["end_row"]
    return final


def segs_to_dicts(segs: list[dict]) -> list[Seg]:
    return [
        Seg(
            start=s["start_row"],
            end=s["end_row"],
            type=s["type"],
            confidence=s["confidence"],
            reason=s.get("reason") or "",
        )
        for s in segs
    ]


# ---------------------------------------------------------------------------
# LLM-вызов с учётом метрик
# ---------------------------------------------------------------------------
def llm_call(client: LLMClient, metrics: PipelineMetrics, system: str, user: str, label: str) -> dict:
    t0 = time.time()
    try:
        res = client.chat_json(system, user)
        metrics.n_llm_calls += 1
        print(f"[LLM:{label}] ok в {time.time() - t0:.1f}s (calls={metrics.n_llm_calls})")
        return res
    except Exception as exc:  # noqa: BLE001
        metrics.errors.append(f"{label}: {exc}")
        print(f"[LLM:{label}] ОШИБКА: {exc}")
        return {"content": "", "raw": {}, "error": str(exc)}


# ---------------------------------------------------------------------------
# Шаг 1: сегментация
# ---------------------------------------------------------------------------
def segment_stream(
    client: LLMClient,
    day: DayData,
    stream: list[tuple],
    tz: ZoneInfo,
    metrics: PipelineMetrics,
    target_tokens: int = config.TARGET_CHUNK_TOKENS,
    identity=None,
) -> list[Seg]:
    utes = utterances_of(stream)
    if not utes:
        return []
    groups = build_groups(stream)
    chunks = build_chunks(stream, target_tokens)
    metrics.segmentation_chunks = len(chunks)
    first_idx, last_idx = utes[0].idx, utes[-1].idx
    all_raw: list[dict] = []
    for i, chunk in enumerate(chunks, start=1):
        chunk_utes = [it[1] for it in chunk if it[0] == "utterance"]
        c_first, c_last = chunk_utes[0].idx, chunk_utes[-1].idx
        lines = render_lines(chunk, tz, identity=identity)
        user = build_segmentation_user_prompt(
            day.store, lines, c_first, c_last, chunk_index=i, chunk_count=len(chunks)
        )
        res = llm_call(client, metrics, SEGMENTATION_SYSTEM_PROMPT, user, f"segmentation chunk {i}/{len(chunks)}")
        raw = parse_segmentation_response(res.get("content", ""))
        if not raw:
            metrics.errors.append(f"segmentation chunk {i}: пустой/невалидный ответ LLM")
            # fallback: весь чанк — unknown, чтобы покрытие не ломалось
            raw = [{"start_row": c_first, "end_row": c_last, "type": "unknown",
                    "confidence": 0.0, "reason": "LLM error — chunk marked unknown"}]
        all_raw.extend(raw)
    repaired = repair_segments(all_raw, first_idx, last_idx)
    return segs_to_dicts(repaired)


# ---------------------------------------------------------------------------
# Шаг 2: re-split длинных dialog
# ---------------------------------------------------------------------------
def resegment_long(
    client: LLMClient,
    day: DayData,
    groups: list[list[tuple]],
    utes: list[Utterance],
    segs: list[Seg],
    tz: ZoneInfo,
    metrics: PipelineMetrics,
    review_sec: int = REVIEW_LONG_SEC,
    very_long_sec: int = VERY_LONG_SEC,
    identity=None,
) -> list[Seg]:
    utte_by_idx = {u.idx: u for u in utes}
    out: list[Seg] = []
    for seg in segs:
        if seg.type != "dialog":
            out.append(seg)
            continue
        u_start = utte_by_idx[seg.start]
        u_end = utte_by_idx[seg.end]
        dur_s = (u_end.end_ms - u_start.start_ms) / 1000.0
        lines = render_range(groups, seg.start, seg.end, tz, identity=identity)
        greet_n, end_n, greet_pos, end_pos = count_client_marks(lines)
        is_very_long = dur_s >= very_long_sec
        forced = greet_n >= 2
        if dur_s < review_sec and not forced:
            out.append(seg)
            continue
        metrics.resplit_candidates += 1
        user = build_long_dialog_resegment_prompt(
            day.store, lines, seg.start, seg.end,
            duration_text=fmt_duration(u_start.start_ms, u_end.end_ms),
            greet_count=greet_n, end_count=end_n,
            greet_positions=greet_pos, end_positions=end_pos,
            is_very_long=is_very_long, forced=forced,
        )
        res = llm_call(client, metrics, RESEGMENT_LONG_SYSTEM_PROMPT, user,
                       f"resplit {seg.start}-{seg.end} ({dur_s / 60:.0f}м, greet={greet_n})")
        raw = parse_segmentation_response(res.get("content", ""))
        if not raw:
            # segments:[] (пусто) = оставить как есть; ошибка = тоже оставить
            out.append(seg)
            continue
        repaired = repair_segments(raw, seg.start, seg.end, fallback_type="dialog")
        if len(repaired) > 1:
            for s in repaired:
                s2 = Seg(start=s["start_row"], end=s["end_row"], type=s["type"],
                         confidence=s["confidence"], reason=s.get("reason") or "",
                         source="resplit")
                out.append(s2)
            metrics.resplit_done += 1
        else:
            out.append(seg)
    return out


# ---------------------------------------------------------------------------
# Шаг 3: merge соседних dialog (LLM)
# ---------------------------------------------------------------------------
def merge_adjacent(
    client: LLMClient,
    day: DayData,
    groups: list[list[tuple]],
    utes: list[Utterance],
    segs: list[Seg],
    tz: ZoneInfo,
    metrics: PipelineMetrics,
    gap_sec: float = MERGE_GAP_SEC,
    identity=None,
) -> list[Seg]:
    utte_by_idx = {u.idx: u for u in utes}

    def gap_between(a: Seg, b: Seg) -> float:
        u_a_end = utte_by_idx[a.end].end_ms
        u_b_start = utte_by_idx[b.start].start_ms
        return max(0.0, (u_b_start - u_a_end) / 1000.0)

    def segment_text(seg: Seg) -> str:
        lines = render_range(groups, seg.start, seg.end, tz, identity=identity)
        return "\n".join(l for l in lines if not l.startswith("["))

    bridge_rejected: set[tuple[int, int, int]] = set()
    changed = True
    passes = 0
    while changed and passes < 3:
        changed = False
        passes += 1
        i = 0
        while i < len(segs) - 1:
            a, b = segs[i], segs[i + 1]
            # bridge-merge (2026-12-19): dialog → employee(звонок) → dialog.
            # Звонок в СЕРЕДИНЕ обслуживания клиента = вставка, а не граница:
            # если ЛLM подтверждает, что обе стороны — тот же клиент/сделка,
            # стороны сливаются в ОДИН dialog, а реплики звонка исключаются
            # из его текста (звонок остаётся отдельным employee-сегментом).
            if (a.type == "dialog" and b.type != "dialog"
                    and i + 2 < len(segs) and segs[i + 2].type == "dialog"):
                c = segs[i + 2]
                triple_key = (a.start, b.start, c.start)
                call_text = " ".join(
                    l for l in render_range(groups, b.start, b.end, tz, identity=identity)
                    if not l.startswith("["))
                # Отклонённую тройку не перепроверяем в следующих проходах
                # (те же границы = тот же текст = тот же вердикт; экономит
                # 1-2 минуты LLM на каждую тройку).
                if PHONE_RE.search(call_text) and triple_key not in bridge_rejected:
                    metrics.bridge_candidates += 1
                    user = build_bridge_merge_user_prompt(
                        [l for l in render_range(groups, a.start, a.end, tz, identity=identity)
                         if not l.startswith("[")],
                        [l for l in render_range(groups, b.start, b.end, tz, identity=identity)
                         if not l.startswith("[")],
                        [l for l in render_range(groups, c.start, c.end, tz, identity=identity)
                         if not l.startswith("[")],
                    )
                    res = llm_call(
                        client, metrics, BRIDGE_MERGE_SYSTEM_PROMPT, user,
                        f"bridge-merge {a.start}-{a.end} / {b.start}-{b.end}(звонок) / {c.start}-{c.end}")
                    obj = extract_json(res.get("content", ""))
                    do_bridge = (bool(obj.get("merge"))
                                 and _clean_confidence(obj.get("confidence"), 0.0) >= 0.5)
                    metrics.bridge_decisions.append(
                        f"{a.start}-{a.end}/{b.start}-{b.end}/{c.start}-{c.end} "
                        f"merge={bool(obj.get('merge'))} "
                        f"conf={_clean_confidence(obj.get('confidence'), 0.0):.2f} "
                        f"reason={str(obj.get('reason', ''))[:200]}")
                    if do_bridge:
                        merged_seg = Seg(
                            start=a.start, end=c.end, type="dialog",
                            confidence=min(a.confidence, c.confidence),
                            reason=(f"bridge-merge (телефонный звонок {b.start}-{b.end} "
                                    f"— вставка, исключён из текста): {obj.get('reason', '')}"),
                            source="bridge-merge",
                            exclude=[(b.start, b.end)],
                        )
                        segs = segs[:i] + [merged_seg, b] + segs[i + 3:]
                        metrics.bridge_done += 1
                        changed = True
                        i += 2  # поглощённый звонок не перепроверяем
                        continue
                    bridge_rejected.add(triple_key)
            if a.type == "dialog" and b.type == "dialog":
                gap = gap_between(a, b)
                limit = gap_sec
                text_ab = segment_text(a) + " " + segment_text(b)
                if _BOOST_RE.search(text_ab):
                    limit = max(limit, MERGE_GAP_BOOST_SEC)
                if gap <= limit:
                    metrics.merge_pairs_checked += 1
                    lines1 = render_range(groups, a.start, a.end, tz, identity=identity)
                    lines2 = render_range(groups, b.start, b.end, tz, identity=identity)
                    user = build_merge_user_prompt(lines1, lines2, gap)
                    res = llm_call(client, metrics, MERGE_SYSTEM_PROMPT, user,
                                   f"merge {a.start}-{a.end} + {b.start}-{b.end} (gap={gap:.0f}с)")
                    obj = extract_json(res.get("content", ""))
                    do_merge = bool(obj.get("merge")) and _clean_confidence(obj.get("confidence"), 0.0) >= 0.5
                    if do_merge:
                        merged_seg = Seg(
                            start=a.start, end=b.end, type="dialog",
                            confidence=min(a.confidence, b.confidence),
                            reason=(f"merge: {obj.get('reason', '')}"),
                            source="merge",
                        )
                        segs = segs[:i] + [merged_seg] + segs[i + 2:]
                        metrics.merge_done += 1
                        changed = True
                        continue  # не сдвигаем i: проверяем новый merge-сегмент дальше
            i += 1
    return segs


def seg_ranges(seg: Seg) -> list[tuple[int, int]]:
    """Поддиапазоны сегмента (first, last) БЕЗ исключённых частей.

    Для bridge-merge-сегмента — части диалога до/после звонка-вставки:
    звонок внутри диапазона, но в текст/аналитику диалога не входит."""
    if not seg.exclude:
        return [(seg.start, seg.end)]
    out: list[tuple[int, int]] = []
    cur = seg.start
    for e1, e2 in sorted(seg.exclude):
        if cur <= e1 - 1:
            out.append((cur, e1 - 1))
        cur = max(cur, e2 + 1)
    if cur <= seg.end:
        out.append((cur, seg.end))
    return out


def segment_ranges_text(
    groups: list[list[tuple]], seg: Seg, tz: ZoneInfo, identity=None
) -> list[str]:
    """Рендер текста сегмента с учётом исключённых частей (bridge-merge)."""
    lines: list[str] = []
    for f, l in seg_ranges(seg):
        lines.extend(render_range(groups, f, l, tz, identity=identity))
    return lines


# ---------------------------------------------------------------------------
# Шаг 4: rescan non-dialog блоков
# ---------------------------------------------------------------------------
def rescan_nondialog(
    client: LLMClient,
    day: DayData,
    groups: list[list[tuple]],
    utes: list[Utterance],
    segs: list[Seg],
    tz: ZoneInfo,
    metrics: PipelineMetrics,
    min_sec: float = RESCAN_MIN_SEC,
    identity=None,
) -> list[Seg]:
    utte_by_idx = {u.idx: u for u in utes}
    # Звонок-вставка, поглощённый bridge-merge'ом (лежит в exclude dialog'а),
    # НЕ ресканируем: он обязан остаться цельным employee-сегментом.
    absorbed = [e for s in segs if s.type == "dialog" for e in s.exclude]
    out: list[Seg] = []
    for seg in segs:
        if seg.type == "dialog":
            out.append(seg)
            continue
        if any(f <= seg.start and seg.end <= l for f, l in absorbed):
            out.append(seg)
            continue
        u_start = utte_by_idx[seg.start]
        u_end = utte_by_idx[seg.end]
        dur_s = (u_end.end_ms - u_start.start_ms) / 1000.0
        if dur_s < min_sec:
            out.append(seg)
            continue
        metrics.rescan_blocks += 1
        lines = render_range(groups, seg.start, seg.end, tz, identity=identity)
        user = build_rescan_nondialog_prompt(
            day.store, lines, seg.start, seg.end,
            original_type=seg.type,
            duration_text=fmt_duration(u_start.start_ms, u_end.end_ms),
        )
        res = llm_call(client, metrics, RESCAN_NONDIALOG_SYSTEM_PROMPT, user,
                       f"rescan {seg.type} {seg.start}-{seg.end} ({dur_s / 60:.0f}м)")
        raw = parse_segmentation_response(res.get("content", ""))
        if not raw:
            out.append(seg)  # segments:[] или ошибка — оставить как есть
            continue
        repaired = repair_segments(raw, seg.start, seg.end, fallback_type=seg.type)
        found_dialog = any(s["type"] == "dialog" for s in repaired)
        if found_dialog:
            metrics.rescan_found += 1
        for s in repaired:
            s2 = Seg(start=s["start_row"], end=s["end_row"], type=s["type"],
                     confidence=s["confidence"], reason=s.get("reason") or "",
                     source="rescan" if s["type"] == "dialog" else seg.source)
            out.append(s2)
    return out


# ---------------------------------------------------------------------------
# Шаг 5: классификация dialog
# ---------------------------------------------------------------------------
def speaker_context(utes: list[Utterance]) -> str:
    """Доля слов и длительность речи по спикерам в сегменте."""
    by_spk: dict[str, dict] = {}
    total_words = sum(u.n_words for u in utes) or 1
    for u in utes:
        key = u.speaker_label
        d = by_spk.setdefault(key, {"words": 0, "ms": 0})
        d["words"] += u.n_words
        d["ms"] += u.duration_ms
    parts = []
    for key, d in sorted(by_spk.items(), key=lambda kv: -kv[1]["ms"]):
        share = 100.0 * d["words"] / total_words
        parts.append(f"{key}: {share:.0f}% слов ({fmt_duration(0, d['ms'])})")
    return "СПИКЕРЫ В ДИАЛОГЕ (локальные ID сессий; S? = не определён):\n  " + ", ".join(parts)


def classify_dialogs(
    client: LLMClient,
    day: DayData,
    groups: list[list[tuple]],
    utes: list[Utterance],
    segs: list[Seg],
    tz: ZoneInfo,
    metrics: PipelineMetrics,
    identity=None,
) -> list[Seg]:
    utte_by_idx = {u.idx: u for u in utes}
    for seg in segs:
        if seg.type != "dialog":
            continue
        # bridge-merge: реплики звонка-вставки в текст/контекст НЕ входят
        ranges = seg_ranges(seg)
        seg_utes = [u for u in utes if any(f <= u.idx <= l for f, l in ranges)]
        lines = segment_ranges_text(groups, seg, tz, identity=identity)
        session_ids = sorted({u.session_seq for u in seg_utes})
        user = build_classification_user_prompt(
            day.store, lines, speaker_context(seg_utes), session_ids
        )
        res = llm_call(client, metrics, CLASSIFICATION_SYSTEM_PROMPT, user,
                       f"classify {seg.start}-{seg.end}")
        obj = extract_json(res.get("content", ""))
        if not obj:
            seg.role = "unknown"
            seg.class_reason = "LLM error / empty response"
            metrics.errors.append(f"classify {seg.start}-{seg.end}: пустой/невалидный ответ")
            continue
        seg.role = obj.get("role") if isinstance(obj.get("role"), str) else "unknown"
        seg.mission = obj.get("mission") if isinstance(obj.get("mission"), str) else "unknown"
        seg.is_sale = bool(obj.get("is_sale"))
        seg.loss_reason = obj.get("loss_reason") if isinstance(obj.get("loss_reason"), str) else None
        seg.class_confidence = _clean_confidence(obj.get("confidence"), 0.0)
        seg.class_reason = obj.get("reason") if isinstance(obj.get("reason"), str) else ""
        metrics.classified_dialogs += 1
    return segs


# ---------------------------------------------------------------------------
# Оркестрация
# ---------------------------------------------------------------------------
def run_pipeline(
    client: LLMClient,
    day: DayData,
    stream: list[tuple],
    tz: ZoneInfo,
    do_resplit: bool = True,
    do_merge: bool = True,
    do_rescan: bool = True,
    identity=None,
) -> dict:
    t0 = time.time()
    metrics = PipelineMetrics()
    utes = utterances_of(stream)
    groups = build_groups(stream)

    # identity (2026-12-17, v2-multi): считается ДО LLM и передаётся во ВСЕ
    # шаги — CONFIRMED-реплики подтверждённых продавцов (их может быть
    # несколько разных) помечаются [S?✓].
    if identity is not None and identity.enabled:
        n_marked = sum(1 for u in utes if identity.is_confirmed(
            u.session_seq, u.block_seq, u.speaker_id))
        print(f"[pipeline] identity: ON, CONFIRMED-реплик продавца (помечено [S?✓])={n_marked}")
    else:
        print("[pipeline] identity: OFF (пометка [S?✓] не применяется)")

    print(f"[pipeline] сегментация: {len(utes)} реплик, store={day.store31}, date={day.date}")
    segs = segment_stream(client, day, stream, tz, metrics, identity=identity)
    n_dialog = sum(1 for s in segs if s.type == "dialog")
    print(f"[pipeline] после сегментации: {len(segs)} сегментов (dialog={n_dialog})")

    if do_resplit:
        segs = resegment_long(client, day, groups, utes, segs, tz, metrics, identity=identity)
        print(f"[pipeline] re-split: кандидатов={metrics.resplit_candidates}, разбито={metrics.resplit_done}")
    if do_merge:
        segs = merge_adjacent(client, day, groups, utes, segs, tz, metrics, identity=identity)
        print(f"[pipeline] merge: пар проверено={metrics.merge_pairs_checked}, "
              f"объединено={metrics.merge_done}, bridge-merge (звонок-вставка): "
              f"кандидатов={metrics.bridge_candidates}, объединено={metrics.bridge_done}")
    if do_rescan:
        segs = rescan_nondialog(client, day, groups, utes, segs, tz, metrics, identity=identity)
        print(f"[pipeline] rescan: блоков={metrics.rescan_blocks}, найдено dialog={metrics.rescan_found}")

    segs = classify_dialogs(client, day, groups, utes, segs, tz, metrics, identity=identity)
    metrics.duration_s = time.time() - t0

    result = {
        "segments": segs,
        "metrics": metrics,
        "stats": stream_stats(stream),
    }
    print(f"[pipeline] готово: dialog={sum(1 for s in segs if s.type == 'dialog')}, "
          f"LLM-вызовов={metrics.n_llm_calls}, время={metrics.duration_s:.0f}с")
    return result
