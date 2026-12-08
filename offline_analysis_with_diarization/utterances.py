"""Построение потока реплик из words[] daily-JSON (diarization_daily/v1).

Модель (зафиксирована в docs/offline_analysis_with_diarization/WORK_PROGRESS.md):
- реплика = последовательность слов с НЕБОЛЬШИМИ паузами;
- смена speaker_id -> всегда новая реплика;
- тот же speaker_id (в т.ч. 0/неопределённый) и пауза > PAUSE_MS -> новая реплика;
- слова со speaker_id=0 (UNKNOWN/AMBIGUOUS) — своя «неопределённая» реплика,
  НЕ склеиваются с известными спикерами (неизвестный ≠ тот же человек),
  но adjacent 0-слова со склеиваемой паузой образуют одну неопределённую реплику;
- пауза >= GAP_HINT_MS между репликами -> маркер [пауза Xс];
- граница VAD-сессии -> маркер [сессия N: ...] со списком активных спикеров.

Стрим — список кортежей:
  ("session", header_dict)   # начало сессии (до первой реплики сессии)
  ("pause", gap_ms, session_seq)  # пауза в записи (аудио отсутствовало)
  ("utterance", Utterance)
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo

from . import config


@dataclass
class Utterance:
    idx: int                      # глобальный 0-based индекс реплики
    session_seq: int              # номер VAD-сессии (локальный для дня)
    block_seq: int
    start_ms: int                 # wall epoch ms
    end_ms: int                   # wall epoch ms
    speaker_id: int               # 0 = неопределён
    speaker_known: bool
    text: str
    n_words: int = 1
    methods: dict = field(default_factory=dict)  # method -> count

    @property
    def speaker_label(self) -> str:
        return "S?" if not self.speaker_known else f"S{self.speaker_id}"

    @property
    def duration_ms(self) -> int:
        return max(0, self.end_ms - self.start_ms)


def _fmt_hms(ms: int, tz: ZoneInfo) -> str:
    dt = datetime.fromtimestamp(ms / 1000.0, tz=tz)
    return dt.strftime("%H:%M:%S")


def _fmt_dur(ms: int) -> str:
    total_s = int(ms // 1000)
    h, rem = divmod(total_s, 3600)
    m, s = divmod(rem, 60)
    if h:
        return f"{h}ч {m:02d}м"
    if m:
        return f"{m}м {s:02d}с"
    return f"{s}с"


def session_header(session: dict, tz: ZoneInfo) -> dict:
    """Легенда сессии для маркера [сессия N: ...]."""
    speakers = []
    for sp in session.get("speakers", []) or []:
        if int(sp.get("total_speech_ms", 0)) < config.MIN_SESSION_SPEAKER_MS:
            continue
        sid = int(sp.get("speaker_id", 0))
        label = "S?" if sid == config.UNKNOWN_SPEAKER_ID else f"S{sid}"
        speakers.append(f"{label}({_fmt_dur(int(sp.get('total_speech_ms', 0)))})")
    return {
        "session_seq": session.get("session_seq"),
        "start": _fmt_hms(session["wall_start_ms"], tz),
        "end": _fmt_hms(session["wall_end_ms"], tz),
        "speakers": speakers,
        "gap_before_ms": int(session.get("gap_before_ms") or 0),
    }


def _same_speaker(a: int, b: int) -> bool:
    # «тот же спикер»: одинаковый известный ID либо оба неопределённые (0).
    if a == b:
        return True
    return False


def build_stream(
    sessions: list[dict],
    tz: ZoneInfo | None = None,
    pause_ms: int = config.PAUSE_MS,
    gap_hint_ms: int = config.GAP_HINT_MS,
) -> list[tuple]:
    """Группирует words[] всех сессий в стрим (session/pause/utterance)."""
    if tz is None:
        tz = ZoneInfo("Europe/Moscow")

    stream: list[tuple] = []
    idx = 0
    cur: dict | None = None
    prev_end: int | None = None
    last_session_seq: Any = None

    def flush() -> None:
        nonlocal cur, idx
        if cur is None:
            return
        utt = Utterance(
            idx=idx,
            session_seq=cur["session_seq"],
            block_seq=cur["block_seq"],
            start_ms=cur["start_ms"],
            end_ms=cur["end_ms"],
            speaker_id=cur["speaker_id"],
            speaker_known=cur["speaker_id"] != config.UNKNOWN_SPEAKER_ID,
            text=cur["text"],
            n_words=cur["n_words"],
            methods=dict(cur["methods"]),
        )
        stream.append(("utterance", utt))
        idx += 1
        cur = None

    for session in sessions:
        seq = session.get("session_seq")
        if seq != last_session_seq:
            stream.append(("session", session_header(session, tz)))
            last_session_seq = seq

        for block in session.get("blocks", []) or []:
            for w in block.get("words", []) or []:
                word = (w.get("word") or "").strip()
                if not word:
                    continue
                spk = int(w.get("speaker_id", config.UNKNOWN_SPEAKER_ID))
                start_ms = int(w["start_ms"])
                end_ms = int(w["end_ms"])
                gap = (start_ms - prev_end) if prev_end is not None else 0

                if cur is not None:
                    speaker_same = _same_speaker(cur["speaker_id"], spk)
                    if not speaker_same or gap > pause_ms:
                        flush()
                        if gap >= gap_hint_ms:
                            stream.append(("pause", gap, seq))

                if cur is None:
                    cur = {
                        "session_seq": seq,
                        "block_seq": block.get("block_seq", 0),
                        "start_ms": start_ms,
                        "end_ms": end_ms,
                        "speaker_id": spk,
                        "text": word,
                        "n_words": 1,
                        "methods": {},
                    }
                else:
                    cur["text"] += " " + word
                    cur["end_ms"] = end_ms
                    cur["n_words"] += 1
                    m = w.get("method", "")
                    cur["methods"][m] = cur["methods"].get(m, 0) + 1

                prev_end = end_ms

    flush()
    return stream


def utterances_of(stream: list[tuple]) -> list[Utterance]:
    return [item[1] for item in stream if item[0] == "utterance"]


def stream_stats(stream: list[tuple]) -> dict:
    """Сводка: всего реплик, доля неопределённых (по числу слов), паузы, сессии."""
    utes = utterances_of(stream)
    total_words = sum(u.n_words for u in utes) or 1
    unknown_words = sum(u.n_words for u in utes if not u.speaker_known)
    pauses = [item[1] for item in stream if item[0] == "pause"]
    sessions = [item[1] for item in stream if item[0] == "session"]
    return {
        "total_utterances": len(utes),
        "total_words": sum(u.n_words for u in utes),
        "unknown_share": round(unknown_words / total_words, 4),
        "n_pause_markers": len(pauses),
        "max_pause_ms": max(pauses) if pauses else 0,
        "n_sessions": len(sessions),
    }
