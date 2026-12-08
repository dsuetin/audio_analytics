"""Синтетические данные daily-JSON (diarization_daily/v1) для тестов.

Времена — в пределах дня 2026-12-06 MSK (day 1796504400000..1796590800000),
T0 = 07:19:24 MSK (как в целевом файле 06.12).
"""
from __future__ import annotations

import json
from pathlib import Path

DAY_START_MS = 1_796_504_400_000
DAY_END_MS = DAY_START_MS + 86_400_000
T0 = 1_796_530_764_000  # 07:19:24 MSK

DEFAULT_STORE = "г_Тест_ул_Тестовая_д_1"
DEFAULT_DATE = "2026-12-06"


def word(idx: int, text: str, start_ms: int, end_ms: int, speaker_id: int,
         method: str = "EXACT_OVERLAP", reason: str = "") -> dict:
    return {
        "word_idx": idx,
        "word": text,
        "start_ms": start_ms,
        "end_ms": end_ms,
        "speaker_id": speaker_id,
        "vad_sid": "vad-1",
        "method": method,
        "reason": reason,
    }


def block(words: list[dict], block_seq: int = 0, wall_start_ms: int | None = None,
          wall_end_ms: int | None = None, speakers: list[dict] | None = None) -> dict:
    ws = wall_start_ms if wall_start_ms is not None else (words[0]["start_ms"] if words else T0)
    we = wall_end_ms if wall_end_ms is not None else (words[-1]["end_ms"] if words else T0)
    return {
        "block_seq": block_seq,
        "nem_session_id": f"nem-{block_seq}",
        "stream_start_ms": 0,
        "stream_end_ms": 0,
        "wall_start_ms": ws,
        "wall_end_ms": we,
        "vad_sids": ["vad-1"],
        "n_minutes": 1,
        "minutes": ["00"],
        "speakers": speakers or [],
        "segments": [],
        "words": words,
    }


def session(words: list[dict], session_seq: int = 1, speakers: list[dict] | None = None,
            wall_start_ms: int | None = None, wall_end_ms: int | None = None,
            gap_before_ms: int = 0) -> dict:
    b = block(words, 0, wall_start_ms, wall_end_ms, speakers)
    return {
        "session_seq": session_seq,
        "wall_start_ms": b["wall_start_ms"],
        "wall_end_ms": b["wall_end_ms"],
        "audio_ms": max(0, b["wall_end_ms"] - b["wall_start_ms"]),
        "gap_before_ms": gap_before_ms,
        "n_vad_sessions": 1,
        "status": "ok",
        "n_speakers": len(speakers or []),
        "speakers": speakers or [],
        "blocks": [b],
    }


def speakers(n: int, total_ms: int = 60_000) -> list[dict]:
    return [
        {
            "speaker_id": i + 1,
            "model_id": i + 1,
            "n_segments": 1,
            "total_speech_ms": total_ms,
            "first_ms": T0,
            "last_ms": T0 + total_ms,
        }
        for i in range(n)
    ]


def day_data(sessions: list[dict], store: str = DEFAULT_STORE, date: str = DEFAULT_DATE,
             status: str = "finalized", fmt: str = "diarization_daily/v1",
             gaps: list[dict] | None = None) -> dict:
    return {
        "format": fmt,
        "format_version": 1,
        "store": store,
        "store31": store[:31],
        "date": date,
        "status": status,
        "timezone": "Europe/Moscow",
        "day_start_ms": DAY_START_MS,
        "day_end_ms": DAY_END_MS,
        "config": {"gap_threshold_ms": 5000},
        "summary": {},
        "sessions": sessions,
        "gaps": gaps or [],
    }


def write_day(tmp_path: Path, data: dict) -> Path:
    """Пишет daily-JSON по схеме <root>/<store31>/<date>.json, возвращает путь."""
    p = tmp_path / data["store31"] / f"{data['date']}.json"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    return p
