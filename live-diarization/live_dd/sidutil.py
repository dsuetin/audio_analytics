"""live_dd.sidutil — helpers session_id (verbatim из
exp_stage1/common.py, проверенные на 2026-12-01).

Формат ключа S3:
  audio/<YYYYMMDD-HHMMSS>-<store>-<mic>-<uuid>/<chunk_id:06d>.wav
sid = <YYYYMMDD>-<HHMMSS>-<store>-<mic>-<uuid>
  parts[0..1] — timestamp (время — MSK), parts[2] — store, parts[3] — mic,
  последние 5 частей — uuid (8-4-4-4-12).

Правила (зафиксировано, не переисследовать):
* хронология — ТОЛЬКО по timestamp из ID (sid_start_ms), НЕ по времени
  загрузки в S3;
* длительность = total_pcm_bytes // 32 (16 kHz s16 mono = 32 байта/мс);
* один физический микрофон на магазин: mic — состояние приложения
  (вакалов_артем / Подтвердите личность! / ...), НЕ отдельный поток;
* store в ID — название магазина (в отдельных клиентах — slug
  `main_store`; маппинг на report-store — за пределами sidutil).
"""
from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

MSK = ZoneInfo("Europe/Moscow")


def sid_parts(sid: str):
    p = sid.split("-")
    # date, time, store, mic, uuid — как в exp_stage1/common.py
    return p[0], p[1], p[2], p[3], "-".join(p[4:])


def sid_store(sid: str) -> str:
    return sid.split("-")[2]


def sid_day8(sid: str) -> str:
    """Дата из ID: 'YYYYMMDD'."""
    return sid.split("-")[0]


def sid_day(sid: str) -> str:
    """Дата из ID: 'YYYY-MM-DD' (день в LIVE_TIMEZONE — время в ID MSK)."""
    d = sid.split("-")[0]
    return f"{d[0:4]}-{d[4:6]}-{d[6:8]}"


def sid_mic(sid: str) -> str:
    """mic = всё между store и uuid (uuid — последние 5 '-'-полей)."""
    p = sid.split("-")
    return "-".join(p[3:-5]) if len(p) > 8 else p[3] if len(p) > 3 else ""


def sid_start_ms(sid: str) -> int:
    """timestamp из ID -> epoch ms (время в ID — MSK)."""
    d, t = sid.split("-")[0], sid.split("-")[1]
    dt = datetime.strptime(d + " " + t, "%Y%m%d %H%M%S").replace(tzinfo=MSK)
    return int(dt.timestamp() * 1000)


def chunk_key(sid: str, chunk_id: int) -> str:
    return f"audio/{sid}/{chunk_id:06d}.wav"


def session_dir_key(sid: str) -> str:
    return f"audio/{sid}/"
