"""Страница «Анализ VAD» (/vad) и API — отдельный модуль.

Зачем: визуальная 24-часовая временная шкала всех VAD-сегментов
(S3-аудиосессий) для выбранной даты + магазина, чтобы находить
подозрительные разрывы VAD (короткие сегменты, странные паузы,
пропущенная речь).

Источники данных (без скачивания аудио, без декодирования):
- S3 ``audio-sessions``: ОДИН ``list_objects_v2`` на день
  (префикс ``audio/YYYYMMDD``). Сессия = каталог ``audio/<session_id>/``;
  чанки ``NNNNNN.wav`` = PCM16 mono 16 кГц с 44-байтовым WAV-заголовком,
  поэтому длительность чанка = (Size - 44) / 2 / 16000 с — точно до мс.
- PG ``transcripts.words`` (jsonb): абсолютные времена слов
  (epoch ms), привязанные к началу VAD-сессии (asr_worker/repo.py).
  Показывают фактический охват распознанной речи внутри сессии
  (помогает заметить «обрезанную» речь).

Семантика временных меток (важно, не «чинить» в других местах):
- ``start_ms`` = B из session_id (``YYYYmmdd-HHMMSS``) — московские
  настенные часы в момент VAD is_begin, точность до секунды.
  Показывается как есть, без конвертаций UTC/МСК.
- Первый чанок может содержать до ~3 c pre-roll (PRE_ROLL в
  client_vad_service), записанного ДО B, поэтому фактическое начало
  аудио может быть на несколько секунд раньше ``start_ms``.
  Полоса на шкале = [B, B + duration_ms].
- ``words_extent`` = min/max absolute_*_ms слов (epoch ms), переведённые
  в мс-от-полуночи (REPORT_TIMEZONE). Слова привязаны к B, поэтому
  никогда не начинаются раньше B (систематический эффект привязки).

Подключается в api.py через guarded import (тот же паттерн, что
/diarization-test): если модуль не импортируется, страница отключается,
остальной сервис работает.
"""

from __future__ import annotations

import asyncio
import os
import re
import time
from datetime import datetime, timedelta, timezone
from typing import Optional
from zoneinfo import ZoneInfo

import asyncpg
import boto3
from fastapi import APIRouter, HTTPException, Query

from stats_service.stores import get_full_store, match_store_id

router = APIRouter()

# --- S3 (те же env, что в api.py) -------------------------------------------
S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL", "http://localhost:9000")
S3_ACCESS_KEY_ID = os.getenv("S3_ACCESS_KEY_ID", "minioadmin")
S3_SECRET_ACCESS_KEY = os.getenv("S3_SECRET_ACCESS_KEY", "minioadmin")
S3_BUCKET = os.getenv("S3_BUCKET", "audio-sessions")

# --- PG (те же env, что в api.py) -------------------------------------------
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_USER = os.getenv("POSTGRES_USER", "speech")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "speech")
POSTGRES_DB = os.getenv("POSTGRES_DB", "speech_db")

# --- Часовой пояс ------------------------------------------------------------
REPORT_TIMEZONE = os.getenv("REPORT_TIMEZONE", "Europe/Moscow")
TZ = ZoneInfo(REPORT_TIMEZONE)
# Смещение зоны относительно UTC в мс (для Москвы фиксировано +3ч без DST).
_TZ_OFFSET_MS = int(TZ.utcoffset(datetime(2026, 1, 1)).total_seconds() * 1000)

MS_PER_DAY = 86_400_000
WAV_HEADER_BYTES = 44
SAMPLE_RATE = 16000
SAMPLE_WIDTH = 2  # PCM16

_dates_cache: dict = {"value": None, "at": 0.0}
DATES_TTL_SECONDS = 300.0

# Кэш «все сессии дня (все магазины, метаданные S3)» с TTL: переключение
# магазинов в пределах дня и повторные загрузки — мгновенно.
_day_cache: dict[str, tuple[float, list[dict]]] = {}
DAY_CACHE_TTL_SECONDS = 600.0
_words_cache: dict[str, tuple[float, dict[str, tuple[int, int]]]] = {}
WORDS_CACHE_TTL_SECONDS = 300.0
S3_LIST_MAX_WORKERS = 8


def _get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT_URL,
        aws_access_key_id=S3_ACCESS_KEY_ID,
        aws_secret_access_key=S3_SECRET_ACCESS_KEY,
    )


def _epoch_ms_to_ms_of_day(epoch_ms: int) -> int:
    """Epoch ms -> мс-от-полуночи в REPORT_TIMEZONE."""
    return (epoch_ms + _TZ_OFFSET_MS) % MS_PER_DAY


def _parse_session_id(sid: str) -> Optional[tuple[int, str, str]]:
    """session_id -> (start_ms, store_id, seller_id) или None."""
    parts = sid.split("-")
    if len(parts) < 4:
        return None
    try:
        tpart = parts[1]
        start_s = int(tpart[:2]) * 3600 + int(tpart[2:4]) * 60 + int(tpart[4:6])
    except (ValueError, IndexError):
        return None
    return start_s * 1000, parts[2], parts[3]


def _list_day_sessions_all_stores(date_compact: str) -> list[dict]:
    """Один проход list_objects_v2 по всему дню (все магазины).

    Ключевой приём: перебор ВСЕХ чанков дня (префикс ``audio/YYYYMMDD``)
    одним paginator'ом (~N страниц по 1000 объектов), а не по сессиям —
    иначе на плотных днях это тысячи отдельных запросов. Результат
    кэшируется по дате в памяти (TTL), чтобы переключение магазинов
    и повторная загрузка были мгновенными.

    Возвращает список сессий ВСЕХ магазинов (без сортировки):
      {session_id, start_ms, seller_id, store_id, duration_ms,
       chunks: [{seq, duration_ms, last_modified_ms}]}
    """
    cached = _day_cache.get(date_compact)
    if cached is not None and (time.time() - cached[0]) < DAY_CACHE_TTL_SECONDS:
        return cached[1]

    sessions: dict[str, dict] = {}
    s3 = _get_s3_client()
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=f"audio/{date_compact}"):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            parts = key.split("/")
            if len(parts) < 3:
                continue
            sid = parts[1]
            fname = parts[2]
            if not re.fullmatch(r"\d+\.wav", fname):
                continue
            parsed = _parse_session_id(sid)
            if parsed is None:
                continue
            start_ms, session_store, seller_id = parsed
            entry = sessions.get(sid)
            if entry is None:
                entry = {
                    "session_id": sid,
                    "start_ms": start_ms,
                    "seller_id": seller_id,
                    "store_id": session_store,
                    "chunks": [],
                }
                sessions[sid] = entry
            try:
                seq = int(fname.split(".")[0])
            except ValueError:
                seq = 0
            size = obj.get("Size", 0)
            duration_ms = int(round(max(size - WAV_HEADER_BYTES, 0)
                                    / SAMPLE_WIDTH / SAMPLE_RATE * 1000))
            lm = obj.get("LastModified")
            entry["chunks"].append({
                "seq": seq,
                "duration_ms": duration_ms,
                # Epoch ms (UTC) — для отладки; на странице не используется.
                "last_modified_ms": int(lm.timestamp() * 1000) if lm else None,
            })

    result = []
    for entry in sessions.values():
        entry["chunks"].sort(key=lambda c: c["seq"])
        entry["duration_ms"] = sum(c["duration_ms"] for c in entry["chunks"])
        result.append(entry)

    _day_cache[date_compact] = (time.time(), result)
    # Ограничение роста кэша: держим не более ~8 последних дат.
    if len(_day_cache) > 8:
        for k in sorted(_day_cache, key=lambda d: _day_cache[d][0])[: len(_day_cache) - 8]:
            _day_cache.pop(k, None)
    return result


def _list_s3_sessions(date_compact: str, full_store: str) -> list[dict]:
    """Сессии одного магазина за день (фильтр по match_store_id)."""
    all_sessions = _list_day_sessions_all_stores(date_compact)
    return [s for s in all_sessions if match_store_id(s["store_id"], full_store)]


async def _fetch_words_extents(date_compact: str) -> dict[str, tuple[int, int]]:
    """sid -> (words_start_epoch_ms, words_end_epoch_ms) по дня.

    Один запрос на день (PK-диапазон по session_id), без IN-списков.
    """
    cached = _words_cache.get(date_compact)
    if cached is not None and (time.time() - cached[0]) < WORDS_CACHE_TTL_SECONDS:
        return cached[1]
    next_day = (datetime.strptime(date_compact, "%Y%m%d")
                + timedelta(days=1)).strftime("%Y%m%d")
    conn = await asyncpg.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
        database=POSTGRES_DB,
    )
    try:
        rows = await conn.fetch(
            """
            SELECT session_id,
                   min((w ->> 'absolute_start_ms')::bigint) AS w_start,
                   max((w ->> 'absolute_end_ms')::bigint)   AS w_end
            FROM transcripts, LATERAL jsonb_array_elements(words) AS w
            WHERE session_id >= $1 AND session_id < $2
              AND jsonb_array_length(words) > 0
            GROUP BY session_id
            """,
            date_compact,
            next_day,
        )
    finally:
        await conn.close()
    extents = {r["session_id"]: (r["w_start"], r["w_end"]) for r in rows}
    _words_cache[date_compact] = (time.time(), extents)
    return extents


def _build_payload(
    date_str: str,
    store: str,
    raw_sessions: list[dict],
    words_extents: dict[str, tuple[int, int]],
) -> dict:
    sessions = sorted(raw_sessions, key=lambda s: (s["start_ms"], s["session_id"]))

    out_sessions = []
    for s in sessions:
        w = words_extents.get(s["session_id"])
        out_sessions.append({
            "session_id": s["session_id"],
            "start_ms": s["start_ms"],
            "duration_ms": s["duration_ms"],
            "end_ms": min(s["start_ms"] + s["duration_ms"], MS_PER_DAY),
            "seller_id": s["seller_id"],
            "chunks": s["chunks"],
            "words_extent": (
                {"start_ms": _epoch_ms_to_ms_of_day(w[0]),
                 "end_ms": _epoch_ms_to_ms_of_day(w[1])}
                if w else None
            ),
        })

    # Разрывы между соседними сессиями (по реальному времени, не по счётчику).
    gaps: list[dict] = []
    overlaps = 0
    for i in range(len(sessions) - 1):
        end_i = sessions[i]["start_ms"] + sessions[i]["duration_ms"]
        start_next = sessions[i + 1]["start_ms"]
        if start_next < end_i:
            overlaps += 1
        elif start_next > end_i:
            gaps.append({
                "after": i,          # индекс сессии, после которой разрыв
                "start_ms": end_i,
                "end_ms": start_next,
                "duration_ms": start_next - end_i,
            })

    durations = [s["duration_ms"] for s in sessions]
    speech_ms = sum(durations)
    stats = {
        "sessions": len(sessions),
        "speech_ms": speech_ms,
        "longest_ms": max(durations) if durations else 0,
        "shortest_ms": min(durations) if durations else 0,
        "avg_ms": int(round(speech_ms / len(durations))) if durations else 0,
        "gaps": len(gaps),
        "gap_ms": sum(g["duration_ms"] for g in gaps),
        "gaps_ge_5s": sum(1 for g in gaps if g["duration_ms"] >= 5000),
        "overlaps": overlaps,
        "speech_pct": round(speech_ms / MS_PER_DAY * 100, 3),
    }

    return {
        "date": date_str,
        "store": store,
        "timezone": REPORT_TIMEZONE,
        "sessions": out_sessions,
        "gaps": gaps,
        "stats": stats,
    }


@router.get("/api/vad/dates")
async def vad_dates():
    """Даты, для которых есть VAD-сессии (PG, DISTINCT по префиксу session_id)."""
    now = time.time()
    if _dates_cache["value"] is not None and now - _dates_cache["at"] < DATES_TTL_SECONDS:
        return {"dates": _dates_cache["value"]}
    conn = await asyncpg.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
        database=POSTGRES_DB,
    )
    try:
        rows = await conn.fetch(
            "SELECT DISTINCT left(session_id, 8) AS d FROM transcripts ORDER BY 1"
        )
    finally:
        await conn.close()
    dates = [f"{r['d'][:4]}-{r['d'][4:6]}-{r['d'][6:]}" for r in rows]
    _dates_cache["value"] = dates
    _dates_cache["at"] = now
    return {"dates": dates}


@router.get("/api/vad/timeline")
async def vad_timeline(
    date: str = Query(..., description="Дата (YYYY-MM-DD)"),
    store: str = Query(..., description="Магазин (store_id из /api/stores)"),
):
    """Временная шкала VAD-сегментов: сессии, разрывы, статистика.

    Только метаданные S3 (один list_objects_v2 на день) + агрегат слов из PG.
    Без скачивания/декодирования аудио.
    """
    try:
        date_compact = datetime.strptime(date, "%Y-%m-%d").strftime("%Y%m%d")
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid date format. Use YYYY-MM-DD")
    if not store or not store.strip():
        raise HTTPException(status_code=400, detail="Store is required")

    full_store = get_full_store(store) or store
    try:
        raw_sessions = await asyncio.to_thread(_list_s3_sessions, date_compact, full_store)
        words_extents = await _fetch_words_extents(date_compact)
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to build VAD timeline: {str(e)}")
    return _build_payload(date, store, raw_sessions, words_extents)


VAD_PAGE_HTML = r"""<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Анализ VAD — Audio Analytics</title>
  <style>
    :root {
      --bg: #f3f5f9;
      --card: #ffffff;
      --text: #1f2937;
      --muted: #6b7280;
      --border: #e5e7eb;
      --accent: #2563eb;
      --accent-hover: #1d4ed8;
    }
    * { box-sizing: border-box; }
    body {
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: var(--bg);
      color: var(--text);
      margin: 0;
      padding: 24px;
    }
    .container { max-width: 1500px; margin: 0 auto; }
    .header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 24px; }
    .header h1 { font-size: 24px; font-weight: 600; margin: 0; }
    .header a { color: var(--accent); text-decoration: none; }
    .header a:hover { text-decoration: underline; }
    .card {
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 16px;
      box-shadow: 0 1px 3px rgba(16, 24, 40, 0.06), 0 8px 24px rgba(16, 24, 40, 0.06);
      padding: 20px 24px;
      margin-bottom: 20px;
    }
    .filters { display: flex; gap: 24px; align-items: flex-end; flex-wrap: wrap; }
    .filters label { display: block; font-size: 13px; color: var(--muted); margin-bottom: 6px; }
    .filters select {
      min-width: 220px;
      padding: 8px 10px;
      border: 1px solid var(--border);
      border-radius: 8px;
      font-size: 14px;
      background: #fff;
      color: var(--text);
    }
    .filter-status { font-size: 13px; color: var(--muted); padding-bottom: 10px; }
    .alert {
      display: none;
      margin-top: 12px;
      padding: 10px 14px;
      border-radius: 8px;
      background: #fef2f2;
      border: 1px solid #fecaca;
      color: #b91c1c;
      font-size: 14px;
    }
    .stats-grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(160px, 1fr));
      gap: 12px;
      margin-bottom: 20px;
    }
    .stat-tile {
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 14px 16px;
    }
    .stat-value { font-size: 20px; font-weight: 600; }
    .stat-label { font-size: 12px; color: var(--muted); margin-top: 4px; }
    .stat-sub { font-size: 11px; color: var(--muted); margin-top: 2px; }
    .card-head {
      display: flex;
      justify-content: space-between;
      align-items: center;
      margin-bottom: 14px;
      gap: 12px;
      flex-wrap: wrap;
    }
    .card-head h2 { font-size: 17px; font-weight: 600; margin: 0; }
    .zoom-controls { display: flex; gap: 8px; }
    .zoom-controls button, .gap-controls select {
      padding: 6px 12px;
      border: 1px solid var(--border);
      border-radius: 8px;
      background: #fff;
      font-size: 13px;
      cursor: pointer;
      color: var(--text);
    }
    .zoom-controls button:hover { background: #f3f4f6; }
    .timeline-wrap { position: relative; }
    #timeline { width: 100%; display: block; }
    #loading {
      display: none;
      position: absolute;
      inset: 0;
      background: rgba(255, 255, 255, 0.85);
      align-items: center;
      justify-content: center;
      flex-direction: column;
      z-index: 5;
      border-radius: 8px;
    }
    .spinner {
      width: 28px; height: 28px;
      border: 3px solid var(--border);
      border-top-color: var(--accent);
      border-radius: 50%;
      animation: spin 0.8s linear infinite;
      margin-bottom: 10px;
    }
    @keyframes spin { to { transform: rotate(360deg); } }
    .loading-text { font-size: 13px; color: var(--muted); }
    #empty-msg {
      display: none;
      position: absolute;
      inset: 0;
      align-items: center;
      justify-content: center;
      color: var(--muted);
      font-size: 14px;
      z-index: 4;
      pointer-events: none;
      text-align: center;
      padding: 0 20px;
    }
    .tooltip {
      display: none;
      position: absolute;
      z-index: 10;
      background: #111827;
      color: #f9fafb;
      border-radius: 8px;
      padding: 10px 12px;
      font-size: 12px;
      line-height: 1.5;
      pointer-events: none;
      max-width: 340px;
      box-shadow: 0 8px 24px rgba(0, 0, 0, 0.25);
    }
    .tt-main { font-weight: 600; font-size: 13px; margin-bottom: 4px; }
    .tt-sid { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 11px; color: #d1d5db; word-break: break-all; }
    .tt-words { color: #a7f3d0; }
    .legend { display: flex; gap: 16px; flex-wrap: wrap; margin-top: 10px; font-size: 13px; color: var(--muted); }
    .legend-item { display: inline-flex; align-items: center; gap: 6px; }
    .legend-dot { width: 12px; height: 12px; border-radius: 3px; display: inline-block; }
    .hint { font-size: 12px; color: var(--muted); margin-top: 10px; }
    .hint.note { margin-top: 4px; }
    .gap-controls { display: flex; gap: 16px; align-items: center; font-size: 13px; color: var(--muted); }
    .gap-summary { font-size: 13px; color: var(--muted); margin-bottom: 10px; }
    .gap-list {
      max-height: 420px;
      overflow-y: auto;
      border: 1px solid var(--border);
      border-radius: 8px;
    }
    .gap-row {
      display: flex;
      gap: 16px;
      align-items: center;
      padding: 7px 12px;
      font-size: 13px;
      border-bottom: 1px solid var(--border);
      cursor: pointer;
    }
    .gap-row:last-child { border-bottom: none; }
    .gap-row:hover { background: #f3f4f6; }
    .gap-row.gap-long { background: #fef2f2; }
    .gap-row.gap-long:hover { background: #fee2e2; }
    .gap-row.gap-med { background: #fffbeb; }
    .gap-row.gap-med:hover { background: #fef3c7; }
    .gap-row.gap-short { background: #fffdf5; }
    .g-times { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 12px; }
    .g-dur { font-weight: 600; min-width: 90px; }
    .gap-long .g-dur { color: #b91c1c; }
    .gap-med .g-dur { color: #b45309; }
    .g-after { color: var(--muted); font-size: 12px; margin-left: auto; }
    .gap-empty { padding: 20px; text-align: center; color: var(--muted); font-size: 13px; }
    .player-bar {
      display: none;
      position: fixed;
      left: 50%;
      transform: translateX(-50%);
      bottom: 16px;
      z-index: 50;
      align-items: center;
      gap: 14px;
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 14px;
      box-shadow: 0 8px 30px rgba(16, 24, 40, 0.18);
      padding: 10px 16px;
      max-width: 92vw;
    }
    .player-label {
      font-size: 12px;
      font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
      color: var(--text);
      max-width: 340px;
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
    }
    #player-audio { height: 36px; width: 340px; }
    #player-close {
      border: none;
      background: transparent;
      font-size: 16px;
      cursor: pointer;
      color: var(--muted);
    }
    #player-close:hover { color: var(--text); }
  </style>
</head>
<body>
  <div class="container">
    <div class="header">
      <h1>Анализ VAD</h1>
      <a href="/audio">← К аудио отчётам</a>
    </div>

    <div class="card">
      <div class="filters">
        <div>
          <label for="date-select">Дата</label>
          <select id="date-select"></select>
        </div>
        <div>
          <label for="store-select">Магазин</label>
          <select id="store-select"></select>
        </div>
        <div class="filter-status" id="status-text"></div>
      </div>
      <div class="alert" id="alert" role="alert"></div>
    </div>

    <div class="stats-grid">
      <div class="stat-tile"><div class="stat-value" id="st-sessions">—</div><div class="stat-label">VAD-сегментов</div></div>
      <div class="stat-tile"><div class="stat-value" id="st-speech">—</div><div class="stat-label">Суммарная речь</div></div>
      <div class="stat-tile"><div class="stat-value" id="st-longest">—</div><div class="stat-label">Длиннейший сегмент</div></div>
      <div class="stat-tile"><div class="stat-value" id="st-shortest">—</div><div class="stat-label">Короче всех сегмент</div></div>
      <div class="stat-tile"><div class="stat-value" id="st-avg">—</div><div class="stat-label">Средний сегмент</div></div>
      <div class="stat-tile"><div class="stat-value" id="st-gaps">—</div><div class="stat-label">Разрывов между сегментами</div><div class="stat-sub" id="st-gaps-sub"></div></div>
      <div class="stat-tile"><div class="stat-value" id="st-gap-ms">—</div><div class="stat-label">Суммарное время разрывов</div></div>
      <div class="stat-tile"><div class="stat-value" id="st-pct">—</div><div class="stat-label">Доля речи в сутках (24 ч)</div></div>
    </div>

    <div class="card" id="timeline-card">
      <div class="card-head">
        <h2>Временная шкала VAD-сегментов (00:00–24:00, время Москвы)</h2>
        <div class="zoom-controls">
          <button id="zoom-out" title="Отдалить">−</button>
          <button id="zoom-in" title="Приблизить">+</button>
          <button id="zoom-reset" title="Показать весь день">Сброс</button>
        </div>
      </div>
      <div class="timeline-wrap" id="timeline-wrap">
        <canvas id="timeline"></canvas>
        <div id="loading">
          <div class="spinner"></div>
          <div class="loading-text">Загрузка данных с S3…</div>
        </div>
        <div id="empty-msg">Нет VAD-сессий для выбранной даты и магазина</div>
        <div id="tooltip" class="tooltip"></div>
      </div>
      <div class="legend" id="legend"></div>
      <div class="hint">
        Колесо мыши — зум в точку курсора · перетаскивание — панорама · двойной клик — весь день ·
        клик по сегменту — прослушать · дорожки = разные продавцы (микрофоны) ·
        тёмная вставка внутри сегмента — охват распознанных слов (transcripts.words).
      </div>
      <div class="hint note">
        Источник: S3 audio-sessions, только метаданные (без скачивания аудио). Начало полосы = метка
        времени VAD-сессии в session_id (точность до секунды, время Москвы); длина = точная длительность
        аудио из размеров чанков (PCM16, 16 кГц). Первый чанок может содержать до ~3 c pre-roll,
        записанных до начала сессии, поэтому фактическое начало речи может быть чуть раньше начала полосы.
      </div>
    </div>

    <div class="card" id="gaps-card">
      <div class="card-head">
        <h2>Разрывы между сегментами</h2>
        <div class="gap-controls">
          <label>Показывать разрывы ≥
            <select id="gap-threshold">
              <option value="0">все</option>
              <option value="500">500 мс</option>
              <option value="1000">1 с</option>
              <option value="2000">2 с</option>
              <option value="5000">5 с</option>
            </select>
          </label>
          <label>Сортировка
            <select id="gap-sort">
              <option value="time">по времени</option>
              <option value="dur">по длительности</option>
            </select>
          </label>
        </div>
      </div>
      <div class="gap-summary" id="gap-summary"></div>
      <div class="gap-list" id="gap-list"></div>
      <div class="hint">
        Разрыв = время между концом одного VAD-сегмента и началом следующего. Длинный разрыв — не
        обязательно ошибка: это может быть настоящая пауза в торговом зале. Клик по строке — показать
        разрыв на шкале. Подсветка: ≥5 с — красный, ≥2 с — жёлтый.
      </div>
    </div>
  </div>

  <div id="player-bar" class="player-bar">
    <span class="player-label" id="player-label"></span>
    <audio id="player-audio" controls></audio>
    <button id="player-close" title="Остановить и закрыть">✕</button>
  </div>

<script>
(function() {
  "use strict";
  var MS_PER_DAY = 86400000;
  var TOP = 10, LANE_H = 30, BAR_H = 22, AXIS_H = 28;
  var MIN_SPAN = 100;
  var state = {
    date: "", store: "",
    sessions: [], gaps: [], stats: null,
    view: [0, MS_PER_DAY],
    lanes: {}, laneCount: 0,
    hoverIdx: -1,
    dataLoaded: false
  };

  function $(id) { return document.getElementById(id); }
  function el(id) { return document.getElementById(id); }
  function esc(s) {
    return String(s == null ? "" : s).replace(/&/g, "&amp;").replace(/</g, "&lt;")
      .replace(/>/g, "&gt;").replace(/"/g, "&quot;").replace(/'/g, "&#39;");
  }
  function pad2(n) { return (n < 10 ? "0" : "") + n; }
  function fmtClock(ms, withMs) {
    if (ms == null) return "—";
    var total = Math.max(0, Math.floor(ms));
    var h = Math.floor(total / 3600000);
    var m = Math.floor((total % 3600000) / 60000);
    var s = Math.floor((total % 60000) / 1000);
    var base = pad2(h) + ":" + pad2(m) + ":" + pad2(s);
    if (withMs) base += "." + pad2(Math.floor((total % 1000) / 10)) + Math.floor(total % 10);
    return base;
  }
  function fmtDur(ms) {
    if (ms == null) return "—";
    if (ms < 1000) return ms + " мс";
    var totalSec = ms / 1000;
    if (totalSec < 60) return (Math.round(totalSec * 100) / 100).toString().replace(".", ",") + " с";
    var h = Math.floor(totalSec / 3600);
    var m = Math.floor((totalSec % 3600) / 60);
    var s = Math.round(totalSec % 60);
    if (s === 60) { s = 0; m += 1; }
    if (m === 60) { m = 0; h += 1; }
    return (h > 0 ? h + " ч " : "") + pad2(m) + " мин " + pad2(s) + " с";
  }
  function laneColor(i) { return "hsl(" + ((205 + i * 137) % 360) + ", 62%, 52%)"; }
  function shortSid(sid) {
    if (sid.length <= 60) return sid;
    return sid.slice(0, 26) + " … " + sid.slice(-18);
  }
  function showAlert(msg) {
    var a = el("alert");
    a.textContent = msg;
    a.style.display = "block";
  }

  // --- Canvas helpers -------------------------------------------------------
  function msToX(ms, w, v0, v1) { return (ms - v0) / (v1 - v0) * w; }
  function pickStep(span) {
    var steps = [100, 200, 500, 1000, 2000, 5000, 10000, 15000, 30000, 60000,
                 120000, 300000, 600000, 900000, 1800000, 3600000, 7200000];
    for (var i = 0; i < steps.length; i++) {
      if (span / steps[i] <= 14) return steps[i];
    }
    return steps[steps.length - 1];
  }
  function draw() {
    var cv = el("timeline");
    var wrap = el("timeline-wrap");
    var laneCount = Math.max(state.laneCount, 1);
    var cssW = cv.clientWidth || wrap.clientWidth || 800;
    var cssH = Math.max(150, TOP + laneCount * LANE_H + AXIS_H);
    cv.style.height = cssH + "px";
    var dpr = window.devicePixelRatio || 1;
    var pw = Math.round(cssW * dpr), ph = Math.round(cssH * dpr);
    if (cv.width !== pw || cv.height !== ph) { cv.width = pw; cv.height = ph; }
    var ctx = cv.getContext("2d");
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, cssW, cssH);
    var v0 = state.view[0], v1 = state.view[1];
    var axisY = TOP + laneCount * LANE_H + 6;

    // Разделители дорожек
    ctx.strokeStyle = "#f3f4f6";
    ctx.lineWidth = 1;
    for (var li = 1; li < laneCount; li++) {
      var ly = TOP + li * LANE_H - 4;
      ctx.beginPath(); ctx.moveTo(0, ly); ctx.lineTo(cssW, ly); ctx.stroke();
    }

    // Шкала времени
    var step = pickStep(v1 - v0);
    var first = Math.ceil(v0 / step) * step;
    ctx.font = "11px -apple-system, 'Segoe UI', Roboto, sans-serif";
    for (var t = first; t <= v1; t += step) {
      var x = msToX(t, cssW, v0, v1);
      if (x < -1 || x > cssW + 1) continue;
      var isHour = (t % 3600000) === 0;
      ctx.strokeStyle = isHour ? "#d1d5db" : "#eceef1";
      ctx.beginPath(); ctx.moveTo(x, TOP - 4); ctx.lineTo(x, axisY); ctx.stroke();
      var label = (step < 3600000) ? true : isHour;
      if (label) {
        ctx.fillStyle = "#6b7280";
        ctx.fillText(fmtClock(t, step <= 1000), x + 3, axisY + 13);
      }
    }
    ctx.strokeStyle = "#9ca3af";
    ctx.beginPath(); ctx.moveTo(0, axisY); ctx.lineTo(cssW, axisY); ctx.stroke();

    // Сегменты
    for (var i = 0; i < state.sessions.length; i++) {
      var s = state.sessions[i];
      var x0 = msToX(s.start_ms, cssW, v0, v1);
      var x1 = msToX(s.start_ms + s.duration_ms, cssW, v0, v1);
      if (x1 < 0 || x0 > cssW) continue;
      var lane = state.lanes[s.seller_id] != null ? state.lanes[s.seller_id] : 0;
      var y = TOP + lane * LANE_H;
      var rx = Math.max(x0, 0);
      var rw = Math.min(x1, cssW) - rx;
      if (rw <= 0) continue;
      ctx.fillStyle = laneColor(lane);
      ctx.fillRect(rx, y, rw, BAR_H);
      if (i === state.hoverIdx) {
        ctx.strokeStyle = "#111827";
        ctx.lineWidth = 1.5;
        ctx.strokeRect(rx - 0.75, y - 0.75, rw + 1.5, BAR_H + 1.5);
        ctx.lineWidth = 1;
      }
      if (rw >= 10 && s.words_extent) {
        var wx0 = msToX(Math.max(s.words_extent.start_ms, s.start_ms), cssW, v0, v1);
        var wx1 = msToX(Math.min(s.words_extent.end_ms, s.start_ms + s.duration_ms), cssW, v0, v1);
        if (wx1 > wx0) {
          ctx.fillStyle = "rgba(17, 24, 39, 0.45)";
          ctx.fillRect(Math.max(wx0, rx), y + 4, Math.min(wx1, rx + rw) - Math.max(wx0, rx), BAR_H - 8);
        }
      }
    }
  }

  function findBarAt(px, py) {
    var cv = el("timeline");
    var w = cv.clientWidth;
    var v0 = state.view[0], v1 = state.view[1];
    for (var i = 0; i < state.sessions.length; i++) {
      var s = state.sessions[i];
      var x0 = msToX(s.start_ms, w, v0, v1);
      var x1 = msToX(s.start_ms + s.duration_ms, w, v0, v1);
      if (x1 < 0 || x0 > w) continue;
      var lane = state.lanes[s.seller_id] != null ? state.lanes[s.seller_id] : 0;
      var y = TOP + lane * LANE_H;
      if (py < y || py > y + BAR_H) continue;
      if (px >= Math.max(x0, 0) && px <= Math.min(x1, w)) return i;
    }
    return -1;
  }

  // --- Tooltip ---------------------------------------------------------------
  function tooltipHtml(s) {
    var h = "";
    h += "<div class='tt-main'>" + fmtClock(s.start_ms, true) + " → " +
         fmtClock(s.start_ms + s.duration_ms, true) + " · " + fmtDur(s.duration_ms) + "</div>";
    h += "<div class='tt-row'>Продавец: " + esc(s.seller_id || "—") + "</div>";
    h += "<div class='tt-sid'>Сессия: " + esc(s.session_id) + "</div>";
    if (s.chunks && s.chunks.length) {
      var c0 = s.chunks[0], c1 = s.chunks[s.chunks.length - 1];
      h += "<div class='tt-row'>Фрагменты: " + s.chunks.length +
           " (" + String(c0.seq).padStart(6, "0") + "–" + String(c1.seq).padStart(6, "0") + ")</div>";
    } else {
      h += "<div class='tt-row'>Фрагменты: 0</div>";
    }
    if (s.words_extent) {
      h += "<div class='tt-words'>Слова: " + fmtClock(s.words_extent.start_ms, true) + " – " +
           fmtClock(s.words_extent.end_ms, true) + "</div>";
    }
    return h;
  }
  function updateTooltip(e) {
    var cv = el("timeline");
    var rect = cv.getBoundingClientRect();
    var px = e.clientX - rect.left, py = e.clientY - rect.top;
    var idx = findBarAt(px, py);
    if (idx !== state.hoverIdx) { state.hoverIdx = idx; draw(); }
    var tip = el("tooltip");
    if (idx < 0) { tip.style.display = "none"; cv.style.cursor = "default"; return; }
    cv.style.cursor = "pointer";
    tip.innerHTML = tooltipHtml(state.sessions[idx]);
    tip.style.display = "block";
    var wrapW = el("timeline-wrap").clientWidth;
    var left = px + 16;
    if (left + 350 > wrapW) left = Math.max(4, px - 358);
    tip.style.left = left + "px";
    tip.style.top = Math.min(py + 16, el("timeline").clientHeight - 90) + "px";
  }
  function hideTooltip() {
    el("tooltip").style.display = "none";
    if (state.hoverIdx !== -1) { state.hoverIdx = -1; draw(); }
  }

  // --- Zoom / pan -------------------------------------------------------------
  function setView(v0, v1) {
    if (v1 - v0 < MIN_SPAN) { var c = (v0 + v1) / 2; v0 = c - MIN_SPAN / 2; v1 = c + MIN_SPAN / 2; }
    if (v1 - v0 >= MS_PER_DAY) { v0 = 0; v1 = MS_PER_DAY; }
    if (v0 < 0) { v1 -= v0; v0 = 0; }
    if (v1 > MS_PER_DAY) { v0 -= (v1 - MS_PER_DAY); v1 = MS_PER_DAY; if (v0 < 0) v0 = 0; }
    state.view = [v0, v1];
    draw();
  }
  function zoomBy(factor, anchorMs) {
    var v0 = state.view[0], v1 = state.view[1];
    if (anchorMs == null) anchorMs = (v0 + v1) / 2;
    setView(anchorMs - (anchorMs - v0) * factor, anchorMs + (v1 - anchorMs) * factor);
  }

  // --- Player ------------------------------------------------------------------
  function stopPlayer() {
    var audio = el("player-audio");
    if (audio) { audio.pause(); audio.removeAttribute("src"); audio.load(); }
    el("player-bar").style.display = "none";
  }
  function playSession(s) {
    stopPlayer();
    var startIso = state.date + "T" + fmtClock(s.start_ms, false);
    var endIso = state.date + "T" + fmtClock(s.start_ms + s.duration_ms + 1000, false);
    var params = new URLSearchParams({
      store: state.store,
      start_time: startIso,
      end_time: endIso,
      session_ids: s.session_id
    });
    var audio = el("player-audio");
    var label = el("player-label");
    label.textContent = fmtClock(s.start_ms, true) + " · " + fmtDur(s.duration_ms) + " · " + shortSid(s.session_id);
    label.title = s.session_id;
    el("player-bar").style.display = "flex";
    audio.src = "/audio/download?" + params.toString();
    audio.play().catch(function(err) {
      showAlert("Не удалось запустить воспроизведение: " + err.message);
      stopPlayer();
    });
  }

  // --- Stats / legend / gaps -----------------------------------------------------
  function setStat(id, text) { el(id).textContent = text; }
  function renderStats() {
    var st = state.stats;
    if (!st || !state.dataLoaded) {
      ["st-sessions","st-speech","st-longest","st-shortest","st-avg","st-gaps","st-gap-ms","st-pct"].forEach(function(id){ setStat(id, "—"); });
      el("st-gaps-sub").textContent = "";
      return;
    }
    setStat("st-sessions", String(st.sessions));
    setStat("st-speech", st.sessions ? fmtDur(st.speech_ms) : "—");
    setStat("st-longest", st.sessions ? fmtDur(st.longest_ms) : "—");
    setStat("st-shortest", st.sessions ? fmtDur(st.shortest_ms) : "—");
    setStat("st-avg", st.sessions ? fmtDur(st.avg_ms) : "—");
    setStat("st-gaps", String(st.gaps));
    el("st-gaps-sub").textContent = "≥5 с: " + st.gaps_ge_5s + (st.overlaps ? " · пересечения: " + st.overlaps : "");
    setStat("st-gap-ms", st.gaps ? fmtDur(st.gap_ms) : "—");
    setStat("st-pct", st.sessions ? st.speech_pct.toFixed(2) + " %" : "—");
  }
  function buildLanes() {
    state.lanes = {};
    state.laneCount = 0;
    for (var i = 0; i < state.sessions.length; i++) {
      var name = state.sessions[i].seller_id || "—";
      if (!(name in state.lanes)) state.lanes[name] = state.laneCount++;
    }
  }
  function renderLegend() {
    var html = "";
    for (var name in state.lanes) {
      html += "<span class='legend-item'><span class='legend-dot' style='background:" +
              laneColor(state.lanes[name]) + "'></span>" + esc(name) + "</span>";
    }
    el("legend").innerHTML = html;
  }
  function renderGaps() {
    var box = el("gap-list");
    var summary = el("gap-summary");
    if (!state.dataLoaded) { box.innerHTML = ""; summary.textContent = ""; return; }
    var thr = parseInt(el("gap-threshold").value, 10) || 0;
    var all = state.gaps || [];
    var totalGapMs = all.reduce(function(a, g) { return a + g.duration_ms; }, 0);
    var list = all.filter(function(g) { return g.duration_ms >= thr; });
    if (el("gap-sort").value === "dur") {
      list = list.slice().sort(function(a, b) { return b.duration_ms - a.duration_ms; });
    }
    var CAP = 2000;
    var shown = list.slice(0, CAP);
    var html = "";
    for (var i = 0; i < shown.length; i++) {
      var g = shown[i];
      var cls = g.duration_ms >= 5000 ? "gap-long" : (g.duration_ms >= 2000 ? "gap-med" : (g.duration_ms >= 1000 ? "gap-short" : ""));
      html += "<div class='gap-row " + cls + "' title='Показать на шкале'>" +
              "<span class='g-times'>" + fmtClock(g.start_ms, true) + " → " + fmtClock(g.end_ms, true) + "</span>" +
              "<span class='g-dur'>" + fmtDur(g.duration_ms) + "</span>" +
              "<span class='g-after'>после сегмента " + (g.after + 1) + "</span></div>";
    }
    if (list.length === 0) {
      box.innerHTML = "<div class='gap-empty'>" + (all.length === 0 ? "Разрывов нет" : "Нет разрывов ≥ " + thr + " мс") + "</div>";
    } else {
      box.innerHTML = html;
      var rows = box.querySelectorAll(".gap-row");
      for (var j = 0; j < rows.length; j++) {
        (function(g) {
          rows[j].addEventListener("click", function() {
            setView(g.start_ms - 60000, g.end_ms + 60000);
            el("timeline-card").scrollIntoView({ behavior: "smooth", block: "center" });
          });
        })(shown[j]);
      }
    }
    summary.textContent = "Всего разрывов: " + all.length +
      " · показано: " + Math.min(list.length, CAP) +
      (list.length > CAP ? " (лимит " + CAP + " — сузьте фильтр)" : "") +
      " · суммарное время разрывов: " + fmtDur(totalGapMs);
  }

  // --- Data loading ----------------------------------------------------------------
  async function loadTimeline() {
    var date = el("date-select").value;
    var store = el("store-select").value;
    if (!date || !store) return;
    state.date = date;
    state.store = store;
    state.dataLoaded = false;
    state.hoverIdx = -1;
    state.sessions = [];
    state.gaps = [];
    state.stats = null;
    state.laneCount = 0;
    el("alert").style.display = "none";
    el("loading").style.display = "flex";
    el("empty-msg").style.display = "none";
    el("status-text").textContent = "Загрузка…";
    stopPlayer();
    hideTooltip();
    renderStats();
    renderLegend();
    renderGaps();
    draw();
    var data = null;
    var t0 = performance.now();
    try {
      var res = await fetch("/api/vad/timeline?" + new URLSearchParams({ date: date, store: store }));
      if (!res.ok) {
        var body = await res.json().catch(function() { return {}; });
        throw new Error(body.detail || ("HTTP " + res.status));
      }
      data = await res.json();
      state.sessions = data.sessions || [];
      state.gaps = data.gaps || [];
      state.stats = data.stats;
      buildLanes();
      state.view = [0, MS_PER_DAY];
      renderStats();
      renderLegend();
      renderGaps();
      draw();
      var dt = ((performance.now() - t0) / 1000).toFixed(1);
      el("status-text").textContent = state.stats.sessions + " сегментов · " +
        fmtDur(state.stats.speech_ms) + " речи · загрузка " + dt + " с";
    } catch (err) {
      showAlert("Ошибка загрузки: " + err.message);
      el("status-text").textContent = "";
    } finally {
      state.dataLoaded = true;
      el("loading").style.display = "none";
      if (data && data.stats && data.stats.sessions === 0) {
        el("empty-msg").style.display = "flex";
      }
      draw();
    }
  }

  async function loadStores() {
    try {
      var res = await fetch("/api/stores");
      if (!res.ok) throw new Error("HTTP " + res.status);
      var data = await res.json();
      var stores = data.stores || [];
      el("store-select").innerHTML = stores.map(function(s) {
        return "<option value='" + esc(s) + "'>" + esc(s) + "</option>";
      }).join("");
      return true;
    } catch (err) {
      showAlert("Не удалось загрузить список магазинов: " + err.message);
      return false;
    }
  }
  async function loadDates() {
    try {
      var res = await fetch("/api/vad/dates");
      if (!res.ok) throw new Error("HTTP " + res.status);
      var data = await res.json();
      var dates = data.dates || [];
      if (!dates.length) {
        showAlert("Нет данных о датах VAD-сессий (PG transcripts)");
        return false;
      }
      var now = new Date();
      var todayStr = now.getFullYear() + "-" + pad2(now.getMonth() + 1) + "-" + pad2(now.getDate());
      el("date-select").innerHTML = dates.slice().reverse().map(function(d) {
        return "<option value='" + d + "'>" + d + "</option>";
      }).join("");
      el("date-select").value = dates.indexOf(todayStr) >= 0 ? todayStr : dates[dates.length - 1];
      return true;
    } catch (err) {
      showAlert("Не удалось загрузить список дат: " + err.message);
      return false;
    }
  }

  // --- Events ------------------------------------------------------------------------
  function bindEvents() {
    var cv = el("timeline");
    el("date-select").addEventListener("change", loadTimeline);
    el("store-select").addEventListener("change", loadTimeline);
    el("gap-threshold").addEventListener("change", renderGaps);
    el("gap-sort").addEventListener("change", renderGaps);
    el("player-close").addEventListener("click", stopPlayer);
    el("zoom-in").addEventListener("click", function() { zoomBy(0.7); });
    el("zoom-out").addEventListener("click", function() { zoomBy(1.4); });
    el("zoom-reset").addEventListener("click", function() { setView(0, MS_PER_DAY); });

    cv.addEventListener("wheel", function(e) {
      if (!state.dataLoaded) return;
      e.preventDefault();
      var rect = cv.getBoundingClientRect();
      var w = cv.clientWidth || 1;
      var v0 = state.view[0], v1 = state.view[1];
      var anchor = v0 + ((e.clientX - rect.left) / w) * (v1 - v0);
      zoomBy(e.deltaY > 0 ? 1.25 : 0.8, anchor);
    }, { passive: false });

    var drag = null;
    cv.addEventListener("mousedown", function(e) {
      drag = { startX: e.clientX, view: state.view.slice(), moved: false };
    });
    window.addEventListener("mousemove", function(e) {
      if (!drag) return;
      var dx = e.clientX - drag.startX;
      if (Math.abs(dx) > 4) drag.moved = true;
      if (!drag.moved) return;
      var w = cv.clientWidth || 1;
      var v0 = drag.view[0], v1 = drag.view[1];
      var dms = -dx * (v1 - v0) / w;
      setView(v0 + dms, v1 + dms);
      hideTooltip();
    });
    window.addEventListener("mouseup", function(e) {
      if (!drag) return;
      var wasClick = !drag.moved;
      drag = null;
      if (!wasClick) return;
      var rect = cv.getBoundingClientRect();
      var idx = findBarAt(e.clientX - rect.left, e.clientY - rect.top);
      if (idx >= 0 && state.dataLoaded) playSession(state.sessions[idx]);
    });
    cv.addEventListener("mousemove", function(e) {
      if (drag) return;
      if (!state.dataLoaded) return;
      updateTooltip(e);
    });
    cv.addEventListener("mouseleave", hideTooltip);
    cv.addEventListener("dblclick", function() { setView(0, MS_PER_DAY); });

    var resizeTimer = null;
    window.addEventListener("resize", function() {
      if (resizeTimer) clearTimeout(resizeTimer);
      resizeTimer = setTimeout(draw, 150);
    });
  }

  document.addEventListener("DOMContentLoaded", function() {
    bindEvents();
    var pending = 2;
    var okStores = false, okDates = false;
    loadStores().then(function(ok) { okStores = ok; if (--pending === 0) finishInit(); });
    loadDates().then(function(ok) { okDates = ok; if (--pending === 0) finishInit(); });
    function finishInit() {
      if (okStores && okDates) loadTimeline();
      else { el("status-text").textContent = ""; el("loading").style.display = "none"; }
    }
  });
})();
</script>
</body>
</html>
"""


def render_page() -> str:
    """HTML страницы /vad (регистрация маршрута — в api.py, guarded include)."""
    return VAD_PAGE_HTML
