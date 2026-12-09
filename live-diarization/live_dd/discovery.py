"""live_dd.discovery — S3-дискривер ВСЕХ магазинов + S3-ревизия.

Контур (ТЗ): Kafka (быстрый путь, audio_chunk_saved) -> строка
vad_sessions (origin='kafka'); источник ПРАВДЫ — листинг S3 `audio-sessions`
(read-only):
  * discovery_poll (каждые LIVE_DISCOVERY_POLL_SEC) — текущий день
    (те же правила, что у проверенного daily-diarization);
  * reconcile (каждые S3_RECONCILE_INTERVAL_SECONDS) — последние
    LIVE_RECONCILE_DAYS дней; при старте — ВСЕ дни S3 (обработка
    существующих записей). Ревизия восстанавливает пропущенные
    Kafka-события (падения брокера/консумера), автоматически детектит
    НОВЫЕ магазины (нет фиксированного списка магазинов) и подхватывает
    сессии, о которых Kafka-событий не было.

Один проход `discover_day(day)`:
  1. листинг сессионных директорий дня `audio/<day8>-*` (CommonPrefixes,
     все магазины, ~16 страниц на день);
  2. новые сессии — индекс vad_sessions (state='listed', чанки 1..N);
  3. «зрелые» сессии — state='closed' + спул + планирование
     (planner.plan_closed_vad) СТРОГО в хронологическом порядке
     (timestamp из ID, НЕ S3-время загрузки).

Правило зрелости (закрытия VAD-сессии):
  * день в прошлом (day < сегодня в LIVE_TIMEZONE) — все сессии закрыты;
  * текущий день: закрыта, если (а) у того же магазина появилась сессия
    с БОЛЬШИМ wall_start (по ID) — клиент открыл новую VAD-сессию;
    или (б) now - wall_start > LIVE_LATEST_CLOSE_MS (120 c от старта —
    сессии ~30 с, загрузка чанков быстрая).
  Чанки должны быть непрерывными 1..N — иначе сессия ждёт следующего
  опроса (upload ещё идёт). На прошлом дне разрыв = corrupt сразу
  (ждать нечего); на текущем — до LIVE_CORRUPT_GRACE_MS (300 c), потом
  corrupt (сессия исключается, фиксируется event).

Один физический микрофон на магазин: mic из ID — состояние приложения
(вакалов_артем / Подтвердите личность! / ...), не отдельный поток;
переходы фиксирует planner (state_log + event).

Идемпотентно: PK (store, day, vad_sid); спул — verify() по sha256;
планирование — только при переходе listed -> closed.
"""
from __future__ import annotations

import logging
import time
from typing import Dict, List, Optional

from .config import Config
from .db import DB
from .planner import plan_closed_vad
from .sidutil import sid_day, sid_mic, sid_start_ms, sid_store
from .spool import spool_session

log = logging.getLogger("ld.discovery")


def _today(tz) -> str:
    from .config import today_day
    return today_day(tz)


def _chunks_contiguous(chunks: List[dict]) -> bool:
    """Чанки ровно 1..N (без пропусков и дублей)."""
    if not chunks:
        return False
    ids = [int(c["chunk_id"]) for c in chunks]
    return ids == list(range(1, len(ids) + 1))


def _ensure_listed(db: DB, s3, cfg: Config, store: str, day: str,
                   sid: str) -> None:
    """Новая сессия -> строка vad_sessions (state='listed')."""
    chunks = s3.list_session_chunks(sid)
    wall_start = sid_start_ms(sid)
    db.tx(
        f"""INSERT INTO {db.s}.vad_sessions
             (store_id, day, vad_sid, mic, wall_start_ms, dur_ms, n_chunks,
              total_pcm_bytes, chunks_json, state)
             VALUES (%s,%s,%s,%s,%s,0,0,0,%s,'listed')
             ON CONFLICT (store_id, day, vad_sid) DO NOTHING""",
        (store, day, sid, sid_mic(sid), wall_start,
         _json_chunks(chunks)))


def _json_chunks(chunks: List[dict]) -> str:
    import json
    return json.dumps(
        [{"chunk_id": int(c["chunk_id"]), "s3_key": c["s3_key"],
          "size_bytes": int(c["size_bytes"])} for c in chunks],
        ensure_ascii=False)


def _is_mature(db: DB, cfg: Config, store: str, day: str, sid: str,
               wall_start: int, now_ms: int, past_day: bool) -> bool:
    if past_day:
        return True
    if now_ms - wall_start > cfg.latest_close_ms:
        return True
    r = db.fetch_one(
        f"""SELECT 1 FROM {db.s}.vad_sessions
            WHERE store_id=%s AND day=%s AND wall_start_ms > %s
              AND vad_sid <> %s LIMIT 1""",
        (store, day, wall_start, sid))
    return r is not None


def discover_day(s3, db: DB, cfg: Config, day: str,
                 now_ms: Optional[int] = None) -> dict:
    """Один проход дискривера для дня `day` (все магазины или
    cfg.target_store). Возвращает счётчики прохода."""
    from .spool import day8_of
    day8 = day8_of(day)
    now_ms = now_ms if now_ms is not None else int(time.time() * 1000)
    past_day = day < _today(cfg.tz)

    dirs = s3.list_day_session_dirs(day8)
    stats = {"dirs": len(dirs), "new_listed": 0, "closed": 0,
             "planned": 0, "corrupt": 0, "errors": 0}

    mature: List[dict] = []
    for d in dirs:
        sid = d.rstrip("/").rsplit("/", 1)[-1]
        store = sid_store(sid)
        if cfg.target_store and store != cfg.target_store:
            continue
        try:
            wall_start = sid_start_ms(sid)
            row = db.fetch_one(
                f"SELECT state, created_at FROM {db.s}.vad_sessions "
                f"WHERE store_id=%s AND day=%s AND vad_sid=%s",
                (store, day, sid))
            if row is None:
                _ensure_listed(db, s3, cfg, store, day, sid)
                stats["new_listed"] += 1
                row = db.fetch_one(
                    f"SELECT state, created_at FROM {db.s}.vad_sessions "
                    f"WHERE store_id=%s AND day=%s AND vad_sid=%s",
                    (store, day, sid))
            if row is None or row["state"] == "closed":
                continue
            if row["state"] == "corrupt":
                continue
            if not _is_mature(db, cfg, store, day, sid, wall_start,
                              now_ms, past_day):
                continue
            # зрелая: финальный листинг чанков + непрерывность
            chunks = s3.list_session_chunks(sid)
            if not _chunks_contiguous(chunks):
                # upload ещё идёт (текущий день) — ждём; прошлый день —
                # corrupt сразу (ждать нечего)
                created_ms = int(row["created_at"].timestamp() * 1000) \
                    if row.get("created_at") else now_ms
                if past_day or now_ms - created_ms > cfg.corrupt_grace_ms:
                    db.tx(
                        f"UPDATE {db.s}.vad_sessions SET state='corrupt', "
                        f"updated_at=now() WHERE store_id=%s AND day=%s "
                        f"AND vad_sid=%s AND state='listed'",
                        (store, day, sid))
                    db.event("vad_corrupt", store, day, vad_sid=sid,
                             reason="чанки не 1..N", n_chunks=len(chunks))
                    stats["corrupt"] += 1
                continue
            mature.append({"sid": sid, "store": store,
                           "wall_start": wall_start, "chunks": chunks})
        except Exception as e:  # noqa: BLE001 — одна сессия не роняет день
            stats["errors"] += 1
            db.event("discovery_error", store, day, vad_sid=sid,
                     error=str(e)[:500])
            log.warning("discovery: %s: %s", sid, e)

    # планирование СТРОГО по хронологии (timestamp из ID)
    for m in sorted(mature, key=lambda x: (x["store"], x["wall_start"],
                                           x["sid"])):
        try:
            meta = spool_session(cfg, s3, m["store"], day, m["sid"],
                                 m["chunks"])
            # Данные для планировщика. state ОСТАЁТСЯ 'listed': state='closed'
            # (плюс session_seq) пишет ТОЛЬКО upsert в конце plan_closed_vad.
            # Иначе last_planned_vad() вернёт текущую же сессию как prev и
            # планирование упадёт с «не по хронологии» (найдено 2026-12-05).
            db.tx(
                f"""UPDATE {db.s}.vad_sessions SET
                          session_seq=NULL, dur_ms=%s, n_chunks=%s,
                          total_pcm_bytes=%s, pcm_sha256=%s,
                          chunks_json=%s, updated_at=now()
                    WHERE store_id=%s AND day=%s AND vad_sid=%s""",
                (meta["dur_ms"], meta["n_chunks"],
                 meta["total_pcm_bytes"], meta["pcm_sha256"],
                 _json_chunks(m["chunks"]),
                 m["store"], day, m["sid"]))
            plan_closed_vad(db, cfg, m["store"], day, {
                "sid": m["sid"],
                "start_ms": meta["wall_start_ms"],
                "dur_ms": meta["dur_ms"],
                "n_chunks": meta["n_chunks"],
                "total_pcm_bytes": meta["total_pcm_bytes"],
                "chunks": m["chunks"],
                "mic": sid_mic(m["sid"]),
            })
            stats["closed"] += 1
            stats["planned"] += 1
        except Exception as e:  # noqa: BLE001
            stats["errors"] += 1
            db.event("plan_error", m["store"], day, vad_sid=m["sid"],
                     error=str(e)[:500])
            log.error("discovery: планирование %s: %s", m["sid"], e)

    if stats["new_listed"] or stats["closed"] or stats["corrupt"]:
        log.info("discovery %s: dirs=%d new=%d closed=%d planned=%d "
                 "corrupt=%d errors=%d", day, stats["dirs"],
                 stats["new_listed"], stats["closed"], stats["planned"],
                 stats["corrupt"], stats["errors"])
    return stats


def _recent_days(cfg: Config, now_ms: Optional[int] = None) -> List[str]:
    """Текущий день + (reconcile_days-1) предыдущих (LIVE_TIMEZONE)."""
    from datetime import timedelta
    from .config import now_in, today_day
    today = today_day(cfg.tz)
    d0 = __import__("datetime").datetime.strptime(today, "%Y-%m-%d")
    return [(d0 - timedelta(days=i)).strftime("%Y-%m-%d")
            for i in range(cfg.reconcile_days)]


def reconcile(s3, db: DB, cfg: Config, all_days: bool = False,
              now_ms: Optional[int] = None) -> dict:
    """S3-ревизия — ИСТОЧНИК ПРАВДЫ (safety-net для Kafka).

    all_days=True  (при старте): полная инвентаризация S3 — ВСЕ дни и
      ВСЕ магазины: обработка существующих записей, авто-детект новых
      магазинов, восстановление сессий без Kafka-событий.
    all_days=False (периодически, S3_RECONCILE_INTERVAL_SECONDS):
      последние cfg.reconcile_days дней.

    Идемпотентно: PK (store, day, vad_sid), spuul-verify по sha256,
    планирование только при listed -> closed, reuse по identity.
    Ошибка одного дня не останавливает остальные (per-day try/except).
    """
    t0 = time.monotonic()
    if all_days:
        days = sorted({sid_day(d.rstrip("/").rsplit("/", 1)[-1])
                       for d in s3.list_all_session_dirs()})
    else:
        days = _recent_days(cfg, now_ms)
    stats: Dict[str, int] = {"days": len(days), "dirs": 0, "new_listed": 0,
                             "closed": 0, "planned": 0, "corrupt": 0,
                             "errors": 0}
    for day in days:
        try:
            st = discover_day(s3, db, cfg, day, now_ms)
            for k in ("dirs", "new_listed", "closed", "planned",
                      "corrupt", "errors"):
                stats[k] += st.get(k, 0)
        except Exception as e:  # noqa: BLE001 — один день не роняет ревизию
            stats["errors"] += 1
            db.event("reconcile_error", None, day, error=str(e)[:500])
            log.warning("reconcile %s: %s", day, e)
    stats["wall_s"] = round(time.monotonic() - t0, 1)
    try:
        db.event("reconcile_done", None, None, all_days=all_days,
                 days=stats["days"], new_listed=stats["new_listed"],
                 closed=stats["closed"], planned=stats["planned"],
                 corrupt=stats["corrupt"], errors=stats["errors"],
                 wall_s=stats["wall_s"])
    except Exception:  # noqa: BLE001
        pass
    log.info("reconcile all_days=%s: days=%d dirs=%d new=%d closed=%d "
             "planned=%d corrupt=%d errors=%d (%.1fs)",
             all_days, stats["days"], stats["dirs"], stats["new_listed"],
             stats["closed"], stats["planned"], stats["corrupt"],
             stats["errors"], stats["wall_s"])
    return stats
