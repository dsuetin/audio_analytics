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
     (planner.plan_closed_vad) СТРОГО в хронологическом порядке ВНУТРИ
     магазина; магазины планируются ПАРАЛЛЕЛЬНО
     (LIVE_DISCOVERY_STORE_WORKERS потоков, регрессия 2026-12-09:
     серийный проход 20k сессий = ~30 ч). Снимок состояний дня —
     ОДИН SELECT; по-сессионных S3-листингов в скане нет (чанки
     листуются на планировочном этапе).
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
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, List, Optional, Set, Tuple

from botocore.exceptions import ClientError

from .config import Config
from .db import DB
from .planner import plan_closed_vad
from .sidutil import sid_day, sid_mic, sid_start_ms, sid_store
from .spool import spool_session
from .store_assignment import TEST_STORES

log = logging.getLogger("ld.discovery")

# Долгоживущий пул потоков планирования (один на процесс).
# Регрессия 2026-12-09: прежний ThreadPoolExecutor СОЗДАВАЛСЯ НА КАЖДЫЙ
# проход discover_day (каждые 30 с для живого дня) — новые потоки = новые
# thread-local DB-соединения; при дефекте кэша conn() (ping() не
# существует в psycopg2 2.9) каждый проход добавлял сотни соединений,
# истощив ephemeral-порты (EADDRNOTAVAIL, crash-loop). Потоки пула живут
# на всё время процесса — соединение каждого создаётся один раз.
_PLAN_POOL: Optional[ThreadPoolExecutor] = None
_PLAN_POOL_SIZE: int = 0
_PLAN_POOL_LOCK = threading.Lock()


def _plan_pool(n_workers: int) -> ThreadPoolExecutor:
    """Ленивый долгоживущий пул (lazy singleton). Размер фиксируется
    первым вызовом (cfg в процессе неизменен); при расхождении —
    предупреждение и переиспользование существующего."""
    global _PLAN_POOL, _PLAN_POOL_SIZE
    with _PLAN_POOL_LOCK:
        if _PLAN_POOL is None:
            _PLAN_POOL = ThreadPoolExecutor(max_workers=n_workers,
                                            thread_name_prefix="plan-store")
            _PLAN_POOL_SIZE = n_workers
            return _PLAN_POOL
        if _PLAN_POOL_SIZE != n_workers:
            log.warning("plan-pool: запрошен размер %d, есть %d — "
                        "использую существующий", n_workers,
                        _PLAN_POOL_SIZE)
        return _PLAN_POOL


def _today(tz) -> str:
    from .config import today_day
    return today_day(tz)


def _chunks_contiguous(chunks: List[dict]) -> bool:
    """Чанки ровно 1..N (без пропусков и дублей)."""
    if not chunks:
        return False
    ids = [int(c["chunk_id"]) for c in chunks]
    return ids == list(range(1, len(ids) + 1))


def _is_audio_gone(e: Exception) -> bool:
    """S3-объект(ы) удалены retention (NoSuchKey при GET). Терминальная
    ошибка: повторных попыток нет смысла — объект не вернётся.
    Регрессия 2026-12-09: 16 177 plan_error (все 11-30) — сессии
    пере-спуливались вечно после стирания аудио."""
    if isinstance(e, ClientError):
        code = (e.response or {}).get("Error", {}).get("Code", "")
        return code in ("NoSuchKey", "NoSuchEntity", "NotFound")
    return False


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


def _is_mature_inmem(wall_start: int, now_ms: int, cfg: Config,
                     store: str, max_wall: Dict[str, int],
                     past_day: bool) -> bool:
    """Зрелость БЕЗ запроса в БД (снимок дня уже в памяти): прошлый
    день — все; текущий — (a) старее LIVE_LATEST_CLOSE_MS от старта
    или (b) у того же магазина есть сессия с БОЛЬШИМ wall_start
    (max_wall — максимум по снимку дня)."""
    if past_day:
        return True
    if now_ms - wall_start > cfg.latest_close_ms:
        return True
    mw = max_wall.get(store)
    return mw is not None and mw > wall_start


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
             "planned": 0, "corrupt": 0, "missing": 0, "errors": 0,
             "skipped_test": 0}

    # --- снимок состояний дня: ОДИН запрос вместо N (регрессия
    # 2026-12-09: 20k-сессийный день = 20k отдельных SELECT + 20k
    # S3-листингов чанков ДО ПЕРВОГО спула — скан 2-4 ч, спул ещё 10+ ч)
    state_by_sid: Dict[Tuple[str, str], dict] = {}
    max_wall: Dict[str, int] = {}
    for r in db.fetch(
            f"SELECT store_id, vad_sid, state, created_at, wall_start_ms "
            f"FROM {db.s}.vad_sessions WHERE day=%s", (day,)):
        state_by_sid[(r["store_id"], r["vad_sid"])] = r
        sw = max_wall.get(r["store_id"])
        if sw is None or int(r["wall_start_ms"]) > sw:
            max_wall[r["store_id"]] = int(r["wall_start_ms"])

    mature: List[dict] = []
    for d in dirs:
        sid = d.rstrip("/").rsplit("/", 1)[-1]
        store = sid_store(sid)
        if store in TEST_STORES:
            # Тестовые стенды (main_store/first_store/test_PC/test_store)
            # — НЕ индексируются (решение 2026-12-13): один физический
            # микрофон / состояние приложения, не магазин.
            stats["skipped_test"] += 1
            continue
        if cfg.target_store and store != cfg.target_store:
            continue
        try:
            wall_start = sid_start_ms(sid)
            row = state_by_sid.get((store, sid))
            if row is None:
                # новая сессия -> индекс (state='listed')
                _ensure_listed(db, s3, cfg, store, day, sid)
                stats["new_listed"] += 1
                row = db.fetch_one(
                    f"SELECT state, created_at FROM {db.s}.vad_sessions "
                    f"WHERE store_id=%s AND day=%s AND vad_sid=%s",
                    (store, day, sid))
                if row is not None:
                    state_by_sid[(store, sid)] = row
                    if wall_start > max_wall.get(store, -1):
                        max_wall[store] = wall_start
            # listed — единственное рабочее состояние; closed/corrupt/
            # missing — терминальные (missing: аудио стёрто retention,
            # retry бесконечен — регрессия 2026-12-09)
            if row is None or row["state"] in ("closed", "corrupt",
                                               "missing"):
                continue
            if not _is_mature_inmem(wall_start, now_ms, cfg, store,
                                    max_wall, past_day):
                continue
            # зрелая. Листинг чанков + проверка непрерывности — на
            # планировочном этапе (S3-вызов только там, где он реально
            # нужен: спул); скан не делает по-сессионных S3-вызовов.
            mature.append({"sid": sid, "store": store,
                           "wall_start": wall_start,
                           "created_at": row.get("created_at")})
        except Exception as e:  # noqa: BLE001 — одна сессия не роняет день
            stats["errors"] += 1
            db.event("discovery_error", store, day, vad_sid=sid,
                     error=str(e)[:500])
            log.warning("discovery: %s: %s", sid, e)

    # --- планирование: СТРОГО по хронологии ВНУТРИ магазина, ПАРАЛЛЕЛЬНО
    # по магазинам (регрессия 2026-12-09: серийный проход 20k сессий =
    # ~30 ч). Хронология планировщика — на уровне (store, day):
    # last_planned_vad() ищется по тому же магазину, поэтому сессии
    # разных магазинов независимы и планируются разными потоками;
    # внутри магазина порядок (wall_start, vad_sid) сохраняется.
    by_store: Dict[str, List[dict]] = {}
    for m in mature:
        by_store.setdefault(m["store"], []).append(m)
    for lst in by_store.values():
        lst.sort(key=lambda x: (x["wall_start"], x["sid"]))

    def _plan_store(store: str, lst: List[dict]) -> Dict[str, int]:
        per: Dict[str, int] = {"closed": 0, "planned": 0, "corrupt": 0,
                               "missing": 0, "errors": 0}
        for m in lst:
            sid = m["sid"]
            try:
                # финальный листинг чанков + непрерывность 1..N
                chunks = s3.list_session_chunks(sid)
                if not _chunks_contiguous(chunks):
                    # upload ещё идёт (текущий день) — ждём; прошлый
                    # день — corrupt сразу (ждать нечего)
                    created_ms = int(m["created_at"].timestamp() * 1000) \
                        if m.get("created_at") else now_ms
                    if past_day or now_ms - created_ms \
                            > cfg.corrupt_grace_ms:
                        db.tx(
                            f"UPDATE {db.s}.vad_sessions "
                            f"SET state='corrupt', updated_at=now() "
                            f"WHERE store_id=%s AND day=%s AND vad_sid=%s "
                            f"AND state='listed'", (store, day, sid))
                        db.event("vad_corrupt", store, day, vad_sid=sid,
                                 reason="чанки не 1..N",
                                 n_chunks=len(chunks))
                        per["corrupt"] += 1
                    continue
                meta = spool_session(cfg, s3, store, day, sid, chunks)
                # Данные для планировщика. state ОСТАЁТСЯ 'listed':
                # state='closed' (плюс session_seq) пишет ТОЛЬКО upsert
                # в конце plan_closed_vad. Иначе last_planned_vad()
                # вернёт текущую же сессию как prev и планирование
                # упадёт с «не по хронологии» (найдено 2026-12-05).
                db.tx(
                    f"""UPDATE {db.s}.vad_sessions SET
                              session_seq=NULL, dur_ms=%s, n_chunks=%s,
                              total_pcm_bytes=%s, pcm_sha256=%s,
                              chunks_json=%s, updated_at=now()
                        WHERE store_id=%s AND day=%s AND vad_sid=%s""",
                    (meta["dur_ms"], meta["n_chunks"],
                     meta["total_pcm_bytes"], meta["pcm_sha256"],
                     _json_chunks(chunks), store, day, sid))
                plan_closed_vad(db, cfg, store, day, {
                    "sid": sid,
                    "start_ms": meta["wall_start_ms"],
                    "dur_ms": meta["dur_ms"],
                    "n_chunks": meta["n_chunks"],
                    "total_pcm_bytes": meta["total_pcm_bytes"],
                    "chunks": chunks,
                    "mic": sid_mic(sid),
                })
                per["closed"] += 1
                per["planned"] += 1
            except Exception as e:  # noqa: BLE001
                if _is_audio_gone(e):
                    # Аудио стёрто retention (NoSuchKey при спуле) —
                    # ТЕРМИНАЛЬНО: отмечаем 'missing' один раз, событие
                    # — одно, retry больше нет (регрессия 2026-12-09).
                    db.tx(
                        f"UPDATE {db.s}.vad_sessions SET state='missing', "
                        f"updated_at=now() WHERE store_id=%s AND day=%s "
                        f"AND vad_sid=%s AND state='listed'",
                        (store, day, sid))
                    db.event("vad_missing", store, day, vad_sid=sid,
                             reason="S3-объекты удалены (NoSuchKey)")
                    per["missing"] += 1
                    log.warning("discovery: %s: S3-аудио удалено "
                                "retention (missing, без retry)", sid)
                    continue
                per["errors"] += 1
                db.event("plan_error", store, day, vad_sid=sid,
                         error=str(e)[:500])
                log.error("discovery: планирование %s: %s", sid, e)
        return per

    n_workers = max(1, min(int(cfg.discovery_store_workers),
                           len(by_store)))
    if n_workers <= 1:
        for store, lst in by_store.items():
            per = _plan_store(store, lst)
            for k in per:
                stats[k] += per[k]
    else:
        log.info("discovery %s: параллельное планирование: "
                 "stores=%d workers=%d sessions=%d", day, len(by_store),
                 n_workers, len(mature))
        ex = _plan_pool(n_workers)  # долгоживущий (без создания на проход)
        futs = [ex.submit(_plan_store, st, lst)
                for st, lst in by_store.items()]
        for f in futs:
            per = f.result()
            for k in per:
                stats[k] += per[k]

    # --- приборка «призраков» (только прошлые дни) ---
    # Строки 'listed', чьих сессионных директорий НЕТ в листинге S3
    # (retention стёрл день/сессии): discover_day их больше никогда не
    # увидит (итерация по S3) — без приборки висят 'listed' вечно
    # (регрессия 2026-12-09: ~16k строк 11-30). Терминальное состояние
    # 'missing' + ОДНО событие на день (не на строку).
    if past_day:
        seen = {d.rstrip("/").rsplit("/", 1)[-1] for d in dirs}
        rows = db.fetch(
            f"SELECT vad_sid FROM {db.s}.vad_sessions "
            f"WHERE day=%s AND state='listed'", (day,))
        miss = [r["vad_sid"] for r in rows if r["vad_sid"] not in seen]
        for i in range(0, len(miss), 500):
            part = miss[i:i + 500]
            db.tx(
                f"UPDATE {db.s}.vad_sessions SET state='missing', "
                f"updated_at=now() WHERE day=%s AND state='listed' "
                f"AND vad_sid=ANY(%s)", (day, part))
        if miss:
            db.event("vad_missing_bulk", None, day, n_missing=len(miss),
                     reason="сессионные директории отсутствуют в S3 "
                            "(удалены retention)")
            log.warning("discovery %s: %d сессий без S3-аудио -> missing",
                        day, len(miss))
            stats["missing"] += len(miss)

    if stats["new_listed"] or stats["closed"] or stats["corrupt"] \
            or stats["missing"] or stats["skipped_test"]:
        log.info("discovery %s: dirs=%d new=%d closed=%d planned=%d "
                 "corrupt=%d missing=%d errors=%d test_stores=%d",
                 day, stats["dirs"], stats["new_listed"], stats["closed"],
                 stats["planned"], stats["corrupt"], stats["missing"],
                 stats["errors"], stats["skipped_test"])
    return stats


# Атомарный claim дня (регрессия 2026-12-09): один день обрабатывает
# ТОЛЬКО один поток — переход listed->closed в plan_closed_vad не
# атомарен, двойное планирование одного дня дублировало бы вставки в
# sessions/blocks/minutes. Поток «владеет» днём на время discover_day
# (try/finally).
_CLAIM_LOCK = threading.Lock()


def _claim(busy: Optional[Set[str]], day: str) -> bool:
    """Забрать день в работу. False — день уже занят другим потоком."""
    if busy is None:
        return True
    with _CLAIM_LOCK:
        if day in busy:
            return False
        busy.add(day)
        return True


def _release(busy: Optional[Set[str]], day: str) -> None:
    if busy is None:
        return
    with _CLAIM_LOCK:
        busy.discard(day)


def _priority_floor_day(cfg: Config, today: Optional[str] = None) -> str | None:
    """(Задача 2026-12-09) Нижняя грань дней для ревизии/планирования:
    min(живой день, LIVE_PRIORITY_DAY). Дни старше грани не ревизуются и
    не планируются: backfill за них НЕ конкурирует за ресурсы, пока у
    целевых дней (live + priority) есть очередь. Уже накопленные задачи
    старых дней остаются в очередях, но claim их не берёт (уровень 2
    в ORDER BY). None — без ограничения (LIVE_PRIORITY_DAY не задан).
    today передаётся для детерминированных тестов."""
    if not cfg.live_priority_day:
        return None
    t = today or _today(cfg.tz)
    return min(t, cfg.live_priority_day)


def _recent_days(cfg: Config, now_ms: Optional[int] = None) -> List[str]:
    """Текущий день + (reconcile_days-1) предыдущих (LIVE_TIMEZONE)."""
    from datetime import timedelta
    from .config import now_in, today_day
    today = today_day(cfg.tz)
    d0 = __import__("datetime").datetime.strptime(today, "%Y-%m-%d")
    return [(d0 - timedelta(days=i)).strftime("%Y-%m-%d")
            for i in range(cfg.reconcile_days)]


def reconcile(s3, db: DB, cfg: Config, all_days: bool = False,
              now_ms: Optional[int] = None, reverse: bool = False,
              skip_days: Optional[Set[str]] = None,
              skip_live_day: bool = False,
              busy: Optional[Set[str]] = None) -> dict:
    """S3-ревизия — ИСТОЧНИК ПРАВДЫ (safety-net для Kafka).

    all_days=True  (startup catch-up): полная инвентаризация S3 — ВСЕ
      дни и ВСЕ магазины: обработка существующих записей, авто-детект
      новых магазинов, восстановление сессий без Kafka-событий.
    all_days=False (периодически, S3_RECONCILE_INTERVAL_SECONDS):
      последние cfg.reconcile_days дней.
    reverse=True: дни ОБРАТНО в хронологии (новые -> старые): retention
      S3 стирает аудио от старых дней к новым, поэтому сначала спуливаем
      (защищаем локальным кэшем) самые новые (регрессия 2026-12-09:
      блокирующая хронологическая ревизия 30+ ч не дошла до 12-07/12-08,
      пока retention стёр 11-30/12-01).
    skip_live_day: пропускать дни >= сегодня (определяется НА КАЖДЫЙ
      день — перекат даты в долгой ревизии учтён): сегодняшний день
      владеет основной цикл (discover_day per-poll + finalize_poll).
    skip_days: дни, которые НЕ ревизуются (явный список).
    busy: общий set (пересечение потоков) — АТОМАРНЫЙ claim: на время
      discover_day(day) день помечается как занят (try/finally), занятый
      день ПРОПУСКАЕТСЯ (его обрабатывает другой поток: catch-up,
      периодическая ревизия, основной цикл). Двойное планирование
      одного дня небезопасно (переход listed->closed не атомарен).

    Идемпотентно: PK (store, day, vad_sid), spuul-verify по sha256,
    планирование только при listed -> closed, reuse по identity.
    Ошибка одного дня не останавливает остальные (per-day try/except).
    """
    t0 = time.monotonic()
    if all_days:
        days = sorted({sid_day(d.rstrip("/").rsplit("/", 1)[-1])
                       for d in s3.list_all_session_dirs()})
        if reverse:
            days = list(reversed(days))
    else:
        days = _recent_days(cfg, now_ms)
    # (Задача 2026-12-09) дни старше min(live, LIVE_PRIORITY_DAY)
    # не ревизуются и не планируются (03–07.12 не ставят новые задачи)
    floor = _priority_floor_day(cfg)
    if floor:
        days = [d for d in days if d >= floor]
    if skip_days:
        days = [d for d in days if d not in skip_days]
    stats: Dict[str, int] = {"days": 0, "dirs": 0, "new_listed": 0,
                             "closed": 0, "planned": 0, "corrupt": 0,
                             "missing": 0, "errors": 0, "skipped_busy": 0}
    for day in days:
        if skip_live_day and day >= _today(cfg.tz):
            continue
        if not _claim(busy, day):
            stats["skipped_busy"] += 1
            log.debug("reconcile %s: занят другим потоком — пропуск", day)
            continue
        stats["days"] += 1
        try:
            st = discover_day(s3, db, cfg, day, now_ms)
            for k in ("dirs", "new_listed", "closed", "planned",
                      "corrupt", "missing", "errors"):
                stats[k] += st.get(k, 0)
        except Exception as e:  # noqa: BLE001 — один день не роняет ревизию
            stats["errors"] += 1
            db.event("reconcile_error", None, day, error=str(e)[:500])
            log.warning("reconcile %s: %s", day, e)
        finally:
            _release(busy, day)
    stats["wall_s"] = round(time.monotonic() - t0, 1)
    try:
        db.event("reconcile_done", None, None, all_days=all_days,
                 days=stats["days"], new_listed=stats["new_listed"],
                 closed=stats["closed"], planned=stats["planned"],
                 corrupt=stats["corrupt"], missing=stats["missing"],
                 errors=stats["errors"], wall_s=stats["wall_s"])
    except Exception:  # noqa: BLE001
        pass
    log.info("reconcile all_days=%s: days=%d dirs=%d new=%d closed=%d "
             "planned=%d corrupt=%d errors=%d (%.1fs)",
             all_days, stats["days"], stats["dirs"], stats["new_listed"],
             stats["closed"], stats["planned"], stats["corrupt"],
             stats["errors"], stats["wall_s"])
    return stats
