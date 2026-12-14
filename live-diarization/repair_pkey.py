#!/usr/bin/env python3
"""Одноразовый ремонт минут, повреждённых гонкой 2026-12-09
(minutes_pkey: finalize_poll close_block <-> catch-up _sync_open_block_
minutes). ЗАПУСКАТЬ ТОЛЬКО С ОСТАНОВЛЕННЫМ live-diarization.

Скоп повреждения (дефинитивный аудит, сервис заморожен 10:46 UTC):
  * 34 ЗАКРЫТЫХ блока (12-03 x14, 12-04 x1, 12-07 x15, 12-08 x4):
    VAD-сессии есть в blocks.vad_sids, но их fragments НИ В ОДНОЙ
    минуте — 30 с аудио выпадают из ASR-входа;
  * 2 OPEN-блока (Essentuki 12-04 s1b8, Novokubansk 12-08 s2b1):
    fragments существующих минут неполные + последняя полная минута
    отсутствует;
  * 6 sids в state='listed' (session_seq IS NULL), уже спланированных
    в блоки (4 в повреждённых, 2 — хвосты OK-блоков 12-04).

Ремонт:
  * каждый повреждённый блок — ВСЕ минуты пересобираются из ТЕКУЩЕГО
    содержания блока тем же кодом сервиса (build_fragments +
    block_sessions + chunk_sizes_by_sid);
  * planned-минута — защищённый upsert (тот же, что в close_block);
  * completed/failed-минута — проверка НАДМНОЖЕСТВА (новое ⊇ старое по
    sid+off+dur+s3_keys) и только тогда сброс в planned + q_asr
    pending (re-ASR); НЕ надмножество -> ABORT (ручное решение);
  * sids блока -> state='closed', session_seq (семантика
    plan_closed_vad);
  * закрытые блоки -> q_nemotron (ON CONFLICT DO NOTHING); блоки
    'merged' -> 'ready' (re-merge после re-ASR; вход Nemotron =
    blocks.vad_sids — он НЕ повреждён, пере-инференс не нужен);
  * OPEN-блоки — только полные минуты (partial-хвост строками НЕ
    является — создаётся при закрытии блока);
  * store_days починенных дней со status='finalized' -> 'active'
    (JSON построен по повреждённому word_map — требуется
    re-finalize);
  * событие repair_pkey в live.events (аудит).

Идемпотентность: повторный запуск — быстрый аудит повреждённых
закрытых блоков не находит ничего -> no-op (OPEN-список фиксированный:
минуты совпадают -> kept, sids уже closed -> 0 исправлений).

v4 (2026-12-09) - два исправления после того, как run v3 САМ повредил
3 первых минуты следующих блоков (s6b2 m32 / s9b2 m25 / s7b5 m183,
залил в них свой partial-хвост: minutes pkey = (store,day,ses,min),
без block_seq):
  * CLAMP: rebuild пишется ТОЛЬКО в [minute_lo, minute_hi] блока.
    Если len(frags) > n_minutes (расширенная/граничная сессия - dur
    вырос после close), хвост НЕ пишется: он принадлежит следующему
    блоку, а не этому (событие repair_pkey_overflow_clamped).
  * FOREIGN: минута, чьё содержимое содержит sids, отсутствующие в
    blocks.vad_sids ЭТОГО блока, - чужая перезапись (баг v3). Она
    заменяется корректным фрагментом rebuild БЕЗ проверки
    надмножества (старое содержимое - чужое, не подмножество нового).
"""
import sys
from collections import Counter

sys.path.insert(0, "/app")

from live_dd.config import from_env
from live_dd.db import DB
from live_dd import planner as P

# OPEN-блоки, затронутые гонкой (аудит 2026-12-09): 2 с повреждёнными
# минутами + 2 OK-хвоста, чьи sids застряли в state='listed'.
OPEN_BLOCKS = [
    ("г_Ессентуки_ул_Первомайская_85", "2026-12-04", 1, 8),
    ("г_Новокубанск_ул_Первомайская", "2026-12-08", 2, 1),
    ("main_store", "2026-12-04", 1, 7),
    ("г_Пятигорск_ул_Коллективная_26А", "2026-12-04", 4, 3),
]


def _sid_keys(frag: dict):
    """Множество входов ASR фрагмента: (sid, off, dur, s3_keys)."""
    return {
        (e["session_id"], int(e["sess_off_ms"]), int(e["dur_ms"]),
         tuple(e.get("s3_keys") or ()))
        for e in frag.get("sessions", [])
    }


def _ensure_q_asr_pending(db: DB, store: str, day: str, seq: int,
                          no: int) -> None:
    """Строка q_asr существует и в status='pending' (сброс terminal/
    stale; сервис остановлен — конкурентных claim нет)."""
    db.tx(
        f"""INSERT INTO {db.s}.q_asr
             (store_id, day, session_seq, minute_no)
             VALUES (%s,%s,%s,%s)
             ON CONFLICT (store_id, day, session_seq, minute_no)
             DO UPDATE SET status='pending', attempts=0, error=NULL,
                           claimed_at=NULL, next_retry_at=NULL,
                           finished_at=NULL""",
        (store, day, seq, no))


def _reset_minute_planned(db: DB, store: str, day: str, seq: int,
                          no: int, frag: dict, dur: int, partial: bool,
                          w0: int, w1: int) -> None:
    db.tx(
        f"""UPDATE {db.s}.minutes SET
              status='planned', n_words=NULL, words=NULL,
              model_version=NULL, identity=NULL, error=NULL,
              completed_at=NULL,
              fragments=%s::jsonb, duration_ms=%s, partial=%s,
              wall_start_ms=%s, wall_end_ms=%s, updated_at=now()
            WHERE store_id=%s AND day=%s AND session_seq=%s
              AND minute_no=%s""",
        (P._json(frag), dur, partial, w0, w1, store, day, seq, no))


def _write_planned(db: DB, store: str, day: str, seq: int, blk: int,
                   no: int, frag: dict, dur: int, partial: bool,
                   w0: int, w1: int) -> None:
    db.tx(
        f"""INSERT INTO {db.s}.minutes
              (store_id, day, session_seq, minute_no, block_seq,
               wall_start_ms, wall_end_ms, duration_ms, partial,
               fragments, status)
              VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'planned')
              ON CONFLICT (store_id, day, session_seq, minute_no)
              DO UPDATE SET fragments=EXCLUDED.fragments,
                            duration_ms=EXCLUDED.duration_ms,
                            partial=EXCLUDED.partial,
                            updated_at=now()
              WHERE minutes.status='planned'""",
        (store, day, seq, no, blk, w0, w1, dur, partial, P._json(frag)))


def repair_minute(db: DB, cfg, store: str, day: str, seq: int, blk: int,
                  no: int, frag: dict, block_sids: set) -> str:
    """Одна минута блока. Возвращает код действия (для отчёта).

    v4: block_sids — sids blocks.vad_sids ЭТОГО блока. Если содержимое
    минуты изменилось и содержит sids вне block_sids, это чужая
    перезапись (баг v3: rebuild предшественника залил свой partial-
    хвост в первую минуту следующего блока) -> force-замена корректным
    фрагментом rebuild БЕЗ проверки надмножества."""
    s = db.s
    dur = int(frag["end_local_ms"] - frag["start_local_ms"])
    partial = bool(frag.get("partial", False))
    w0 = int(frag["sessions"][0]["wall_start_ms"])
    w1 = int(frag["sessions"][-1]["wall_end_ms"])
    existing = db.fetch_one(
        f"SELECT status, fragments, duration_ms FROM {s}.minutes "
        f"WHERE store_id=%s AND day=%s AND session_seq=%s AND minute_no=%s",
        (store, day, seq, no))
    if existing is None:
        _write_planned(db, store, day, seq, blk, no, frag, dur, partial,
                       w0, w1)
        _ensure_q_asr_pending(db, store, day, seq, no)
        return "inserted"

    st = existing["status"]
    same = (existing["fragments"] == frag
            and int(existing["duration_ms"]) == dur)
    if same:
        if st == "planned":
            _ensure_q_asr_pending(db, store, day, seq, no)
            return "kept_planned"
        if st == "failed":
            # та же минутa, не успела в первый раз — retry
            _reset_minute_planned(db, store, day, seq, no, frag, dur,
                                  partial, w0, w1)
            _ensure_q_asr_pending(db, store, day, seq, no)
            return "reset_failed_same"
        # completed/active/done — содержимое совпадает, слова валидны
        return f"kept_{st}"

    # содержимое ИЗМЕНИЛОСЬ
    old_sids = {e["session_id"]
                for e in (existing["fragments"] or {}).get("sessions", [])}
    foreign = old_sids - block_sids
    if foreign:
        # v4: чужая перезапись (баг v3). Старое содержимое — не
        # подмножество rebuild (это sids ДРУГОГО блока), проверка
        # надмножества здесь не применима: заменяем на корректный
        # фрагмент этого блока.
        if st in ("completed", "failed"):
            _reset_minute_planned(db, store, day, seq, no, frag, dur,
                                  partial, w0, w1)
        else:
            _write_planned(db, store, day, seq, blk, no, frag, dur,
                           partial, w0, w1)
        _ensure_q_asr_pending(db, store, day, seq, no)
        db.event("repair_pkey_foreign_replace", store, day,
                 block=blk, session=seq, minute=no, old_status=st,
                 foreign_sids=[x[-13:] for x in sorted(foreign)])
        return "force_foreign"

    if st in ("completed", "failed"):
        if not _sid_keys(existing["fragments"]) <= _sid_keys(frag):
            raise SystemExit(
                f"ABORT: {store} {day} s{seq}b{blk} m{no}: новое "
                f"содержимое НЕ надмножество старого (status={st}) — "
                f"ручное решение")
        _reset_minute_planned(db, store, day, seq, no, frag, dur, partial,
                              w0, w1)
        _ensure_q_asr_pending(db, store, day, seq, no)
        return f"reset_{st}"
    if st == "planned":
        _write_planned(db, store, day, seq, blk, no, frag, dur, partial,
                       w0, w1)
        _ensure_q_asr_pending(db, store, day, seq, no)
        return "rewritten_planned"
    raise SystemExit(
        f"ABORT: {store} {day} s{seq}b{blk} m{no}: содержимое изменилось, "
        f"status={st} — ручное решение")


def repair_block(db: DB, cfg, store: str, day: str, seq: int, blk: int,
                 open_block: bool) -> None:
    s = db.s
    brow = db.fetch_one(
        f"SELECT * FROM {s}.blocks WHERE store_id=%s AND day=%s "
        f"AND session_seq=%s AND block_seq=%s", (store, day, seq, blk))
    if brow is None or bool(brow["open"]) != open_block:
        raise SystemExit(
            f"блок {store} {day} s{seq}b{blk}: не найден или open-состояние "
            f"изменилось — пересмотреть")
    sids = list(brow["vad_sids"])
    # Защита от двойной ASR: если sid блока уже есть в fragments минут
    # ДРУГОГО блока той же сессии, пересборка задублирует его аудио в
    # JSON. В данных 2026-12-09 таких случаев нет (проверено:
    # n_in_other_block=0 по всем 34 блокам), но ручное решение лучше
    # тихого дублирования.
    dups = db.fetch(
        f"""SELECT DISTINCT f->>'session_id' AS sid
             FROM {s}.minutes m
             CROSS JOIN LATERAL
                 jsonb_array_elements(m.fragments->'sessions') AS f
             WHERE m.store_id=%s AND m.day=%s AND m.session_seq=%s
               AND m.block_seq <> %s
               AND f->>'session_id' = ANY(%s::text[])""",
        (store, day, seq, int(brow["block_seq"]), sids))
    if dups:
        raise SystemExit(
            f"ABORT: {store} {day} s{seq}b{int(brow['block_seq'])}: "
            f"sids {sorted(d['sid'] for d in dups)} уже в fragments "
            f"другого блока — ручное решение")
    sessions = P.block_sessions(db, store, day, seq, int(brow["block_seq"]))
    csb = P.chunk_sizes_by_sid(db, store, day, sids)
    frags = P.build_fragments(sessions, cfg.frag_s, csb)
    frag_ms = cfg.frag_s * 1000
    n_full = int(brow["audio_ms"]) // frag_ms
    minute_lo = int(brow["minute_lo"])
    minute_hi = brow["minute_hi"]
    # v4 CLAMP: rebuild пишется только в [minute_lo, minute_hi] блока.
    # Баг v3: rebuild ЗАКРЫТОГО блока, чей vad_sids содержит расширенную
    # сессию (dur вырос после close), давал len(frags)=n_minutes+1 и
    # дописывал partial-хвост в ПЕРВУЮ минуту следующего блока (minutes
    # pkey без block_seq -> тихое затирание). Теперь хвост не пишется.
    bound = (int(minute_hi) - minute_lo + 1) if minute_hi is not None else None
    # открытый блок: строки — только полные минуты (хвост создаётся при
    # закрытии); закрытый: все, включая partial-хвост
    n_iter = n_full if open_block else len(frags)
    if n_iter > len(frags):
        raise SystemExit(
            f"{store} {day} s{seq}b{blk}: n_iter={n_iter} > frags={len(frags)}"
        )
    if (not open_block) and bound is not None:
        if len(frags) > bound:
            db.event("repair_pkey_overflow_clamped", store, day,
                     block=int(brow["block_seq"]), session=seq,
                     len_frags=len(frags), bound=bound,
                     note="расширенная/граничная сессия: хвост принадлежит "
                          "следующему блоку - не пишется в этот")
        if n_iter > bound:
            n_iter = bound
        if n_iter < bound:
            raise SystemExit(
                f"ABORT: {store} {day} s{seq}b{blk}: frags={len(frags)} "
                f"< bound={bound} - пересмотреть вручную")
    cnt = Counter()
    block_sids = set(sids)
    for i in range(n_iter):
        cnt[repair_minute(db, cfg, store, day, seq, int(brow["block_seq"]),
                          minute_lo + i, frags[i], block_sids)] += 1
    n_sid_fixed = 0
    for sid in sids:
        n_sid_fixed += db.tx_count(
            f"""UPDATE {s}.vad_sessions
                  SET state='closed', session_seq=%s, updated_at=now()
                WHERE store_id=%s AND day=%s AND vad_sid=%s
                  AND (state <> 'closed' OR session_seq IS DISTINCT FROM %s)""",
            (seq, store, day, sid, seq))
    if not open_block:
        P._enqueue_nem(db, store, day, seq, int(brow["block_seq"]))
        if brow["status"] == "merged":
            db.tx(
                f"""UPDATE {s}.blocks SET status='ready', updated_at=now()
                    WHERE store_id=%s AND day=%s AND session_seq=%s
                      AND block_seq=%s AND status='merged'""",
                (store, day, seq, int(brow["block_seq"])))
    db.event("repair_pkey", store, day,
             block=int(brow["block_seq"]), session=seq,
             minutes=dict(cnt), n_sids=len(sids),
             n_sid_state_fixed=n_sid_fixed, open_block=open_block)
    tag = "open " if open_block else ""
    print(f"{tag}repaired {store[:31]} {day} s{seq}b{int(brow['block_seq'])}: "
          f"{dict(cnt)} sids={len(sids)} sid_fixed={n_sid_fixed}")


def main() -> int:
    cfg = from_env()
    db = DB(cfg)
    s = db.s

    # --- 1) повреждённые ЗАКРЫТЫЕ блоки (быстрый set-based аудит) ---
    # ВАЖНО (баг первого прохода аудита, 2026-12-09): имя lateral-колонки
    # НЕ может совпадать с именем колонки CTE (m.sid) — PostgreSQL
    # разрешает «sid» ВНУТРИ подзапроса как m.sid, и условие NOT EXISTS
    # (m.sid = m.sid) всегда пусто -> ложный 0. Поэтому alias — b_sid.
    # Уровень — БЛОК (sid в vad_sids блока, но не в fragments минут
    # ЭТОГО блока): именно так аудит зафиксировал 34 блока / 39 sids.
    rows = db.fetch(f"""
        WITH in_minutes AS (
          SELECT DISTINCT m.store_id, m.day, m.session_seq, m.block_seq,
                 (ss->>'session_id') AS sid
          FROM {s}.minutes m
          CROSS JOIN LATERAL
               jsonb_array_elements(m.fragments->'sessions') AS ss
        )
        SELECT DISTINCT b.store_id, b.day, b.session_seq, b.block_seq
        FROM {s}.blocks b
        CROSS JOIN LATERAL jsonb_array_elements_text(b.vad_sids) AS b_sid
        WHERE b.open = false
          AND NOT EXISTS (
            SELECT 1 FROM in_minutes m
            WHERE m.store_id=b.store_id AND m.day=b.day
              AND m.session_seq=b.session_seq AND m.block_seq=b.block_seq
              AND m.sid=b_sid)
        ORDER BY b.day, b.store_id, b.session_seq, b.block_seq""")

    n_closed = len(rows)
    affected = set()
    for r in rows:
        repair_block(db, cfg, r["store_id"], r["day"],
                     int(r["session_seq"]), int(r["block_seq"]),
                     open_block=False)
        affected.add((r["store_id"], r["day"]))

    # --- 2) OPEN-блоки из аудита (минуты + sids) ---
    n_open = 0
    for store, day, seq, blk in OPEN_BLOCKS:
        repair_block(db, cfg, store, day, seq, blk, open_block=True)
        affected.add((store, day))
        n_open += 1

    # --- 3) finalized store_days повреждённых дней -> active ---
    n_fin_reset = 0
    for store, day in sorted(affected):
        n = db.tx_count(
            f"""UPDATE {s}.store_days SET status='active',
                        finalized_at=NULL, updated_at=now()
                WHERE store_id=%s AND day=%s AND status='finalized'""",
            (store, day))
        n_fin_reset += n
    if n_fin_reset:
        db.event("repair_pkey_store_days_reset", None, None,
                 n_days=n_fin_reset,
                 reason="JSON построен по повреждённому word_map")

    print(f"TOTAL: closed_blocks={n_closed} open_blocks={n_open} "
          f"store_days_finalized_reset={n_fin_reset}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
