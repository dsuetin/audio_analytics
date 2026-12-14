#!/usr/bin/env python3
"""Одноразовый фикс 13 VAD-сессий, назначенных в ДВА соседних блока
(гонка 2026-12-09, TOCTOU finalize_poll <-> catch-up: одна и та же
граничная сессия ЦЕЛИКОМ попала в vad_sids и fragments минут обоих
блоков — полные дубликации, unowned_ms=0).

Политика: владелец = ПОЗДНЕЙШИЙ блок (owner) — сессию оставляет;
loser (более ранний): sid выводится из vad_sids; audio_ms/
stream_end_ms -= dur; wall_end_ms = конец предшествующей сессии;
n_vad_sessions -= 1; n_minutes/minute_hi пересчитаны. Минуты loser —
тот же код сервиса (build_fragments): неизменённые не трогаются,
изменённые сбрасываются planned + q_asr pending; удалённая последняя
минута (когда n уменьшилось) — DELETE из minutes + q_asr (её слова
дублируются в owner-блоке — потерь нет). Если n_minutes уменьшилось —
все последующие блоки сессии сдвигаются на -1 (blocks.minute_lo/hi,
minutes.minute_no, q_asr.minute_no — двухфазно, без конфликта pkey).
Nemotron loser-блока невалидируется сам (_block_identity из vad_sids).
store_days 'finalized' -> 'active'. Один pair = одна транзакция.
Событие repair_dup_sid. Идемпотентно: повторный запуск -> skip.
ТОЛЬКО С ОСТАНОВЛЕННЫМ live-diarization.

sid НЕ захардкожен (колонка sid в dup_sums_full.out ошибочна — сбой
join аудита): выводится как единственное пересечение vad_sids пары.
Аудиты: /tmp/opencode/multi_assign.out, guard_audit.out, miss_where.out.
"""
import math
import sys

sys.path.insert(0, "/app")

from live_dd.config import from_env
from live_dd.db import DB
from live_dd import planner as P

# (store, day, session_seq, loser_blk, owner_blk) — 13 пар, аудит
# /tmp/opencode/multi_assign.out (2026-12-09, сервис заморожен).
PAIRS = [
    ("г_Армавир_ул_Советской_Армии_177", "2026-12-03", 1, 11, 12),
    ("г_Кисловодск_ул_40_лет_Октября_37", "2026-12-03", 1, 3, 4),
    ("г_Кисловодск_ул_40_лет_Октября_37", "2026-12-03", 7, 1, 2),
    ("г_Кисловодск_ул_Чапаева_71А", "2026-12-03", 2, 3, 4),
    ("г_Минеральные_Воды_ул_Московская_д_29_6", "2026-12-03", 1, 2, 3),
    ("г_Новокубанск_ул_Первомайская", "2026-12-03", 1, 3, 4),
    ("г_Пятигорск_ул_Калинина_299", "2026-12-03", 5, 2, 3),
    ("г_Пятигорск_ул_Коллективная_26А", "2026-12-03", 2, 2, 3),
    ("г_Ставрополь_ул._Доваторцев_62_А", "2026-12-03", 1, 1, 2),
    ("ст_Ессентукская_ул_Гагарина_5Д", "2026-12-03", 2, 1, 2),
    ("main_store", "2026-12-08", 1, 4, 5),
    ("main_store", "2026-12-09", 1, 8, 9),
    ("г_Пятигорск_ул_Коллективная_26А", "2026-12-09", 3, 1, 2),
]

SHIFT = 100000  # смещение двухфазного сдвига minute_no


def _entries(frag: dict):
    """{sid: {(sess_off_ms, dur_ms, s3_keys), ...}} манифеста фрагмента."""
    out = {}
    for e in (frag or {}).get("sessions", []):
        out.setdefault(e["session_id"], set()).add(
            (int(e["sess_off_ms"]), int(e["dur_ms"]),
             tuple(e.get("s3_keys") or ())))
    return out


def _sid_slice(db: DB, store: str, day: str, seq: int, blk: int,
               sid: str) -> set:
    """Множество срезов sid в MINUTES блока blk (по всем его минутам)."""
    rows = db.fetch(
        f"SELECT fragments FROM {db.s}.minutes WHERE store_id=%s "
        f"AND day=%s AND session_seq=%s AND block_seq=%s",
        (store, day, seq, blk))
    keys = set()
    for r in rows:
        keys |= _entries(r["fragments"]).get(sid, set())
    return keys


def _block(db: DB, store: str, day: str, seq: int, blk: int):
    return db.fetch_one(
        f"SELECT * FROM {db.s}.blocks WHERE store_id=%s AND day=%s "
        f"AND session_seq=%s AND block_seq=%s", (store, day, seq, blk))


def _sessions_dicts(db: DB, store: str, day: str, sids):
    """block_sessions для ЯВНОГО списка sids (не из blocks.vad_sids)."""
    out = []
    for sid in sids:
        r = db.fetch_one(
            f"SELECT wall_start_ms, dur_ms, chunks_json FROM {db.s}."
            f"vad_sessions WHERE store_id=%s AND day=%s AND vad_sid=%s",
            (store, day, sid))
        if r is None:
            raise SystemExit(f"ABORT: vad_sessions {sid[-13:]} нет")
        out.append({"session_id": sid,
                    "start_ms": int(r["wall_start_ms"]),
                    "dur_ms": int(r["dur_ms"]),
                    "chunks_json": r["chunks_json"]})
    return out


def _wall_end(db: DB, store: str, day: str, sid: str) -> int:
    r = db.fetch_one(
        f"SELECT wall_start_ms, dur_ms FROM {db.s}.vad_sessions "
        f"WHERE store_id=%s AND day=%s AND vad_sid=%s", (store, day, sid))
    if r is None:
        raise SystemExit(f"ABORT: vad_sessions {sid[-13:]} нет")
    return int(r["wall_start_ms"]) + int(r["dur_ms"])


def fix_pair(db: DB, cfg, store: str, day: str, seq: int, l_blk: int,
             o_blk: int, dry_run: bool) -> str:
    s = db.s
    brow, orow = _block(db, store, day, seq, l_blk), \
        _block(db, store, day, seq, o_blk)
    tag = f"{store[:22]} {day} s{seq} b{l_blk}->b{o_blk}"
    if brow is None or orow is None or brow["open"] or orow["open"]:
        raise SystemExit(f"ABORT: {tag}: блоки нет или open")
    sids_l, sids_o = list(brow["vad_sids"]), list(orow["vad_sids"])
    common = [x for x in sids_l if x in sids_o]
    if not common:
        print(f"skip: {tag}: общего sida нет (уже исправлено?)")
        return "skip"
    if len(common) > 1:
        raise SystemExit(f"ABORT: {tag}: общих sids {len(common)}")
    S = common[0]
    if S != sids_l[-1] or S != sids_o[0]:
        raise SystemExit(f"ABORT: {tag}: {S[-13:]} не (хвост loser, "
                         f"голова owner) — вручную")
    v = db.fetch_one(
        f"SELECT wall_start_ms, dur_ms FROM {s}.vad_sessions "
        f"WHERE store_id=%s AND day=%s AND vad_sid=%s", (store, day, S))
    d = int(v["dur_ms"])
    if int(brow["wall_end_ms"]) != int(v["wall_start_ms"]) + d:
        raise SystemExit(f"ABORT: {tag}: wall_end loser != wall_end sid")
    if int(orow["wall_start_ms"]) != int(v["wall_start_ms"]):
        raise SystemExit(f"ABORT: {tag}: wall_start owner != wall_start sid")
    audio_l = int(brow["audio_ms"])
    if int(brow["stream_end_ms"]) - int(brow["stream_start_ms"]) != audio_l:
        raise SystemExit(f"ABORT: {tag}: stream loser не непрерывен")
    if int(orow["stream_start_ms"]) != int(brow["stream_end_ms"]):
        raise SystemExit(f"ABORT: {tag}: граница stream не совпадает")
    if len(sids_l) < 2:
        raise SystemExit(f"ABORT: {tag}: в loser одна сессия")
    # полная дубликация: срезы S в minutes loser и owner КАЖДЫЙ tile [0,d)
    # (разбиение на фрагменты может различаться — сетка 60-s привязана
    # к началу блока, а не сессии) + одинаковые s3_keys на равных срезах.
    def _tiles(sl, total):
        pos = 0
        for off, dur, _k in sorted(sl, key=lambda x: x[0]):
            if off != pos or dur <= 0:
                return False
            pos += dur
        return pos == total

    sl = _sid_slice(db, store, day, seq, l_blk, S)
    so = _sid_slice(db, store, day, seq, o_blk, S)
    km = {(off, dur): keys for off, dur, keys in so}
    both = {(off, dur) for off, dur, _k in sl} & \
        {(off, dur) for off, dur, _k in so}
    if not (_tiles(sl, d) and _tiles(so, d)
            and all(km[(off, dur)] == keys
                    for off, dur, keys in sl if (off, dur) in both)):
        raise SystemExit(f"ABORT: {tag}: S не полная дубликация "
                         f"(loser={len(sl)} owner={len(so)} sum="
                         f"{sum(x[1] for x in sl)}/{d})")
    new_sids = sids_l[:-1]
    new_audio = audio_l - d
    lo_l, hi_l = int(brow["minute_lo"]), int(brow["minute_hi"])
    n_old = int(brow["n_minutes"])
    frag_ms = cfg.frag_s * 1000
    n_new = new_audio // frag_ms + (1 if new_audio % frag_ms else 0)
    if lo_l + n_old - 1 != hi_l or not 1 <= n_new <= n_old:
        raise SystemExit(f"ABORT: {tag}: минуты не согласованы "
                         f"(lo={lo_l} hi={hi_l} n={n_old}->{n_new})")
    old = db.fetch(
        f"SELECT minute_no, fragments FROM {s}.minutes WHERE store_id=%s "
        f"AND day=%s AND session_seq=%s AND block_seq=%s "
        f"ORDER BY minute_no", (store, day, seq, l_blk))
    if [int(r["minute_no"]) for r in old] != list(range(lo_l, hi_l + 1)):
        raise SystemExit(f"ABORT: {tag}: минуты loser не сплошные "
                         f"({len(old)} строк)")
    frags_new = P.build_fragments(
        _sessions_dicts(db, store, day, new_sids), cfg.frag_s,
        P.chunk_sizes_by_sid(db, store, day, new_sids))
    if len(frags_new) != n_new:
        raise SystemExit(f"ABORT: {tag}: build_fragments "
                         f"{len(frags_new)} != n_new {n_new}")
    changed_idx = [i for i in range(min(n_new, n_old))
                   if old[i]["fragments"] != frags_new[i]]
    removed = list(range(lo_l + n_new, hi_l + 1)) if n_new < n_old else []
    if not changed_idx:
        raise SystemExit(f"ABORT: {tag}: минуты не изменились — странно")
    shift = n_old - n_new
    later = db.fetch(
        f"SELECT block_seq, minute_lo, minute_hi FROM {s}.blocks "
        f"WHERE store_id=%s AND day=%s AND session_seq=%s "
        f"AND block_seq > %s ORDER BY block_seq",
        (store, day, seq, l_blk)) if shift else []
    prev_end = _wall_end(db, store, day, sids_l[-2])
    stmts = []
    for no in removed:  # 1) освобождаем номера ДО сдвига (unique)
        stmts.append((f"DELETE FROM {s}.minutes WHERE store_id=%s "
                      f"AND day=%s AND session_seq=%s AND minute_no=%s",
                      (store, day, seq, no)))
        stmts.append((f"DELETE FROM {s}.q_asr WHERE store_id=%s "
                      f"AND day=%s AND session_seq=%s AND minute_no=%s",
                      (store, day, seq, no)))
    if shift:
        # 2) сдвиг -shift ДВУХФАЗНО (unique (store,day,seq,minute_no)):
        #    +SHIFT — вперёд в пустоту; -(SHIFT+1) — назад в освобождённые.
        mn, mx = int(later[0]["minute_lo"]), int(later[-1]["minute_hi"])
        stmts.append((f"UPDATE {s}.blocks SET minute_lo=minute_lo-%s, "
                      f"minute_hi=minute_hi-%s, updated_at=now() "
                      f"WHERE store_id=%s AND day=%s AND session_seq=%s "
                      f"AND block_seq > %s",
                      (shift, shift, store, day, seq, l_blk)))
        stmts.append((f"UPDATE {s}.minutes SET minute_no=minute_no+%s "
                      f"WHERE store_id=%s AND day=%s AND session_seq=%s "
                      f"AND minute_no BETWEEN %s AND %s",
                      (SHIFT, store, day, seq, mn, mx)))
        stmts.append((f"UPDATE {s}.q_asr SET minute_no=minute_no+%s "
                      f"WHERE store_id=%s AND day=%s AND session_seq=%s "
                      f"AND minute_no BETWEEN %s AND %s",
                      (SHIFT, store, day, seq, mn, mx)))
        stmts.append((f"UPDATE {s}.minutes SET minute_no=minute_no-%s "
                      f"WHERE store_id=%s AND day=%s AND session_seq=%s "
                      f"AND minute_no BETWEEN %s AND %s",
                      (SHIFT + 1, store, day, seq, mn + SHIFT, mx + SHIFT)))
        stmts.append((f"UPDATE {s}.q_asr SET minute_no=minute_no-%s "
                      f"WHERE store_id=%s AND day=%s AND session_seq=%s "
                      f"AND minute_no BETWEEN %s AND %s",
                      (SHIFT + 1, store, day, seq, mn + SHIFT, mx + SHIFT)))
    for i in changed_idx:  # 3) минуты loser с изменённым содержанием
        no, frag = lo_l + i, frags_new[i]
        ws = int(frag["sessions"][0]["wall_start_ms"])
        we = int(frag["sessions"][-1]["wall_end_ms"])
        stmts.append((
            f"UPDATE {s}.minutes SET fragments=%s, duration_ms=%s, "
            f"partial=%s, wall_start_ms=%s, wall_end_ms=%s, "
            f"status='planned', words=NULL, n_words=NULL, identity=NULL, "
            f"error=NULL, completed_at=NULL, updated_at=now() "
            f"WHERE store_id=%s AND day=%s AND session_seq=%s "
            f"AND minute_no=%s",
            (P._json(frag),
             int(frag["end_local_ms"] - frag["start_local_ms"]),
             i >= new_audio // frag_ms, ws, we, store, day, seq, no)))
        stmts.append((
            f"UPDATE {s}.q_asr SET status='pending', attempts=0, "
            f"error=NULL, claimed_at=NULL, next_retry_at=NULL, "
            f"finished_at=NULL WHERE store_id=%s AND day=%s "
            f"AND session_seq=%s AND minute_no=%s", (store, day, seq, no)))
    # 4) сам loser-блок + nem-сторона + store_days
    stmts.append((
        f"UPDATE {s}.blocks SET vad_sids=%s::jsonb, n_vad_sessions=%s, "
        f"audio_ms=%s, stream_end_ms=stream_end_ms-%s, wall_end_ms=%s, "
        f"n_minutes=%s, minute_hi=%s, status='ready', identity=NULL, "
        f"updated_at=now() WHERE store_id=%s AND day=%s AND session_seq=%s "
        f"AND block_seq=%s",
        (P._json(new_sids), len(sids_l) - 1, new_audio, d, prev_end,
         n_new, lo_l + n_new - 1, store, day, seq, l_blk)))
    stmts.append((
        f"UPDATE {s}.q_nemotron SET status='pending', attempts=0, "
        f"error=NULL, claimed_at=NULL, next_retry_at=NULL, "
        f"finished_at=NULL WHERE store_id=%s AND day=%s AND session_seq=%s "
        f"AND block_seq=%s", (store, day, seq, l_blk)))
    stmts.append((
        f"UPDATE {s}.nemotron_blocks SET status='failed', "
        f"error='repair_dup_sid: исходник изменился (dup sid убран)', "
        f"updated_at=now() WHERE store_id=%s AND day=%s AND session_seq=%s "
        f"AND block_seq=%s AND status IN ('planned','processing',"
        f"'completed')", (store, day, seq, l_blk)))
    stmts.append((f"DELETE FROM {s}.word_map WHERE store_id=%s AND day=%s "
                  f"AND session_seq=%s AND block_seq=%s",
                  (store, day, seq, l_blk)))
    stmts.append((f"DELETE FROM {s}.speakers WHERE store_id=%s AND day=%s "
                  f"AND session_seq=%s AND block_seq=%s",
                  (store, day, seq, l_blk)))
    stmts.append((f"UPDATE {s}.store_days SET status='active', "
                  f"finalized_at=NULL, updated_at=now() WHERE store_id=%s "
                  f"AND day=%s AND status='finalized'", (store, day)))
    later_info = [(int(b["block_seq"]), int(b["minute_lo"]),
                   int(b["minute_hi"])) for b in later]
    info = (f"sid={S[-13:]} d={d} n={n_old}->{n_new} "
            f"changed={[lo_l + i for i in changed_idx]} "
            f"removed={removed} later={later_info}")
    if dry_run:
        print(f"dry: {tag}: {info}")
        return "dry"
    db.tx_multi(stmts)
    db.event("repair_dup_sid", store, day, sid=S[-13:],
             loser=f"s{seq}b{l_blk}", owner=f"s{seq}b{o_blk}", dur_ms=d,
             n_minutes=[n_old, n_new],
             changed_minutes=[lo_l + i for i in changed_idx],
             removed_minutes=removed,
             shifted_blocks=[int(b["block_seq"]) for b in later])
    print(f"fixed: {tag}: {info}")
    return "fixed"
def main() -> int:
    import argparse
    from collections import Counter
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    cfg = from_env()
    db = DB(cfg)
    res = [fix_pair(db, cfg, st, d, sq, lb, ob, a.dry_run)
           for (st, d, sq, lb, ob) in PAIRS]
    print("SUMMARY:", dict(Counter(res)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
