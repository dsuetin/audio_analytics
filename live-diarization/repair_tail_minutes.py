#!/usr/bin/env python3
"""Одноразовый ремонт «хвостовых» минут (регрессия 2026-12-09,
инцидент minutes_pkey): у закрытого блока нет последней partial-строки
минуты (n_minutes = ceil(audio_ms/60000)-1); хвостовое аудио (и в 16
из 20 блоков — последний VAD-sid блока) не покрыто ни одной строкой.
Номер следующей строки (hi+1) занят первой минутой СЛЕДУЮЩЕГО блока
(pkey minutes/q_asr: store,day,seq,minute_no) — поэтому ремонт:
двухфазный сдвиг +1 ВСЕХ последующих блоков сессии (minutes, q_asr,
blocks.minute_lo/hi — паттерн repair_dup_sids) + INSERT недостающей
tail-строки штатным манифестом (build_fragments) + n_minutes/minute_hi.
Безопасно при работающем сервисе (одна транзакция на блок), живой
день не трогается, идемпотентно. Событие: tail_repair.
"""
import argparse
import json
import sys

sys.path.insert(0, "/app")

from live_dd.config import from_env, today_day
from live_dd.db import DB
from live_dd import planner as P


def _norm(x) -> str:
    return json.dumps(x or [], ensure_ascii=False, sort_keys=True)

SHIFT = 100000  # двухфазный сдвиг minute_no (как в repair_dup_sids)


def fix_block(db: DB, cfg, b: dict, dry: bool) -> dict:
    store, day = b["store_id"], b["day"]
    seq, blk = int(b["session_seq"]), int(b["block_seq"])
    tag = f"{store} {day} s{seq}b{blk}"
    cur = db.fetch_one(
        f"SELECT audio_ms, n_minutes, minute_lo, minute_hi, open, status "
        f"FROM live.blocks WHERE store_id=%s AND day=%s AND "
        f"session_seq=%s AND block_seq=%s", (store, day, seq, blk))
    if cur is None or cur["open"]:
        return {"block": tag, "action": "skip-gone"}
    audio_ms = int(cur["audio_ms"])
    lo, hi = int(cur["minute_lo"]), int(cur["minute_hi"])
    frag_ms = cfg.frag_s * 1000
    expect = (audio_ms + frag_ms - 1) // frag_ms
    if int(cur["n_minutes"]) == expect:
        return {"block": tag, "action": "skip-ok"}
    if int(cur["n_minutes"]) != expect - 1:
        return {"block": tag, "action": "skip-unexpected-n",
                "n": int(cur["n_minutes"]), "expect": expect}
    sessions = P.block_sessions(db, store, day, seq, blk)
    sids = [s["session_id"] for s in sessions]
    frags = P.build_fragments(sessions, cfg.frag_s,
                              P.chunk_sizes_by_sid(db, store, day, sids))
    if len(frags) != expect or int(frags[-1]["end_local_ms"]) != audio_ms:
        return {"block": tag, "action": "skip-rebuild",
                "frags": len(frags),
                "rebuilt_ms": int(frags[-1]["end_local_ms"]),
                "audio_ms": audio_ms}
    # существующие строки (фрагменты 0..expect-2) = пересборка, иначе skip
    rows = {int(r["minute_no"]): r for r in db.fetch(
        f"SELECT minute_no, status, duration_ms, fragments, "
        f"wall_start_ms, wall_end_ms FROM live.minutes "
        f"WHERE store_id=%s AND day=%s AND session_seq=%s "
        f"AND block_seq=%s", (store, day, seq, blk))}
    diff = []
    wall_fix = []
    for i in range(expect - 1):
        no, frag = lo + i, frags[i]
        dur = int(frag["end_local_ms"] - frag["start_local_ms"])
        r = rows.get(no)
        if r is None:
            diff.append([no, "missing"])
            continue
        content_ok = (_norm(r["fragments"].get("sessions"))
                      == _norm(frag["sessions"])
                      and int(r["duration_ms"]) == dur)
        if not content_ok or r["status"] == "failed":
            diff.append([no, r["status"]])
            continue
        # wall-колонки close_block при DO UPDATE не освежает — если
        # расходятся с fragments, поправляем (диагностические колонки)
        ws, we = (int(frag["sessions"][0]["wall_start_ms"]),
                  int(frag["sessions"][-1]["wall_end_ms"]))
        if int(r["wall_start_ms"]) != ws or int(r["wall_end_ms"]) != we:
            wall_fix.append((no, ws, we))
    if diff:
        return {"block": tag, "action": "skip-diff", "diff": diff}
    # последующие блоки сессии нумеруются от hi+1: непрерывность
    later = db.fetch(
        f"SELECT block_seq, minute_lo, minute_hi, open FROM live.blocks "
        f"WHERE store_id=%s AND day=%s AND session_seq=%s "
        f"AND block_seq > %s ORDER BY block_seq", (store, day, seq, blk))
    for r in later:
        if r["open"]:
            return {"block": tag, "action": "skip-open-later",
                    "blk": int(r["block_seq"])}
    if later:
        if int(later[0]["minute_lo"]) != hi + 1:
            return {"block": tag, "action": "skip-numbering",
                    "next_lo": int(later[0]["minute_lo"]), "hi": hi}
        for p, n in zip(later, later[1:]):
            if int(n["minute_lo"]) != int(p["minute_hi"]) + 1:
                return {"block": tag, "action": "skip-numbering",
                        "at": int(n["block_seq"])}
    tail, no = frags[-1], hi + 1
    dur = int(tail["end_local_ms"] - tail["start_local_ms"])
    ws = int(tail["sessions"][0]["wall_start_ms"])
    we = int(tail["sessions"][-1]["wall_end_ms"])
    stmts = []
    for wno, ws2, we2 in wall_fix:
        stmts.append((
            f"UPDATE live.minutes SET wall_start_ms=%s, wall_end_ms=%s, "
            f"updated_at=now() WHERE store_id=%s AND day=%s AND "
            f"session_seq=%s AND minute_no=%s",
            (ws2, we2, store, day, seq, wno)))
    if later:
        mn, mx = int(later[0]["minute_lo"]), int(later[-1]["minute_hi"])
        stmts.append((
            f"UPDATE live.blocks SET minute_lo=minute_lo+1, "
            f"minute_hi=minute_hi+1, updated_at=now() "
            f"WHERE store_id=%s AND day=%s AND session_seq=%s "
            f"AND block_seq > %s", (store, day, seq, blk)))
        stmts.append((
            f"UPDATE live.minutes SET minute_no=minute_no+%s "
            f"WHERE store_id=%s AND day=%s AND session_seq=%s "
            f"AND minute_no BETWEEN %s AND %s",
            (SHIFT, store, day, seq, mn, mx)))
        stmts.append((
            f"UPDATE live.q_asr SET minute_no=minute_no+%s "
            f"WHERE store_id=%s AND day=%s AND session_seq=%s "
            f"AND minute_no BETWEEN %s AND %s",
            (SHIFT, store, day, seq, mn, mx)))
        stmts.append((
            f"UPDATE live.minutes SET minute_no=minute_no-%s "
            f"WHERE store_id=%s AND day=%s AND session_seq=%s "
            f"AND minute_no BETWEEN %s AND %s",
            (SHIFT - 1, store, day, seq, mn + SHIFT, mx + SHIFT)))
        stmts.append((
            f"UPDATE live.q_asr SET minute_no=minute_no-%s "
            f"WHERE store_id=%s AND day=%s AND session_seq=%s "
            f"AND minute_no BETWEEN %s AND %s",
            (SHIFT - 1, store, day, seq, mn + SHIFT, mx + SHIFT)))
    stmts.append((
        f"INSERT INTO live.minutes (store_id, day, session_seq, "
        f"minute_no, block_seq, wall_start_ms, wall_end_ms, "
        f"duration_ms, partial, fragments, status) "
        f"VALUES (%s,%s,%s,%s,%s,%s,%s,%s,true,%s,'planned')",
        (store, day, seq, no, blk, ws, we, dur, P._json(tail))))
    stmts.append((
        f"INSERT INTO live.q_asr (store_id, day, session_seq, "
        f"minute_no) VALUES (%s,%s,%s,%s) "
        f"ON CONFLICT (store_id,day,session_seq,minute_no) DO NOTHING",
        (store, day, seq, no)))
    stmts.append((
        f"UPDATE live.blocks SET n_minutes=%s, minute_hi=%s, "
        f"updated_at=now() WHERE store_id=%s AND day=%s AND "
        f"session_seq=%s AND block_seq=%s AND open=false",
        (expect, no, store, day, seq, blk)))
    shifted = [int(r["block_seq"]) for r in later]
    if dry:
        return {"block": tag, "action": "dry", "added": [no, dur],
                "shifted": shifted, "wall_fixed": len(wall_fix)}
    db.tx_multi(stmts)
    db.event("tail_repair", store, day, block=blk, session=seq,
             added=[no, dur], shifted_blocks=shifted,
             wall_fixed=len(wall_fix),
             n_minutes=[int(b["n_minutes"]), expect],
             minute_hi=[int(b["minute_hi"]), no])
    return {"block": tag, "action": "fixed", "added": [no, dur],
            "shifted": shifted, "wall_fixed": len(wall_fix)}

def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    cfg = from_env()
    db = DB(cfg)
    today = today_day(cfg.tz)
    blocks = db.fetch(
        f"SELECT store_id, day, session_seq, block_seq, audio_ms, "
        f"n_minutes, minute_lo, minute_hi FROM live.blocks WHERE "
        f"open=false AND day<>%s AND n_minutes <> "
        f"ceil(audio_ms/60000.0)::bigint ORDER BY day, store_id, "
        f"session_seq, block_seq", (today,))
    print(f"check: {len(blocks)} blocks (live day {today} excluded)")
    out = []
    for b in blocks:
        try:
            out.append(fix_block(db, cfg, b, a.dry_run))
        except Exception as e:
            out.append({"block": f'{b["store_id"]} {b["day"]} '
                       f's{b["session_seq"]}b{b["block_seq"]}',
                        "action": f"error {type(e).__name__}: {e}"})
    for o in out:
        print(json.dumps(o, ensure_ascii=False))
    cnt = {}
    for o in out:
        k = o["action"].split(" ")[0]
        cnt[k] = cnt.get(k, 0) + 1
    print("SUMMARY:", json.dumps(cnt, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
