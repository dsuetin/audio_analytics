#!/usr/bin/env python3
"""Проверка гипотезы: sids повреждённых OPEN-блоков, отсутствующие в
minutes, — только хвост (partial-фрагмент), т.е. легитимное состояние
(строка минут для хвоста создаётся при закрытии блока).

Если sid находится в ПОЛНОМ фрагменте, но его нет в minutes — реальное
повреждение даже в open-блоке (печатаем DAMAGE).
"""
import sys

sys.path.insert(0, "/app")

from live_dd.config import from_env
from live_dd.db import DB
from live_dd import planner as P

OPEN_BLOCKS = [
    ("main_store", "2026-12-04", 1, 7),
    ("г_Ессентуки_ул_Первомайская_85", "2026-12-04", 1, 8),
    ("г_Пятигорск_ул_Коллективная_26А", "2026-12-04", 4, 3),
    ("г_Ставрополь_ул._Доваторцев_62_А", "2026-12-04", 2, 2),
    ("г_Армавир_ул_Советской_Армии_177", "2026-12-08", 1, 13),
    ("г_Новокубанск_ул_Первомайская", "2026-12-08", 2, 1),
]
FLAGGED = {
    "20261204-055556-main_store-unknown-c753ab1f-1184-4d02-88f0-d891191c29fa",
    "20261204-143930-г_Ессентуки_ул_Первомайская_85-Подтвердите личность!-5685ee08-8fdc-48bf-9b06-e0edbd8bddad",
    "20261204-144000-г_Ессентуки_ул_Первомайская_85-Подтвердите личность!-fed0a946-aee7-4f6c-8eda-750c4473b121",
    "20261204-113239-г_Пятигорск_ул_Коллективная_26А-Подтвердите личность!-4f8adcf9-ae26-4fb2-a7ed-d7bb73e5906f",
    "20261204-103726-г_Ставрополь_ул._Доваторцев_62_А-Подтвердите личность!-3e1619a7-a427-4a35-ab10-01ba51ce5e5e",
    "20261208-191514-г_Армавир_ул_Советской_Армии_177-Подтвердите личность!-3829c28e-886d-44c3-814b-7eca2bcb90d0",
    "20261208-182434-г_Новокубанск_ул_Первомайская-Подтвердите личность!-7718f701-ddba-411f-9091-16c18ed3aec5",
    "20261208-182503-г_Новокубанск_ул_Первомайская-Подтвердите личность!-954b8afc-814c-4376-b4f4-565a2bf31442",
}


def main() -> int:
    cfg = from_env()
    db = DB(cfg)
    s = db.s
    ok = True
    for store, day, seq, blk in OPEN_BLOCKS:
        brow = db.fetch_one(
            f"SELECT * FROM {s}.blocks WHERE store_id=%s AND day=%s "
            f"AND session_seq=%s AND block_seq=%s", (store, day, seq, blk))
        if brow is None or not brow["open"]:
            print(f"!! {store[:24]} {day} s{seq}b{blk}: блок не найден "
                  f"или уже закрыт — пересмотреть")
            ok = False
            continue
        sids = list(brow["vad_sids"])
        sessions = P.block_sessions(db, store, day, seq, blk)
        csb = P.chunk_sizes_by_sid(db, store, day, sids)
        frags = P.build_fragments(sessions, cfg.frag_s, csb)
        audio_ms = int(brow["audio_ms"])
        n_full = audio_ms // (cfg.frag_s * 1000)
        tail_ids = set()
        if len(frags) > n_full:
            for e in frags[n_full]["sessions"]:
                tail_ids.add(e["session_id"])
        bad = [sid for sid in sids
               if sid in FLAGGED and sid not in tail_ids]
        flagged_in_block = [sid for sid in sids if sid in FLAGGED]
        if bad:
            ok = False
            print(f"DAMAGE {store[:24]} {day} s{seq}b{blk}: "
                  f"{len(bad)} sid(ов) в ПОЛНЫХ фрагментах, но нет в "
                  f"minutes: {[x[-12:] for x in bad]}")
        else:
            print(f"OK     {store[:24]} {day} s{seq}b{blk}: "
                  f"flagged={[x[-12:] for x in flagged_in_block]} "
                  f"все в partial-хвосте (n_full={n_full}, "
                  f"tail_sids={len(tail_ids)})")
    print("RESULT:", "ALL_OK" if ok else "DAMAGE_FOUND")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
