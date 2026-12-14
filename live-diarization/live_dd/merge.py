"""live_dd.merge — align_words на ЧАСОВЫХ БЛОКАХ (проверенная
логика exp_stage1.run_nofilter.run_merge, verbatim-правила).

Правила (зафиксированы проверенным прогоном 2026-12-01):
  * align_words — ОТДЕЛЬНО на каждом блоке (60-min), НЕ на сессии и НЕ на
    дне; слова и сегменты — в одной абсолютной wall-шкале (ms);
  * Nemotron сбрасывает speaker_id на границе блока: глобальный ID блока
    k = model_id + OFFSET, где OFFSET — сумма max(model_id) всех
    ПРЕДЫДУЩИХ блоков непрерывной сессии (проверено: 10 блоков -> 48
    глобальных: 3/3/5/6/5/6/4/8/7/1);
  * OFFSET — в пределах НЕПРЕРЫВНОЙ сессии (новый разрыв >5 s => новая
    сессия => offset заново с 0); кросс-сессионный маппинг НЕ делается;
  * 0 = UNKNOWN/AMBIGUOUS сохраняется честно (принудительных назначений
    нет); per-word method/reason — provenance.

Блок merge-ится, когда ГОТОВЫ обе модели: nemotron_blocks=completed И
все минуты completed. Результат — word_map + speakers (БД), idempotently
(status='merged' — повторный merge не выполняется).
"""
from __future__ import annotations

import logging
import time
from typing import Dict, List

import psycopg2

from .alignment.speaker_alignment import align_words
from .config import Config
from .db import DB

log = logging.getLogger("ld.merge")


def _block_words(db: DB, store: str, day: str, seq: int,
                 minute_lo: int, minute_hi: int) -> List[dict]:
    rows = db.fetch(
        f"""SELECT m.minute_no, w->>'word' AS word,
                   (w->>'abs_start_ms')::bigint AS a0,
                   (w->>'abs_end_ms')::bigint AS a1,
                   w->>'session_id' AS sid
            FROM {db.s}.minutes m, jsonb_array_elements(m.words) w
            WHERE m.store_id=%s AND m.day=%s AND m.session_seq=%s
              AND m.minute_no>=%s AND m.minute_no<=%s AND m.words IS NOT NULL
            ORDER BY m.minute_no, (w->>'word_idx')::int""",
        (store, day, seq, minute_lo, minute_hi))
    return [{"word": r["word"], "start_ms": int(r["a0"]),
             "end_ms": int(r["a1"]), "session_id": r["sid"]} for r in rows]


def _block_segments(row: dict) -> List[dict]:
    out = []
    for sg in (row.get("segments_json") or []):
        out.append({"speaker_id": int(sg["speaker"]) + 1,
                    "start_ms": int(sg["abs_start_ms"]),
                    "end_ms": int(sg["abs_end_ms"])})
    out.sort(key=lambda x: (x["start_ms"], x["end_ms"]))
    return out


def _block_ready(db: DB, store: str, day: str, seq: int, blk: int) -> bool:
    r = db.fetch_one(
        f"""SELECT b.status AS bstatus, nb.status AS nstatus,
                   (SELECT count(*) FROM {db.s}.minutes m
                     WHERE m.store_id=%s AND m.day=%s AND m.session_seq=%s
                       AND m.block_seq=%s AND m.status <> 'completed')
                       AS n_min_not_done
            FROM {db.s}.blocks b
            LEFT JOIN {db.s}.nemotron_blocks nb
              ON nb.store_id=b.store_id AND nb.day=b.day
             AND nb.session_seq=b.session_seq AND nb.block_seq=b.block_seq
            WHERE b.store_id=%s AND b.day=%s AND b.session_seq=%s
              AND b.block_seq=%s""",
        (store, day, seq, blk, store, day, seq, blk))
    return (r is not None
            and r["bstatus"] in ("ready", "processing", "completed")
            and r["nstatus"] == "completed"
            and int(r["n_min_not_done"]) == 0)


def merge_block(db: DB, store: str, day: str, seq: int, blk: int,
                spk_offset: int) -> int:
    """Merge одного блока. Возвращает max(model_id) блока (для offset)."""
    brow = db.fetch_one(
        f"""SELECT minute_lo, minute_hi, nem_session_id
            FROM {db.s}.blocks WHERE store_id=%s AND day=%s
            AND session_seq=%s AND block_seq=%s""", (store, day, seq, blk))
    nrow = db.fetch_one(
        f"""SELECT segments_json FROM {db.s}.nemotron_blocks
            WHERE store_id=%s AND day=%s AND session_seq=%s
            AND block_seq=%s""", (store, day, seq, blk))
    words = _block_words(db, store, day, seq,
                         int(brow["minute_lo"]), int(brow["minute_hi"]))
    segments = _block_segments(nrow)

    spk_agg: Dict[int, dict] = {}
    for s in segments:
        m = s["speaker_id"]
        a = spk_agg.setdefault(m, {"ms": 0, "n": 0,
                                   "first": s["start_ms"],
                                   "last": s["end_ms"]})
        a["ms"] += s["end_ms"] - s["start_ms"]
        a["n"] += 1
        a["first"] = min(a["first"], s["start_ms"])
        a["last"] = max(a["last"], s["end_ms"])

    if words and segments:
        res = align_words(words, segments)
        word_rows = []
        for i, (w, rw) in enumerate(zip(words, res.words)):
            spk = int(rw["speaker_id"])
            word_rows.append((store, day, seq, blk, i,
                              int(w["start_ms"]), int(w["end_ms"]),
                              w["word"], (spk + spk_offset) if spk > 0 else 0,
                              rw["method"], rw["reason"],
                              w["session_id"]))
    elif words:
        # слова есть, сегментов нет — честно сохранить (speaker 0 =
        # unknown; принудительных назначений нет)
        word_rows = [(store, day, seq, blk, i,
                      int(w["start_ms"]), int(w["end_ms"]),
                      w["word"], 0, "NO_SEGMENTS",
                      "нет сегментов блока", w["session_id"])
                     for i, w in enumerate(words)]
        log.info("merge %s %s s%db%d: слов=%d segs=0 — NO_SEGMENTS",
                 store[:24], day, seq, blk, len(words))
    else:
        # блок без слов (нулевые ASR-минуты в этом датасете нормальны)
        word_rows = []
        log.info("merge %s %s s%db%d: слов=0 segs=%d — merge без слов",
                 store[:24], day, seq, blk, len(segments))

    spk_rows = [(store, day, seq, blk, m + spk_offset, m,
                 a["n"], a["ms"], a["first"], a["last"])
                for m, a in sorted(spk_agg.items())]

    # ОДНА транзакция: delete -> insert (batch) -> insert -> status
    with db.transaction() as cur:
        cur.execute(
            f"DELETE FROM {db.s}.word_map WHERE store_id=%s AND day=%s "
            f"AND session_seq=%s AND block_seq=%s", (store, day, seq, blk))
        cur.execute(
            f"DELETE FROM {db.s}.speakers WHERE store_id=%s AND day=%s "
            f"AND session_seq=%s AND block_seq=%s", (store, day, seq, blk))
        if word_rows:
            psycopg2.extras.execute_batch(
                cur,
                f"""INSERT INTO {db.s}.word_map
                     (store_id, day, session_seq, block_seq, word_idx,
                      abs_start_ms, abs_end_ms, word, speaker_id, method,
                      reason, vad_sid)
                     VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                word_rows, page_size=500)
        if spk_rows:
            cur.executemany(
                f"""INSERT INTO {db.s}.speakers
                     (store_id, day, session_seq, block_seq, speaker_id,
                      model_id, n_segments, total_speech_ms, first_ms,
                      last_ms)
                     VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                spk_rows)
        cur.execute(
            f"UPDATE {db.s}.blocks SET status='merged', updated_at=now() "
            f"WHERE store_id=%s AND day=%s AND session_seq=%s "
            f"AND block_seq=%s", (store, day, seq, blk))
    log.info("merge %s %s s%db%d: слов=%d segs=%d spk=%d (offset=%d)",
             store[:24], day, seq, blk, len(words), len(segments),
             len(spk_agg), spk_offset)
    return max(spk_agg) if spk_agg else 0


def merge_poll(db: DB, cfg: Config) -> int:
    """Один проход merge по всем active/finalized store-day. Возвращает
    число ново-смерженных блоков."""
    days = db.fetch(
        f"SELECT DISTINCT store_id, day FROM {db.s}.store_days")
    n = 0
    for d in days:
        store, day = d["store_id"], d["day"]
        sess = db.fetch(
            f"SELECT session_seq FROM {db.s}.sessions "
            f"WHERE store_id=%s AND day=%s ORDER BY session_seq",
            (store, day))
        for srow in sess:
            seq = int(srow["session_seq"])
            spk_offset = 0
            blocks = db.fetch(
                f"""SELECT b.block_seq, b.status
                    FROM {db.s}.blocks b
                    WHERE b.store_id=%s AND b.day=%s AND b.session_seq=%s
                    ORDER BY b.block_seq""", (store, day, seq))
            for b in blocks:
                blk = int(b["block_seq"])
                if b["status"] == "merged":
                    # offset следующего блока += MAX(model_id) этого блока
                    # (model_id — внутри-блочный; глобальный = model_id + off)
                    r = db.fetch_one(
                        f"""SELECT MAX(model_id) AS m
                            FROM {db.s}.speakers WHERE store_id=%s
                            AND day=%s AND session_seq=%s AND block_seq=%s""",
                        (store, day, seq, blk))
                    spk_offset += int(r["m"]) if r and r["m"] is not None \
                        else 0
                    continue
                if b["status"] == "planned":
                    # open-блок — всегда последний в сессии
                    continue
                # Регрессия 2026-12-09 (speaker offset): раньше блок
                # merge-ился даже тогда, когда ПРЕДЫДУЩИЙ блок той же
                # сессии ещё не был смержен (нем/минуты pending) — вклад
                # предшественника выпадал из OFFSET, и глобальные
                # speaker_id всех следующих блоков сдвигались. Теперь
                # порядок строгий по block_seq: ждём предшественника.
                if not _block_ready(db, store, day, seq, blk):
                    break
                add = merge_block(db, store, day, seq, blk, spk_offset)
                spk_offset += add
                n += 1
    return n


def run_merge(db: DB, cfg: Config, stop) -> None:
    while not stop():
        try:
            merge_poll(db, cfg)
        except Exception as e:  # noqa: BLE001
            log.warning("merge: %s", e)
            db.event("merge_error", None, None, error=str(e)[:300])
        time.sleep(cfg.merge_poll_sec)
