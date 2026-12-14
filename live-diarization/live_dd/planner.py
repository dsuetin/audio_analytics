"""live_dd.planner — непрерывные сессии, часовые блоки, минуты.

Алгоритмы — VERBATIM из проверенного exp_stage1 (common.build_fragments /
stream2wall / wall_of_stream; full_day.hour_blocks / contiguous-правило):

* хронология — по timestamp из ID VAD-сессий (НЕ S3-время загрузки);
* длительность — total_pcm_bytes // 32 (реальный PCM, чанки переменной
  длины);
* непрерывность: gap = start_{i+1} - (start_i + dur_i) между СОСЕДНИМИ
  VAD-сессиями; gap СТРОГО > LIVE_GAP_THRESHOLD_MS (5000) => новая
  непрерывная (Nemotron) сессия; <= 5000 => продолжение. Гэпы НЕ
  дополняются тишиной и НЕ фабрикуется ничего — stream = только реальное
  аудио;
* часовой блок = МАКСИМАЛЬНЫЙ префикс ЦЕЛЫХ VAD-сессий с суммой <=
  DIARIZATION_INTERVAL_SECONDS*1000 (3_600_000); сессии не режутся; последний (неполный)
  блок — остаток до конца непрерывного участка;
* минуты = 60-s срезы audio-stream сессии (frag_s=60); последний —
  остаток (partial); минуты закрываются (и только тогда попадают в
  очередь) когда полностью покрыты закрытыми VAD-сессиями.

Планирование ИНКРЕМЕНТАЛЬНОЕ (live): блоки 1..B-1 сессии фиксированы,
меняется только open-блок; новые VAD-сессии прилепляют к текущей
непрерывной сессии (gap <= 5 s) или открывают новую (> 5 s). Для
статического дня результат идентичен full_day.py (проверено на
2026-12-01: 1106 сессий -> 10 блоков, границы [3575100, 7171950, ...]).
"""
from __future__ import annotations

import logging
import time
from typing import Dict, List, Optional

from .config import Config
from .db import DB
from .sidutil import chunk_key
from .spool import day8_of, store31

log = logging.getLogger("ld.planner")

ALGO_VERSION = "dd_nofilter/v1"


# ---------------------------------------------------------------------------
# VERBATIM: exp_stage1/common.py (build_fragments, stream2wall,
# wall_of_stream, frag_local2wall). Единственное отличие — s3_keys
# фрагмента: в production чанки S3 ПЕРЕМЕННОЙ длины (1.35..5.85 s),
# поэтому покрывающие чанки считаются по реальным размерам чанков
# (chunks_by_sid), а не по фиксированным 150 мс.
# ---------------------------------------------------------------------------
def _covering_chunk_ids(chunk_sizes: Dict[int, int], a_ms: int,
                        b_ms: int) -> List[int]:
    """Чанки S3, покрывающие [a_ms, b_ms) сессии (реальные размеры)."""
    out: List[int] = []
    pos = 0
    for cid in sorted(chunk_sizes):
        size = int(chunk_sizes[cid])          # bytes WAV (с заголовком)
        pcm0, pcm1 = pos, pos + max(0, size - 44)
        if pcm1 > a_ms * 32 and pcm0 < b_ms * 32:
            out.append(cid)
        pos = pcm1
    return out


def build_fragments(sessions: List[dict], frag_s: int,
                    chunk_sizes_by_sid: Optional[Dict[str, Dict[int, int]]]
                    = None) -> List[dict]:
    """Нарезает поток сессий (ровно total_ms = сегмент) на технические
    фрагменты по frag_s реального аудио; последний фрагмент может быть
    короче (остаток сегмента, НЕ остаток сессии — сессии не режутся на
    границе участка). total_ms — сумма dur_ms сессий.
    Манифест фрагмента: {no, start_local_ms, end_local_ms, partial?,
      sessions: [{session_id, off_ms (в фрагменте), dur_ms,
                  sess_off_ms (в сессии, stream), wall_start_ms,
                  wall_end_ms, s3_keys (чанки S3, покрывающие срез)}]}"""
    total_ms = sum(int(s["dur_ms"]) for s in sessions)
    frag_ms = frag_s * 1000
    n_frags = total_ms // frag_ms
    rem = total_ms - n_frags * frag_ms
    fr: List[dict] = [{"no": i + 1, "start_local_ms": i * frag_ms,
                       "end_local_ms": min((i + 1) * frag_ms, total_ms),
                       "sessions": []}
                      for i in range(n_frags)]
    if rem:
        fr.append({"no": n_frags + 1, "start_local_ms": n_frags * frag_ms,
                   "end_local_ms": total_ms, "sessions": [],
                   "partial": True})
    pos = 0                      # позиция в общем потоке (ms реального аудио)
    for s in sessions:
        dur = int(s["dur_ms"])
        if dur <= 0:
            continue
        sess_pos_start = pos
        sess_end = min(pos + dur, total_ms)
        pos = sess_end
        first_frag = sess_pos_start // frag_ms
        last_frag = (sess_end - 1) // frag_ms
        for i in range(first_frag, last_frag + 1):
            f_start = i * frag_ms
            seg_start = max(sess_pos_start, f_start)
            seg_end = min(sess_end, f_start + frag_ms, total_ms)
            if seg_start >= seg_end:
                continue
            off_in_sess = seg_start - sess_pos_start
            a = int(off_in_sess)
            b = a + int(seg_end - seg_start)
            sids = (chunk_sizes_by_sid or {}).get(s["session_id"], {})
            fr[i]["sessions"].append({
                "session_id": s["session_id"],
                "off_ms": int(seg_start - f_start),
                "dur_ms": int(seg_end - seg_start),
                "sess_off_ms": a,
                "wall_start_ms": int(s["start_ms"] + off_in_sess),
                "wall_end_ms": int(s["start_ms"] + off_in_sess
                                   + (seg_end - seg_start)),
                "s3_keys": [chunk_key(s["session_id"], c)
                            for c in _covering_chunk_ids(sids, a, b)],
            })
    # инварианты: покрытие ровно [0, total_ms), каждый сэмпл один раз
    covered = sum(sum(x["dur_ms"] for x in f["sessions"]) for f in fr)
    for f in fr:
        assert f["sessions"], f"fragment {f['no']} empty"
    assert covered == total_ms, f"coverage {covered} != {total_ms}"
    return fr


def stream2wall(frags: List[dict]) -> List[dict]:
    """Глобальное piecewise-соответствие stream-ms -> wall-ms по фрагментам:
    [{stream_ms, wall_ms, dur_ms, session_id}, ...] (по stream_ms)."""
    out = []
    for f in frags:
        for e in f["sessions"]:
            out.append({"stream_ms": int(f["start_local_ms"] + e["off_ms"]),
                        "wall_ms": int(e["wall_start_ms"]),
                        "dur_ms": int(e["dur_ms"]),
                        "session_id": e["session_id"]})
    out.sort(key=lambda x: x["stream_ms"])
    return out


def wall_of_stream(pieces: List[dict], t_ms: float) -> int:
    """t в stream-ms (0 = начала сессии/блока) -> wall ms (piecewise)."""
    t = int(round(t_ms))
    best = None
    for p in pieces:
        if p["stream_ms"] <= t < p["stream_ms"] + p["dur_ms"]:
            best = p          # последняя в stream-порядке (overlap: она же)
    if best is None:
        raise ValueError(f"stream t={t} не покрыт манифестом")
    return int(best["wall_ms"] + (t - best["stream_ms"]))


def frag_local2wall(frag: dict, t_local_ms: float) -> int:
    """t в пределах фрагмента (ms) -> wall ms (piecewise по сессиям)."""
    t = int(round(t_local_ms))
    for e in frag["sessions"]:
        if e["off_ms"] <= t < e["off_ms"] + e["dur_ms"]:
            return int(e["wall_start_ms"] + (t - e["off_ms"]))
    raise ValueError(f"t_local={t} вне сессий фрагмента {frag['no']}")


# ---------------------------------------------------------------------------
# чтение структуры из PG
# ---------------------------------------------------------------------------
def _vad_row_to_frag_dict(db: DB, store: str, day: str, sid: str) -> dict:
    r = db.fetch_one(
        f"SELECT wall_start_ms, dur_ms, chunks_json FROM {db.s}."
        f"vad_sessions WHERE store_id=%s AND day=%s AND vad_sid=%s",
        (store, day, sid))
    if r is None:
        raise RuntimeError(f"vad_sessions: {sid} не найдена")
    return {"session_id": sid, "start_ms": int(r["wall_start_ms"]),
            "dur_ms": int(r["dur_ms"]), "chunks_json": r["chunks_json"]}


def block_sessions(db: DB, store: str, day: str, seq: int,
                   blk: int) -> List[dict]:
    """VAD-сессии блока (ordered) — dicts для build_fragments."""
    r = db.fetch_one(
        f"SELECT vad_sids FROM {db.s}.blocks WHERE store_id=%s AND day=%s "
        f"AND session_seq=%s AND block_seq=%s",
        (store, day, seq, blk))
    if r is None:
        raise RuntimeError(f"block {seq}/{blk} не найден")
    out = []
    for sid in r["vad_sids"]:
        out.append(_vad_row_to_frag_dict(db, store, day, sid))
    return out


def chunk_sizes_by_sid(db: DB, store: str, day: str,
                       sids: List[str]) -> Dict[str, Dict[int, int]]:
    out: Dict[str, Dict[int, int]] = {}
    for sid in sids:
        r = db.fetch_one(
            f"SELECT chunks_json FROM {db.s}.vad_sessions "
            f"WHERE store_id=%s AND day=%s AND vad_sid=%s",
            (store, day, sid))
        out[sid] = {int(c["chunk_id"]): int(c["size_bytes"])
                    for c in (r["chunks_json"] if r else [])}
    return out


def nem_session_id(day: str, store: str, seq: int, blk: int) -> str:
    return f"nf_{day8_of(day)}_{store31(store)}_s{seq}b{blk}"


# ---------------------------------------------------------------------------
# планирование
# ---------------------------------------------------------------------------
def last_planned_vad(db: DB, store: str, day: str) -> Optional[dict]:
    """Последняя (по wall_start) спланированная закрытая VAD-сессия дня."""
    return db.fetch_one(
        f"SELECT vad_sid, wall_start_ms, dur_ms, session_seq "
        f"FROM {db.s}.vad_sessions "
        f"WHERE store_id=%s AND day=%s AND state='closed' "
        f"ORDER BY wall_start_ms DESC, vad_sid DESC LIMIT 1",
        (store, day))


def prev_closed_before(db: DB, store: str, day: str,
                       start_ms: int) -> Optional[dict]:
    """Ближайшая закрытая VAD-сессия СТРОГО ДО start_ms
    (непосредственный предшественник по хронологии)."""
    return db.fetch_one(
        f"SELECT vad_sid, wall_start_ms, dur_ms, session_seq "
        f"FROM {db.s}.vad_sessions "
        f"WHERE store_id=%s AND day=%s AND state='closed' "
        f"AND wall_start_ms < %s "
        f"ORDER BY wall_start_ms DESC, vad_sid DESC LIMIT 1",
        (store, day, start_ms))


def _max_seq(db: DB, store: str, day: str) -> int:
    r = db.fetch_one(
        f"SELECT COALESCE(MAX(session_seq),0) AS m FROM {db.s}.sessions "
        f"WHERE store_id=%s AND day=%s", (store, day))
    return int(r["m"]) if r else 0


def _last_closed_block(db: DB, store: str, day: str, seq: int) -> Optional[dict]:
    """Последний закрытый блок непрерывной сессии (для продолжения stream)."""
    return db.fetch_one(
        f"SELECT stream_end_ms FROM {db.s}.blocks "
        f"WHERE store_id=%s AND day=%s AND session_seq=%s AND open=false "
        f"ORDER BY block_seq DESC LIMIT 1",
        (store, day, seq))


def decide_seq(*, start_ms: int, prev: Optional[dict], tail: Optional[dict],
               max_seq: int,
               gap_threshold_ms: int) -> "tuple[int, Optional[int]]":
    """Чистое решение: в какую непрерывную сессию (seq) идёт VAD-сессия.

    prev — ближайшая закрытая сессия строго ДО start_ms (предшественник);
    tail — последняя закрытая сессия дня вообще; max_seq — максимум seq
    в таблице sessions (0, если сессий нет).

    Корректно для НЕ-по-порядку планирования (сессия приходит «поздно»,
    после того как хронологически следующие за ней уже спланированы) —
    без RuntimeError и без коллизий seq (регрессия 2026-12-08):

    * gap <= threshold — сессия продолжает seq предшественника (если тот
      уже закрыт — reopening новым блоком, делает _plan_block);
    * gap > threshold — новая непрерывная сессия с seq = max_seq + 1
      (НЕ prev.seq + 1: при out-of-order этот номер может уже занят →
      PK-коллизия);
    * prev is None и сессий нет — seq 1 (первая сессия дня);
    * prev is None, но сессии есть (S раньше всех закрытых, редкий edge) —
      отдельная сессия seq = max_seq + 1.

    Возвращает (seq, gap_before_ms).
    """
    if prev is None:
        if max_seq == 0:
            return 1, None
        return max_seq + 1, None
    gap = int(start_ms) - (int(prev["wall_start_ms"]) + int(prev["dur_ms"]))
    if gap > gap_threshold_ms:
        return max_seq + 1, gap
    return int(prev["session_seq"]), None


def _open_block(db: DB, store: str, day: str, seq: int) -> Optional[dict]:
    return db.fetch_one(
        f"SELECT block_seq, stream_start_ms, stream_end_ms, audio_ms, "
        f"wall_start_ms, wall_end_ms, n_vad_sessions, vad_sids, n_minutes, "
        f"minute_lo FROM {db.s}.blocks "
        f"WHERE store_id=%s AND day=%s AND session_seq=%s AND open=true "
        f"ORDER BY block_seq DESC LIMIT 1",
        (store, day, seq))


def _next_block_seq(db: DB, store: str, day: str, seq: int) -> int:
    r = db.fetch_one(
        f"SELECT COALESCE(MAX(block_seq),0)+1 AS n FROM {db.s}.blocks "
        f"WHERE store_id=%s AND day=%s AND session_seq=%s",
        (store, day, seq))
    return int(r["n"])


def _ensure_store_day(db: DB, cfg: Config, store: str, day: str) -> None:
    import uuid
    r = db.fetch_one(
        f"SELECT day_processing_id FROM {db.s}.store_days "
        f"WHERE store_id=%s AND day=%s", (store, day))
    if r is None:
        db.tx(
            f"""INSERT INTO {db.s}.store_days
                 (store_id, day, day_processing_id, status)
                 VALUES (%s,%s,%s,'active')
                 ON CONFLICT (store_id, day) DO NOTHING""",
            (store, day, str(uuid.uuid4())))
        db.event("store_day_opened", store, day)


def _update_store_day_audio(db: DB, store: str, day: str,
                            wall_start_ms: int, wall_end_ms: int,
                            n_vad: int) -> None:
    db.tx(
        f"""UPDATE {db.s}.store_days SET
              first_audio_wall_ms = LEAST(COALESCE(first_audio_wall_ms,
                                                   %s), %s),
              last_audio_wall_ms = GREATEST(COALESCE(last_audio_wall_ms,
                                                     %s), %s),
              n_vad_sessions = %s,
              n_sessions = (SELECT count(*) FROM {db.s}.sessions
                            WHERE store_id=%s AND day=%s),
              n_blocks = (SELECT count(*) FROM {db.s}.blocks
                          WHERE store_id=%s AND day=%s),
              updated_at = now()
            WHERE store_id=%s AND day=%s""",
        (wall_start_ms, wall_start_ms, wall_end_ms, wall_end_ms, n_vad,
         store, day, store, day, store, day))


def one_shot_scope(cfg: Config) -> tuple:
    """Scope fetch/claim one-shot-процесса по СВОЕМУ (день[, магазин]):
    строки других прогонов/дней не берём и не трогаем.
    24/7 (target_day=None) — глобальная обработка, scope пуст."""
    if cfg.one_shot and cfg.target_day:
        conds = ["day=%s"]
        params = [cfg.target_day]
        if cfg.target_store:
            conds.append("store_id=%s")
            params.append(cfg.target_store)
        return " AND " + " AND ".join(conds), params
    return "", []


def _enqueue_asr(db: DB, store: str, day: str, seq: int,
                 minute_no: int) -> None:
    db.tx(
        f"""INSERT INTO {db.s}.q_asr (store_id, day, session_seq, minute_no)
            VALUES (%s,%s,%s,%s)
            ON CONFLICT (store_id, day, session_seq, minute_no) DO NOTHING""",
        (store, day, seq, minute_no))


def _enqueue_nem(db: DB, store: str, day: str, seq: int,
                 blk: int) -> None:
    db.tx(
        f"""INSERT INTO {db.s}.q_nemotron
            (store_id, day, session_seq, block_seq)
            VALUES (%s,%s,%s,%s)
            ON CONFLICT (store_id, day, session_seq, block_seq) DO NOTHING""",
        (store, day, seq, blk))


def _minute_identity(frag: dict, sha_by_sid: Dict[str, Optional[str]]) -> dict:
    """Identity минуты для reuse-проверки (source = VAD-сессии среза)."""
    src = []
    for e in frag["sessions"]:
        src.append({"sid": e["session_id"], "off_ms": e["sess_off_ms"],
                    "dur_ms": e["dur_ms"],
                    "pcm_sha256": sha_by_sid.get(e["session_id"])})
    return {"algo_version": ALGO_VERSION,
            "source": src,
            "duration_ms": int(frag["end_local_ms"]
                               - frag["start_local_ms"])}


def _minute_reusable(db: DB, store: str, day: str, seq: int,
                     minute_no: int, frag: dict,
                     sha_by_sid: Dict[str, Optional[str]]) -> bool:
    """True — в PG есть completed-минута с identity, совпадающим с
    текущим источником (ре-инференс НЕ нужен)."""
    r = db.fetch_one(
        f"SELECT status, identity, duration_ms FROM {db.s}.minutes "
        f"WHERE store_id=%s AND day=%s AND session_seq=%s AND minute_no=%s",
        (store, day, seq, minute_no))
    if r is None or r["status"] != "completed":
        return False
    stored = r["identity"] or {}
    cur = _minute_identity(frag, sha_by_sid)
    if (stored.get("algo_version") != cur["algo_version"]
            or int(stored.get("duration_ms") or -1) != cur["duration_ms"]
            or stored.get("source") != cur["source"]):
        return False
    # sha источника обязаны быть уже известны (иначе решение за воркером)
    return all(s["pcm_sha256"] for s in cur["source"])


def _sync_open_block_minutes(db: DB, cfg: Config, store: str, day: str,
                             seq: int, blk_row: dict,
                             frag_cache: List[dict]) -> None:
    """Минуты open-блока: закрывшиеся (полностью покрытые) — строки +
    очередь; partial-хвост — не строки (ждёт закрытия блока)."""
    s = db.s
    if blk_row is None:
        # open-блок закрыт конкурентно (finalize close_session) между
        # UPDATE и re-fetch — явная ошибка, plan_error, повтор на
        # следующем проходе discovery (теперь планирование idempotent-но
        # устойчиво к out-of-order — регрессия 2026-12-08).
        raise RuntimeError(
            f"open block seq={seq} исчез перед синхронизацией минут "
            f"(конкурентное закрытие)")
    audio_ms = int(blk_row["audio_ms"])
    minute_lo = int(blk_row["minute_lo"])
    sids = blk_row["vad_sids"]
    sha_by_sid = {sid: r["pcm_sha256"] for sid, r in
                  ((sid, db.fetch_one(
                      f"SELECT pcm_sha256 FROM {s}.vad_sessions "
                      f"WHERE store_id=%s AND day=%s AND vad_sid=%s",
                      (store, day, sid))) for sid in sids)}
    frag_ms = cfg.frag_s * 1000
    n_full = audio_ms // frag_ms
    for i in range(n_full):
        no = minute_lo + i
        frag = frag_cache[i]
        if _minute_reusable(db, store, day, seq, no, frag, sha_by_sid):
            # completed с совпавшей identity — очередь сразу done
            db.tx(
                f"""INSERT INTO {s}.q_asr
                     (store_id, day, session_seq, minute_no, status,
                      finished_at)
                     VALUES (%s,%s,%s,%s,'done', now())
                     ON CONFLICT (store_id, day, session_seq, minute_no)
                     DO NOTHING""",
                (store, day, seq, no))
            continue
        # Регрессия 2026-12-09 (minutes_pkey): был exists-проверка +
        # голый INSERT (TOCTOU при конкурентном close_block из
        # finalize_poll -> duplicate key ИЛИ тихое затирание fragments
        # более старым снимком). Теперь — тот же защищённый upsert, что
        # в close_block: конфликт не падает, строка 'planned'
        # перезаписывается более полным снимком fragments, 'completed'
        # не трогается (identity/reuse решит воркер).
        db.tx(
            f"""INSERT INTO {s}.minutes
                  (store_id, day, session_seq, minute_no, block_seq,
                   wall_start_ms, wall_end_ms, duration_ms, partial,
                   fragments, status)
                  VALUES (%s,%s,%s,%s,%s,%s,%s,%s,false,%s,'planned')
                  ON CONFLICT (store_id, day, session_seq, minute_no)
                  DO UPDATE SET fragments=EXCLUDED.fragments,
                                duration_ms=EXCLUDED.duration_ms,
                                partial=EXCLUDED.partial,
                                updated_at=now()
                  WHERE minutes.status='planned'""",
            (store, day, seq, no, blk_row["block_seq"],
             int(frag["sessions"][0]["wall_start_ms"]),
             int(frag["sessions"][-1]["wall_end_ms"]),
             int(frag["end_local_ms"] - frag["start_local_ms"]),
             _json(frag)))
        _enqueue_asr(db, store, day, seq, no)


def _json(x) -> str:
    import json
    return json.dumps(x, ensure_ascii=False)


def close_block(db: DB, cfg: Config, store: str, day: str, seq: int,
                blk: int, reason: str) -> None:
    """Закрывает часовой блок: строки ВСЕХ минут (включая partial-хвост),
    очередь asr + очередь nemotron, open=false, status='ready'."""
    s = db.s
    row = db.fetch_one(
        f"SELECT * FROM {s}.blocks WHERE store_id=%s AND day=%s "
        f"AND session_seq=%s AND block_seq=%s",
        (store, day, seq, blk))
    if row is None or not row["open"]:
        return
    sids: List[str] = row["vad_sids"]
    sessions = block_sessions(db, store, day, seq, blk)
    csb = chunk_sizes_by_sid(db, store, day, sids)
    frags = build_fragments(sessions, cfg.frag_s, csb)
    audio_ms = int(row["audio_ms"])
    frag_ms = cfg.frag_s * 1000
    minute_lo = int(row["minute_lo"])
    sha_by_sid = {}
    for sid in sids:
        r = db.fetch_one(
            f"SELECT pcm_sha256 FROM {s}.vad_sessions "
            f"WHERE store_id=%s AND day=%s AND vad_sid=%s",
            (store, day, sid))
        sha_by_sid[sid] = r["pcm_sha256"] if r else None
    for i, frag in enumerate(frags):
        no = minute_lo + i
        partial = i >= audio_ms // frag_ms
        if _minute_reusable(db, store, day, seq, no, frag, sha_by_sid):
            db.tx(
                f"""INSERT INTO {s}.q_asr
                     (store_id, day, session_seq, minute_no, status,
                      finished_at)
                     VALUES (%s,%s,%s,%s,'done', now())
                     ON CONFLICT (store_id, day, session_seq, minute_no)
                     DO NOTHING""",
                (store, day, seq, no))
            continue
        db.tx(
            f"""INSERT INTO {s}.minutes
                 (store_id, day, session_seq, minute_no, block_seq,
                  wall_start_ms, wall_end_ms, duration_ms, partial, fragments,
                  status)
                 VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'planned')
                 ON CONFLICT (store_id, day, session_seq, minute_no)
                 DO UPDATE SET fragments=EXCLUDED.fragments,
                               duration_ms=EXCLUDED.duration_ms,
                               partial=EXCLUDED.partial,
                               updated_at=now()
                 WHERE minutes.status='planned'""",
            (store, day, seq, no, blk,
             int(frag["sessions"][0]["wall_start_ms"]),
             int(frag["sessions"][-1]["wall_end_ms"]),
             int(frag["end_local_ms"] - frag["start_local_ms"]),
             partial, _json(frag)))
        _enqueue_asr(db, store, day, seq, no)
    db.tx(
        f"""UPDATE {s}.blocks SET open=false, status='ready',
              n_minutes=%s, minute_hi=%s, updated_at=now()
            WHERE store_id=%s AND day=%s AND session_seq=%s AND block_seq=%s
              AND open=true""",
        (len(frags), minute_lo + len(frags) - 1, store, day, seq, blk))
    _enqueue_nem(db, store, day, seq, blk)
    db.event("block_closed", store, day,
             block=blk, session=seq, reason=reason, n_minutes=len(frags),
             audio_ms=audio_ms)


def close_session(db: DB, cfg: Config, store: str, day: str, seq: int,
                  reason: str) -> None:
    """Финализация непрерывной сессии (разрыв >5 s или конец дня):
    закрытие open-блока + status='finalized'."""
    ob = _open_block(db, store, day, seq)
    if ob is not None:
        close_block(db, cfg, store, day, seq, int(ob["block_seq"]),
                    f"session_close:{reason}")
    db.tx(
        f"UPDATE {db.s}.sessions SET status='finalized', finalized_at=now(), "
        f"updated_at=now() WHERE store_id=%s AND day=%s AND session_seq=%s "
        f"AND status='open'",
        (store, day, seq))
    db.event("session_closed", store, day, session=seq, reason=reason)


def _plan_block(db: DB, cfg: Config, store: str, day: str, seq: int,
                sid: str, start_ms: int, dur_ms: int) -> int:
    """Размещение VAD-сессии в блоке (race-safe; регрессия 2026-12-08).

    Раньше: finalize-тред мог закрыть open-блок МЕЖДУ чтением `ob` и
    append-UPDATE (`WHERE open=true` молча матчит 0 строк) — re-fetch
    возвращал None, `blk_row["audio_ms"]` падал на
    'NoneType' object is not subscriptable, а сессия оставалась
    'listed' (недопланированной). Теперь: rowcount append-UPDATE
    проверяется; блок, закрытый конкурентно, => сессия идёт в НОВЫЙ блок
    того же seq (stream продолжается с хвоста последнего закрытого блока —
    не с 0). Возвращает block_seq.
    """
    ob = _open_block(db, store, day, seq)
    if (ob is not None
            and int(ob["audio_ms"]) + dur_ms <= cfg.block_cap_ms):
        blk = int(ob["block_seq"])
        old_sids = list(ob["vad_sids"])
        added = sid not in old_sids
        new_sids = old_sids + ([sid] if added else [])
        n = db.tx_count(
            f"""UPDATE {db.s}.blocks SET
                  stream_end_ms = stream_end_ms + %s,
                  audio_ms = audio_ms + %s,
                  wall_end_ms = %s,
                  n_vad_sessions = n_vad_sessions + %s,
                  vad_sids = %s::jsonb,
                  updated_at=now()
                WHERE store_id=%s AND day=%s AND session_seq=%s
                  AND block_seq=%s AND open=true""",
            (dur_ms if added else 0, dur_ms if added else 0,
             start_ms + dur_ms, 1 if added else 0, _json(new_sids),
             store, day, seq, blk))
        if n > 0 or not added:
            _sync_open_block_minutes(
                db, cfg, store, day, seq, _open_block(db, store, day, seq),
                build_fragments(block_sessions(db, store, day, seq, blk),
                                cfg.frag_s,
                                chunk_sizes_by_sid(db, store, day, new_sids)))
            return blk
        # rowcount=0: блок закрыли конкурентно -> новый блок того же seq
        ob = None
    if ob is not None:
        close_block(db, cfg, store, day, seq, int(ob["block_seq"]),
                    "block_cap")
    blk = _next_block_seq(db, store, day, seq)
    # minute_lo = 1 + сумма n_minutes предыдущих (закрытых) блоков
    r = db.fetch_one(
        f"SELECT COALESCE(SUM(n_minutes),0) AS m FROM {db.s}.blocks "
        f"WHERE store_id=%s AND day=%s AND session_seq=%s "
        f"AND open=false",
        (store, day, seq))
    minute_lo = int(r["m"]) + 1
    # stream продолжает хвост последнего закрытого блока (раньше при
    # ob=None использовался 0 — обрыв stream; регрессия 2026-12-08)
    lastc = _last_closed_block(db, store, day, seq)
    stream_start = int(lastc["stream_end_ms"]) if lastc else 0
    db.tx(
        f"""INSERT INTO {db.s}.blocks
             (store_id, day, session_seq, block_seq, stream_start_ms,
              stream_end_ms, audio_ms, wall_start_ms, wall_end_ms,
              n_vad_sessions, vad_sids, nem_session_id, n_minutes,
              minute_lo, minute_hi, open, status)
             VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,1,%s,%s,0,%s,%s,true,
                     'planned')""",
        (store, day, seq, blk, stream_start, stream_start + dur_ms,
         dur_ms, start_ms, start_ms + dur_ms, _json([sid]),
         nem_session_id(day, store, seq, blk), minute_lo, minute_lo - 1))
    _sync_open_block_minutes(
        db, cfg, store, day, seq, _open_block(db, store, day, seq),
        build_fragments(block_sessions(db, store, day, seq, blk),
                        cfg.frag_s,
                        chunk_sizes_by_sid(db, store, day, [sid])))
    return blk


def plan_closed_vad(db: DB, cfg: Config, store: str, day: str,
                    vad: dict) -> None:
    """Главный вход: VAD-сессия закрыта (чанки 1..N, dur известна) —
    планируем: непрерывная сессия (gap-правило) -> блок -> минуты.

    vad = {sid, start_ms, dur_ms, n_chunks, total_pcm_bytes,
           chunks: [{chunk_id, s3_key, size_bytes}], mic}
    """
    sid = vad["sid"]
    start_ms = int(vad["start_ms"])
    dur_ms = int(vad["dur_ms"])
    _ensure_store_day(db, cfg, store, day)

    # Идемпотентность: state='closed' означает «СПОЛНОСТЬЮ спланирована»
    # (upsert с state='closed' — последняя запись функции). Повторный вызов
    # для такой сессии (retry после крэша в середине планирования) — no-op:
    # иначе повторились бы вставки в sessions/blocks/минуты.
    r0 = db.fetch_one(
        f"SELECT state FROM {db.s}.vad_sessions WHERE store_id=%s "
        f"AND day=%s AND vad_sid=%s", (store, day, sid))
    if r0 is not None and r0["state"] == "closed":
        return

    # Предшественник — ближайшая закрытая сессия СТРОГО ДО start_ms (не
    # глобальный максимум): «поздние» (out-of-order) сессии планируются,
    # а не висят в вечном «не по хронологии» (livelock, регрессия
    # 2026-12-08: сессия, упавшая при первом планировании, больше не
    # могла планироваться, пока план шёл дальше — день не финализировался).
    prev = prev_closed_before(db, store, day, start_ms)
    tail = last_planned_vad(db, store, day)
    max_seq = _max_seq(db, store, day)
    seq, gap_before = decide_seq(start_ms=start_ms, prev=prev, tail=tail,
                                 max_seq=max_seq,
                                 gap_threshold_ms=cfg.gap_threshold_ms)
    in_order = (tail is None or (prev is not None
                                 and tail["vad_sid"] == prev["vad_sid"]))
    # Out-of-order-продолжение, у которого seq ещё open и в open-блоке
    # уже есть сессии ПОЗЖЕ предшественника: прилепить нельзя (разворот
    # stream) — отдельная сессия. Практически недостижимо: пока сессия
    # пропущена, гэп до её наследника > threshold, и наследник открывает
    # свой seq; guard — на случай аномальных данных.
    if (prev is not None and not in_order and gap_before is None
            and seq == int(prev["session_seq"])):
        ob_chk = _open_block(db, store, day, seq)
        last_sids = list(ob_chk["vad_sids"]) if ob_chk else []
        if last_sids and last_sids[-1] != prev["vad_sid"]:
            seq, gap_before = max_seq + 1, (
                start_ms - (int(prev["wall_start_ms"])
                            + int(prev["dur_ms"])))
    if gap_before is not None and prev is not None and in_order:
        # новая непрерывная сессия на хвосте (классический in-order путь):
        # предыдущую финализируем
        close_session(db, cfg, store, day, int(prev["session_seq"]), "gap")

    if prev is None or gap_before is not None:
        db.tx(
            f"""INSERT INTO {db.s}.sessions
                 (store_id, day, session_seq, day_processing_id,
                  wall_start_ms, wall_end_ms, audio_ms, n_vad_sessions,
                  first_sid, last_sid, gap_before_ms, status)
                 VALUES (%s,%s,%s,(SELECT day_processing_id FROM {db.s}.
                     store_days WHERE store_id=%s AND day=%s),%s,%s,%s,1,%s,
                     %s,%s,'open')
                 ON CONFLICT (store_id, day, session_seq) DO UPDATE SET
                   wall_end_ms=EXCLUDED.wall_end_ms,
                   audio_ms=EXCLUDED.audio_ms,
                   n_vad_sessions=EXCLUDED.n_vad_sessions,
                   last_sid=EXCLUDED.last_sid,
                   updated_at=now()""",
            (store, day, seq, store, day, start_ms, start_ms + dur_ms,
             dur_ms, sid, sid, gap_before))
    else:
        # retry-идемпотентность: VAD уже прилеплена к сессии
        # (крэш между upsert-ом и state='closed') — не дублируем
        # audio_ms/n_vad
        srow = db.fetch_one(
            f"SELECT last_sid, status FROM {db.s}.sessions WHERE store_id=%s "
            f"AND day=%s AND session_seq=%s", (store, day, seq))
        if srow is not None and srow["last_sid"] == sid:
            # retry после крэша: строка уже обновлена. Сессия при этом
            # могла быть закрыта (finalize-sweep / gap) — reopen, иначе
            # новый open-блок зависнет: sweep закрывает только
            # status='open' (регрессия 2026-12-08: продолжение
            # finalized-сессии из out-of-order-планирования).
            if srow["status"] != "open":
                db.tx(
                    f"UPDATE {db.s}.sessions SET status='open', "
                    f"finalized_at=NULL, updated_at=now() "
                    f"WHERE store_id=%s AND day=%s AND session_seq=%s "
                    f"AND status<>'open'",
                    (store, day, seq))
        else:
            db.tx(
                f"""INSERT INTO {db.s}.sessions
                     (store_id, day, session_seq, day_processing_id,
                      wall_start_ms, wall_end_ms, audio_ms, n_vad_sessions,
                      first_sid, last_sid, gap_before_ms, status)
                     VALUES (%s,%s,%s,(SELECT day_processing_id FROM {db.s}.
                         store_days WHERE store_id=%s AND day=%s),
                         (SELECT wall_start_ms FROM {db.s}.sessions
                          WHERE store_id=%s AND day=%s AND session_seq=%s),
                         %s, (SELECT audio_ms FROM {db.s}.sessions
                          WHERE store_id=%s AND day=%s AND session_seq=%s) + %s,
                         (SELECT n_vad_sessions+1 FROM {db.s}.sessions
                          WHERE store_id=%s AND day=%s AND session_seq=%s),
                         (SELECT first_sid FROM {db.s}.sessions
                          WHERE store_id=%s AND day=%s AND session_seq=%s),
                         %s,%s,'open')
                     ON CONFLICT (store_id, day, session_seq) DO UPDATE SET
                       wall_end_ms=EXCLUDED.wall_end_ms,
                       audio_ms=EXCLUDED.audio_ms,
                       n_vad_sessions=EXCLUDED.n_vad_sessions,
                       last_sid=EXCLUDED.last_sid, status='open',
                       updated_at=now()""",
                (store, day, seq, store, day, store, day, seq,
                 start_ms + dur_ms, store, day, seq, dur_ms, store, day, seq,
                 store, day, seq, sid, gap_before))

    # state='closed' + session_seq в vad_sessions пишется в САМОМ КОНЦЕ
    # функции (после блоков/минут) — только тогда сессия считается
    # полностью спланированной (retry-семантика см. guard в начале).

    # state-переходы приложения (один физический микрофон): mic изменился
    if prev is not None:
        pmic = db.fetch_one(
            f"SELECT mic FROM {db.s}.vad_sessions WHERE store_id=%s "
            f"AND day=%s AND vad_sid=%s", (store, day, prev["vad_sid"]))
        prev_mic = pmic["mic"] if pmic else None
        mic = vad.get("mic")
        if prev_mic and mic and prev_mic != mic:
            db.tx(
                f"UPDATE {db.s}.vad_sessions SET state_log = "
                f"COALESCE(state_log, '[]'::jsonb) || %s::jsonb, "
                f"updated_at=now() WHERE store_id=%s AND day=%s "
                f"AND vad_sid=%s",
                (_json({"t_ms": start_ms, "from": prev_mic, "to": mic}),
                 store, day, sid))
            db.event("app_state_transition", store, day,
                     from_state=prev_mic, to_state=mic, at_ms=start_ms,
                     note=("один физический микрофон; переход состояния "
                           "приложения, НЕ новый аудиопоток"))

    # --- блок: open-блок сессии либо новый (race-safe, см. _plan_block) ---
    blk = _plan_block(db, cfg, store, day, seq, sid, start_ms, dur_ms)

    # Повторное появление аудио того же дня после финализации:
    # store_days -> active (day_reopened). Старые результаты НЕ удаляются
    # и НЕ пересчитываются; daily JSON перезапишется при следующей
    # финализации (полный день: старые + новые сессии).
    r = db.fetch_one(
        f"SELECT status FROM {db.s}.store_days WHERE store_id=%s AND day=%s",
        (store, day))
    if r is not None and r["status"] == "finalized":
        db.tx(
            f"UPDATE {db.s}.store_days SET status='active', "
            f"finalized_at=NULL, json_path=NULL, json_sha256=NULL, "
            f"updated_at=now() WHERE store_id=%s AND day=%s",
            (store, day))
        db.event("day_reopened", store, day, vad_sid=sid,
                 note=("повторное появление аудио того же дня: новая "
                       "непрерывная сессия, старые результаты сохранены"))

    # VAD-сессия в индекс: state='closed' + session_seq — ПОСЛЕДНЯЯ запись
    # функции (только тогда сессия полностью спланирована)
    db.tx(
        f"""INSERT INTO {db.s}.vad_sessions
              (store_id, day, session_seq, vad_sid, mic, wall_start_ms,
               dur_ms, n_chunks, total_pcm_bytes, chunks_json, state)
              VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'closed')
              ON CONFLICT (store_id, day, vad_sid) DO UPDATE SET
                session_seq=EXCLUDED.session_seq,
                wall_start_ms=EXCLUDED.wall_start_ms,
                dur_ms=EXCLUDED.dur_ms,
                n_chunks=EXCLUDED.n_chunks,
                total_pcm_bytes=EXCLUDED.total_pcm_bytes,
                chunks_json=EXCLUDED.chunks_json,
                state='closed', updated_at=now()""",
        (store, day, seq, sid, vad.get("mic"), start_ms, dur_ms,
         int(vad["n_chunks"]), int(vad["total_pcm_bytes"]),
         _json(vad["chunks"])))

    n_vad = db.fetch_one(
        f"SELECT count(*) AS n FROM {db.s}.vad_sessions "
        f"WHERE store_id=%s AND day=%s AND state='closed'",
        (store, day))["n"]
    _update_store_day_audio(db, store, day, start_ms, start_ms + dur_ms,
                            int(n_vad))
    log.info("planner: %s %s -> session %d block %s (gap=%s)",
             store[:31], sid[:24], seq, blk,
             gap_before if gap_before is not None else "0/cont")
