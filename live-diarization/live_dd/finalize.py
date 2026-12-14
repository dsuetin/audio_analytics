"""live_dd.finalize — конец дня + daily JSON.

Правила конца дня (зафиксированы):
  (a) LIVE_DAY_IDLE_MS (30 минут) БЕЗ нового S3-аудио для магазина.
      Последняя активность = last_audio_wall_ms store_days (обновляется
      на каждую спланированную VAD-сессию);
  (b) АБСОЛЮТНЫЙ конец дня (2026-12-13): LIVE_DAY_HARD_END_HOUR
      (default 20:00 MSK, LIVE_TIMEZONE) — день завершается
      ПРИНУДИТЕЛЬНО (закрытие сессий/sequence_end, daily JSON,
      checkpoint) независимо от idle. Ден определяется автоматически
      (LIVE_TIMEZONE), хардкода дат НЕТ; сервис НЕ останавливается,
      следующий день — автоматически. Аудио после 20:00 (если появится)
      — повторное открытие дня, JSON перезаписывается при следующей
      финализации (полный день: старые + новые сессии).

Финализация store+day:
  1. закрыть все open-сессии (close_session — закрывает open-блок,
     очередь nemotron, status finalized);
  2. readiness: все блоки merged, обе очереди пусты, нет failed;
  3. daily JSON: reports/diarization_daily/<store31>/<date>.json
     (атомарно) + копия в S3 art-бакет (если доступен);
  4. store_days: status='finalized', json_path/json_sha256,
     n_words/n_segments/n_speakers/coverage_pct.

Повторное появление аудио того же дня: планировщик ОТКРЫВАЕТ НОВУЮ
непрерывную сессию (gap >5 s) и переводит store_days в 'active'
(day_reopened) — старые результаты НЕ удаляются и НЕ пересчитываются
(все они в БД), daily JSON ПЕРЕЗАПИСЫВАЕТСЯ при следующей финализации
(полный день: старые + новые сессии). Файл — НЕ immutable.

Coverage (зафиксированное определение, 83.09 % на 2026-12-01): доля
СЛОВ, пересекающихся хотя бы с одним сегментом (интервальная логика,
любой спикер).
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import time
from typing import Dict, List, Optional, Tuple

from .config import Config, day_hard_end_ms
from .db import DB
from .planner import close_session
from .spool import store31
from .wavutil import WAV_HDR

log = logging.getLogger("ld.finalize")


def end_of_day_reached(now_ms: int, day: str, last_audio_wall_ms,
                       cfg: Config) -> bool:
    """Правило конца дня для store+day (чистая функция, unit-testable):
    True — финализация допустима:
      (a) >= LIVE_DAY_IDLE_MS БЕЗ нового S3-аудио, ИЛИ
      (b) now >= абсолютный конец дня (LIVE_DAY_HARD_END_HOUR, default
          20:00 MSK) — принудительно (задача 2026-12-13).
    last_audio_wall_ms is None — аудио не было: правило НЕ останавливает
    (readiness-проверка без блоков не пройдёт)."""
    if last_audio_wall_ms is None:
        return True
    if now_ms - int(last_audio_wall_ms) >= cfg.day_idle_ms:
        return True
    return now_ms >= day_hard_end_ms(day, cfg.tz, cfg.day_hard_end_h)


def _day_ready(db: DB, store: str, day: str) -> bool:
    r = db.fetch_one(
        f"""SELECT
             (SELECT count(*) FROM {db.s}.sessions
               WHERE store_id=%s AND day=%s AND status='open') AS n_open,
             (SELECT count(*) FROM {db.s}.blocks
               WHERE store_id=%s AND day=%s AND status <> 'merged')
                 AS n_unmerged,
             (SELECT count(*) FROM {db.s}.q_asr
               WHERE store_id=%s AND day=%s
                 AND status IN ('pending','active')) AS n_qasr,
             (SELECT count(*) FROM {db.s}.q_nemotron
               WHERE store_id=%s AND day=%s
                 AND status IN ('pending','active')) AS n_qnem,
             (SELECT count(*) FROM {db.s}.minutes
               WHERE store_id=%s AND day=%s AND status='failed')
                 AS n_min_failed,
             (SELECT count(*) FROM {db.s}.nemotron_blocks
               WHERE store_id=%s AND day=%s AND status='failed')
                 AS n_nem_failed,
             (SELECT count(*) FROM {db.s}.blocks) AS n_blocks
            """, (store, day, store, day, store, day, store, day,
                  store, day, store, day))
    return (int(r["n_open"]) == 0 and int(r["n_unmerged"]) == 0
            and int(r["n_qasr"]) == 0 and int(r["n_qnem"]) == 0
            and int(r["n_min_failed"]) == 0 and int(r["n_nem_failed"]) == 0
            and int(r["n_blocks"]) > 0)


def finalize_store_day(db: DB, cfg: Config, s3, store: str, day: str,
                       force: bool = False,
                       now_ms: Optional[int] = None) -> bool:
    now_ms = now_ms or int(time.time() * 1000)
    sd = db.fetch_one(
        f"SELECT * FROM {db.s}.store_days WHERE store_id=%s AND day=%s",
        (store, day))
    if sd is None:
        return False
    if sd["status"] == "finalized" and not force:
        return False
    if not force and not end_of_day_reached(
            now_ms, day, sd.get("last_audio_wall_ms"), cfg):
        return False

    # 1) закрыть open-сессии
    for srow in db.fetch(
            f"SELECT session_seq FROM {db.s}.sessions WHERE store_id=%s "
            f"AND day=%s AND status='open' ORDER BY session_seq",
            (store, day)):
        close_session(db, cfg, store, day, int(srow["session_seq"]),
                      "day_finalize")

    if not _day_ready(db, store, day):
        return False

    # 2) daily JSON
    data = build_daily_json(db, cfg, store, day)
    # строка store_days ещё не переведена в finalized (обновление ниже) —
    # фиксируем фактический статус сгенерированного снимка
    data["status"] = "finalized"
    path, sha = _write_json_file(cfg, store, day, data)
    key = f"diarization_daily/{store31(store)}/{day}.json"
    s3.put_artifact(key, json.dumps(data, ensure_ascii=False).encode())

    # 3) store_days finalized
    sm = data["summary"]
    n_fin = int(db.kv_get(f"fin_count:{store}:{day}") or 0) + 1
    db.kv_set(f"fin_count:{store}:{day}", n_fin)
    db.tx(
        f"""UPDATE {db.s}.store_days SET status='finalized',
                   finalized_at=now(), json_path=%s, json_sha256=%s,
                   n_words=%s, n_segments=%s, n_speakers=%s,
                   coverage_pct=%s,
                   meta=jsonb_build_object('n_finalizations', %s),
                   updated_at=now()
            WHERE store_id=%s AND day=%s""",
        (path, sha, sm["n_words"], sm["n_segments"], sm["n_speakers"],
         sm["coverage_pct"], n_fin, store, day))
    db.event("day_finalized", store, day, json_path=path,
             json_sha256=sha[:16], n_finalizations=n_fin,
             n_words=sm["n_words"], n_segments=sm["n_segments"],
             coverage_pct=sm["coverage_pct"])
    log.info("finalize %s %s: JSON -> %s (%.2f%% coverage, %d слов, "
             "%d segs, %d спикеров, финализация #%d)",
             store[:24], day, path, sm["coverage_pct"], sm["n_words"],
             sm["n_segments"], sm["n_speakers"], n_fin)
    return True


def finalize_poll(db: DB, cfg: Config, s3,
                  busy: Optional[set] = None) -> List[Tuple[str, str]]:
    """busy — дни, которые СЕЙЧАС планирует другой поток (catch-up/
    reconcile; тот же shared-set, что и discovery). Регрессия 2026-12-09:
    finalize по дню, который планируют, гонится с планером за одними и
    теми же минутами open-блока: close_block (upsert) vs
    _sync_open_block_minutes (был голый INSERT) -> duplicate key
    minutes_pkey ИЛИ тихое затирание fragments более старым снимком
    (30 с аудио сессии терялись из ASR-входа). Для прошедших дней
    idle-проверка ВСЕГДА проходит, поэтому без busy-фильтра финализация
    конкурентного дня запускалась каждый poll (30 c)."""
    out = []
    for r in db.fetch(
            f"SELECT store_id, day, last_audio_wall_ms "
            f"FROM {db.s}.store_days WHERE status='active'"):
        if r["last_audio_wall_ms"] is None:
            continue
        if busy is not None and r["day"] in busy:
            continue
        try:
            if finalize_store_day(db, cfg, s3, r["store_id"], r["day"]):
                out.append((r["store_id"], r["day"]))
        except Exception as e:  # noqa: BLE001
            log.warning("finalize %s %s: %s", r["store_id"][:24],
                        r["day"], e)
            db.event("finalize_error", r["store_id"], r["day"],
                     error=str(e)[:500])
    return out


# ---------------------------------------------------------------------------
# daily JSON
# ---------------------------------------------------------------------------
def build_daily_json(db: DB, cfg: Config, store: str, day: str) -> dict:
    sd = db.fetch_one(
        f"SELECT * FROM {db.s}.store_days WHERE store_id=%s AND day=%s",
        (store, day))
    from .config import day_start_ms, day_end_ms
    d_start = day_start_ms(day, cfg.tz)
    d_end = day_end_ms(day, cfg.tz)

    # --- блоки: sid -> (session_seq, block_seq) ---
    sid2blk: Dict[str, Tuple[int, int]] = {}
    blocks_by_sess: Dict[int, List[dict]] = {}
    for b in db.fetch(
            f"""SELECT block_seq, session_seq, stream_start_ms,
                       stream_end_ms, audio_ms, wall_start_ms, wall_end_ms,
                       n_vad_sessions, vad_sids, nem_session_id, n_minutes,
                       minute_lo, minute_hi, status
                FROM {db.s}.blocks
                WHERE store_id=%s AND day=%s
                ORDER BY session_seq, block_seq""", (store, day)):
        blocks_by_sess.setdefault(int(b["session_seq"]), []).append(b)
        for sid in b["vad_sids"]:
            sid2blk[sid] = (int(b["session_seq"]), int(b["block_seq"]))

    vad_rows = db.fetch(
        f"""SELECT vad_sid, session_seq, mic, wall_start_ms, dur_ms,
                   n_chunks, total_pcm_bytes, pcm_sha256, chunks_json,
                   state, state_log
            FROM {db.s}.vad_sessions
            WHERE store_id=%s AND day=%s ORDER BY wall_start_ms, vad_sid""",
        (store, day))

    # --- сессии с блоками/сегментами/словами/спикерами ---
    sessions_out: List[dict] = []
    all_words: List[Tuple[int, int, int]] = []      # (a0, a1, spk_global)
    all_segs: List[Tuple[int, int]] = []            # (a0, a1)
    n_segments_total = 0
    n_speakers_total = 0
    total_speech_ms = 0

    for srow in db.fetch(
            f"""SELECT session_seq, wall_start_ms, wall_end_ms, audio_ms,
                       n_vad_sessions, first_sid, last_sid, gap_before_ms,
                       status
                FROM {db.s}.sessions
                WHERE store_id=%s AND day=%s ORDER BY session_seq""",
            (store, day)):
        seq = int(srow["session_seq"])
        blk_list: List[dict] = []
        sess_spk: Dict[int, dict] = {}
        offset = 0
        for b in blocks_by_sess.get(seq, []):
            blk = int(b["block_seq"])
            nrow = db.fetch_one(
                f"""SELECT n_requests, n_segments, segments_json
                    FROM {db.s}.nemotron_blocks
                    WHERE store_id=%s AND day=%s AND session_seq=%s
                    AND block_seq=%s""", (store, day, seq, blk))
            segs_json = (nrow["segments_json"] if nrow else []) or []
            wmap = db.fetch(
                f"""SELECT word_idx, abs_start_ms, abs_end_ms, word,
                           speaker_id, method, reason, vad_sid
                    FROM {db.s}.word_map
                    WHERE store_id=%s AND day=%s AND session_seq=%s
                    AND block_seq=%s ORDER BY abs_start_ms, word_idx""",
                (store, day, seq, blk))
            minutes = db.fetch(
                f"""SELECT minute_no, wall_start_ms, wall_end_ms,
                           duration_ms, partial, n_words, status
                    FROM {db.s}.minutes
                    WHERE store_id=%s AND day=%s AND session_seq=%s
                    AND block_seq=%s ORDER BY minute_no""",
                (store, day, seq, blk))
            spk_rows = db.fetch(
                f"""SELECT speaker_id, model_id, n_segments,
                           total_speech_ms, first_ms, last_ms
                    FROM {db.s}.speakers
                    WHERE store_id=%s AND day=%s AND session_seq=%s
                    AND block_seq=%s ORDER BY speaker_id""",
                (store, day, seq, blk))

            segs_out = []
            for sg in segs_json:
                g = int(sg["speaker"]) + 1 + offset
                a0, a1 = int(sg["abs_start_ms"]), int(sg["abs_end_ms"])
                text_words = [w for w in wmap
                              if int(w["speaker_id"]) == g
                              and int(w["abs_end_ms"]) > a0
                              and int(w["abs_start_ms"]) < a1]
                segs_out.append({
                    "speaker_id": g,
                    "speaker_model_id": int(sg["speaker"]) + 1,
                    "start_ms": a0, "end_ms": a1,
                    "conf": round(float(sg.get("confidence") or 0.0), 4),
                    "text": " ".join(w["word"] for w in text_words),
                    "n_words": len(text_words),
                })
                all_segs.append((a0, a1))
                n_segments_total += 1
                total_speech_ms += a1 - a0

            words_out = [{
                "word_idx": int(w["word_idx"]), "word": w["word"],
                "start_ms": int(w["abs_start_ms"]),
                "end_ms": int(w["abs_end_ms"]),
                "speaker_id": int(w["speaker_id"]),
                "vad_sid": w["vad_sid"], "method": w["method"],
                "reason": w["reason"],
            } for w in wmap]
            for w in wmap:
                all_words.append((int(w["abs_start_ms"]),
                                  int(w["abs_end_ms"]),
                                  int(w["speaker_id"])))

            spks_out = [{
                "speaker_id": int(r["speaker_id"]),
                "model_id": int(r["model_id"]),
                "n_segments": int(r["n_segments"]),
                "total_speech_ms": int(r["total_speech_ms"]),
                "first_ms": int(r["first_ms"]), "last_ms": int(r["last_ms"]),
            } for r in spk_rows]
            for r in spk_rows:
                g = int(r["speaker_id"])
                a = sess_spk.setdefault(g, {
                    "speaker_id": g, "n_segments": 0, "total_speech_ms": 0,
                    "first_ms": int(r["first_ms"]),
                    "last_ms": int(r["last_ms"])})
                a["n_segments"] += int(r["n_segments"])
                a["total_speech_ms"] += int(r["total_speech_ms"])
                a["first_ms"] = min(a["first_ms"], int(r["first_ms"]))
                a["last_ms"] = max(a["last_ms"], int(r["last_ms"]))
            n_speakers_total += len(spk_rows)

            blk_list.append({
                "block_seq": blk, "nem_session_id": b["nem_session_id"],
                "stream_start_ms": int(b["stream_start_ms"]),
                "stream_end_ms": int(b["stream_end_ms"]),
                "audio_ms": int(b["audio_ms"]),
                "wall_start_ms": int(b["wall_start_ms"]),
                "wall_end_ms": int(b["wall_end_ms"]),
                "n_vad_sessions": int(b["n_vad_sessions"]),
                "vad_sids": list(b["vad_sids"]),
                "n_minutes": int(b["n_minutes"]),
                "n_requests": int(nrow["n_requests"]) if nrow else None,
                "n_segments": len(segs_out),
                "minutes": [{
                    "minute_no": int(m["minute_no"]),
                    "wall_start_ms": int(m["wall_start_ms"]),
                    "wall_end_ms": int(m["wall_end_ms"]),
                    "duration_ms": int(m["duration_ms"]),
                    "partial": bool(m["partial"]),
                    "n_words": int(m["n_words"] or 0),
                    "status": m["status"],
                } for m in minutes],
                "speakers": spks_out,
                "segments": segs_out,
                "words": words_out,
            })
            model_max = max((int(r["model_id"]) for r in spk_rows),
                            default=0)
            offset += model_max

        sessions_out.append({
            "session_seq": seq,
            "wall_start_ms": int(srow["wall_start_ms"]),
            "wall_end_ms": int(srow["wall_end_ms"]),
            "audio_ms": int(srow["audio_ms"]),
            "gap_before_ms": (int(srow["gap_before_ms"])
                              if srow["gap_before_ms"] is not None
                              else None),
            "first_sid": srow["first_sid"], "last_sid": srow["last_sid"],
            "n_vad_sessions": int(srow["n_vad_sessions"]),
            "status": srow["status"],
            "n_speakers": len(sess_spk),
            "speakers": [sess_spk[g] for g in sorted(sess_spk)],
            "blocks": blk_list,
        })

    # --- audio pieces: по чанкам исходного S3 (session-relative stream) ---
    audio_pieces: List[dict] = []
    vad_out: List[dict] = []
    for v in vad_rows:
        cum = 0
        for c in (v["chunks_json"] or []):
            dur = max(0, int(c["size_bytes"]) - WAV_HDR) // 32
            seqb, blk = sid2blk.get(v["vad_sid"], (None, None))
            audio_pieces.append({
                "session_seq": seqb, "block_seq": blk,
                "stream_start_ms": cum, "dur_ms": dur,
                "wall_start_ms": int(v["wall_start_ms"]) + cum,
                "s3_key": c["s3_key"], "bucket": cfg.s3_src_bucket,
            })
            cum += dur
        vad_out.append({
            "vad_sid": v["vad_sid"],
            "session_seq": int(v["session_seq"])
            if v["session_seq"] is not None else None,
            "mic": v["mic"],
            "wall_start_ms": int(v["wall_start_ms"]),
            "dur_ms": int(v["dur_ms"]),
            "n_chunks": int(v["n_chunks"]),
            "total_pcm_bytes": int(v["total_pcm_bytes"]),
            "pcm_sha256": v["pcm_sha256"],
            "state": v["state"],
            "state_log": v["state_log"],
        })

    # --- coverage (доля слов с перекрытием хотя бы одним сегментом) ---
    all_segs.sort()
    n_cov = 0
    for a0, a1, _spk in all_words:
        for s0, s1 in all_segs:
            if s0 >= a1:
                break
            if s1 > a0:
                n_cov += 1
                break
    n_words = len(all_words)
    coverage = round(100.0 * n_cov / n_words, 2) if n_words else 0.0
    n_attributed = sum(1 for _, _, g in all_words if g > 0)

    # --- разрывы > gap_threshold (явная секция для Viewer) ---
    gaps_out: List[dict] = []
    for srow in db.fetch(
            f"""SELECT session_seq, wall_start_ms, gap_before_ms,
                       n_vad_sessions
                FROM {db.s}.sessions
                WHERE store_id=%s AND day=%s AND gap_before_ms IS NOT NULL
                ORDER BY session_seq""", (store, day)):
        gaps_out.append({
            "session_seq": int(srow["session_seq"]),
            "gap_before_ms": int(srow["gap_before_ms"]),
            "wall_after_ms": int(srow["wall_start_ms"]),
            "n_vad_sessions_after": int(srow["n_vad_sessions"]),
        })

    # --- reuse / ошибки (события воркеров за store+day) ---
    ruse = db.fetch_one(
        f"""SELECT
             count(*) FILTER (WHERE event='asr_reuse') AS asr_reuse,
             count(*) FILTER (WHERE event='asr_inferred') AS asr_inferred,
             count(*) FILTER (WHERE event='nem_reuse') AS nem_reuse,
             count(*) FILTER (WHERE event='nem_inferred') AS nem_inferred,
             count(*) FILTER (WHERE event='plan_error') AS plan_error,
             count(*) FILTER (WHERE event='discovery_error') AS disc_error,
             count(*) FILTER (WHERE event='asr_error') AS asr_error,
             count(*) FILTER (WHERE event='nem_error') AS nem_error
            FROM {db.s}.events WHERE store_id=%s AND day=%s""",
        (store, day))
    models_used = sorted({
        r["model_version"] for r in db.fetch(
            f"""SELECT DISTINCT model_version FROM {db.s}.minutes
                WHERE store_id=%s AND day=%s AND model_version IS NOT NULL""",
            (store, day))} |
        {r["model"] for r in db.fetch(
            f"""SELECT identity->>'model' AS model
                FROM {db.s}.nemotron_blocks
                WHERE store_id=%s AND day=%s AND identity IS NOT NULL""",
            (store, day)) if r["model"]})

    audio_ms_total = sum(int(s["audio_ms"]) for s in sessions_out)
    # текущая финализация будет номером (предыдущие + 1)
    n_fin_prev = int(db.kv_get(f"fin_count:{store}:{day}") or 0)
    data = {
        "format": "diarization_daily/v1",
        "format_version": 1,
        # replay-режим: фиксированная метка (LIVE_FIXED_GENERATED_AT_MS)
        # для байтовой воспроизводимости; по умолчанию — wall-clock
        "generated_at_ms": (cfg.fixed_generated_at_ms
                            if cfg.fixed_generated_at_ms is not None
                            else int(time.time() * 1000)),
        "store": store, "store31": store31(store), "date": day,
        "day_processing_id": sd["day_processing_id"],
        "status": sd["status"],
        "timezone": str(cfg.tz),
        "day_start_ms": d_start, "day_end_ms": d_end,
        # --- метаданные запуска/источника (для внешнего Viewer) ---
        "source": {
            "type": "s3",
            "bucket": cfg.s3_src_bucket,
            "prefix": cfg.s3_src_prefix,
            "s3_key_pattern": ("audio/<YYYYMMDD>-<HHMMSS>-<store>-<mic>"
                               "-<uuid>/<chunk_id:06d>.wav"),
            "audio_format": "WAV 16 kHz mono int16 (переменная длина)",
            "note": ("воспроизведение — ТОЛЬКО исходные S3-объекты "
                     "(audio_pieces); обработанного/фильтрованного аудио "
                     "в конвейере нет"),
        },
        "config": {
            "algo_version": "dd_nofilter/v1",
            "variant": "original_no_filter",
            "gap_threshold_ms": cfg.gap_threshold_ms,
            "day_idle_ms": cfg.day_idle_ms,
            "block_cap_ms": cfg.block_cap_ms,
            "asr_minute_ms": cfg.frag_s * 1000,
            "nemotron_request_s": cfg.nem_request_s,
            "nemotron_chunk_s": cfg.nem_chunk_s,
        },
        "summary": {
            "wall_start_ms": (min((int(s["wall_start_ms"])
                                   for s in sessions_out), default=None)),
            "wall_end_ms": (max((int(s["wall_end_ms"])
                                 for s in sessions_out), default=None)),
            "total_audio_ms": audio_ms_total,
            "n_vad_sessions": len(vad_out),
            "n_sessions": len(sessions_out),
            "n_blocks": sum(len(v) for v in blocks_by_sess.values()),
            "n_minutes": sum(int(b["n_minutes"])
                             for s in sessions_out for b in s["blocks"]),
            "n_words": n_words,
            "n_words_attributed": n_attributed,
            "n_unknown": n_words - n_attributed,
            "n_segments": n_segments_total,
            "total_speech_ms": total_speech_ms,
            "n_speakers": n_speakers_total,
            "n_words_with_overlap": n_cov,
            "coverage_pct": coverage,
            "models": {"asr": f"{cfg.parakeet_model}@v1",
                       "diarization": f"{cfg.nemotron_model}@v1"},
            "algo_version": "dd_nofilter/v1",
        },
        "sessions": sessions_out,
        "vad_sessions": vad_out,
        "audio_pieces": audio_pieces,
        "gaps": gaps_out,
        "processing": {
            "day_processing_id": sd["day_processing_id"],
            "first_audio_wall_ms": (int(sd["first_audio_wall_ms"])
                                    if sd.get("first_audio_wall_ms")
                                    else None),
            "last_audio_wall_ms": (int(sd["last_audio_wall_ms"])
                                   if sd.get("last_audio_wall_ms")
                                   else None),
            "finalized_at": (sd["finalized_at"].isoformat()
                             if sd.get("finalized_at") else None),
            "n_finalizations": n_fin_prev + 1,
            "models_used": models_used,
            "reuse": {
                "note": ("сколько результатов ВЗЯТО ИЗ ХРАНИЛИЩА без "
                         "пере-инференса (identity совпала) vs сколько "
                         "вычислено новым inference"),
                "asr_minutes_reused": int(ruse["asr_reuse"]),
                "asr_minutes_inferred": int(ruse["asr_inferred"]),
                "nem_blocks_reused": int(ruse["nem_reuse"]),
                "nem_blocks_inferred": int(ruse["nem_inferred"]),
            },
            "errors": {
                "plan": int(ruse["plan_error"]),
                "discovery": int(ruse["disc_error"]),
                "asr": int(ruse["asr_error"]),
                "nem": int(ruse["nem_error"]),
            },
        },
    }
    return data


def _write_json_file(cfg: Config, store: str, day: str,
                     data: dict) -> Tuple[str, str]:
    d = os.path.join(cfg.reports_daily_dir, store31(store))
    os.makedirs(d, exist_ok=True)
    path = os.path.join(d, f"{day}.json")
    payload = json.dumps(data, ensure_ascii=False, indent=1)
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        f.write(payload)
    os.replace(tmp, path)
    sha = hashlib.sha256(payload.encode()).hexdigest()
    return path, sha
