"""live_dd.nem_worker — накопительный поток Nemotron diarization (60-min).

2026-12-12 (архитектура 4 инстанса GPU1):
  * DIARIZATION_WORKERS УБРАН — параллельных воркеров нет. ЕДИНЫЙ
    накопительный поток берёт блоки ВСЕХ магазинов по мере закрытия
    (приоритет дня как прежде; магазин в задачу не «закрепляется»);
  * инференс — NemotronPool (4 инстанса, sequence_batching): блок
    привязан к одному инстансу детерминированно (все запросы блока —
    на него; сессия не мигрирует в полёте), sequence headers
    (sequence_id/sequence_start/sequence_end) обязательны (Triton 2.75:
    400 без correlation ID), failover на другой готовый инстанс — только
    целиком, с начала блока (новая сессия).

Очередь q_nemotron (транзакционная, per-store): строка блока создаётся,
когда часовой блок ЗАКРЫТ (block_cap 3600000 ms или конец сессии).

Один элемент = один часовой блок (<= 3600000 ms реального аудио):
  * stateful-сессия модели per блок: nem_session_id
    (nf_<day8>_<store31>_s<seq>b<blk>); is_first — первый запрос блока,
    is_last — последний (финализация на границе блока);
  * запросы по 60.0 s (LIVE_NEMOTRON_REQUEST_SEC — ОКНО стриминг-запроса,
    НЕ длительность блока: блок = block_cap_ms (60 мин), на модели — одна
    stateful-сессия per блок; проверено: 60 запросов/блок, последний может
    быть короче; внутри модели — 2.0-s чанки на стороне Triton);
    t_start — от начала блока (сек);
  * segments — КУМУЛЯТИВНО (берём результат последнего запроса);
  * wall-преобразование: piecewise по манифесту блока (stream-мс блока
    -> abs wall ms), НИКАКОЙ тишины в гэпах (stream = только реальное
    аудио VAD-сессий блока, порядок — timestamp из ID).

Гэпы >5 s НЕ попадают внутрь блока: планировщик разрезает непрерывную
сессию до блока на разрыве (новая сессия — новая stateful-сессия).
Слияние результатов через разрыв — ЗАПРЕЩЕНО (speaker_id каждого блока
локален; глобальные ID в пределах непрерывной сессии делает merge).

Крэш-восстановление: блок в полёте пере-инференсируется целиком
(stateful-состояние модели живёт на GPU; готовых БЛОКОВ в БД это не
затрагивает — reuse-проверка identity ДО inference).
"""
from __future__ import annotations

import json
import logging
import time
from typing import List

import numpy as np

from .config import Config, retry_backoff, today_day
from .db import DB
from .planner import (build_fragments, block_sessions, chunk_sizes_by_sid,
                      one_shot_scope, stream2wall, wall_of_stream)
from .spool import slice_session, verify
from .triton_client import NemotronClient, NemotronPool
from .wavutil import SR

log = logging.getLogger("ld.nem")


def _block_pcm_fragment(cfg: Config, store: str, day: str,
                        frag: dict) -> np.ndarray:
    """PCM одного 60-s фрагмента блока (16k s16) из срезов spool."""
    parts: List[np.ndarray] = []
    for e in frag["sessions"]:
        parts.append(slice_session(cfg, store, day, e["session_id"],
                                   int(e["sess_off_ms"]), int(e["dur_ms"])))
    return np.concatenate(parts)


def _block_identity(db: DB, cfg: Config, store: str, day: str,
                    seq: int, blk: int, sids: List[str],
                    audio_ms: int, n_req: int, nem_id: str) -> dict:
    src = []
    for sid in sids:
        r = db.fetch_one(
            f"SELECT pcm_sha256, dur_ms FROM {db.s}.vad_sessions "
            f"WHERE store_id=%s AND day=%s AND vad_sid=%s", (store, day, sid))
        src.append({"sid": sid,
                    "pcm_sha256": r["pcm_sha256"] if r else None,
                    "dur_ms": int(r["dur_ms"]) if r else None})
    return {"algo": "dd_nofilter/v1",
            "model": f"{cfg.nemotron_model}@v1",
            "protocol": ("http-binary, mode=streaming, request_s=60.0, "
                         "t_start от начала блока, stateful per block, "
                         "финализация на границе блока (is_last)"),
            "nem_session_id": nem_id,
            "audio_ms": int(audio_ms), "n_requests": int(n_req),
            "source": src}


def process_one(db: DB, cfg: Config, pool: NemotronPool) -> bool:
    scope, sparams = one_shot_scope(cfg)
    # Выбор задачи: ЗАДАЧА = один (store, day, session, block) —
    # аудио разных магазинов НИКОГДА не смешивается в одну задачу/батч.
    # 2026-12-12: ЕДИНЫЙ накопительный поток (DIARIZATION_WORKERS убран):
    # блоки ВСЕХ магазинов берутся по мере закрытия; магазин в поток не
    # «закрепляется» (бывший n_active-баланс per-store воркерам больше не
    # нужен — активных задач одновременно одна). Retry-backoff:
    # next_retry_at в будущем — строка не выбирается.
    # Дедупликация — атомарный claim-UPDATE ниже (status='pending' guard).
    # Приоритет дня (регрессия 2026-12-09): ЖИВОЙ день инференсится
    # ПЕРВЫМ, прошлые — потом (см. asr_worker.process_one).
    live_day = today_day(cfg.tz)
    row = db.fetch_one(
        f"""SELECT q.item_id, q.store_id, q.day, q.session_seq,
                   q.block_seq, q.attempts
            FROM {db.s}.q_nemotron q
            WHERE q.status='pending'
              AND (q.next_retry_at IS NULL OR q.next_retry_at <= now())
              {scope}
            ORDER BY
              -- Приоритеты (см. asr_worker; окно 2026-12-13):
              --   0 — живой день;
              --   1 — окно [LIVE_PRIORITY_DAY, live_day): catch-up
              --      12.11–12.12 (LIVE_PRIORITY_DAY=2026-12-11);
              --   2 — остальные: только после дренажа целевых.
              CASE WHEN q.day >= %s THEN 0
                   WHEN q.day >= %s THEN 1
                   ELSE 2 END ASC,
              -- (2026-12-12: n_active-баланс убран — единый поток)
              q.day, q.session_seq, q.block_seq, q.item_id
            LIMIT 1""", tuple(sparams) + (live_day, cfg.live_priority_day))
    if row is None:
        return False
    iid = int(row["item_id"])
    store, day = row["store_id"], row["day"]
    seq, blk = int(row["session_seq"]), int(row["block_seq"])

    brow = db.fetch_one(
        f"""SELECT audio_ms, vad_sids, nem_session_id, status, identity
            FROM {db.s}.blocks WHERE store_id=%s AND day=%s
            AND session_seq=%s AND block_seq=%s""", (store, day, seq, blk))
    if brow is None:
        db.tx(f"UPDATE {db.s}.q_nemotron SET status='failed', "
              f"error='нет строки blocks', finished_at=now() "
              f"WHERE item_id=%s", (iid,))
        return True

    sids: List[str] = brow["vad_sids"]
    audio_ms = int(brow["audio_ms"])
    nem_id = brow["nem_session_id"]
    sessions = block_sessions(db, store, day, seq, blk)
    csb = chunk_sizes_by_sid(db, store, day, sids)
    frags = build_fragments(sessions, int(cfg.nem_request_s), csb)
    pieces = stream2wall(frags)
    n_req = len(frags)
    cur_ident = _block_identity(db, cfg, store, day, seq, blk, sids,
                                audio_ms, n_req, nem_id)

    # --- reuse ДО inference ---
    if brow["status"] != "failed" and brow["identity"]:
        stored = brow["identity"]
        if (all(s["pcm_sha256"] for s in cur_ident["source"])
                and stored == cur_ident):
            db.tx(f"UPDATE {db.s}.q_nemotron SET status='done', "
                  f"finished_at=now() WHERE item_id=%s", (iid,))
            db.event("nem_reuse", store, day, session=seq, block=blk)
            log.info("nem %s %s s%db%d: reuse (identity совпала)",
                     store[:24], day, seq, blk)
            return True
        # identity разошлась — исходник изменился: результат невалиден.
        # blocks.identity сбрасываем И НЕВАЛИДИРУЕМ старую строку
        # nemotron_blocks (иначе merge возьмёт сегменты чужого
        # источника), пока пере-инференс не перезапишет её.
        db.tx_multi([
            (f"""UPDATE {db.s}.blocks SET status='ready', identity=NULL,
                           updated_at=now() WHERE store_id=%s AND day=%s
                           AND session_seq=%s AND block_seq=%s""",
             (store, day, seq, blk)),
            (f"""UPDATE {db.s}.nemotron_blocks
                           SET status='failed',
                               error='identity mismatch: источник изменился',
                               updated_at=now()
                           WHERE store_id=%s AND day=%s
                           AND session_seq=%s AND block_seq=%s""",
             (store, day, seq, blk)),
        ])

    # --- выбор инстанса (2026-12-13: пул 4 инстансов, ФИКСИРОВАННОЕ
    # закрепление по МАГАЗИНУ — store_assignment.yaml) ---
    # reuse (выше) живого инстанса НЕ требует. Если закреплённый за
    # магазином инстанс не live+ready — failover на другой (блок
    # пере-инференсируется с начала — новая stateful-сессия). Если ни
    # один инстанс не live+ready — строку НЕ claim'им (остаётся pending,
    # цикл дождётся). ВСЕ запросы блока пойдут на ОДИН выбранный
    # инстанс (stateful-сессия не мигрирует в полёте; sequence headers —
    # внутри NemotronClient).
    client = pool.pick_ready(store)
    if client is None:
        log.warning("nem %s %s s%db%d: нет live+ready инстансов — жду "
                    "(строка не claim'ена)", store[:24], day, seq, blk)
        return False

    # --- claim (атомарный: guard status='pending') ---
    if db.tx_count(f"""UPDATE {db.s}.q_nemotron
                         SET status='active', claimed_at=now(),
                             attempts=attempts+1
                         WHERE item_id=%s AND status='pending'""",
                  (iid,)) == 0:
        return False
    db.tx(f"""UPDATE {db.s}.blocks SET status='processing', updated_at=now()
                   WHERE store_id=%s AND day=%s AND session_seq=%s
                     AND block_seq=%s""", (store, day, seq, blk))
    log.info("nem %s %s s%db%d: инференс @ %s (sequence_params=%s)",
             store[:24], day, seq, blk, client.base_url,
             client.sequence_params)
    t_h = time.monotonic()
    try:
        segments: List[dict] = []
        state_json = ""
        req_log = []
        part_len = audio_ms
        for k, frag in enumerate(frags):
            pcm = _block_pcm_fragment(cfg, store, day, frag)
            res = client.infer_chunk(
                pcm, nem_id, is_first=(k == 0), is_last=(k == n_req - 1),
                t_start=float(k * cfg.nem_request_s), mode="streaming")
            segments = res["segments"]
            state_json = res["stream_state"]
            req_log.append({"k": k, "t_start_s": float(k * cfg.nem_request_s),
                            "n_samples": int(pcm.size),
                            "wall_s": round(float(res["wall_s"]), 3),
                            "n_segments_cum": len(segments)})
            if (k + 1) % 10 == 0 or k == n_req - 1:
                log.info("nem %s %s s%db%d: запрос %d/%d (segs=%d)",
                         store[:24], day, seq, blk, k + 1, n_req,
                         len(segments))

        # --- wall-преобразование (part-relative -> abs wall ms) ---
        wall_segs = []
        for sg in segments:
            g0 = int(round(float(sg["start"]) * 1000))
            g1 = int(round(float(sg["end"]) * 1000))
            wall_segs.append({
                "start": sg["start"], "end": sg["end"],
                "speaker": int(sg.get("speaker", 0)),
                "confidence": sg.get("confidence"),
                "abs_start_ms": wall_of_stream(pieces, g0),
                "abs_end_ms": wall_of_stream(pieces, min(g1, part_len - 1)),
            })

        # ВАЖНО (баг v5, 2026-12-05): строка nemotron_blocks ранее
        # ОБНОВЛЯЛАСЬ, но НИГДЕ НЕ СОЗДАВАЛАСЬ — merge ждал
        # nstatus='completed' вечно и результаты терялись. Теперь:
        # INSERT ... ON CONFLICT DO UPDATE + identity в blocks —
        # АТОМАРНО в одной транзакции (merge видит строку; повторный
        # прогон видит identity -> reuse без пере-инференса).
        db.tx_multi([
            (f"""INSERT INTO {db.s}.nemotron_blocks
                     (store_id, day, session_seq, block_seq, nem_session_id,
                      status, audio_ms, wall_start_ms, wall_end_ms,
                      n_requests, n_segments, segments_json,
                      raw_stream_state, req_log, identity, completed_at)
                 VALUES (%s,%s,%s,%s,%s,'completed',%s,%s,%s,%s,%s,%s,
                         %s,%s,%s,now())
                 ON CONFLICT (store_id, day, session_seq, block_seq)
                 DO UPDATE SET status='completed',
                               audio_ms=EXCLUDED.audio_ms,
                               wall_start_ms=EXCLUDED.wall_start_ms,
                               wall_end_ms=EXCLUDED.wall_end_ms,
                               n_requests=EXCLUDED.n_requests,
                               n_segments=EXCLUDED.n_segments,
                               segments_json=EXCLUDED.segments_json,
                               raw_stream_state=EXCLUDED.raw_stream_state,
                               req_log=EXCLUDED.req_log,
                               identity=EXCLUDED.identity,
                               error=NULL,
                               completed_at=now(),
                               updated_at=now()""",
             (store, day, seq, blk, nem_id, audio_ms,
              wall_of_stream(pieces, 0),
              wall_of_stream(pieces, part_len - 1),
              n_req, len(wall_segs),
              json.dumps(wall_segs, ensure_ascii=False),
              state_json, json.dumps(req_log, ensure_ascii=False),
              json.dumps(cur_ident, ensure_ascii=False))),
            (f"""UPDATE {db.s}.q_nemotron SET status='done',
                       finished_at=now() WHERE item_id=%s""", (iid,)),
            (f"""UPDATE {db.s}.blocks SET status='completed',
                       identity=%s, updated_at=now()
                       WHERE store_id=%s AND day=%s
                       AND session_seq=%s AND block_seq=%s""",
             (json.dumps(cur_ident, ensure_ascii=False),
              store, day, seq, blk)),
        ])
        db.event("nem_inferred", store, day, session=seq, block=blk,
                 n_segments=len(wall_segs), n_requests=n_req,
                 endpoint=client.base_url,
                 wall_s=round(time.monotonic() - t_h, 2))
        log.info("nem %s %s s%db%d: %d segs, %d req (%.1fs)",
                 store[:24], day, seq, blk, len(wall_segs), n_req,
                 time.monotonic() - t_h)
        return True
    except Exception as e:  # noqa: BLE001
        n = int(row["attempts"]) + 1
        # 2026-12-07: статус — ПАРАМЕТР, а не f-string-литерал (тот же
        # баг, что в asr_worker.py:183 — `SET status=pending` без кавычек
        # ронял обработчик ошибки, и заявленная строка оставалась
        # 'active' вечно; на 12-04 это застопорило день на m86).
        # Retry/backoff (ТЗ): экспоненциальный next_retry_at
        # (base * 2^(n-1), cap); ошибка ОДНОГО магазина не блокирует
        # другие — строка просто не выбирается до истечения backoff.
        if n > cfg.max_retries:
            db.tx(f"""UPDATE {db.s}.q_nemotron
                           SET status=%s, error=%s, claimed_at=NULL,
                               next_retry_at=NULL
                         WHERE item_id=%s""",
                   ("failed", str(e)[:500], iid))
        else:
            backoff = retry_backoff(n, cfg.retry_backoff_base_sec,
                                    cfg.retry_backoff_cap_sec)
            db.tx(f"""UPDATE {db.s}.q_nemotron
                           SET status=%s, error=%s, claimed_at=NULL,
                               next_retry_at=now() + make_interval(secs => %s)
                         WHERE item_id=%s""",
                   ("pending", str(e)[:500], backoff, iid))
        db.tx(f"""UPDATE {db.s}.blocks SET status='ready',
                       updated_at=now() WHERE store_id=%s AND day=%s
                       AND session_seq=%s AND block_seq=%s""",
              (store, day, seq, blk))
        db.event("nem_error", store, day, session=seq, block=blk,
                 attempt=n, error=str(e)[:500],
                 backoff_s=(0 if n > cfg.max_retries else
                            retry_backoff(n,
                                           cfg.retry_backoff_base_sec,
                                           cfg.retry_backoff_cap_sec)))
        log.warning("nem %s %s s%db%d: %s (attempt %d)",
                    store[:24], day, seq, blk, e, n)
        return True


STALE_CLAIM_SEC = 900  # claim старше 15 мин без результата = сирота


def _requeue_stale(db: DB, cfg: Config) -> None:
    """Исцеление: 'active'-строки q_nemotron без результата -> 'pending',
    их блоки 'processing' -> 'ready'. Вызывается ТОЛЬКО при пустой
    очереди (process_one == False). Scope = scope claim'а."""
    try:
        scope, sparams = one_shot_scope(cfg)
        rows = db.fetch(
            f"""SELECT item_id, store_id, day, session_seq, block_seq
                FROM {db.s}.q_nemotron
                WHERE status='active' AND claimed_at IS NOT NULL
                AND claimed_at < now() - make_interval(secs => %s){scope}""",
            (STALE_CLAIM_SEC, *sparams))
        for r in rows:
            db.tx(f"UPDATE {db.s}.q_nemotron SET status='pending', "
                  f"claimed_at=NULL WHERE item_id=%s", (r["item_id"],))
            db.tx(f"UPDATE {db.s}.blocks SET status='ready', "
                  f"updated_at=now() WHERE store_id=%s AND day=%s "
                  f"AND session_seq=%s AND block_seq=%s",
                  (r["store_id"], r["day"], r["session_seq"],
                   r["block_seq"]))
        if rows:
            log.warning("q_nemotron: %d stale 'active' (старше %d c) "
                        "-> 'pending' (+блоки -> 'ready')",
                        len(rows), STALE_CLAIM_SEC)
    except Exception as e:  # noqa: BLE001
        log.warning("q_nemotron stale-requeue: %s", e)


def run_worker(db: DB, cfg: Config, stop) -> None:
    # 2026-12-12: ОДИН накопительный поток (DIARIZATION_WORKERS убран)
    # + пул 4 инстансов (LIVE_NEMOTRON_ENDPOINTS). Блоки ВСЕХ магазинов
    # берутся по мере закрытия; 2026-12-13: каждый магазин закреплён
    # ФИКСИРОВАННО за одним инстансом (store_assignment.yaml, 5 магазинов
    # на инстанс); sequence-batching headers обязательны (sequence_params).
    pool = NemotronPool(cfg.nemotron_endpoints, cfg.nemotron_model,
                        cfg.nemotron_timeout_sec, 2,
                        sequence_params=cfg.nemotron_sequence_params,
                        store_to_inst=cfg.store_assignment.store_to_inst)
    log.info("nem-accumulator: %d инстансов: %s (sequence_params=%s); "
             "закрепление (20 магазинов x 4 инстанса, sha256=%s): %s",
             len(pool.clients), [c.base_url for c in pool.clients],
             pool.sequence_params,
             cfg.store_assignment.sha256[:12],
             [list(t) for t in cfg.store_assignment.instance_stores])
    while not stop():
        try:
            if pool.n_ready() == 0:
                time.sleep(cfg.worker_poll_sec * 2)
                continue
            if not process_one(db, cfg, pool):
                _requeue_stale(db, cfg)
                time.sleep(cfg.worker_poll_sec)
        except Exception as e:  # noqa: BLE001
            log.warning("nem-accumulator: %s", e)
            db.event("nem_worker_error", None, None, error=str(e)[:300])
            time.sleep(cfg.worker_poll_sec)
