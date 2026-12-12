"""daily_diarization.asr_worker — воркер Parakeet Ultra (60-s минуты).

Очередь q_asr (транзакционная, per-store): строка минуты создаётся
планировщиком, когда минута ПОЛНОСТЬЮ покрыта закрытыми VAD-сессиями.

Один элемент = одна техническая минута (frag_s=60):
  1. claim (status pending -> active, attempts+1);
  2. reuse-проверка ДО inference: строка minutes completed с identity,
     совпадающей с ТЕКУЩИМ источником (pcm_sha256 VAD-сессий среза) —
     пере-инференс НЕ делаем (очередь -> done);
  3. PCM минуты = конкатенация срезов pcm.wav VAD-сессий (spool,
     16k s16) по манифесту фрагмента (sess_off_ms/dur_ms);
  4. ParakeetClient.run(wav) — 1 запрос на минуту (60 s);
  5. слова -> abs wall ms (piecewise по манифесту фрагмента, как в
     проверенном run_nofilter) + флаг boundary_artifact (слово в 250 ms
     от 30-s границы внутри минуты — нативный чанк модели, диагностический
     флаг, слова НЕ исключаются);
  6. В ОДНОЙ транзакции: minutes (status=completed, words JSONB, identity,
     model_version) + q_asr (status=done). БД — источник правды: строка
     закоммичена ДО любых state-файлов (state-файлов у сервиса нет).

Пустой результат (0 слов) — НОРМАЛЬНО для этого датасета.
"""
from __future__ import annotations

import json
import logging
import time
from typing import List, Optional

import numpy as np

from .config import Config
from .db import DB
from .planner import (FragBoundaryError, frag_local2wall, one_shot_scope,
                      _minute_identity)
from .spool import slice_session, verify
from .triton_client import ParakeetClient
from .wavutil import pcm_to_wav_bytes, SR

log = logging.getLogger("dd.asr")

BOUNDARY_TOL_MS = 250      # как в проверенном run_nofilter
NATIVE_CHUNK_MS = 30_000   # нативный чанк Parakeet Ultra


def _minute_source_sha(db: DB, store: str, day: str,
                       frag: dict) -> List[dict]:
    """Источник минуты: VAD-сессии среза (sid, off, dur, pcm_sha256)."""
    out = []
    for e in frag["sessions"]:
        r = db.fetch_one(
            f"SELECT pcm_sha256 FROM {db.s}.vad_sessions "
            f"WHERE store_id=%s AND day=%s AND vad_sid=%s",
            (store, day, e["session_id"]))
        out.append({"sid": e["session_id"], "off_ms": int(e["sess_off_ms"]),
                    "dur_ms": int(e["dur_ms"]),
                    "pcm_sha256": r["pcm_sha256"] if r else None})
    return out


def _minute_pcm(cfg: Config, store: str, day: str, frag: dict,
                dur_ms: int) -> np.ndarray:
    """PCM минуты (16k s16) из срезов spool; жёсткая ошибка на нехватке."""
    parts: List[np.ndarray] = []
    for e in frag["sessions"]:
        parts.append(slice_session(cfg, store, day, e["session_id"],
                                   int(e["sess_off_ms"]), int(e["dur_ms"])))
    pcm = np.concatenate(parts)
    need = int(dur_ms) * SR // 1000
    if len(pcm) != need:
        raise RuntimeError(
            f"минута {frag['no']}: PCM {len(pcm)} сэмплов != нужно {need}")
    return pcm


def _words_out(frag: dict, res: dict, dur_ms: int) -> List[dict]:
    """Слова Parakeet -> abs wall ms (piecewise), как в run_nofilter.

    Граничная семантика (фикс 2026-12-11, см. planner.frag_local2wall):
    start — строгий (начало слова на правом крае = следующий фрагмент);
    end — допускает точный правый край (слово, заканчивающееся ровно
    в конце 60-s минуты, мапится в wall-конец фрагмента, НЕ теряется
    и НЕ режется).
    """
    bounds = [k * NATIVE_CHUNK_MS
              for k in range(1, int(dur_ms) // NATIVE_CHUNK_MS + 1)]
    out = []
    for i, w in enumerate(res["words"] or []):
        ls = float(w.get("start_s", 0.0)) * 1000.0
        le = float(w.get("end_s", 0.0)) * 1000.0
        a0 = frag_local2wall(frag, ls, edge="start")
        a1 = frag_local2wall(frag, le, edge="end")
        sid0 = ""
        for e in frag["sessions"]:
            if e["off_ms"] <= ls < e["off_ms"] + e["dur_ms"]:
                sid0 = e["session_id"]
                break
        near = any(abs(le - b) <= BOUNDARY_TOL_MS
                   or abs(ls - b) <= BOUNDARY_TOL_MS for b in bounds)
        item = {
            "word_idx": i, "word": str(w.get("word", "")),
            "local_start_s": round(float(w.get("start_s", 0.0)), 3),
            "local_end_s": round(float(w.get("end_s", 0.0)), 3),
            "abs_start_ms": a0, "abs_end_ms": a1, "session_id": sid0,
        }
        if near:
            item["boundary_artifact"] = True
        out.append(item)
    return out


def process_one(db: DB, cfg: Config, client: ParakeetClient) -> bool:
    """Один элемент очереди. True — обработано, False — пусто."""
    scope, sparams = one_shot_scope(cfg)
    row = db.fetch_one(
        f"""SELECT item_id, store_id, day, session_seq, minute_no, attempts
            FROM {db.s}.q_asr WHERE status='pending'{scope}
            ORDER BY item_id LIMIT 1""", tuple(sparams))
    if row is None:
        return False
    iid = int(row["item_id"])
    store, day = row["store_id"], row["day"]
    seq, mn = int(row["session_seq"]), int(row["minute_no"])

    mrow = db.fetch_one(
        f"SELECT duration_ms, fragments, status, identity FROM {db.s}."
        f"minutes WHERE store_id=%s AND day=%s AND session_seq=%s "
        f"AND minute_no=%s", (store, day, seq, mn))
    if mrow is None:
        db.tx(f"UPDATE {db.s}.q_asr SET status='failed', error='нет строки "
              f"minutes', finished_at=now() WHERE item_id=%s", (iid,))
        return True

    frag = mrow["fragments"]
    cur_src = _minute_source_sha(db, store, day, frag)

    # --- reuse ДО inference (identity = источник + длительность) ---
    if mrow["status"] == "completed" and mrow["identity"]:
        stored = mrow["identity"]
        if (all(s["pcm_sha256"] for s in cur_src)
                and stored.get("source") == cur_src
                and int(stored.get("duration_ms", -1)) == int(mrow["duration_ms"])):
            db.tx(f"""UPDATE {db.s}.q_asr SET status='done',
                           finished_at=now() WHERE item_id=%s""", (iid,))
            if not cfg.replay_compat:
                db.event("asr_reuse", store, day, minute=mn)
            log.info("asr %s %s м%d: reuse (identity совпала) — без inference",
                     store[:24], day, mn)
            return True

    # --- claim (атомарный: guard status='pending'; если строку уже
    # забирает другой воркер — тихо пропускаем) ---
    if db.tx_count(f"""UPDATE {db.s}.q_asr
                         SET status='active', claimed_at=now(),
                             attempts=attempts+1
                         WHERE item_id=%s AND status='pending'""",
                  (iid,)) == 0:
        return False
    t0 = time.monotonic()
    try:
        pcm = _minute_pcm(cfg, store, day, frag, mrow["duration_ms"])
        wav = pcm_to_wav_bytes(pcm)
        res = client.run(wav)
        words = _words_out(frag, res, int(mrow["duration_ms"]))
        # identity — ТОЧНО по контракту планировщика (_minute_identity):
        # algo_version + source + duration_ms (reuse на re-plan)
        identity = _minute_identity(
            frag, {e["sid"]: e["pcm_sha256"] for e in cur_src})
        db.tx(
            f"""UPDATE {db.s}.minutes SET status='completed', n_words=%s,
                       words=%s, model_version=%s, identity=%s, error=NULL,
                       completed_at=now(), updated_at=now()
                WHERE store_id=%s AND day=%s AND session_seq=%s
                  AND minute_no=%s""",
            (len(words), json.dumps(words, ensure_ascii=False),
             f"{cfg.parakeet_model}@v1",
             json.dumps(identity, ensure_ascii=False),
             store, day, seq, mn))
        db.tx(f"""UPDATE {db.s}.q_asr SET status='done', finished_at=now()
                     WHERE item_id=%s""", (iid,))
        if not cfg.replay_compat:
            db.event("asr_inferred", store, day, minute=mn, n_words=len(words),
                     wall_s=round(time.monotonic() - t0, 2))
        log.info("asr %s %s м%d: %d слов (%.1fs)", store[:24], day, mn,
                 len(words), time.monotonic() - t0)
        return True
    except Exception as e:  # noqa: BLE001
        n = int(row["attempts"]) + 1
        # 2026-12-07: статус — ПАРАМЕТР, а не f-string-литерал. Старый код
        # давал `SET status=pending` (без кавычек) -> `column "pending"
        # does not exist` -> обработчик ошибки падал сам, и заявленная
        # строка оставалась 'active' ВЕЧНО (инцидент 12-04: m86, 10 ч).
        # 2026-12-11: детерминированная ошибка timestamp-маппинга
        # (FragBoundaryError) НЕ ретраится: повторный запрос модели не
        # изменит её ответ (инцидент bench4s: m57/m19 — 4 пустых
        # ретрая + 120 мин merge-столла). Сразу 'failed' + диагностика;
        # one-shot детектит dead-end и выходит с exit 4 (main.py).
        non_retry = isinstance(e, FragBoundaryError)
        err = str(e)[:500]
        if non_retry:
            err = f"(non-retryable) {err}"
        db.tx(f"""UPDATE {db.s}.q_asr
                       SET status=%s, error=%s, claimed_at=NULL
                     WHERE item_id=%s""",
              ("failed" if (non_retry or n > cfg.max_retries)
               else "pending", err, iid))
        db.event("asr_error", store, day, minute=mn, attempt=n,
                 error=err, non_retry=non_retry)
        log.warning("asr %s %s м%d: %s (attempt %d%s)", store[:24], day,
                    mn, e, n, ", non-retryable" if non_retry else "")
        return True


STALE_CLAIM_SEC = 900  # claim старше 15 мин без результата = сирота


def _requeue_stale(db: DB, cfg: Config, queue: str) -> None:
    """Исцеление: 'active'-строки без результата вернуть в 'pending'.

    Защита от сиротского claim'а (инцидент 12-04: падение обработчика
    ошибки оставило m86 'active' на 10 ч -> блок s1b2 не смержился ->
    день не финализировался -> one-shot ждал вечно). Вызывается ТОЛЬКО
    при пустой очереди (process_one == False), т.е. никогда не мешает
    строке, которую обрабатывают. Scope = scope claim'а (one_shot_scope):
    строки других прогонов не трогаем."""
    try:
        scope, sparams = one_shot_scope(cfg)
        n = db.tx_count(
            f"UPDATE {db.s}.{queue} SET status='pending', claimed_at=NULL "
            f"WHERE status='active' AND claimed_at IS NOT NULL "
            f"AND claimed_at < now() - make_interval(secs => %s){scope}",
            (STALE_CLAIM_SEC, *sparams))
        if n:
            log.warning("%s: %d stale 'active' (старше %d c) -> 'pending'",
                        queue, n, STALE_CLAIM_SEC)
    except Exception as e:  # noqa: BLE001
        log.warning("%s stale-requeue: %s", queue, e)


def run_worker(db: DB, cfg: Config, stop) -> None:
    """Цикл воркера: claim -> inference -> commit; опрос q_asr."""
    client = ParakeetClient(cfg.triton_http, cfg.parakeet_model,
                            cfg.triton_timeout_sec, cfg.max_retries)
    while not stop():
        try:
            if not (client.live() and client.ready()):
                db.event("asr_worker_wait", None, None,
                         reason="triton/parakeet не готов")
                time.sleep(cfg.worker_poll_sec * 2)
                continue
            if not process_one(db, cfg, client):
                _requeue_stale(db, cfg, "q_asr")
                time.sleep(cfg.worker_poll_sec)
        except Exception as e:  # noqa: BLE001 — сокет/БД: исцеление
            log.warning("asr worker: %s", e)
            db.event("asr_worker_error", None, None, error=str(e)[:300])
            time.sleep(cfg.worker_poll_sec)
