"""live_dd.asr_worker — воркер Parakeet Ultra (60-s минуты).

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

from .config import Config, retry_backoff, today_day
from .db import DB
from .planner import frag_local2wall, one_shot_scope, _minute_identity
from .spool import slice_session, verify
from .triton_client import ParakeetClient
from .wavutil import pcm_to_wav_bytes, SR

log = logging.getLogger("ld.asr")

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
    """Слова Parakeet -> abs wall ms (piecewise), как в run_nofilter."""
    bounds = [k * NATIVE_CHUNK_MS
              for k in range(1, int(dur_ms) // NATIVE_CHUNK_MS + 1)]
    out = []
    for i, w in enumerate(res["words"] or []):
        ls = float(w.get("start_s", 0.0)) * 1000.0
        le = float(w.get("end_s", 0.0)) * 1000.0
        # Clamp к последнему сэмплу фрагмента: слово может кончиться
        # ровно в конце ASR-ввода (t == dur_ms), а домен piecewise-
        # отображения — [0, dur_ms) (тот же clamp, что в nem_worker:
        # min(g1, part_len - 1)). Без clamp: ValueError "t_local вне
        # сессий фрагмента" (edge-case, найден интеграцией 2026-12-08).
        le = min(le, float(dur_ms) - 1.0)
        a0 = frag_local2wall(frag, ls)
        a1 = frag_local2wall(frag, le)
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
    # Выбор задачи (ТЗ): ЗАДАЧА = одна (store, day, session, minute) —
    # аудио разных магазинов НИКОГДА не смешивается в одну задачу/батч.
    # Баланс по магазинам: n_active ASC — свободные магазины первыми
    # (каждый воркер берёт РАЗНЫЙ магазин, где это возможно); при одном
    # магазине воркеры параллельно берут его минуты. Retry-backoff:
    # строки с next_retry_at в будущем не выбираются.
    # Дедупликация — атомарный claim-UPDATE ниже (status='pending' guard).
    # Приоритет дня (регрессия 2026-12-09): ЖИВОЙ день (сегодня в
    # LIVE_TIMEZONE) инференсится ПЕРВЫМ, прошлые дни — потом
    # (хронологически). Без этого backfill старых дней (12-03..12-08,
    # ~20 тыс. минут) стоял в голове очереди и голодал текущий день:
    # 12-09 не успевал финализоваться днём (последний ASR 12-09 был
    # 08:54, пока catch-up гонял 12-03). Спулинг старых дней
    # (retention-защита) идёт в catch-up/ревизии независимо от
    # инференс-порядка, поэтому retention не страдает.
    live_day = today_day(cfg.tz)
    row = db.fetch_one(
        f"""SELECT q.item_id, q.store_id, q.day, q.session_seq,
                   q.minute_no, q.attempts
            FROM {db.s}.q_asr q
            WHERE q.status='pending'
              AND (q.next_retry_at IS NULL OR q.next_retry_at <= now())
              {scope}
            ORDER BY
              -- Приоритеты (2026-12-09; окно 2026-12-13):
              --   0 — живой день (и будущие: q.day >= live_day);
              --   1 — окно [LIVE_PRIORITY_DAY, live_day):
              --      2026-12-13: catch-up 12.11–12.12 (LIVE_PRIORITY_DAY
              --      = 2026-12-11);
              --   2 — остальные (старше priority): только после дренажа
              --      целевых; новые задачи для них не ставятся
              --      (discovery._priority_floor_day).
              CASE WHEN q.day >= %s THEN 0
                   WHEN q.day >= %s THEN 1
                   ELSE 2 END ASC,
              (SELECT count(*) FROM {db.s}.q_asr a
                WHERE a.status='active' AND a.store_id=q.store_id) ASC,
              q.day, q.session_seq, q.minute_no, q.item_id
            LIMIT 1""", tuple(sparams) + (live_day, cfg.live_priority_day))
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
        # Retry/backoff (ТЗ): экспоненциальный next_retry_at
        # (base * 2^(n-1), cap); ошибка ОДНОГО магазина не блокирует
        # другие — строка просто не выбирается до истечения backoff.
        if n > cfg.max_retries:
            db.tx(f"""UPDATE {db.s}.q_asr
                           SET status=%s, error=%s, claimed_at=NULL,
                               next_retry_at=NULL
                         WHERE item_id=%s""",
                   ("failed", str(e)[:500], iid))
        else:
            backoff = retry_backoff(n, cfg.retry_backoff_base_sec,
                                    cfg.retry_backoff_cap_sec)
            db.tx(f"""UPDATE {db.s}.q_asr
                           SET status=%s, error=%s, claimed_at=NULL,
                               next_retry_at=now() + make_interval(secs => %s)
                         WHERE item_id=%s""",
                   ("pending", str(e)[:500], backoff, iid))
        db.event("asr_error", store, day, minute=mn, attempt=n,
                 error=str(e)[:500],
                 backoff_s=(0 if n > cfg.max_retries else
                            retry_backoff(n, cfg.retry_backoff_base_sec,
                                          cfg.retry_backoff_cap_sec)))
        log.warning("asr %s %s м%d: %s (attempt %d)", store[:24], day, mn,
                    e, n)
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
    # 2026-12-12: Parakeet — инстанс P (nemotron-triton-1), отдельный
    # эндпоинт LIVE_PARAKEET_HTTP (cfg.parakeet_http; legacy-фолбэк —
    # LIVE_TRITON_HTTP).
    client = ParakeetClient(cfg.parakeet_http, cfg.parakeet_model,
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
