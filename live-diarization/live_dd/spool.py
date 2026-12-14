"""live_dd.spool — локальный кэш ИСХОДНЫХ сессий (S3 read-only).

Раскладка на compose-томе dd_spool (поддирекция nofilter — старый кэш
сервиса не трогаем):

  <spool>/nofilter/<store31>/<day8>/<sid>/
      chunk_000001.wav ...  — raw-объекты S3 побайтово (read cache);
      pcm.wav               — WAV 16k mono s16: КОНКАТЕНАЦИЯ PCM чанков
                              1..N (заголовок 44 байта), без тишины;
      meta.json             — {vad_sid, store, day, wall_start_ms, dur_ms,
                              n_chunks, total_pcm_bytes, pcm_sha256,
                              chunks:[{chunk_id,s3_key,size_bytes}],
                              spooled_at_ms}

pcm_sha256 = sha256(сырого PCM без заголовка) — ИДЕНТИЧНОСТЬ источника для
reuse-проверок. verify() перед каждым использованием: meta + pcm.wav +
sha256 — при несоответствии переспул (только из S3, без моделей).
Загрузка чанков из S3 — ОГРАНИЧЕННЫМ пулом потоков
(LIVE_SPOOL_DOWNLOAD_WORKERS, по умолчанию 8; 1 = серийно, как раньше);
порядок и результат побайтово совпадают с серийной загрузкой.
Один физический микрофон на магазин: сессии разных состояний приложения
(вакалов_артем / Подтвердите личность! / ...) — один поток, здесь они
просто отдельные VAD-сессии в хронологии.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, List, Optional, Tuple

import numpy as np

from .config import Config
from .s3io import S3IO
from .sidutil import sid_start_ms
from .wavutil import pcm_to_wav_bytes, parse_wav_pcm, sha256_bytes, SR

log = logging.getLogger("ld.spool")

# per-sid блоки (несколько воркеров могут требовать одну сессию).
# RLock: spool_session() вызывает verify() ВНУТРИ своего with _sid_lock(sid),
# повторный захват того же лока тем же потоком допустим (обычный
# threading.Lock здесь давал бы deadlock — найдено при прогоне 2026-12-01).
_LOCKS: Dict[str, threading.RLock] = {}
_LOCKS_GUARD = threading.Lock()


def _sid_lock(sid: str) -> threading.RLock:
    with _LOCKS_GUARD:
        lk = _LOCKS.get(sid)
        if lk is None:
            lk = threading.RLock()
            _LOCKS[sid] = lk
        return lk


# Долгоживущий общий пул download-воркеров (один на процесс).
# Регрессия 2026-12-09: прежний ThreadPoolExecutor(8) СОЗДАВАЛСЯ НА
# КАЖДУЮ сессию — при catch-up ~100-140 сессий/мин = 800-1200 потоков/мин
# (churn стеков и, через дефект кэша DB-коннектов, соединений). Общий пул:
# потоки переиспользуются, суммарная конкурентность GET ограничена
# (<= пул S3-клиента, max_pool_connections=50). Размер =
# LIVE_SPOOL_DOWNLOAD_WORKERS * LIVE_DISCOVERY_STORE_WORKERS (пик
# прежней схемы: 6 магазинов * 8 = 48), кап 64.
_DL_POOL: Optional[ThreadPoolExecutor] = None
_DL_POOL_LOCK = threading.Lock()


def _download_pool(cfg: Config) -> ThreadPoolExecutor:
    global _DL_POOL
    with _DL_POOL_LOCK:
        if _DL_POOL is None:
            size = min(64, max(1, int(cfg.spool_download_workers))
                       * max(1, int(cfg.discovery_store_workers)))
            _DL_POOL = ThreadPoolExecutor(max_workers=size,
                                          thread_name_prefix="spool-dl")
            log.info("spool: общий download-пул workers=%d", size)
        return _DL_POOL


def store31(store: str) -> str:
    return store[:31]


def day8_of(day: str) -> str:
    return day.replace("-", "")


def session_dir(cfg: Config, store: str, day: str, sid: str) -> str:
    return os.path.join(cfg.spool_dir, "nofilter", store31(store),
                        day8_of(day), sid)


def pcm_path(cfg: Config, store: str, day: str, sid: str) -> str:
    return os.path.join(session_dir(cfg, store, day, sid), "pcm.wav")


def meta_path(cfg: Config, store: str, day: str, sid: str) -> str:
    return os.path.join(session_dir(cfg, store, day, sid), "meta.json")


def chunk_path(cfg: Config, store: str, day: str, sid: str,
               chunk_id: int) -> str:
    return os.path.join(session_dir(cfg, store, day, sid),
                        f"chunk_{chunk_id:06d}.wav")


def load_meta(cfg: Config, store: str, day: str, sid: str) -> Optional[dict]:
    p = meta_path(cfg, store, day, sid)
    if not os.path.exists(p):
        return None
    try:
        with open(p) as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return None


def _fetch_chunk(cfg: Config, s3: S3IO, store: str, day: str, sid: str,
                 c: Dict) -> Tuple[bytes, bool]:
    """Один чанк: локальный кэш (size-совпадение) или GET из S3.
    Возвращает (data, downloaded). Атомарная запись chunk_NNNNNN.wav.
    Семантика совпадает с прежним серийным циклом spool_session
    (size-check, RuntimeError при изменении объекта)."""
    cid = int(c["chunk_id"])
    p = chunk_path(cfg, store, day, sid, cid)
    if os.path.exists(p) and os.path.getsize(p) == int(c["size_bytes"]):
        return open(p, "rb").read(), False
    data = s3.get_src(c["s3_key"])
    if len(data) != int(c["size_bytes"]):
        raise RuntimeError(
            f"{sid}:{cid}: размер {len(data)} != "
            f"ожидается {c['size_bytes']} (S3-объект изменился)")
    tmp = p + ".tmp"
    open(tmp, "wb").write(data)
    os.replace(tmp, p)
    return data, True


def spool_session(cfg: Config, s3: S3IO, store: str, day: str, sid: str,
                  chunks: List[Dict]) -> dict:
    """Спуливает сессию (идемпотентно; verify() внутри). Возвращает meta."""
    with _sid_lock(sid):
        m = verify(cfg, store, day, sid)
        if m is not None:
            return m
        d = session_dir(cfg, store, day, sid)
        os.makedirs(d, exist_ok=True)
        parts: List[np.ndarray] = []
        got = 0
        t_dl = time.monotonic()
        n_workers = max(1, int(cfg.spool_download_workers))
        if n_workers == 1:
            # прежний серийный путь (A/B-сравнение, отладка)
            for c in chunks:
                data, dl = _fetch_chunk(cfg, s3, store, day, sid, c)
                got += int(dl)
                parts.append(parse_wav_pcm(data))
        else:
            # ОГРАНИЧЕННЫЙ ОБЩИЙ пул (долгоживущий, регрессия 2026-12-09):
            # чанки сессии независимы (разные файлы chunk_NNNNNN.wav),
            # поэтому GET идут параллельно; порядок `parts` = порядок
            # chunks (chunk_id), как и раньше. Результат (pcm.wav, meta,
            # pcm_sha256) побайтово идентичен серийной загрузке.
            ex = _download_pool(cfg)
            futs = [ex.submit(_fetch_chunk, cfg, s3, store, day, sid, c)
                    for c in chunks]
            for f in futs:
                data, dl = f.result()
                got += int(dl)
                parts.append(parse_wav_pcm(data))
        dl_sec = time.monotonic() - t_dl
        pcm = np.concatenate(parts)
        total_pcm = int(pcm.size * 2)
        if total_pcm % 32:
            raise RuntimeError(
                f"{sid}: total_pcm_bytes={total_pcm} не кратен 32")
        meta = {
            "vad_sid": sid,
            "store": store,
            "day": day,
            "wall_start_ms": sid_start_ms(sid),
            "dur_ms": total_pcm // 32,
            "n_chunks": len(chunks),
            "total_pcm_bytes": total_pcm,
            "pcm_sha256": sha256_bytes(np.ascontiguousarray(
                pcm, dtype=np.int16).tobytes()),
            "chunks": [{k: c[k] for k in ("chunk_id", "s3_key",
                                          "size_bytes")} for c in chunks],
            "spooled_at_ms": int(time.time() * 1000),
        }
        wav = pcm_to_wav_bytes(pcm)
        tmp = pcm_path(cfg, store, day, sid) + ".tmp"
        open(tmp, "wb").write(wav)
        os.replace(tmp, pcm_path(cfg, store, day, sid))
        tmpm = meta_path(cfg, store, day, sid) + ".tmp"
        with open(tmpm, "w") as f:
            json.dump(meta, f, ensure_ascii=False, indent=1)
        os.replace(tmpm, meta_path(cfg, store, day, sid))
        log.info("spool: %s спулена (%d чанков, %d ms, новых загрузок %d, "
                 "загрузка %.2fs, workers=%d)",
                 sid, len(chunks), meta["dur_ms"], got, dl_sec, n_workers)
        return meta


def verify(cfg: Config, store: str, day: str, sid: str) -> Optional[dict]:
    """None — нужно спулить; dict meta — pcm.wav цел (sha256 совпал)."""
    with _sid_lock(sid):
        m = load_meta(cfg, store, day, sid)
        if m is None:
            return None
        p = pcm_path(cfg, store, day, sid)
        if not os.path.exists(p):
            return None
        try:
            pcm = parse_wav_pcm(open(p, "rb").read())
        except Exception:  # noqa: BLE001
            return None
        if sha256_bytes(np.ascontiguousarray(pcm, dtype=np.int16).tobytes()) \
                != m.get("pcm_sha256"):
            log.warning("spool: %s pcm.wav повреждена (sha256) — переспул",
                        sid)
            return None
        return m


def slice_session(cfg: Config, store: str, day: str, sid: str,
                  off_ms: int, dur_ms: int) -> np.ndarray:
    """Срез [off_ms, off_ms+dur_ms) pcm.wav сессии (16k s16), точно как
    exp_stage1.step2_enhance.load_session_slice."""
    p = pcm_path(cfg, store, day, sid)
    if not os.path.exists(p):
        raise RuntimeError(f"{sid}: pcm.wav отсутствует в spool: {p}")
    pcm = parse_wav_pcm(open(p, "rb").read())
    o = int(off_ms) * SR // 1000
    n = int(dur_ms) * SR // 1000
    seg = pcm[o:o + n]
    if len(seg) != n:
        raise RuntimeError(f"{sid}: срез {off_ms}+{dur_ms}ms: получено "
                           f"{len(seg)} сэмплов (нужно {n})")
    return seg


def session_pcm_sha(cfg: Config, store: str, day: str,
                    sid: str) -> Optional[str]:
    m = load_meta(cfg, store, day, sid)
    return m.get("pcm_sha256") if m else None
