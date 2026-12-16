#!/usr/bin/env python3
"""dd_viewer — УНИВЕРСАЛЬНЫЙ Viewer daily-JSON сервиса daily-diarization.

ОТДЕЛЬНЫЙ от вычислительного сервиса процесс: читает daily JSON как
СТОЯТЕЧНЫЙ артефакт (файл на диске), не зависит от RAM/процесса сервиса
и от его БД. Воспроизведение — ТОЛЬКО исходные S3-объекты
(audio-sessions, read-only) — никакого обработанного/фильтрованного
аудио.

Универсальность:
  * магазины и даты НЕ захардкожены: /api/list перечитывает корни
    ПРЯМО при каждом запросе (новый daily JSON появляется в списке
    без изменения кода и без рестарта);
  * логическая схема хранения <root>/<store31>/<YYYY-MM-DD>.json —
    store31 = имя каталога (31 символ, truncation store_id),
    дата = имя файла;
  * отсутствующий/несуществующий JSON — явное сообщение, автоматической
    обработки (inference) viewer НЕ запускает никогда.

Эндпоинты:
  GET /                              — страница (UI 1:1 по эталону 8024)
  GET /health                        — {ok, service}
  GET /api/list                      — доступные daily JSON (по корням,
                                        перечитывается на каждый запрос)
  GET /api/roots                     — активные корни + области сканирования
  POST /api/roots {"path": "..."}    — БЕЗОПАСНО добавить корень daily JSON:
                                         абсолютный путь ВНУТРИ области
                                         сканирования (default: корень
                                         репозитория и home), существующий
                                         каталог, содержащий >=1
                                         <store31>/<YYYY-MM-DD>.json;
                                         произвольного доступа к ФС нет
  GET /api/open?path=...[&slim=1]    — открыть JSON (только файлы под
                                         корнями; кэш по mtime+size;
                                         slim=1 — без audio_pieces: нужны
                                         только для /api/*_audio, не для UI;
                                         22 -> 10 МБ на 01.12, -55%)
  GET /api/daily_audio?path=...&
      wall_start_ms=&wall_end_ms=    — оригинальный S3-аудио для
                                        АБСОЛЮТНОГО wall-окна:
                                        конкатенация audio_pieces
                                        (чанки audio-sessions) БЕЗ тишины;
                                        разрыв/непокрытие — явная 502
  GET /api/stream_audio?path=...&
      t0=&t1=                        — оригинальный S3-аудио для окна
                                      ДНЕВНОГО ПОТОКА (конкатенация всех
                                      VAD-сессий дня БЕЗ тишины, координаты
                                      0..summary.total_audio_ms):
                                      t -> сессия -> блок -> VAD -> piece
                                      (s3_key) -> чанки S3;
                                      разрыв/непокрытие — явная 502
  GET /audio?bucket=&key=            — исходный S3-объект (WAV 16k mono
                                        s16); кэш на диске; ошибки — JSON

Запуск:
  .venv/bin/python3 dd_viewer/viewer.py [--port 8025] [--roots a:b]

Корни JSON (по умолчанию): reports/diarization_daily и
reports/diarization_daily_test_20261202 (отдельное пространство
изолированного теста 12-02). Корни — конфигурация запуска; магазины и
даты ВНУТРИ корней обнаруживаются автоматически.
S3-креды: из окружения (DD_S3_KEY/DD_S3_SECRET/DD_S3_SRC_ENDPOINT) или
из .env репозитория; endpoint по умолчанию http://127.0.0.1:9000.
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import logging
import os
import re
import struct
import tempfile
import threading
import time
import wave
from concurrent.futures import ThreadPoolExecutor, as_completed
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit, parse_qs, unquote

log = logging.getLogger("dd_viewer")

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_ROOTS = [
    REPO_ROOT / "reports" / "diarization_daily",
    # отдельное пространство изолированного теста 12-02
    REPO_ROOT / "reports" / "diarization_daily_test_20261202",
]
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}\.json$")
CACHE_DIR = Path(os.environ.get("DD_VIEWER_CACHE",
                                "/tmp/opencode/dd_viewer_cache"))
S3_ENDPOINT = os.environ.get("DD_S3_SRC_ENDPOINT", "http://127.0.0.1:9000")

_s3_client = None
_s3_lock = threading.Lock()


def _load_dotenv(path: Path) -> None:
    """Мини-.env: K=V, без перезаписи уже заданных переменных."""
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, _, v = line.partition("=")
        k, v = k.strip(), v.strip().strip('"').strip("'")
        if k and k not in os.environ:
            os.environ[k] = v


def _s3():
    """boto3-клиент src-бакета (лениво, один на процесс)."""
    global _s3_client
    with _s3_lock:
        if _s3_client is None:
            _load_dotenv(REPO_ROOT / ".env")
            key = os.environ.get("DD_S3_KEY", "")
            secret = os.environ.get("DD_S3_SECRET", "")
            if not key or not secret:
                raise RuntimeError(
                    "S3-креды не заданы (DD_S3_KEY/DD_S3_SECRET) — "
                    "аудио недоступно")
            import boto3
            _s3_client = boto3.client(
                "s3", endpoint_url=S3_ENDPOINT,
                aws_access_key_id=key, aws_secret_access_key=secret,
                config=None)
        return _s3_client


def list_json_files(roots: list[Path]) -> list:
    out = []
    for root in roots:
        if not root.is_dir():
            continue
        for p in sorted(root.rglob("*.json")):
            if not DATE_RE.match(p.name) or not p.is_file():
                continue
            try:
                st = p.stat()
            except OSError:
                continue
            out.append({
                "path": str(p),
                "store31": p.parent.name,
                "date": p.name[:-5],
                "size": st.st_size,
                "mtime": int(st.st_mtime),
            })
    return out


def resolve_json_path(path_str: str, roots: list[Path]) -> Path:
    p = Path(unquote(path_str))
    if not p.is_absolute():
        raise ValueError("нужен абсолютный путь")
    p = p.resolve()
    ok = False
    for root in roots:
        try:
            p.relative_to(root.resolve())
            ok = True
            break
        except ValueError:
            continue
    if not ok:
        raise ValueError(
            "путь вне разрешённых корней: "
            + ", ".join(str(r) for r in roots))
    if not p.is_file():
        raise FileNotFoundError(f"файл не найден: {p}")
    return p


def open_json_file(path_str: str, roots: list[Path]) -> dict:
    """daily JSON (только файлы под корнями), кэш по mtime+size."""
    return load_json_cached(resolve_json_path(path_str, roots))


# ---------------------------------------------------------------------------
# Безопасный выбор корневой папки (UI: пользователь указывает папку с
# результатами диаризации). ОГРАНИЧЕНИЯ (нет произвольного доступа к ФС):
#   * путь — абсолютный, и его realpath лежит ВНУТРИ одной из областей
#     сканирования (scan_bases; по умолчанию — корень репозитория и home
#     запускающего пользователя); symlink-выход за область невозможен;
#   * каталог существует;
#   * в каталоге (включая подкаталоги) есть хотя бы один daily JSON по
#     схеме <store31>/<YYYY-MM-DD>.json — это корень результатов, а не
#     любая папка.
# ---------------------------------------------------------------------------
DEFAULT_SCAN_BASES = [REPO_ROOT, Path.home()]


def add_root(path_str: str, scan_bases: list[Path]) -> Path:
    """Проверить пользовательскую папку и вернуть её абсолютный путь."""
    p = Path(unquote((path_str or "").strip())).expanduser()
    if not p.is_absolute():
        raise ValueError("нужен АБСОЛЮТНЫЙ путь к папке с результатами")
    rp = p.resolve()  # realpath: symlink не выводит за область сканирования
    for sb in scan_bases:
        try:
            rp.relative_to(sb.resolve())
            break
        except ValueError:
            continue
    else:
        raise ValueError(
            "папка вне разрешённых областей сканирования: "
            + ", ".join(str(b) for b in scan_bases))
    if not rp.is_dir():
        raise FileNotFoundError(f"каталог не найден: {rp}")
    if not list_json_files([rp]):
        raise ValueError(
            "в папке нет daily JSON по схеме <store31>/<YYYY-MM-DD>.json — "
            "это не корень результатов диаризации")
    return rp


_s3_key_locks: dict = {}          # hash ключа объекта -> threading.Lock
_s3_key_locks_guard = threading.Lock()


def _s3_key_lock(h: str) -> threading.Lock:
    """Per-key lock: на один S3-объект — один GET, остальные ждут и
    берут готовый кэш победителя (фикс 500-гонки 2026-12-16)."""
    with _s3_key_locks_guard:
        lk = _s3_key_locks.get(h)
        if lk is None:
            lk = threading.Lock()
            _s3_key_locks[h] = lk
        return lk


def _wav_cache_ok(path: Path) -> bool:
    """Кэш-файл валиден: size > 44, RIFF/WAVE, declared size == фактический.
    Защита от урезанных файлов, которые могли остаться от старых
    гонных версий (size > 44, но с обрезанным хвостом)."""
    try:
        size = path.stat().st_size
        if size <= 44:
            return False
        with open(path, "rb") as fh:
            head = fh.read(12)
        if len(head) < 12 or head[:4] != b"RIFF" or head[8:12] != b"WAVE":
            return False
        declared = struct.unpack_from("<I", head, 4)[0] + 8
        return declared == size
    except OSError:
        return False


def fetch_s3_object(bucket: str, key: str) -> bytes:
    """Оригинальный объект src-бакета (read-only) с кэшем на диске.

    Race-safe для ThreadingHTTPServer (фикс 2026-12-16: параллельные
    запросы одного холодного S3-объекта давали 500 — общий tmp-файл
    `{h}.wav.tmp` затирали друг друга, проигравший replace получал
    FileNotFoundError):
      * per-key lock — параллельные запросы одного объекта
        сериализуются: один делает GET, остальные читают кэш победителя;
      * tmp-файл УНИКАЛЕН на запрос (tempfile.mkstemp) — даже при
        обходе lock чужой tmp не затирается;
      * если replace не нашёл tmp (кто-то заменил кэш раньше) —
        читаем готовый файл победителя, а не 500;
      * битый/урезанный кэш (RIFF/declared-size) удаляется и
        перескачивается — самовосстановление.
    """
    h = hashlib.sha256(f"{bucket}/{key}".encode()).hexdigest()[:24]
    cached = CACHE_DIR / f"{h}.wav"
    if cached.is_file():
        if _wav_cache_ok(cached):
            return cached.read_bytes()
        try:
            cached.unlink()  # урезанный/битый кэш — перескачиваем
        except OSError:
            pass
    with _s3_key_lock(h):
        # конкурент мог заполнить кэш, пока мы ждали lock
        if cached.is_file():
            if _wav_cache_ok(cached):
                return cached.read_bytes()
            try:
                cached.unlink()
            except OSError:
                pass
        try:
            s3 = _s3()
            obj = s3.get_object(Bucket=bucket, Key=key)
            data = obj["Body"].read()
        except Exception as e:  # noqa: BLE001
            raise RuntimeError(f"S3: {bucket}/{key}: {str(e)[:300]}") from e
        if len(data) < 44:
            raise RuntimeError(
                f"S3: {bucket}/{key}: объект короче WAV-заголовка "
                f"({len(data)} b)")
        CACHE_DIR.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(
            prefix=f"{h}.", suffix=".wav.tmp", dir=str(CACHE_DIR))
        tmp = Path(tmp_name)
        try:
            with os.fdopen(fd, "wb") as fh:
                fh.write(data)
            try:
                tmp.replace(cached)
            except FileNotFoundError:
                # tmp исчез до replace (конкурент/внешний процесс
                # заменил кэш первым) — берём готовый файл победителя
                if cached.is_file() and _wav_cache_ok(cached):
                    return cached.read_bytes()
                raise
        finally:
            try:
                tmp.unlink()  # только СВОЙ tmp
            except OSError:
                pass
        return data


# ---------------------------------------------------------------------------
# Параллельная загрузка чанков окна (200–350 S3-объектов на окно).
# fetch_s3_object thread-safe (per-key lock, уникальный tmp, диск-кэш),
# поэтому общий пул безопасен: холодное окно идёт не последовательно
# ~350×1.5ms ≈ 0.5s, а 8 потоками ≈ 0.06s (померено 2026-12-16).
# ---------------------------------------------------------------------------
_fetch_pool = ThreadPoolExecutor(max_workers=8,
                                 thread_name_prefix="chunk-fetch")


def _fetch_parallel(items) -> dict:
    """[(bucket, key), …] -> {(bucket, key): bytes} параллельно (8 потоков).

    Исключения (RuntimeError от fetch_s3_object, PieceError) пробрасываются
    без изменений — поведение эквивалентно последовательной версии
    (те же исключения, те же коды 500/502 на стороне обработчика)."""
    if not items:
        return {}
    pending = {_fetch_pool.submit(fetch_s3_object, b, k): (b, k)
               for b, k in items}
    out = {}
    try:
        for fut in as_completed(pending):
            out[pending[fut]] = fut.result()
    except BaseException:
        for f in pending:
            f.cancel()
        raise
    return out


# ---------------------------------------------------------------------------
# Оконный оригинальный S3-аудио (копия механики 8024 exp_ctrl_stand):
# абсолютный wall-окно [a, b) -> конкатенация audio_pieces daily JSON
# (реальные чанки audio-sessions). Тишина НЕ вставляется: непокрытое окно
# или разрыв внутри окна — явная ошибка 502 (fallback на другой источник
# не выполняется). Модели не участвуют (inference = 0).
# ---------------------------------------------------------------------------
WIN_MAX_MS = 600_000            # максимум одного аудио-окна (защита)
PCM_BYTES_PER_MS = 32           # 16 kHz * s16 mono = 32 байта/мс

_json_cache: dict = {}
_json_cache_lock = threading.Lock()


class PieceError(Exception):
    """Окно не покрыто реальными аудиообъектами (явная ошибка)."""


def load_json_cached(path: Path) -> dict:
    """daily JSON с кэшем по (путь, mtime_ns, size) — как в 8024
    (_daily_load): файл читается КАК ЕСТЬ, свежесть — по mtime+size."""
    st = path.stat()
    key = (str(path), st.st_mtime_ns, st.st_size)
    with _json_cache_lock:
        hit = _json_cache.get(key)
        if hit is not None:
            return hit
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
    with _json_cache_lock:
        if len(_json_cache) > 8:
            _json_cache.pop(next(iter(_json_cache)))
        _json_cache[key] = data
    return data


def parse_wav_pcm(data: bytes) -> bytes:
    """WAV-байты -> raw PCM (assert 16k mono s16, как в wavutil)."""
    with wave.open(io.BytesIO(data), "rb") as w:
        if not (w.getframerate() == 16000 and w.getnchannels() == 1
                and w.getsampwidth() == 2):
            raise PieceError(
                f"ожидался 16k mono s16, получено sr={w.getframerate()} "
                f"ch={w.getnchannels()} sw={w.getsampwidth()}")
        return w.readframes(w.getnframes())


def pcm_to_wav_bytes(pcm: bytes) -> bytes:
    buf = io.BytesIO()
    with wave.open(buf, "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(16000)
        w.writeframes(pcm)
    return buf.getvalue()


def _coverage_summary(pieces: list) -> str:
    if not pieces:
        return "покрытие: пусто"
    return (f"покрытие: {pieces[0]['p0']}..{pieces[-1]['p0'] + pieces[-1]['dur']} "
            f"ms ({len(pieces)} чанков)")


def build_daily_window(path: Path, a: int, b: int) -> bytes:
    """Склеивает [a, b) абсолютных wall (epoch ms) из реальных объектов
    (без тишины, без дублей, без обрезки внутри чанков). Диапазон должен
    быть покрыт ЧАСТИЧНО целиком; любое непокрытие — PieceError.
    Чанки скачиваются параллельно (_fetch_parallel, 8 потоков)."""
    data = load_json_cached(path)
    pieces = sorted(
        ({"p0": int(p["wall_start_ms"]), "dur": int(p["dur_ms"]),
          "key": p["s3_key"],
          "bucket": p.get("bucket") or "audio-sessions"}
         for p in (data.get("audio_pieces") or [])),
        key=lambda p: (p["p0"], p["key"]))
    sel = []          # (p, x, y) — отобранные чанки с оффсетами среза
    covered_until = None
    for p in pieces:
        p_end = p["p0"] + p["dur"]
        if p_end <= a:
            continue
        if p["p0"] >= b:
            break
        if covered_until is None:
            if p["p0"] > a:
                raise PieceError(
                    f"daily: в окне {a}..{b} ms нет объектов "
                    f"({_coverage_summary(pieces)})")
        elif p["p0"] > covered_until:
            raise PieceError(
                f"daily: разрыв покрытия {covered_until}..{p['p0']} ms "
                f"внутри окна {a}..{b} ms ({_coverage_summary(pieces)}) — "
                "тишину не вставляем")
        x = max(a, p["p0"]) - p["p0"]
        y = min(b, p_end) - p["p0"]
        sel.append((p, int(x), int(y)))
        covered_until = max(covered_until or 0, p_end)
    if covered_until is None:
        raise PieceError(
            f"daily: в окне {a}..{b} ms нет объектов "
            f"({_coverage_summary(pieces)})")
    if covered_until < b:
        raise PieceError(
            f"daily: хвост окна {covered_until}..{b} ms не покрыт "
            f"({_coverage_summary(pieces)}) — тишину не вставляем, "
            "тихой обрезки нет")
    # покрытие проверено — теперь все чанки параллельно, склейка по порядку
    data_map = _fetch_parallel(
        {(p["bucket"], p["key"]) for p, _, _ in sel})
    out = bytearray()
    for p, x, y in sel:
        pcm = parse_wav_pcm(data_map[(p["bucket"], p["key"])])
        out += pcm[x * PCM_BYTES_PER_MS:y * PCM_BYTES_PER_MS]
    return pcm_to_wav_bytes(bytes(out))


# ---------------------------------------------------------------------------
# ДНЕВНОЙ ПОТОК (реплика механики 8024, stream-вкладки): единая шкала t —
# конкатенация всех VAD-сессий дня БЕЗ тишины, 0..summary.total_audio_ms.
# Цепочка: t -> непрерывная сессия (audio_ms) -> блок (vad_sids, по порядку)
# -> VAD-сессия (dur_ms) -> audio piece (stream_start_ms ВНУТРИ VAD-сессии,
# куски тайлят [0, dur_ms) ровно) -> s3_key (чанки audio-sessions).
# Разрывы записи (gap > 5 s) в потоке НЕ вставляются: воспроизведение
# после разрыва продолжается со следующей сессии (без тишины и без сдвига).
# ---------------------------------------------------------------------------
import bisect  # noqa: E402

STREAM_WIN_MAX_MS = 420_000  # WIN_MS (300000) + LEAD_MS (60000) + запас

_stream_maps: dict = {}
_stream_maps_lock = threading.Lock()


def build_stream_map(path: Path) -> dict:
    data = load_json_cached(path)
    vmap = {v["vad_sid"]: v for v in data.get("vad_sessions") or []}
    # pieces по VAD-сессии: s3_key = 'audio/<vad_sid>/<chunk>.wav'
    pieces: dict = {}
    for p in data.get("audio_pieces") or []:
        key = p["s3_key"]
        parts = key.split("/", 2)
        if len(parts) < 3 or parts[0] != "audio":
            raise PieceError(f"daily: некорректный s3_key: {key[:60]}")
        pieces.setdefault(parts[1], []).append(
            (int(p["stream_start_ms"]), key, int(p["dur_ms"]),
             p.get("bucket") or "audio-sessions"))
    for sid in pieces:
        pieces[sid].sort()
    # дневная цепочка: сессия -> блок -> VAD (порядок аудио)
    vads: list = []
    cum = 0
    for s in data.get("sessions") or []:
        for b in s.get("blocks") or []:
            for sid in b.get("vad_sids") or []:
                v = vmap.get(sid)
                if v is None:
                    raise PieceError(
                        f"daily: VAD {sid[:24]}… нет в vad_sessions")
                vads.append({"t0": cum, "wall0": int(v["wall_start_ms"]),
                             "dur": int(v["dur_ms"]), "sid": sid})
                cum += int(v["dur_ms"])
    total = int((data.get("summary") or {}).get("total_audio_ms") or cum)
    if total != cum:
        raise PieceError(
            f"daily: total_audio_ms {total} != сумма VAD-длительностей {cum}")
    return {"total": total, "vads": vads, "pieces": pieces}


def get_stream_map(path: Path) -> dict:
    """Карта дневного потока с кэшем по (путь, mtime_ns, size)."""
    st = path.stat()
    key = (str(path), st.st_mtime_ns, st.st_size)
    with _stream_maps_lock:
        m = _stream_maps.get(key)
        if m is not None:
            return m
    m = build_stream_map(path)
    with _stream_maps_lock:
        if len(_stream_maps) > 4:
            _stream_maps.pop(next(iter(_stream_maps)))
        _stream_maps[key] = m
    return m


def build_stream_window(path: Path, t0: int, t1: int) -> bytes:
    """Склеивает [t0, t1) дневного потока из реальных объектов S3
    (без тишины, без дублей). Потоковая шкала непрерывна (VAD-сессии
    идут одна за другой), поэтому любое корректное окно покрывается;
    непокрытие — явная PieceError.
    Чанки скачиваются параллельно (_fetch_parallel, 8 потоков)."""
    m = get_stream_map(path)
    vads = m["vads"]
    total = m["total"]
    t0 = max(0, t0)
    t1 = min(total, t1)
    if t1 <= t0:
        raise PieceError(f"daily: пустое окно {t0}..{t1} ms")
    starts = [v["t0"] for v in vads]
    i = max(0, bisect.bisect_right(starts, t0) - 1)
    need = []  # (bucket, key, a, c) — чанки, накрывающие [t0, t1)
    for v in vads[i:]:
        if v["t0"] >= t1:
            break
        lo = max(t0, v["t0"])
        hi = min(t1, v["t0"] + v["dur"])
        if hi <= lo:
            continue
        off0 = lo - v["t0"]
        off1 = hi - v["t0"]
        pl = m["pieces"].get(v["sid"])
        if not pl:
            raise PieceError(
                f"daily: у VAD {v['sid'][:24]}… нет audio_pieces в JSON")
        pstarts = [p[0] for p in pl]
        k = max(0, bisect.bisect_right(pstarts, off0) - 1)
        # куски тайлят [0, dur) ровно: идём, пока кусок начинается < off1
        while k < len(pl) and pl[k][0] < off1:
            p0, key, dur, bucket = pl[k]
            a = max(off0, p0)
            c = min(off1, p0 + dur)
            if c > a:
                # смещение В КОНЦЕ — относительно куска (чанка), а не VAD:
                # кусок начинается в p0, его PCM-нуль — в начале файла
                need.append((bucket, key, a - p0, c - p0))
            k += 1
    if not need:
        raise PieceError(
            f"daily: в потоковом окне {t0}..{t1} ms нет аудио "
            f"(весь поток {total} ms)")
    # все чанки параллельно, склейка — в порядке потока
    data_map = _fetch_parallel({(b, k) for b, k, _, _ in need})
    out = bytearray()
    for bucket, key, a, c in need:
        pcm = parse_wav_pcm(data_map[(bucket, key)])
        out += pcm[a * PCM_BYTES_PER_MS:c * PCM_BYTES_PER_MS]
    return pcm_to_wav_bytes(bytes(out))


class Handler(BaseHTTPRequestHandler):
    server_version = "dd-viewer/2.0"

    def log_message(self, fmt, *args):  # тишина в stdout
        pass

    def _send(self, code: int, body: bytes,
              ctype: str = "application/json; charset=utf-8",
              headers: dict | None = None) -> None:
        try:
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            for k, v in (headers or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _json(self, code: int, obj) -> None:
        self._send(code, json.dumps(obj, ensure_ascii=False).encode())

    def _dispatch(self) -> None:
        srv = self.server  # type: ignore[attr-defined]
        u = urlsplit(self.path)
        qs = {k: v[0] for k, v in parse_qs(u.query).items()}
        try:
            if u.path == "/":
                body = (Path(__file__).parent / "viewer.html").read_bytes()
                # no-store: браузер не кэширует HTML (JS встроен в него),
                # иначе после фикса пользователь долго работает со старым
                # кодом (симптом: «ничего не исправилось»)
                self._send(200, body, "text/html; charset=utf-8",
                           {"Cache-Control": "no-store, max-age=0",
                            "Pragma": "no-cache"})
            elif u.path == "/health":
                self._json(200, {"ok": True, "service": "dd-viewer"})
            elif u.path == "/api/list":
                self._json(200, {"ok": True,
                                 "files": list_json_files(srv.roots)})
            elif u.path == "/api/roots":
                self._json(200, {"ok": True,
                                 "roots": [str(r) for r in srv.roots],
                                 "defaults": [str(r)
                                              for r in srv.default_roots],
                                 "scan_bases": [str(b)
                                                for b in srv.scan_bases]})
            elif u.path == "/api/open":
                path = qs.get("path")
                if not path:
                    self._json(400, {"ok": False,
                                     "error": "нужен параметр path="})
                    return
                try:
                    p = resolve_json_path(path, srv.roots)
                    data = open_json_file(path, srv.roots)
                    if qs.get("slim") in ("1", "true", "yes"):
                        # audio_pieces (карта чанков S3) нужны ТОЛЬКО
                        # /api/daily_audio и /api/stream_audio (они читают
                        # полный кэшированный JSON сами) — UI их не
                        # использует: передаём без них (-55% трафика).
                        data = {k: v for k, v in data.items()
                                if k != "audio_pieces"}
                    self._json(200, {"ok": True, "path": path,
                                     "sha256": hashlib.sha256(
                                         p.read_bytes()).hexdigest(),
                                     "data": data})
                except FileNotFoundError as e:
                    self._json(404, {"ok": False, "error": str(e)})
                except (ValueError, json.JSONDecodeError) as e:
                    self._json(400, {"ok": False, "error": str(e)[:300]})
            elif u.path == "/api/daily_audio":
                path, a, b = (qs.get("path"), qs.get("wall_start_ms"),
                              qs.get("wall_end_ms"))
                if not path or a is None or b is None:
                    self._json(400, {"ok": False, "error":
                                    "нужны path=, wall_start_ms=, "
                                    "wall_end_ms="})
                    return
                try:
                    p = resolve_json_path(path, srv.roots)
                except FileNotFoundError as e:
                    self._json(404, {"ok": False, "error": str(e)})
                    return
                except ValueError as e:
                    self._json(400, {"ok": False, "error": str(e)[:300]})
                    return
                try:
                    wa, wb = int(a), int(b)
                    if wb <= wa:
                        self._json(400, {"ok": False, "error":
                                         "wall_end_ms должен быть больше "
                                         "wall_start_ms"})
                        return
                    if wb - wa > WIN_MAX_MS:
                        self._json(400, {"ok": False, "error":
                                         f"окно {wb - wa} ms > макс "
                                         f"{WIN_MAX_MS} ms"})
                        return
                    # тот же HTTP-кэш окна: v=sha12 JSON в URL, ETag = v-a-b
                    etag = '"%s-%d-%d"' % (qs.get("v") or "0", wa, wb)
                    if self.headers.get("If-None-Match") == etag:
                        self._send(304, b"", "audio/wav",
                                   {"Cache-Control":
                                    "public, max-age=86400",
                                    "ETag": etag})
                        return
                    wav = build_daily_window(p, wa, wb)
                    self._send(200, wav, "audio/wav",
                               {"Cache-Control": "public, max-age=86400",
                                "ETag": etag})
                except PieceError as e:
                    self._json(502, {"ok": False, "error": str(e),
                                     "hint":
                                     "оригинальный аудиообъект (S3 "
                                     "audio-sessions) отсутствует или "
                                     "недоступен; тишина не вставляется, "
                                     "замена на другой источник не "
                                     "выполняется"})
                except (ValueError, json.JSONDecodeError) as e:
                    self._json(400, {"ok": False, "error": str(e)[:300]})
            elif u.path == "/api/stream_audio":
                path, t0s, t1s = (qs.get("path"), qs.get("t0"), qs.get("t1"))
                if not path or t0s is None or t1s is None:
                    self._json(400, {"ok": False, "error":
                                    "нужны path=, t0=, t1="})
                    return
                try:
                    p = resolve_json_path(path, srv.roots)
                except FileNotFoundError as e:
                    self._json(404, {"ok": False, "error": str(e)})
                    return
                except ValueError as e:
                    self._json(400, {"ok": False, "error": str(e)[:300]})
                    return
                try:
                    t0, t1 = int(t0s), int(t1s)
                    if t1 <= t0:
                        self._json(400, {"ok": False, "error":
                                         "t1 должен быть больше t0"})
                        return
                    if t1 - t0 > STREAM_WIN_MAX_MS:
                        self._json(400, {"ok": False, "error":
                                         f"окно {t1 - t0} ms > макс "
                                         f"{STREAM_WIN_MAX_MS} ms"})
                        return
                    # HTTP-кэш окна в браузере: контент — детерминированная
                    # функция (содержимое JSON, t0, t1); v=sha12 JSON-файла
                    # передаёт клиент в URL — пересчёт файла = новый sha =
                    # новый URL = промах кэша. ETag валидирует окно при
                    # повторном запросе (If-None-Match) после max-age.
                    etag = '"%s-%d-%d"' % (qs.get("v") or "0", t0, t1)
                    if self.headers.get("If-None-Match") == etag:
                        self._send(304, b"", "audio/wav",
                                   {"Cache-Control":
                                    "public, max-age=86400",
                                    "ETag": etag})
                        return
                    wav = build_stream_window(p, t0, t1)
                    self._send(200, wav, "audio/wav",
                               {"Cache-Control": "public, max-age=86400",
                                "ETag": etag})
                except PieceError as e:
                    self._json(502, {"ok": False, "error": str(e),
                                     "hint":
                                     "оригинальный аудиообъект (S3 "
                                     "audio-sessions) отсутствует или "
                                     "недоступен; тишина не вставляется, "
                                     "замена на другой источник не "
                                     "выполняется"})
                except (ValueError, json.JSONDecodeError) as e:
                    self._json(400, {"ok": False, "error": str(e)[:300]})
            elif u.path == "/audio":
                bucket, key = qs.get("bucket"), qs.get("key")
                if not bucket or not key:
                    self._json(400, {"ok": False,
                                     "error": "нужны bucket= и key="})
                    return
                try:
                    data = fetch_s3_object(bucket, key)
                    self._send(200, data, "audio/wav")
                except RuntimeError as e:
                    self._json(502, {"ok": False, "error": str(e)})
                except Exception as e:  # noqa: BLE001
                    self._json(500, {"ok": False,
                                     "error": f"audio: {str(e)[:300]}"})
            else:
                self._json(404, {"ok": False, "error": "not found"})
        except Exception as e:  # noqa: BLE001
            log.exception("viewer: %s %s", self.command, self.path)
            try:
                self._json(500, {"ok": False, "error": str(e)[:300]})
            except Exception:  # noqa: BLE001
                pass

    def do_GET(self):  # noqa: N802
        self._dispatch()

    def do_POST(self):  # noqa: N802
        # Единственный POST: /api/roots — безопасное добавление корня
        # (см. add_root: области сканирования, схема <store31>/<дата>.json).
        u = urlsplit(self.path)
        try:
            length = int(self.headers.get("Content-Length") or 0)
            if length > 1 << 20:
                self._json(400, {"ok": False, "error": "тело слишком большое"})
                return
            body = self.rfile.read(length) if length else b"{}"
            obj = json.loads(body or b"{}")
            if not isinstance(obj, dict):
                raise ValueError("ожидается JSON-объект {\"path\": \"...\"}")
            if u.path == "/api/roots":
                srv = self.server  # type: ignore[attr-defined]
                rp = add_root(obj.get("path", ""), srv.scan_bases)
                with srv.roots_lock:  # type: ignore[attr-defined]
                    if rp not in srv.roots:
                        srv.roots.append(rp)
                self._json(200, {"ok": True, "path": str(rp),
                                 "roots": [str(r) for r in srv.roots]})
            else:
                self._json(404, {"ok": False, "error": "not found"})
        except (ValueError, json.JSONDecodeError) as e:
            self._json(400, {"ok": False, "error": str(e)[:300]})
        except FileNotFoundError as e:
            self._json(404, {"ok": False, "error": str(e)})
        except Exception as e:  # noqa: BLE001
            log.exception("viewer: POST %s", self.path)
            try:
                self._json(500, {"ok": False, "error": str(e)[:300]})
            except Exception:  # noqa: BLE001
                pass


def main() -> int:
    ap = argparse.ArgumentParser(description="dd-viewer: daily-JSON viewer")
    ap.add_argument("--port", type=int,
                    default=int(os.environ.get("DD_VIEWER_PORT", 8025)))
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--roots", default="",
                    help="колонкой-разделённые корни daily JSON "
                         "(пусто — DEFAULT_ROOTS)")
    ap.add_argument("--scan-bases", default="",
                    help="колонкой-разделённые ОБЛАСТИ СКАНИРОВАНИЯ для "
                         "безопасного добавления корней из UI (пусто — "
                         "корень репозитория и home)")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s dd_viewer %(levelname)s %(message)s")
    roots = [Path(r) for r in args.roots.split(":") if r] or DEFAULT_ROOTS
    scan_bases = ([Path(r) for r in args.scan_bases.split(":") if r]
                  or DEFAULT_SCAN_BASES)
    # гигиена: tmp-файлы кэша от убитых прошлых сессий (имена уникальные,
    # unlink в finally — остаются только после SIGKILL процесса)
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    for stale in CACHE_DIR.glob("*.wav.tmp"):
        try:
            stale.unlink()
        except OSError:
            pass
    ThreadingHTTPServer.daemon_threads = True
    httpd = ThreadingHTTPServer((args.host, args.port), Handler)
    httpd.roots = list(roots)  # type: ignore[attr-defined]
    httpd.default_roots = list(roots)  # type: ignore[attr-defined]
    httpd.scan_bases = scan_bases  # type: ignore[attr-defined]
    httpd.roots_lock = threading.Lock()  # type: ignore[attr-defined]
    log.info("dd-viewer :%d roots=%s scan_bases=%s s3=%s cache=%s",
             args.port, [str(r) for r in roots], [str(b) for b in scan_bases],
             S3_ENDPOINT, CACHE_DIR)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
