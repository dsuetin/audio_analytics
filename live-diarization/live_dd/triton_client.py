"""live_dd.triton_client — Triton HTTP (binary) клиенты 4 моделей.

ВСЕ модели вызываются по HTTP-бинарному протоколу (JSON-заголовок +
сырые байты, parameters.binary_data_size) — проверенный путь для этого
билда stack'а (gRPC на билдах stack'а режет INT8-пейлоад, см.
EXP_PIPELINE_REPORT_2026-12-01.md).

Модели (существующий образ triton-audio-ai-stack:1.0):
  se_agcnet            — WAV 16k mono s16 (0.1..60 s) -> enhanced_audio;
  mossformer2_se_48k   — то же (48k-модель, ресемплинг внутри);
  parakeet_ultra       — WAV 16k mono (0.1..60 s) -> text + words JSON;
  nemotron_diarization — сырой PCM INT16 + session_id/is_first/is_last/
                         t_start/mode -> segments (кумулятивные) + state.
                         2026-12-12: 4 инстанса GPU1 (sequence_batching) —
                         request-level sequence_id/sequence_start/
                         sequence_end ОБЯЗАТЕЛЬНЫ (Triton 2.75 без них —
                         400), см. NemotronClient/NemotronPool.
Валидация на каждый вызов SE/Moss: error_code==0, out==in по длине,
16k mono s16. Retry с backoff, без silent fallback.
"""
from __future__ import annotations

import hashlib
import json
import logging
import time
from typing import Optional

import numpy as np
import requests

from .wavutil import SR, WavFormatError, dur_s, parse_wav_pcm

log = logging.getLogger("ld.triton")


class ModelError(RuntimeError):
    pass


class ModelOutputError(ModelError):
    """error_code!=0 или невалидный вывод модели."""


def _post_binary(base_url: str, model: str, inputs: list, outputs: list,
                 raw: bytes, timeout: float,
                 params: Optional[dict] = None):
    body = {
        "model_name": model,
        "inputs": inputs,
        "outputs": outputs,
    }
    # request-level parameters (sequence_id/sequence_start/sequence_end для
    # sequence-batching моделей). Точный механизм — проверен на
    # nemotron_diarization по 4 инстансам GPU1 (2026-12-10/11: parallel daily
    # 4 магазина exit=0; T0-контрольный запрос 2026-12-10). Моделям БЕЗ
    # sequence_batching параметры НЕ передаются — сервер может отклонить
    # неизвестные request parameters.
    if params:
        body["parameters"] = params
    hjson = json.dumps(body).encode()
    # binary_data: сырые байты следуют сразу после JSON (протокол Triton HTTP)
    payload = hjson + raw
    headers = {
        "Content-Type": "application/octet-stream",
        "Inference-Header-Content-Length": str(len(hjson)),
    }
    r = requests.post(base_url + "/v2/models/" + model + "/infer",
                      data=payload, headers=headers, timeout=timeout)
    if r.status_code != 200:
        raise ModelError(f"{model}: HTTP {r.status_code}: {r.text[:300]}")
    return r.json()


class _WavModel:
    """SE-подобные модели: audio (WAV INT8) -> enhanced_audio."""

    def __init__(self, base_url: str, model: str, timeout: float,
                 retries: int, min_sec: float = 0.1, max_sec: float = 60.0):
        self.base_url = base_url.rstrip("/")
        self.model = model
        self.timeout = timeout
        self.retries = max(1, retries)
        self.min_sec = min_sec
        self.max_sec = max_sec
        self.s = requests.Session()

    def live(self) -> bool:
        try:
            return self.s.get(self.base_url + "/v2/health/live",
                              timeout=10).status_code == 200
        except requests.RequestException:
            return False

    def ready(self) -> bool:
        try:
            r = self.s.post(self.base_url + "/v2/repository/index",
                            json={"models": [self.model]}, timeout=15)
            if r.status_code != 200:
                return False
            for m in r.json():
                if m.get("name") == self.model:
                    return m.get("state") == "READY"
            return False
        except requests.RequestException:
            return False

    def infer(self, wav_bytes: bytes, tag: str = "") -> dict:
        """Возвращает {pcm, duration_sec, inference_ms, vram_free_mib,
        vram_total_mib, transfer_s, model_s, wall_s}."""
        last_err: Optional[Exception] = None
        for attempt in range(1, self.retries + 1):
            t0 = time.monotonic()
            try:
                raw = wav_bytes
                inputs = [
                    {"name": "audio", "shape": [1, len(raw)],
                     "datatype": "INT8",
                     "parameters": {"binary_data_size": len(raw)}},
                ]
                outputs = [
                    {"name": "enhanced_audio"}, {"name": "error"},
                    {"name": "error_code"}, {"name": "duration_sec"},
                    {"name": "inference_ms"}, {"name": "vram_free_mib"},
                    {"name": "vram_total_mib"},
                ]
                res = _post_binary(self.base_url, self.model, inputs,
                                   outputs, raw, self.timeout)
                t1 = time.monotonic()
                out = res["outputs"]
                by = {o["name"]: o for o in out}
                err = (by["error"]["data"][0]
                       if "error" in by else "")
                code = (by["error_code"]["data"][0]
                        if "error_code" in by else 0)
                if code != 0 or err:
                    e = ModelOutputError(
                        f"{self.model}: error_code={code} error={err[:200]}")
                    if code == 400:
                        raise e  # ошибка входа — retry бессмысленен
                    # 5xx (CUDA OOM и т.п.) — транзиентный: retry с backoff
                    last_err = e
                    log.warning("triton %s: error_code=%d (retryable): %s",
                                self.model, code, err[:200])
                    if attempt < self.retries:
                        time.sleep(min(10.0, 1.0 * 2 ** (attempt - 1)))
                    continue
                # INT8-вывод в HTTP-JSON — список int'ов (-128..127):
                # собираем байты через np.asarray(..., int8) (протокол
                # из exp_pipeline/exp/enhance.py — проверенный путь).
                ewav = np.asarray(by["enhanced_audio"]["data"],
                                  dtype=np.int8).tobytes()
                pcm = parse_wav_pcm(ewav)  # 16k mono s16 assert
                dur = float(by["duration_sec"]["data"][0])
                inms = float(by["inference_ms"]["data"][0])
                return {
                    "pcm": pcm,
                    "wav": ewav,
                    "duration_sec": dur,
                    "inference_ms": inms,
                    "vram_free_mib": (float(by["vram_free_mib"]["data"][0])
                                      if "vram_free_mib" in by else None),
                    "vram_total_mib": (float(by["vram_total_mib"]["data"][0])
                                       if "vram_total_mib" in by else None),
                    "transfer_s": t1 - t0,
                    "model_s": inms / 1000.0,
                    "wall_s": t1 - t0,
                }
            except ModelOutputError as e:
                # валидационная ошибка модели — retry бессмыслен
                raise
            except Exception as e:  # noqa: BLE001
                last_err = e
                wait = min(10.0, 1.0 * 2 ** (attempt - 1))
                log.warning("triton %s: попытка %d/%d упала: %s; retry %.1fs",
                            self.model, attempt, self.retries, e, wait)
                time.sleep(wait)
        raise ModelError(f"{self.model}: {self.retries} попыток: {last_err}")


class SEClient(_WavModel):
    def __init__(self, base_url, model, timeout, retries):
        super().__init__(base_url, model, timeout, retries)

    def run(self, wav: bytes, tag: str = "") -> dict:
        """SE-AGCNet. Валидация: out_samples == in_samples."""
        in_pcm = parse_wav_pcm(wav)
        res = self.infer(wav, tag)
        if len(res["pcm"]) != len(in_pcm):
            raise ModelOutputError(
                f"se_agcnet: длина {len(res['pcm'])} != вход "
                f"{len(in_pcm)}")
        return res


class MossClient(_WavModel):
    def __init__(self, base_url, model, timeout, retries):
        super().__init__(base_url, model, timeout, retries)

    def run(self, wav: bytes, tag: str = "") -> dict:
        in_pcm = parse_wav_pcm(wav)
        res = self.infer(wav, tag)
        if len(res["pcm"]) != len(in_pcm):
            raise ModelOutputError(
                f"mossformer2: длина {len(res['pcm'])} != вход "
                f"{len(in_pcm)}")
        return res


class ParakeetClient:
    """Parakeet Ultra: WAV -> {text, words:[{word,start_s,end_s}], ...}."""

    def __init__(self, base_url: str, model: str, timeout: float,
                 retries: int):
        self.base_url = base_url.rstrip("/")
        self.model = model
        self.timeout = timeout
        self.retries = max(1, retries)
        self.s = requests.Session()

    def live(self) -> bool:
        try:
            return self.s.get(self.base_url + "/v2/health/live",
                              timeout=10).status_code == 200
        except requests.RequestException:
            return False

    def ready(self) -> bool:
        try:
            r = self.s.post(self.base_url + "/v2/repository/index",
                            json={"models": [self.model]}, timeout=15)
            if r.status_code != 200:
                return False
            for m in r.json():
                if m.get("name") == self.model:
                    return m.get("state") == "READY"
            return False
        except requests.RequestException:
            return False

    def run(self, wav: bytes) -> dict:
        """Возвращает {text, words, duration_sec, inference_ms, wall_s,
        transfer_s}."""
        last_err: Optional[Exception] = None
        for attempt in range(1, self.retries + 1):
            t0 = time.monotonic()
            try:
                raw = wav
                inputs = [
                    {"name": "audio", "shape": [1, len(raw)],
                     "datatype": "INT8",
                     "parameters": {"binary_data_size": len(raw)}},
                ]
                outputs = [
                    {"name": "text"}, {"name": "words"}, {"name": "error"},
                    {"name": "error_code"}, {"name": "duration_sec"},
                    {"name": "inference_ms"},
                ]
                res = _post_binary(self.base_url, self.model, inputs,
                                   outputs, raw, self.timeout)
                by = {o["name"]: o for o in res["outputs"]}
                err = (by["error"]["data"][0] if "error" in by else "")
                code = (by["error_code"]["data"][0]
                        if "error_code" in by else 0)
                if code != 0 or err:
                    e = ModelOutputError(
                        f"parakeet: error_code={code} error={err[:200]}")
                    if code == 400:
                        raise e  # ошибка входа — retry бессмысленен
                    last_err = e
                    log.warning("triton parakeet: error_code=%d (retryable): %s",
                                code, err[:200])
                    if attempt < self.retries:
                        time.sleep(min(10.0, 1.0 * 2 ** (attempt - 1)))
                    continue
                text = by["text"]["data"][0]
                words = json.loads(by["words"]["data"][0]) \
                    if by["words"]["data"][0] else []
                return {
                    "text": text,
                    "words": words,
                    "duration_sec": float(by["duration_sec"]["data"][0]),
                    "inference_ms": float(by["inference_ms"]["data"][0]),
                    "wall_s": time.monotonic() - t0,
                }
            except ModelOutputError:
                raise
            except Exception as e:  # noqa: BLE001
                last_err = e
                wait = min(10.0, 1.0 * 2 ** (attempt - 1))
                log.warning("triton parakeet: попытка %d/%d: %s; retry %.1fs",
                            attempt, self.retries, e, wait)
                time.sleep(wait)
        raise ModelError(f"parakeet: {self.retries} попыток: {last_err}")


class NemotronClient:
    """Nemotron diarization — stateful streaming (HTTP binary, PCM INT16).

    Протокол — точная копия daily_diarization/nemotron.py. Сессия модели:
    is_first создаёт/сбрасывает, is_last закрывает; segments — КУМУЛЯТИВНО;
    гэпы до max_gap_sec zero-pad'ятся (timeline == wall).

    2026-12-12 (архитектура 4 инстанса GPU1, sequence_batching):
    nemotron_diarization развёрнут в 4 инстансах (1+3: P+N+N+N, см.
    benchmark/nemotron_3replicas_2026-12-11/docker-compose.nemotron3.yml)
    в конфиге sequence_batching. Triton 2.75 ОТКЛАНИВАЕТ запрос без
    sequence-заголовков: 400 «must specify a non-zero or non-empty
    correlation ID». Поэтому sequence_params=True ПО УМОЛЧАНИЮ: каждый
    запрос несёт request-level parameters sequence_id/sequence_start/
    sequence_end (см. _post_binary). sequence_id — детерминированный
    63-bit от session_id (sha256): повторный claim того же блока получает
    тот же id, и батчер корректно сбрасывает sequence на новом
    sequence_start. SEMANTICS не меняются: sequence_start == is_first,
    sequence_end == is_last. sequence_params=False — исходный запрос без
    параметров (только для моделей без sequence_batching).
    """

    def __init__(self, base_url: str, model: str, timeout: float,
                 retries: int, sequence_params: bool = True):
        self.base_url = base_url.rstrip("/")
        self.model = model
        self.timeout = timeout
        self.retries = max(1, retries)
        self.sequence_params = bool(sequence_params)
        self.s = requests.Session()

    @staticmethod
    def _sequence_id(session_id: str) -> str:
        """Детерминированный 63-bit id (первая половина sha256).

        63 bit (знаковый бит 0): Triton требует не-отрицательный sequence
        id; строковое представление — безопасный JSON/HTTP формат.
        (Точная копия проверенной реализации
        daily_diarization/triton_client.py, 2026-12-10.)"""
        return str(int(
            hashlib.sha256(session_id.encode("utf-8")).hexdigest()[:16], 16)
            & 0x7FFFFFFFFFFFFFFF)

    def live(self) -> bool:
        try:
            return self.s.get(self.base_url + "/v2/health/live",
                              timeout=10).status_code == 200
        except requests.RequestException:
            return False

    def ready(self) -> bool:
        try:
            r = self.s.post(self.base_url + "/v2/repository/index",
                            json={"models": [self.model]}, timeout=15)
            if r.status_code != 200:
                return False
            for m in r.json():
                if m.get("name") == self.model:
                    return m.get("state") == "READY"
            return False
        except requests.RequestException:
            return False

    def infer_chunk(self, pcm: np.ndarray, session_id: str,
                    is_first: bool, is_last: bool, t_start: float,
                    mode: str = "streaming") -> dict:
        """Один чанк (retry при сетевых ошибках; семантические ошибки
        модели — ModelError — пробрасываются сразу).
        Возвращает {segments, stream_state, wall_s, n}."""
        pcm_arr = np.ascontiguousarray(pcm, dtype=np.int16)
        raw = pcm_arr.tobytes()
        # sequence batching (4 инстанса GPU1): пиннинг запросов блока на
        # ОДИН инстанс. sequence_start/sequence_end = is_first/is_last —
        # семантика модели не меняется. Только при sequence_params=True;
        # иначе — исходный запрос без request parameters.
        if self.sequence_params:
            seq_params = {
                "sequence_id": self._sequence_id(session_id),
                "sequence_start": bool(is_first),
                "sequence_end": bool(is_last),
            }
        else:
            seq_params = None
        inputs = [
            {"name": "pcm", "shape": [1, int(pcm_arr.size)],
             "datatype": "INT16",
             "parameters": {"binary_data_size": len(raw)}},
            {"name": "sample_rate", "shape": [1, 1], "datatype": "INT64",
             "data": [SR]},
            {"name": "session_id", "shape": [1, 1], "datatype": "BYTES",
             "data": [session_id]},
            {"name": "mode", "shape": [1, 1], "datatype": "BYTES",
             "data": [mode]},
            {"name": "is_first", "shape": [1, 1], "datatype": "BOOL",
             "data": [bool(is_first)]},
            {"name": "is_last", "shape": [1, 1], "datatype": "BOOL",
             "data": [bool(is_last)]},
            {"name": "t_start", "shape": [1, 1], "datatype": "FP32",
             "data": [float(t_start)]},
        ]
        outputs = [{"name": "segments"}, {"name": "stream_state"},
                   {"name": "error"}]
        last_err: Optional[Exception] = None
        t0 = time.monotonic()
        for attempt in range(1, self.retries + 1):
            try:
                res = _post_binary(self.base_url, self.model, inputs,
                                   outputs, raw, self.timeout,
                                   params=seq_params)
                by = {o["name"]: o for o in res["outputs"]}
                err = by["error"]["data"][0] \
                    if "error" in by and by["error"]["data"] else ""
                if err:
                    # семантическая ошибка модели: retry того же чанка
                    # невозможен без риска дубля — пробрасываем.
                    raise ModelError(f"nemotron: {err[:300]}")
                segments = json.loads(by["segments"]["data"][0]) \
                    if by["segments"]["data"][0] else []
                return {
                    "segments": segments,
                    "stream_state": (by["stream_state"]["data"][0]
                                     if by["stream_state"]["data"] else ""),
                    "wall_s": time.monotonic() - t0,
                    "n": int(pcm_arr.size),
                }
            except ModelError:
                raise
            except Exception as e:  # noqa: BLE001
                last_err = e
                wait = min(10.0, 1.0 * 2 ** (attempt - 1))
                log.warning("triton nemotron: попытка %d/%d "
                            "(t_start=%.2f, is_first=%s): %s; retry %.1fs",
                            attempt, self.retries, t_start, is_first, e,
                            wait)
                time.sleep(wait)
        raise ModelError(f"nemotron: {self.retries} попыток: {last_err}")


class NemotronPool:
    """Пул из 4 инстансов Nemotron (архитектура 1+3, GPU1, 2026-12-12).

    Инстансы — 4 независимых Triton-сервиса production docker-compose.yml
    (немotron-triton-1..4; порты 18203/18206/18209/18212; каждый —
    sequence_batching, KIND_GPU, pinned sequences по sequence_id).

    Правила роутинга (зафиксированы; 2026-12-13 — закрепление по
    МАГАЗИНУ, см. store_assignment.py):
      * магазин закреплён за ОДНИМ инстансом ФИКСИРОВАННО
        (config/live_diarization/store_assignment.yaml: 20 магазинов,
        5 на инстанс; файл — единственный источник правды, закрепление
        не меняется после рестарта); магазин не обрабатывается двумя
        инстансами;
      * ОДИН блок (stateful-сессия модели) живёт на ОДНОМ инстансе:
        ВСЕ запросы блока (60 по 60 c) идут на тот же инстанс.
        Сессия НЕ мигрирует между инстансами в полёте — батчинг и
        пиннинг sequences — обязанность сервера (sequence batcher),
        клиент только не смешивает запросы одной сессии по инстансам;
      * привязка блока к инстансу — через магазин: ДЕТЕРМИНИРОВАНА и
        одинакова для всех дней/блоки магазина: повторный claim того же
        блока (retry после крэша/ошибки) идёт на тот же инстанс — там же
        sequence_id, батчер корректно сбрасывает sequence на новом
        sequence_start;
      * failover: если закреплённый инстанс down — блок (целиком, с
        начала — stateful-состояние переносу не подлежит) уходит на
        другой ГОТОВЫЙ инстанс; это НОВАЯ сессия на том инстансе, а не
        миграция;
      * параллельной ДИСПЕТЧЕРИЗАЦИИ (несколько воркеров per store) НЕТ:
        единственный накопительный поток берёт блоки всех магазинов
        по мере закрытия (см. nem_worker) — 4 инстанса используются
        последовательно, по одному блоку на инстанс за раз.
    """

    def __init__(self, endpoints, model: str, timeout: float, retries: int,
                 sequence_params: bool = True,
                 store_to_inst: "Optional[dict]" = None):
        self.endpoints = tuple(e.rstrip("/") for e in endpoints if e)
        if not self.endpoints:
            raise ValueError("NemotronPool: пустой список endpoints")
        self.model = model
        self.sequence_params = bool(sequence_params)
        # Фиксированное закрепление магазинов (store_assignment.yaml):
        # магазин -> индекс инстанса. Магазина нет в закреплении —
        # детерминированный hash-fallback (не должно происходить:
        # в обработку попадают только канонические 20 магазинов).
        self.store_to_inst = dict(store_to_inst or {})
        self.clients = [
            NemotronClient(ep, model, timeout, retries,
                           sequence_params=sequence_params)
            for ep in self.endpoints
        ]

    def _pinned_index(self, store: str) -> int:
        inst = self.store_to_inst.get(store)
        if inst is not None and 0 <= int(inst) < len(self.clients):
            return int(inst)
        return (int(hashlib.sha256(store.encode("utf-8")).hexdigest()[:16],
                    16) % len(self.clients))

    def pick(self, store: str) -> NemotronClient:
        """Закреплённый за магазином инстанс (фиксированное
        закрепление из store_assignment.yaml)."""
        return self.clients[self._pinned_index(store)]

    def pick_ready(self, store: str,
                   exclude=()) -> "Optional[NemotronClient]":
        """Готовый инстанс для блока магазина: сначала закреплённый,
        затем остальные (failover). None — если ни один не live+ready."""
        n = len(self.clients)
        start = self._pinned_index(store)
        excluded = {self.clients.index(c) for c in exclude}
        for off in range(n):
            idx = (start + off) % n
            c = self.clients[idx]
            if idx in excluded:
                continue
            try:
                if c.live() and c.ready():
                    return c
            except Exception:  # noqa: BLE001
                continue
        return None

    def n_ready(self) -> int:
        n = 0
        for c in self.clients:
            try:
                if c.live() and c.ready():
                    n += 1
            except Exception:  # noqa: BLE001
                continue
        return n
