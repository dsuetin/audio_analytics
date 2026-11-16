"""`diarization_offline_memory` — оффлайн-диаризация с постоянной памятью.

Основа: оффлайн-модель `diarization` (VAD → subsegment → embedder →
clusterer → merge). Добавлен слой памяти спикеров (дизайн:
reports/OFFLINE_DIARIZATION_MEMORY_DESIGN.md):

  * ключ памяти: "{business_date}_{store_id}";
  * стабильные глобальные Speaker ID между WAV-файлами одного дня/магазина;
  * локальные номера кластеров НЕ становятся глобальными ID — только
    результат сопоставления с реестром (matching.match_local_clusters);
  * SQLite-хранилище (memory_store.MemoryStore), атомарный коммит файла;
  * идемпотентность по (key, file_id, sha256);
  * Stage 11: per-key asyncio-LOCKS — запросы одного ключа
    (business_date+store_id) сериализуются (пространство глобальных ID
    пер-ключевое), запросы разных ключей выполняются параллельно
    (глобальный threading.Lock удалён).

Существующие модели (`diarization`, `diarization_online*`) не изменяются.
"""
import asyncio
import datetime
import fcntl
import hashlib
import json
import logging
import os
import time
from contextlib import asynccontextmanager

import numpy as np
import torch
import triton_python_backend_utils as pb_utils
from torch.utils.dlpack import from_dlpack, to_dlpack

from diarization_protocol import output_pb2
from matching import match_local_clusters, l2_normalize
from memory_store import MemoryStore

MARK_NONE = 0
MARK_BEGIN = 1
MARK_END = 2
ASR_MAX = 30000  # ASR MAX CAPABLE INPUT SIZE IN MS

logging.basicConfig(
    format="%(asctime)s,%(msecs)d %(levelname)s: %(message)s",
    datefmt="%H:%M:%S",
    level=logging.INFO,
)


def _str_input(request, name, default=None):
    t = pb_utils.get_input_tensor_by_name(request, name)
    if t is None:
        return default
    v = t.as_numpy()
    if v.size == 0:
        return default
    val = v.flat[0]
    if isinstance(val, bytes):
        return val.decode("utf-8")
    return str(val) if val is not None else default


def _int_input(request, name, default=0):
    t = pb_utils.get_input_tensor_by_name(request, name)
    if t is None:
        return default
    v = t.as_numpy()
    if v.size == 0:
        return default
    return int(v.flat[0])


class TritonPythonModel:
    """Triton Python model: оффлайн-диаризация + память спикеров."""

    def initialize(self, args):
        self.model_config = json.loads(args['model_config'])
        if "GPU" in self.model_config["instance_group"][0]["kind"]:
            self.device = "cuda"
        else:
            self.device = "cpu"

        params = self.model_config['parameters']
        self.sample_rate = int(params['sample_rate']['string_value'])
        self.window_fs = float(params['window_fs']['string_value'])
        self.period_fs = float(params['period_fs']['string_value'])
        self.frame_shift = int(params['frame_shift']['string_value'])
        self.max_speaker = int(params['max_speaker']['string_value'])
        self.num_speaker = int(params['num_speaker']['string_value'])
        self.use_vad = (params['use_audiogram_vad']['string_value']
                        .lower() == 'true')

        # --- параметры памяти (дизайн §4–6; Stage 9: персистентный путь) ---
        # Путь БД: env DIARIZATION_MEMORY_DB (ops-переопределение) >
        # параметр config memory_dir. Fallback'а «в /tmp, если что-то не так»
        # НЕТ: MemoryStore проверяет каталог/запись/целостность и при
        # конфликте с существующим legacy-реестром отказывается от старта
        # (см. memory_store.py, политика старта Stage 9).
        env_db = os.environ.get("DIARIZATION_MEMORY_DB", "").strip()
        self.memory_dir = params.get('memory_dir', {}).get(
            'string_value', '/tmp/diar_memory')
        if env_db:
            # Явный путь: БД ОБЯЗАНА существовать (запрет silent-new-DB).
            self.memory_db = env_db
            self.memory_db_required = True
        else:
            # Fallback (container-локальный режим, fresh install).
            self.memory_db = os.path.join(self.memory_dir, "diar_memory.db")
            self.memory_db_required = False
        self.ref_cap = int(params.get('ref_cap', {}).get('string_value', 512))
        self.th = {
            "assign_min": float(params.get('assign_min', {}).get(
                'string_value', 0.60)),
            "strong_cos": float(params.get('strong_cos', {}).get(
                'string_value', 0.68)),
            "margin": float(params.get('margin', {}).get('string_value', 0.05)),
            "bridge_cos": float(params.get('bridge_cos', {}).get(
                'string_value', 0.58)),
            "bridge_margin": float(params.get('bridge_margin', {}).get(
                'string_value', 0.03)),
            "new_min_pair": float(params.get('new_min_pair', {}).get(
                'string_value', 0.62)),
            "new_group_cos": float(params.get('new_group_cos', {}).get(
                'string_value', 0.65)),
            "ref_add_min": float(params.get('ref_add_min', {}).get(
                'string_value', 0.65)),
            "singleton_ref_min_s": float(params.get('singleton_ref_min_s',
                                                    {}).get('string_value',
                                                            1.2)),
        }

        self.store = MemoryStore(self.memory_db, ref_cap=self.ref_cap,
                                 require_existing=self.memory_db_required)
        # Stage 11: per-key КРОСС-процессные flock-локи (заменяют глобальный
        # threading.Lock и per-key asyncio.Lock). instance_group count=2 →
        # каждый инстанс = отдельный ПРОЦЕСС (своё sqlite-соединение, свой
        # event loop); asyncio.Lock процессы не связывает. Глобальные
        # Speaker ID пер-ключевые (ключ = business_date+store_id), поэтому
        # сериализация нужна только внутри ключа: «reset → идемпотентность →
        # GPU → read registry → matching/next_id → коммит» — одна критическая
        # секция. flock на файле lockdir/<sha256(key)>.lock: cross-process,
        # per-key, и ОС освобождает его при смерти процесса (crash-safe:
        # нет stale-локов и deadlocks). Разные ключи → разные файлы →
        # параллельно (GPU-работа разных магазинов идёт одновременно).
        self._lockdir = os.path.join(os.path.dirname(self.memory_db), "locks")
        try:
            os.makedirs(self._lockdir, exist_ok=True)
        except OSError as e:
            raise RuntimeError(
                f"DIARIZATION_MEMORY: не удалось создать каталог per-key "
                f"локов {self._lockdir}: {e}")
        logging.info(
            "diarization_offline_memory initialized: memory_db=%s ref_cap=%d "
            "th=%s", self.memory_db, self.ref_cap, self.th)

    # ------------------------------------------------------------------ VAD
    def vad_formatting(self, input_list):
        output_list = []
        for sublist in input_list:
            out_segs = []
            for tensor in sublist:
                start, end = tensor.tolist()
                out_segs.append({'start': start, 'end': end})
            output_list.append(out_segs)
        return output_list

    async def call_vad(self, wav, end_t):
        input_tensor_spk0 = pb_utils.Tensor.from_dlpack("input", to_dlpack(wav))
        end_segment_data = np.array([[end_t]], dtype=np.float32)
        sample_rate_data = np.array([[self.sample_rate]], dtype=np.float32)
        input_tensor_end_segment = pb_utils.Tensor("end_segment", end_segment_data)
        input_tensor_sample_rate = pb_utils.Tensor(
            "sample_rate", sample_rate_data)

        input_tensors_spk = [input_tensor_spk0, input_tensor_end_segment,
                             input_tensor_sample_rate]
        inference_request = pb_utils.InferenceRequest(
            model_name='vad', requested_output_names=['LABELS'],
            inputs=input_tensors_spk)
        inference_response = await inference_request.async_exec()
        if inference_response.has_error():
            raise pb_utils.TritonModelException(
                inference_response.error().message())
        batched_result_vad = pb_utils.get_output_tensor_by_name(
            inference_response, 'LABELS')
        total_vads = list(from_dlpack(batched_result_vad.to_dlpack()))
        return [total_vads]

    # ----------------------------------------------------------- subsegment
    def subsegment(self, wav, segments, wav_idx, window_fs: float = 1.52,
                   period_fs: float = 0.7, sr: int = 16000, frame_shift: int = 10):
        def repeat_to_fill(x, window_fs):
            length = x.size(0)
            num = (window_fs + length - 1) // length
            x = x.repeat(1, num)[0][:window_fs]
            input = torch.zeros((1, window_fs), device=self.device)
            input[0] = x
            return input

        subsegs = []
        subseg_signals = []
        seg_idx = 0
        window_fs = int(window_fs * sr)
        period_fs = int(period_fs * sr)
        for segment in segments:
            seg_begin = int(segment['start'] * sr)
            seg_end = int(segment['end'] * sr)
            seg_signal = wav[seg_begin:seg_end + 1]
            seg_length = seg_end - seg_begin

            if seg_length <= window_fs:
                subseg = [
                    wav_idx, seg_idx, segment['start'], segment['end'], 0,
                    int(seg_length / sr * 1000 // frame_shift)
                ]
                subseg_signal = repeat_to_fill(seg_signal, window_fs)
                subsegs.append(subseg)
                subseg_signals.append(subseg_signal)
                seg_idx += 1
            else:
                max_subseg_begin = seg_length - window_fs + period_fs
                for subseg_begin in range(0, max_subseg_begin, period_fs):
                    subseg_end = min(subseg_begin + window_fs, seg_length)
                    subseg = [
                        wav_idx, seg_idx, segment['start'], segment['end'],
                        int(subseg_begin / sr * 1000 / frame_shift),
                        int(subseg_end / sr * 1000 / frame_shift)
                    ]
                    subseg_signal = repeat_to_fill(
                        seg_signal[subseg_begin:subseg_end + 1], window_fs)
                    subsegs.append(subseg)
                    subseg_signals.append(subseg_signal)
                    seg_idx += 1
        return subsegs, subseg_signals

    # ---------------------------------------------------------------- embed
    async def call_embedder(self, subseg_signals):
        """Весь список субсегментов → список (256,) float32 (в том же порядке)."""
        if not subseg_signals:
            return []
        awaits = []
        for wavs in subseg_signals:
            input_tensor_spk0 = pb_utils.Tensor.from_dlpack(
                "waveform", to_dlpack(wavs))
            inference_request = pb_utils.InferenceRequest(
                model_name='embedder', requested_output_names=['embs'],
                inputs=[input_tensor_spk0])
            awaits.append(inference_request.async_exec())
        responses = await asyncio.gather(*awaits)
        embds = []
        for r in responses:
            if r.has_error():
                raise pb_utils.TritonModelException(r.error().message())
            out = pb_utils.get_output_tensor_by_name(r, 'embs')
            embds.append(np.asarray(from_dlpack(out.to_dlpack())
                                    .squeeze().detach().cpu(),
                                    dtype=np.float32))
        return embds

    # ------------------------------------------------------------- cluster
    async def call_clusterer(self, embds, num_speaker, max_speaker):
        """(N,256) → (N,) int32 local-лейблы."""
        embd = torch.from_numpy(np.asarray(embds, dtype=np.float32))
        flag_bug = False
        if embd.shape == (1, 256):
            flag_bug = True
            embd = torch.zeros(2, 256)
        input_tensor_embds0 = pb_utils.Tensor.from_dlpack(
            "EMBEDDINGS", to_dlpack(torch.unsqueeze(embd, 0)))
        input_tensor_num_speaker = pb_utils.Tensor.from_dlpack(
            "NUM_SPEAKER", to_dlpack(
                torch.tensor(np.array(num_speaker, dtype=np.float32))))
        input_tensor_max_speaker = pb_utils.Tensor.from_dlpack(
            "MAX_SPEAKER", to_dlpack(
                torch.tensor(np.array(max_speaker, dtype=np.float32))))
        inference_request = pb_utils.InferenceRequest(
            model_name='clusterer', requested_output_names=['LABELS'],
            inputs=[input_tensor_embds0, input_tensor_num_speaker,
                    input_tensor_max_speaker])
        response = await inference_request.async_exec()
        if response.has_error():
            raise pb_utils.TritonModelException(response.error().message())
        result = pb_utils.get_output_tensor_by_name(response, 'LABELS').as_numpy()[0]
        if flag_bug:
            result = [0]
        return np.asarray(result, dtype=np.int32)

    # ---------------------------------------------------------------- merge
    def read_labels(self, subseg_ids, label, frame_shift=10):
        utt_to_subseg_labels = []
        new_sort = {}
        for i, subseg in enumerate(subseg_ids):
            (utt, seg_idx, begin_ms, end_ms, begin_frames, end_frames) = subseg
            begin = (int(begin_ms * 1000) +
                     int(begin_frames) * frame_shift) / 1000.0
            end = (int(begin_ms * 1000) +
                   int(end_frames) * frame_shift) / 1000.0
            new_sort[seg_idx] = (begin, end, label[i])
        utt_to_subseg_labels = list(dict(sorted(new_sort.items())).values())
        return utt_to_subseg_labels

    def merge_segments(self, subseg_to_labels):
        merged_segment_to_labels = []
        if len(subseg_to_labels) == 0:
            return merged_segment_to_labels
        if len(subseg_to_labels) == 1:
            return subseg_to_labels
        (begin, end, label) = subseg_to_labels[0]
        for (b, e, la) in subseg_to_labels[1:]:
            if b <= end and la == label:
                end = e
            elif b > end:
                merged_segment_to_labels.append((begin, end, label))
                begin, end, label = b, e, la
            elif b <= end and la != label:
                pivot = (b + end) / 2.0
                merged_segment_to_labels.append((begin, pivot, label))
                begin, end, label = pivot, e, la
            else:
                raise ValueError
        merged_segment_to_labels.append((begin, e, label))
        return merged_segment_to_labels

    def convert_to_vad_mark(self, sample, mark):
        vad_mark = output_pb2.VoiceActivityMark()
        vad_mark.mark_type = mark
        vad_mark.offset_ms = int(sample * 1000)
        return vad_mark

    def check_and_adjust_interval(self, audiogram_vad_marks, interval):
        begin_ms, end_ms = interval

        def adjust_time(ms, marks):
            for start, end in marks:
                if start <= ms <= end:
                    return ms
            closest_start = closest_end = None
            for start, end in marks:
                if ms < start:
                    closest_start = start
                    break
                closest_end = end
            if closest_start is not None and closest_end is not None:
                if abs(ms - closest_end) < abs(ms - closest_start):
                    return closest_end
                else:
                    return closest_start
            elif closest_start is not None:
                return closest_start
            elif closest_end is not None:
                return closest_end
            return ms

        return [adjust_time(begin_ms, audiogram_vad_marks),
                adjust_time(end_ms, audiogram_vad_marks)]

    def split_intervals(self, interval, max_interval=30000):
        start, end = interval
        intervals = []
        current_start = start
        while current_start < end:
            current_end = min(current_start + max_interval, end)
            intervals.append((current_start, current_end))
            current_start = current_end + 1
        return intervals

    # ------------------------------------------------------- memory helpers
    def _build_clusters(self, time_info, embds, labels, frame_shift):
        """Groupby local-лейбла → вход для match_local_clusters."""
        groups = {}
        for i, (tinfo, emb) in enumerate(zip(time_info, embds)):
            lid = int(labels[i])
            groups.setdefault(lid, []).append((tinfo, emb))
        clusters = []
        for lid in sorted(groups.keys()):
            items = groups[lid]
            embs_raw = np.stack([np.asarray(e, dtype=np.float32)
                                 for _, e in items])
            windows = []
            dur = 0.0
            for tinfo, _ in items:
                begin = (int(tinfo[2] * 1000) + int(tinfo[4]) * frame_shift) / 1000.0
                end = (int(tinfo[2] * 1000) + int(tinfo[5]) * frame_shift) / 1000.0
                windows.append((begin, end))
                dur += max(0.0, end - begin)
            clusters.append({"local": lid, "embs": embs_raw,
                             "windows": windows, "dur_s": dur})
        return clusters

    def _merge_registry(self, registry, result, file_id, file_start_ms=0):
        """Полное итоговое состояние спикеров (старое + этот файл).

        `file_start_ms` — смещение файла в дне: локальные времена
        (stats.first_s/last_s, окна ref_additions) превращаются в
        абсолютные (время в дне).
        """
        offset_s = file_start_ms / 1000.0
        final = {}
        for gid, sp in registry.items():
            final[gid] = {
                "centroid": sp["centroid"],
                "obs_count": sp["obs_count"],
                "file_count": sp["file_count"],
                "files": list(sp["files"]),
                "first_seen_s": sp["first_seen_s"] or 0.0,
                "last_seen_s": sp["last_seen_s"] or 0.0,
                "mean_pair_cos": sp["mean_pair_cos"],
                "min_best_cos": sp["min_best_cos"],
                "max_best_cos": sp["max_best_cos"],
                "intra_sum": sp["intra_sum"],
                "intra_n": sp["intra_n"],
                "_refs": sp["refs"],
                "_ref_bms": sp.get("ref_begin_ms", []),
            }

        for gid, st in result["stats"].items():
            first_s = st["first_s"] + offset_s
            last_s = st["last_s"] + offset_s
            cur = final.get(gid)
            if cur is None:
                cur = final[gid] = {
                    "centroid": None, "obs_count": 0, "file_count": 0,
                    "files": [], "first_seen_s": 0.0, "last_seen_s": 0.0,
                    "mean_pair_cos": None, "min_best_cos": None,
                    "max_best_cos": None, "intra_sum": 0.0, "intra_n": 0,
                    "_refs": None, "_ref_bms": [],
                }
            cur["obs_count"] += int(st["obs"])
            if file_id not in cur["files"]:
                cur["files"].append(file_id)
                cur["file_count"] += 1
            if cur["first_seen_s"]:
                cur["first_seen_s"] = min(cur["first_seen_s"], first_s)
            else:
                cur["first_seen_s"] = first_s
            cur["last_seen_s"] = max(cur["last_seen_s"], last_s)
            if st["min_best"] > -1.0:
                cur["min_best_cos"] = (
                    st["min_best"] if cur["min_best_cos"] in (None, -1.0)
                    else min(cur["min_best_cos"], st["min_best"]))
            if st["max_best"] > -1.0:
                cur["max_best_cos"] = (
                    st["max_best"] if cur["max_best_cos"] in (None, -1.0)
                    else max(cur["max_best_cos"], st["max_best"]))
            cur["intra_sum"] += st["intra_sum"]
            cur["intra_n"] += st["intra_n"]

        # Refs: старое + новое, FIFO-cap, centroid = L2-normed mean
        for gid in list(final.keys()):
            cur = final[gid]
            new_refs = result["ref_additions"].get(gid, [])
            old_refs = cur["_refs"]
            items = []
            if old_refs is not None:
                items.extend((int(b), e) for b, e
                             in zip(cur["_ref_bms"], old_refs))
            items.extend((int(b_ms), np.asarray(e, dtype=np.float64))
                         for e, b_ms, _ in new_refs)
            items.sort(key=lambda x: x[0])
            items = items[-self.ref_cap:]
            cur["refs_count"] = len(items)
            if items:
                mat = np.stack([e for _, e in items])
                cur["centroid"] = l2_normalize(mat.mean(axis=0)).astype(
                    np.float32)
            else:
                cur["centroid"] = None
            cur.pop("_refs", None)
            cur.pop("_ref_bms", None)
            if cur["intra_n"] > 0:
                cur["mean_pair_cos"] = cur["intra_sum"] / cur["intra_n"]
        return final

    def _speaker_meta(self, final):
        out = []
        for gid in sorted(final.keys()):
            sp = final[gid]
            out.append({
                "global_id": gid,
                "obs_count": sp["obs_count"],
                "refs_count": sp.get("refs_count", 0),
                "file_count": sp["file_count"],
                "files": sp["files"],
                "first_seen_s": round(sp["first_seen_s"], 3),
                "last_seen_s": round(sp["last_seen_s"], 3),
                "mean_pair_cos": (round(sp["mean_pair_cos"], 4)
                                  if sp["mean_pair_cos"] is not None else None),
                "min_best_cos": (round(sp["min_best_cos"], 4)
                                 if sp["min_best_cos"] is not None else None),
                "max_best_cos": (round(sp["max_best_cos"], 4)
                                 if sp["max_best_cos"] is not None else None),
            })
        return out

    # ------------------------------------------ per-key flock (Stage 11)
    def _lock_path(self, key):
        # sha256(key)[:24] — безопасное имя файла (ключ содержит кириллицу).
        h = hashlib.sha256(key.encode("utf-8")).hexdigest()[:24]
        return os.path.join(self._lockdir, f"lock_{h}.lock")

    def _flock_acquire_blocking(self, path):
        """os.open + flock(LOCK_EX). Блокирующий вызов: выполняется в
        asyncio.to_thread, чтобы НЕ держать event loop, пока другой
        процесс держит пер-key лок (same-key на другом инстансе)."""
        fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
        fcntl.flock(fd, fcntl.LOCK_EX)
        return fd

    def _flock_release_blocking(self, fd):
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)

    @asynccontextmanager
    async def _key_lock(self, key):
        """Per-key КРОСС-процессный lock (flock на общем mount).

        instance_group count=2 → инстансы в разных процессах; asyncio.Lock
        их не связывает, поэтому пер-key сериализация — через flock.
        flock освобождается ОС'ю при смерти процесса (crash-safe, без
        stale-локов). acquire — в отдельном потоке (event loop свободен
        во время ожидания). Разные ключи → разные файлы → не ждут.
        """
        path = self._lock_path(key)
        fd = await asyncio.to_thread(self._flock_acquire_blocking, path)
        try:
            yield
        finally:
            self._flock_release_blocking(fd)

    # -------------------------------------------------------------- execute
    async def execute(self, requests):
        # Stage 11: запросы батча выполняются параллельно (asyncio.gather).
        # Сериализация внутри ключа — per-key lock в _execute_one; разные
        # ключи не ждут друг друга. Порядок ответов = порядку запросов
        # (гарантия gather).
        return list(await asyncio.gather(
            *(self._execute_one(request) for request in requests)))

    async def _execute_one(self, request):
        t0 = time.time()
        params = json.loads(request.parameters() or "{}")
        window_fs = float(params.get("window_fs", f"{self.window_fs}"))
        period_fs = float(params.get("period_fs", f"{self.period_fs}"))
        frame_shift = int(params.get("frame_shift", f"{self.frame_shift}"))
        sample_rate = int(params.get("sample_rate", f"{self.sample_rate}"))
        max_speaker = int(params.get("max_speaker", f"{self.max_speaker}"))
        num_speaker = int(params.get("num_speaker", f"{self.num_speaker}"))

        # --- входы ---
        input0 = pb_utils.get_input_tensor_by_name(request, "input")
        vad_marks_bytes = pb_utils.get_input_tensor_by_name(
            request, "vad_marks").as_numpy()
        vad_marks = output_pb2.SpeakerSegment.FromString(vad_marks_bytes[0][0])
        wav = from_dlpack(input0.to_dlpack())  # (1, samples)
        store_id = _str_input(request, "store_id")
        business_date = _str_input(request, "business_date")
        file_id = _str_input(request, "file_id")
        memory_reset = _int_input(request, "memory_reset", 0)
        file_start_ms = _int_input(request, "file_start_ms", 0)
        # Stage 12: lifecycle-входы (см. reports/...STAGE12_LIFECYCLE.md)
        confirm_reset = _int_input(request, "confirm_reset", 0)
        finish_day = _int_input(request, "finish_day", 0)
        if not store_id or not business_date:
            raise pb_utils.TritonModelException(
                "входы store_id и business_date обязательны")
        # Stage 12: business_date — строгая YYYY-MM-DD (дата в Moscow UTC+3
        # задаёт СТЕНД 8010; модель валидирует формат и реальность даты —
        # от неё зависит ключ памяти).
        try:
            datetime.datetime.strptime(business_date, "%Y-%m-%d")
        except (ValueError, TypeError):
            raise pb_utils.TritonModelException(
                f"business_date должен быть в формате YYYY-MM-DD: "
                f"{business_date!r}")
        if file_start_ms < 0:
            raise pb_utils.TritonModelException(
                f"file_start_ms должен быть >= 0: {file_start_ms}")
        # Stage 12: пересечение полуночи — файл целиком в одном business_date
        duration_ms = int(round(len(wav[0]) / sample_rate * 1000))
        if file_start_ms + duration_ms > 86_400_000:
            raise pb_utils.TritonModelException(
                f"файл пересекает полночь: file_start_ms={file_start_ms} + "
                f"длительность {duration_ms} мс > 86400000 мс; разделите "
                f"запись на части в пределах одного дня")
        key = MemoryStore.make_key(business_date, store_id)
        raw_pcm = np.asarray(wav, dtype=np.int16).tobytes()
        sha256 = hashlib.sha256(raw_pcm).hexdigest()
        if not file_id:
            file_id = "sha_" + sha256[:16]

        # Stage 11: критическая секция под per-key lock — от reset/проверки
        # идемпотентности до атомарного коммита. Запросы ДРУГИХ ключей не
        # ждут эту секцию.
        wait_t0 = time.monotonic()
        async with self._key_lock(key):
            lock_wait_s = time.monotonic() - wait_t0
            # --- Stage 12: new_day — НЕ молча стирать существующий день ---
            if memory_reset:
                day_before = self.store.day_get(key)
                has = self.store.day_has_data(key) or day_before
                if has and not confirm_reset:
                    n_sp, n_fl = self.store.key_counts(key)
                    raise pb_utils.TritonModelException(
                        f"new_day: день {key} НЕ ПУСТ (спикеров: {n_sp}, "
                        f"файлов: {n_fl}); молчаливое стирание запрещено. "
                        f"Сделайте backup реестра и повторите new_day с "
                        f"confirm_reset=1, либо используйте новый "
                        f"business_date")
                if has:
                    self.store.reset(key)
                    logging.info("memory RESET (confirmed) key=%s", key)

            # --- идемпотентность: тот же файл уже обработан ---
            proc = self.store.get_processed(key, file_id)
            if proc is not None and proc["sha256"] == sha256:
                meta = json.loads(proc["meta_json"] or "{}")
                meta["idempotent"] = True
                meta["served_from_cache"] = proc["processed_at"]
                meta["day_state"] = self.store.day_get(key)  # свежее (Stage 12)
                if finish_day:
                    ds = meta["day_state"]
                    if ds is None or ds["state"] != "finished":
                        # Stage 12: finish_day закрывает день и на
                        # идемпотентном повторе (файл уже закоммичен)
                        self.store.day_close(key)
                        meta["day_state"] = self.store.day_get(key)
                        logging.info(
                            "DAY-CLOSE (idempotent path) key=%s", key)
                meta_tensor = pb_utils.Tensor(
                    "memory_meta",
                    np.array([json.dumps(meta, ensure_ascii=False)],
                             dtype=np.object_))
                cached = proc["response_json"]
                if isinstance(cached, str):  # legacy TEXT rows
                    cached = cached.encode("utf-8")
                resp_tensor = pb_utils.Tensor(
                    "DiarisationResponse",
                    np.array([bytes(cached)], dtype=np.object_))
                logging.info("IDEMPOTENT key=%s file_id=%s", key, file_id)
                return pb_utils.InferenceResponse(
                    output_tensors=[resp_tensor, meta_tensor])

            # --- Stage 12: continue/finish_day после finish_day = ошибка ---
            day = self.store.day_get(key)
            if day is not None and day["state"] == "finished":
                verb = "finish_day" if finish_day else "continue"
                raise pb_utils.TritonModelException(
                    f"{verb}: день {key} ЗАВЕРШЁН (реестр иммутабилен); "
                    f"новые файлы запрещены. Начните new_day")
            if (not finish_day and not memory_reset and day is None
                    and not self.store.day_has_data(key)):
                raise pb_utils.TritonModelException(
                    f"continue: день {key} не существует; начните с new_day")
            # (finish_day на пустом ключе — «день из одного файла»:
            #  commit_file откроет и закроет день в той же транзакции)

            # --- 1. VAD ---
            masked_tensor = torch.zeros_like(wav[0])
            if (vad_marks.va_marks[-1].mark_type == MARK_BEGIN):
                fix_mark_end = output_pb2.VoiceActivityMark(
                    mark_type=output_pb2.VoiceActivityMark.VA_MARK_END,
                    offset_ms=int((len(wav[0]) / sample_rate) * 1000))
                vad_marks.va_marks.append(fix_mark_end)
            if (vad_marks.va_marks[-1].mark_type == MARK_NONE):
                vad_marks.va_marks[-1].mark_type = 2

            audiogram_vad_marks = []
            for mark in vad_marks.va_marks:
                if mark.mark_type == MARK_BEGIN:
                    start_sample = mark.offset_ms
                elif mark.mark_type == MARK_END:
                    audiogram_vad_marks.append(
                        [start_sample, mark.offset_ms])

            if self.use_vad:
                for start, end in audiogram_vad_marks:
                    start = int((start / 1000) * sample_rate)
                    end = int((end / 1000) * sample_rate)
                    masked_tensor[start:end + 1] = wav[0][start:end + 1]
                end_timestamp = (audiogram_vad_marks[-1][1] / 1000)
            else:
                masked_tensor[0:len(wav[0])] = wav[0][0:len(wav[0])]
                end_timestamp = len(wav[0]) / sample_rate
            vad_input = wav.clone()
            vad_input[0] = masked_tensor
            vad_res = await self.call_vad(vad_input, end_timestamp)
            segments = self.vad_formatting(vad_res)[0]

            # --- 2. subsegment ---
            # ВАЖНО: subsegment ждёт 1D-тензор (как базовая diarization:
            # `for wav in cur_b_wav`). 2D batch-тензор даст пустой срез по
            # batch-размеру → ZeroDivisionError в repeat_to_fill.
            wav_f16 = wav.type(torch.float16).to(self.device)
            time_info, subseg_signals = self.subsegment(
                wav_f16[0], segments, 0, window_fs, period_fs, sample_rate,
                frame_shift)

            # --- 3. embedder ---
            embds = await self.call_embedder(subseg_signals)

            # --- 4. clusterer (local-лейблы) ---
            labels = (await self.call_clusterer(
                embds, [[num_speaker]], [[max_speaker]])) if embds else \
                np.zeros(0, dtype=np.int32)

            # --- 5. merge → rttm ---
            rttm = []
            if embds:
                utt_labels = self.read_labels(time_info, labels, frame_shift)
                rttm = self.merge_segments(utt_labels)

            # --- 6. local→global (память) ---
            registry = self.store.load_speakers(key)
            cluster_map = {}
            result = None
            if rttm:
                clusters = self._build_clusters(
                    time_info, embds, labels, frame_shift)
                result = match_local_clusters(clusters, registry, self.th)
                cluster_map = result["cluster_map"]
            else:
                result = {"cluster_map": {}, "ref_additions": {},
                          "stats": {}, "new_gids": [], "next_id_after": 1}

            # локальные окна ref_additions → абсолютные (время в дне)
            abs_refs = {gid: [(e, int(b) + file_start_ms, int(e_) + file_start_ms)
                              for e, b, e_ in refs]
                        for gid, refs in result["ref_additions"].items()}
            result["ref_additions"] = abs_refs

            final_speakers = self._merge_registry(
                registry, result, file_id, file_start_ms)

            # --- 7. ответ (глобальные ID) ---
            diarization_result = output_pb2.DiarisationResponse()
            for segment in rttm:
                begin_s, end_s, label = segment
                gid = int(cluster_map[int(label)]["gid"])
                if self.use_vad:
                    raw_interval = (int(begin_s * 1000), int(end_s * 1000))
                    adjusted = self.check_and_adjust_interval(
                        audiogram_vad_marks, raw_interval)
                    for s, e in self.split_intervals(adjusted, ASR_MAX):
                        ss = output_pb2.SpeakerSegment()
                        ss.va_marks.extend([
                            self.convert_to_vad_mark(s, MARK_BEGIN),
                            self.convert_to_vad_mark(e, MARK_END)])
                        ss.speaker_id = gid
                        diarization_result.speaker_segment.append(ss)
                else:
                    ss = output_pb2.SpeakerSegment()
                    ss.va_marks.extend([
                        self.convert_to_vad_mark(begin_s, MARK_BEGIN),
                        self.convert_to_vad_mark(end_s, MARK_END)])
                    ss.speaker_id = gid
                    diarization_result.speaker_segment.append(ss)
            response_bytes = diarization_result.SerializeToString()

            # --- 8. meta ---
            meta = {
                "key": key,
                "store_id": store_id,
                "business_date": business_date,
                "file_id": file_id,
                "sha256": sha256,
                "file_start_ms": file_start_ms,
                "duration_s": round(len(wav[0]) / sample_rate, 3),
                "n_segments": len(rttm),
                "n_local_clusters": len(cluster_map),
                "n_vad_segments": len(segments),
                "idempotent": False,
                "lock_wait_s": round(lock_wait_s, 3),
                "mode": ("new_day" if memory_reset
                         else "finish_day" if finish_day else "continue"),
                "new_speakers": [
                    {"local": l, "global_id": cm["gid"], "type": cm["type"],
                     "best": round(cm["best"], 4),
                     "second": round(cm["second"], 4),
                     "intra": round(cm["intra"], 4),
                     "n_subseg": cm["n_subseg"]}
                    for l, cm in sorted(cluster_map.items())
                    if cm["gid"] in result["new_gids"]
                ],
                "clusters": [
                    {"local": l, "global_id": cm["gid"], "type": cm["type"],
                     "best": round(cm["best"], 4),
                     "second": round(cm["second"], 4),
                     "intra": round(cm["intra"], 4),
                     "n_subseg": cm["n_subseg"]}
                    for l, cm in sorted(cluster_map.items())
                ],
                "speakers": self._speaker_meta(final_speakers),
            }
            meta_json = json.dumps(meta, ensure_ascii=False)

            # --- 9. атомарный коммит (Stage 12: finish_day — в той же
            #     транзакции) ---
            self.store.commit_file(
                key, file_id, sha256, final_speakers, result["ref_additions"],
                response_bytes, meta_json, len(rttm), len(result["new_gids"]),
                file_start_ms=file_start_ms, day_finish=bool(finish_day))
            logging.info(
                "COMMIT key=%s file_id=%s segs=%d clusters=%d new=%s "
                "elapsed=%.2fs", key, file_id, len(rttm), len(cluster_map),
                result["new_gids"], time.time() - t0)

            # Stage 12: актуальное состояние дня (после коммита)
            meta["day_state"] = self.store.day_get(key)
            meta_json = json.dumps(meta, ensure_ascii=False)

        meta_tensor = pb_utils.Tensor(
            "memory_meta", np.array([meta_json], dtype=np.object_))
        resp_tensor = pb_utils.Tensor(
            "DiarisationResponse", np.array([response_bytes], dtype=np.object_))
        logging.info(
            "diarization_offline_memory: %d seg, %d spk, %.2fs",
            len(rttm), len(final_speakers), time.time() - t0)
        return pb_utils.InferenceResponse(
            output_tensors=[resp_tensor, meta_tensor])

    def finalize(self):
        self.store.close()
