"""daily_diarization.metrics — по-этапная измерительная обвязка (обязательная).

Каждый этап записывает одну JSONL-строку в файл процесса
(<metrics_dir>/<process>.jsonl, compose-том /dd_metrics):

  ts, process, stage, entity (day/store/session/window/event),
  wait_s, stage_s, in_bytes, out_bytes, audio_s (длительность аудио),
  rtf (wall/audio, если audio_s>0), extra {...}

Этапы (требование ТЗ — полный список):
  orchestrator: ingest_wait, s3_download, window_accumulate,
                triton_transfer_se, model_se, triton_transfer_moss,
                model_moss, result_validate, s3_write_enhanced,
                kafka_publish, outbox_lag, reconcile
  asr:          consumer_wait, s3_download, triton_transfer,
                model_parakeet, word_map, db_write
  diar:         consumer_wait, s3_download, accumulate, triton_transfer,
                model_nemotron, segments_map, db_write
  end-to-end:   e2e_ingest_to_enhanced (ingest_wait..s3_write),
                e2e_event_to_asr, e2e_event_to_diar

RTF = wall_s / audio_s. Файлы ротируются по дате (dd_<proc>_<YYYYMMDD>.jsonl).
"""
from __future__ import annotations

import json
import logging
import os
import threading
import time
from contextlib import contextmanager
from datetime import datetime

log = logging.getLogger("dd.metrics")


class Metrics:
    def __init__(self, process: str, metrics_dir: str):
        self.process = process
        self.metrics_dir = metrics_dir
        self._lock = threading.Lock()
        self._day: str = ""
        self._fh = None
        self._counters: dict[str, int] = {}
        os.makedirs(metrics_dir, exist_ok=True)
        log.info("metrics: process=%s dir=%s", process, metrics_dir)

    def _rotate(self) -> None:
        day = datetime.now().strftime("%Y%m%d")
        if day != self._day or self._fh is None:
            if self._fh is not None:
                self._fh.close()
            self._day = day
            path = os.path.join(
                self.metrics_dir, f"dd_{self.process}_{day}.jsonl")
            self._fh = open(path, "a", encoding="utf-8")
            log.info("metrics: -> %s", path)

    def stage(self, stage: str, wall_s: float, entity: str = "",
              in_bytes: int | None = None, out_bytes: int | None = None,
              audio_s: float | None = None, wait_s: float | None = None,
              **extra) -> None:
        """Одна строка измерения. Не должна падать из-за проблемы с метриками."""
        try:
            rec = {
                "ts": round(time.time(), 3),
                "process": self.process,
                "stage": stage,
                "wall_s": round(wall_s, 4),
            }
            if entity:
                rec["entity"] = entity
            if wait_s is not None:
                rec["wait_s"] = round(wait_s, 4)
            if in_bytes is not None:
                rec["in_bytes"] = int(in_bytes)
            if out_bytes is not None:
                rec["out_bytes"] = int(out_bytes)
            if audio_s is not None:
                rec["audio_s"] = round(audio_s, 4)
                if audio_s > 0:
                    rec["rtf"] = round(wall_s / audio_s, 5)
            if extra:
                rec["extra"] = extra
            with self._lock:
                self._rotate()
                assert self._fh is not None
                self._fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
                self._fh.flush()
                self._counters[stage] = self._counters.get(stage, 0) + 1
        except Exception:  # noqa: BLE001 — метрики не ломают конвейер
            log.exception("metrics: stage %s failed", stage)

    @contextmanager
    def timed(self, stage: str, entity: str = "", audio_s: float | None = None,
              wait_s: float | None = None, **extra):
        """ctx-менеджер: замеряет wall-время блока."""
        t0 = time.monotonic()
        try:
            yield
        finally:
            self.stage(stage, time.monotonic() - t0, entity=entity,
                       audio_s=audio_s, wait_s=wait_s, **extra)

    def summary(self) -> str:
        with self._lock:
            return " ".join(f"{k}={v}" for k, v in sorted(self._counters.items()))

    def close(self) -> None:
        with self._lock:
            if self._fh is not None:
                self._fh.close()
                self._fh = None
