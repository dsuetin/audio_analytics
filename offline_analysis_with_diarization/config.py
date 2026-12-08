"""Конфигурация offline_analysis_with_diarization (изолированная реализация).

Все параметры — в одном месте. Значения по умолчанию выбраны так, чтобы
эксперимент был сопоставим с существующим offline-конвейером (тот же LLM-модель,
тот же контекст), но вход — daily-JSON, а не Excel.
"""
from __future__ import annotations

import os

# ---------------------------------------------------------------------------
# LLM (llama.cpp, OpenAI-совместимый /v1). Тот же сервер/модель, что production
# offline analysis (см. .env: LLAMACPP_HOST / OFFLINE_LLM_MODEL), но по умолчанию
# хост-адресация с хоста (localhost:8081), т.к. эксперимент запускается вне docker.
# ---------------------------------------------------------------------------
LLM_HOST = os.getenv("OAD_LLM_HOST", "http://localhost:8081/v1").rstrip("/")
LLM_MODEL = os.getenv("OAD_LLM_MODEL", "/models/Qwen3.8-27B-UD-Q4_K_XL.gguf")
LLM_TIMEOUT = int(os.getenv("OAD_LLM_TIMEOUT", "1200"))

# Контекст/генерация — как production offline (CURRENT_STATUS: num_ctx 131072,
# num_predict 128000). seed фиксирован для воспроизводимости.
PIPELINE_NUM_CTX = 131072
PIPELINE_NUM_PREDICT = 128000
PIPELINE_SEED = 42
PIPELINE_TEMPERATURE = 0.0
PIPELINE_RETRIES = int(os.getenv("OAD_LLM_RETRIES", "2"))

# Минимальная уверенность LLM, ниже — результат помечаем (не отбрасываем).
CONFIDENCE_MIN = float(os.getenv("OAD_CONFIDENCE_MIN", "0.6"))

# ---------------------------------------------------------------------------
# Вход: daily-JSON (diarization_daily/v1)
# ---------------------------------------------------------------------------
# Каталог(и), где лежат daily-JSON: <root>/<store31>/<YYYY-MM-DD>.json
# (стенд 8025/dd_viewer читает те же корни; мы читаем файлы напрямую).
DEFAULT_JSON_ROOTS = [
    os.path.join("reports", "diarization_repro_20261206", "diarization_daily"),
    os.path.join("reports", "diarization_daily"),
]
EXPECTED_FORMAT = "diarization_daily/v1"
EXPECTED_STATUS = "finalized"

# ---------------------------------------------------------------------------
# Построение реплик из words[] (правила зафиксированы в WORK_PROGRESS.md §4)
# ---------------------------------------------------------------------------
# Пауза (мс) между словами ОДНОГО спикера: > PAUSE_MS -> новая реплика.
PAUSE_MS = 1500
# Пауза (мс), при которой в поток вставляется маркер [пауза Xс]
# (= config.gap_threshold_ms daily-JSON: 5000).
GAP_HINT_MS = 5000
# speaker_id == 0 означает «неопределенный» (UNKNOWN/AMBIGUOUS) ->
# speaker_known=False; unknown-реплики НЕ склеиваются с известными спикерами.
UNKNOWN_SPEAKER_ID = 0
# Спикеры с total_speech_ms меньше порога не попадают в легенду сессии.
MIN_SESSION_SPEAKER_MS = 2000

# ---------------------------------------------------------------------------
# Чанкинг потока реплик для сегментации (токены оцениваются пессимистично).
# ---------------------------------------------------------------------------
TARGET_CHUNK_TOKENS = 32000

# ---------------------------------------------------------------------------
# Выход
# ---------------------------------------------------------------------------
DEFAULT_OUTPUT_DIR = os.path.join("offline_analysis_with_diarization", "output")
