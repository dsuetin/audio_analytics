from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import os
import io
import wave
import tempfile
import boto3
import re
import json
from typing import Optional
import pandas as pd

from fastapi import FastAPI, HTTPException, Query, Request, Form
from starlette.concurrency import run_in_threadpool
from fastapi.responses import FileResponse, HTMLResponse, Response
from stats_service.stores import get_all_stores, match_store_id, normalize_store_id, get_full_store

app = FastAPI(title="Stats Service")

# Favicon: логотип магазина «Батарейка» (исходник stats_service/batareyka.jpg,
# сгенерирован favicon.ico с кадрами 16/32/48). Файл лежит рядом с api.py —
# в контейнере каталог смонтирован из ./stats_service, раздача без пересборки.
_FAVICON_PATH = Path(__file__).resolve().parent / "favicon.ico"


@app.get("/favicon.ico", include_in_schema=False)
def favicon():
    if _FAVICON_PATH.is_file():
        # no-cache: браузеры хранят favicon в отдельном profile-кэше (до фикса
        # /favicon.ico отдавал 404 и старый профиль мог долго не подхватить
        # иконку). no-cache заставляет ревалидировать, не запрещая кэш.
        return FileResponse(
            _FAVICON_PATH,
            media_type="image/x-icon",
            headers={"Cache-Control": "no-cache"},
        )
    return Response(status_code=404)

# Логотип «Батарейка» (stats_service/batareyka.jpg): эмблема в шапках страниц
# «/» (отчёт за день) и «/audio». Исходное изображение не модифицируется —
# раздаётся как есть (файл рядом с api.py, в контейнере смонтирован из
# ./stats_service — раздача без пересборки).
_LOGO_PATH = Path(__file__).resolve().parent / "batareyka.jpg"


@app.get("/logo", include_in_schema=False)
def logo():
    if _LOGO_PATH.is_file():
        return FileResponse(
            _LOGO_PATH,
            media_type="image/jpeg",
            headers={"Cache-Control": "no-cache"},
        )
    return Response(status_code=404)

# Страница тестирования PF-модели /diarization-test (отдельный модуль).
# Guarded import: production-образ stats_service может не содержать
# gRPC-зависимости (grpcio/tritonclient) — тогда страница отключается,
# остальной сервис работает без изменений.
try:
    from stats_service import diarization_test as _diar_test

    app.include_router(_diar_test.router)

    @app.get("/diarization-test", response_class=HTMLResponse)
    def _diar_test_page():
        return _diar_test.render_page()

except Exception as _diar_test_err:  # noqa: BLE001
    # Имя _diar_test_err удаляется Python сразу после except — фиксируем текст заранее.
    _diar_test_unavailable_reason = str(_diar_test_err)

    @app.get("/diarization-test", response_class=HTMLResponse)
    def _diar_test_unavailable():
        return HTMLResponse(
            "<h3>diarization-test</h3><p>Страница недоступна в этой сборке: "
            + _diar_test_unavailable_reason + ". Установите grpcio, tritonclient, "
            "protobuf, numpy (stats_service/requirements.txt).</p>",
            status_code=503,
        )

# Страница «Анализ VAD» /vad (отдельный модуль, только метаданные S3 + PG words).
# Guarded import: при ошибке импорта страница отключается, остальной сервис работает.
try:
    from stats_service import vad_timeline as _vad_timeline

    app.include_router(_vad_timeline.router)

    @app.get("/vad", response_class=HTMLResponse)
    def _vad_timeline_page():
        return _vad_timeline.render_page()

except Exception as _vad_timeline_err:  # noqa: BLE001
    # Имя _vad_timeline_err удаляется Python сразу после except — фиксируем текст заранее.
    _vad_timeline_unavailable_reason = str(_vad_timeline_err)

    @app.get("/vad", response_class=HTMLResponse)
    def _vad_timeline_unavailable():
        return HTMLResponse(
            "<h3>Анализ VAD</h3><p>Страница недоступна в этой сборке: "
            + _vad_timeline_unavailable_reason + "</p>",
            status_code=503,
        )

# Стенд «Nemotron Diarization» /nemotron-diarization (отдельный модуль).
# Guarded import: при ошибке импорта страница отключается, остальной сервис
# работает без изменений. Инференс — только Triton HTTP (requests), gRPC не
# требуется, поэтому стенд доступен и в production-образе.
try:
    from stats_service import nemotron_bench as _nemotron_bench

    app.include_router(_nemotron_bench.router)

    @app.get("/nemotron-diarization", response_class=HTMLResponse)
    def _nemotron_bench_page():
        return _nemotron_bench.page()

except Exception as _nemotron_bench_err:  # noqa: BLE001
    _nemotron_bench_unavailable_reason = str(_nemotron_bench_err)

    @app.get("/nemotron-diarization", response_class=HTMLResponse)
    def _nemotron_bench_unavailable():
        return HTMLResponse(
            "<h3>Nemotron Diarization</h3><p>Страница недоступна в этой сборке: "
            + _nemotron_bench_unavailable_reason + "</p>",
            status_code=503,
        )

# Стенд «Nemotron Offline Diarization» /nemotron-offline (отдельный модуль):
# офлайн-диаризация файла, загруженного с PC (без S3/магазина/окна).
# Тот же guarded-import и тот же Triton-HTTP протокол, что и /nemotron-diarization.
try:
    from stats_service import nemotron_offline as _nemotron_offline

    app.include_router(_nemotron_offline.router)

    # Pseudo-Offline режим (чанки 60 c + персистентное состояние спикеров,
    # механизм C): те же маршруты /nemotron-offline/api/pseudo/* — отдельный
    # модуль, offline/streaming-эндпоинты не изменяются.
    from stats_service import pseudo_offline as _pseudo_offline

    app.include_router(_pseudo_offline.router)

    @app.get("/nemotron-offline", response_class=HTMLResponse)
    def _nemotron_offline_page():
        return _nemotron_offline.page()

except Exception as _nemotron_offline_err:  # noqa: BLE001
    _nemotron_offline_unavailable_reason = str(_nemotron_offline_err)

    @app.get("/nemotron-offline", response_class=HTMLResponse)
    def _nemotron_offline_unavailable():
        return HTMLResponse(
            "<h3>Nemotron Offline Diarization</h3><p>Страница недоступна в этой "
            "сборке: " + _nemotron_offline_unavailable_reason + "</p>",
            status_code=503,
        )

# Стенд «Diarization Merge» /diarization-merge (отдельный модуль):
# объединяет ГОТОВЫЕ результаты /diarization-test и /nemotron-offline одного
# и того же аудио (SHA256-проверка) через детерминированный конфликт-анализ и
# LLM-согласование. НЕ запускает модели/Тriton — только чтение артефактов,
# исходного WAV и LLM (OpenAI-совместимый HTTP).
try:
    from stats_service import diarization_merge as _diar_merge

    app.include_router(_diar_merge.router)

    @app.get("/diarization-merge", response_class=HTMLResponse)
    def _diar_merge_page():
        return _diar_merge._page()

except Exception as _diar_merge_err:  # noqa: BLE001
    _diar_merge_unavailable_reason = str(_diar_merge_err)

    @app.get("/diarization-merge", response_class=HTMLResponse)
    def _diar_merge_unavailable():
        return HTMLResponse(
            "<h3>Diарization Merge</h3><p>Страница недоступна в этой сборке: "
            + _diar_merge_unavailable_reason + "</p>",
            status_code=503,
        )

# Стенд «Diarization Merge — новая концепция» /diarization-merge/concept
# (отдельный модуль, read-only): прослушивание и сравнение concept_sim.json
# с TESTFULLLLM2 по исходному WAV (SHA256-проверка). Без LLM и пересчёта.
try:
    from stats_service import diarization_merge_concept_page as _diar_concept

    app.include_router(_diar_concept.router)

    @app.get("/diarization-merge/concept", response_class=HTMLResponse)
    def _diar_concept_page():
        return _diar_concept._page()

except Exception as _diar_concept_err:  # noqa: BLE001
    _diar_concept_unavailable_reason = str(_diar_concept_err)

    @app.get("/diarization-merge/concept", response_class=HTMLResponse)
    def _diar_concept_unavailable():
        return HTMLResponse(
            "<h3>Diарization Merge — концепция</h3><p>Страница недоступна в этой сборке: "
            + _diar_concept_unavailable_reason + "</p>",
            status_code=503,
        )

REPORT_DIR = Path(
    os.getenv(
        "REPORT_OUTPUT_DIR",
        "/reports",
    )
)

COMMENTS_FILE = REPORT_DIR / "comments.json"
MANUAL_DIALOGS_FILE = REPORT_DIR / "manual_dialogs.json"

S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL", "http://localhost:9000")
S3_ACCESS_KEY_ID = os.getenv("S3_ACCESS_KEY_ID", "minioadmin")
S3_SECRET_ACCESS_KEY = os.getenv("S3_SECRET_ACCESS_KEY", "minioadmin")
S3_BUCKET = os.getenv("S3_BUCKET", "audio-sessions")

REPORT_PATTERN = re.compile(r"final_transcript_report_(\d{4}-\d{2}-\d{2})\.xlsx")


def get_available_dates() -> list[str]:
    """Get list of available report dates from the reports directory"""
    dates = set()
    for filepath in REPORT_DIR.glob("final_transcript_report_*.xlsx"):
        match = REPORT_PATTERN.search(filepath.name)
        if match:
            dates.add(match.group(1))
    return sorted(dates)


def load_report_data(date_str: str) -> Optional[pd.DataFrame]:
    """Load report data for a given date"""
    report_path = REPORT_DIR / f"final_transcript_report_{date_str}.xlsx"
    if not report_path.exists():
        return None
    try:
        return pd.read_excel(report_path)
    except Exception:
        return None


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT_URL,
        aws_access_key_id=S3_ACCESS_KEY_ID,
        aws_secret_access_key=S3_SECRET_ACCESS_KEY,
    )


def extract_store_id_from_session(session_id: str) -> str | None:
    """Extract store_id from session_id.
    
    Session ID format: YYYYMMDD-HHMMSS-store_id-seller_name-uuid
    Example: 20261002-081807-г_Армавир_ул_Советской_Армии_378-гридин_вадим-45301bb1-cdcf-4c7c-b113-346b7ca61eee
    
    Returns the full store_id or None if format is invalid.
    """
    try:
        parts = session_id.split("-")
        if len(parts) >= 3:
            # parts[0] = date (YYYYMMDD)
            # parts[1] = time (HHMMSS)
            # parts[2] = store_id (may contain underscores but not hyphens within the store name itself)
            # parts[3] = seller_name
            # parts[4+] = uuid parts
            
            # Store_id is the third component (index 2)
            store_id = parts[2]
            if store_id and len(store_id) > 0:
                return store_id
    except (IndexError, ValueError):
        pass
    return None


def list_sessions_for_store(s3_client, date_str: str, store_name: str):
    """List all sessions for a store on a given date.
    
    Uses match_store_id() for comparison to handle:
    - Full vs truncated store names (e.g., "...62_А" vs "...62_")
    - Variations like 'ул.' vs 'ул' (with/without dot)
    """
    date_prefix = f"audio/{date_str}"
    sessions = []

    # Try to get full store name if truncated version is provided
    full_store_name = get_full_store(store_name) or store_name

    def _add(session):
        if not session or session in sessions:
            return
        # Extract store_id from session_id
        session_store_id = extract_store_id_from_session(session)
        if session_store_id and match_store_id(session_store_id, full_store_name):
            sessions.append(session)

    # Delimiter="/": перечисляем только каталоги сессий (CommonPrefixes),
    # а не ВСЕ чанки дня (сотни тысяч объектов) — иначе один LIST
    # занимал ~90 с и блокировал preview/download.
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=date_prefix, Delimiter="/"):
        for cp in page.get("CommonPrefixes", []):
            parts = cp["Prefix"].split("/")
            if len(parts) >= 2:
                _add(parts[1])
        # Сторож: плоские ключи без подкаталога (как в старой логике)
        if "Contents" in page:
            for obj in page["Contents"]:
                rest = obj["Key"][len(date_prefix):]
                if rest and "/" not in rest:
                    _add(rest)

    return sorted(sessions)


def get_session_time_minutes(session_id: str):
    """Extract time from session_id and convert to minutes"""
    try:
        time_part = session_id.split("-")[1]
        hours = int(time_part[:2])
        minutes = int(time_part[2:4])
        return hours * 60 + minutes
    except (IndexError, ValueError):
        return None


def get_session_time_seconds(session_id: str):
    """Extract time from session_id and convert to seconds from midnight"""
    try:
        time_part = session_id.split("-")[1]
        hours = int(time_part[:2])
        minutes = int(time_part[2:4])
        seconds = int(time_part[4:6]) if len(time_part) >= 6 else 0
        return hours * 3600 + minutes * 60 + seconds
    except (IndexError, ValueError):
        return None


def get_session_duration_seconds(s3_client, session_id: str) -> float:
    """Get session duration in seconds from S3 chunk sizes (fast, LIST only).

    Все чанки конвейера — WAV 16 kHz mono 16-bit (44-байтовый заголовок + PCM),
    поэтому duration = (size - 44) / 2 / 16000. Проверено: расхождение с точным
    подсчётом фреймов по скачанным чанкам — 0 (31.05 с = 31.05 с).
    Точности более чем достаточно для overlap-проверок интервалов.
    """
    import re

    session_prefix = f"audio/{session_id}/"
    total_payload_bytes = 0
    n_chunks = 0

    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=session_prefix):
        if "Contents" in page:
            for obj in page["Contents"]:
                key = obj["Key"]
                parts = key.split("/")
                if len(parts) >= 3:
                    filename = parts[2]
                    if re.fullmatch(r"\d+\.wav", filename):
                        n_chunks += 1
                        total_payload_bytes += max(0, obj.get("Size", 0) - 44)

    if n_chunks == 0:
        return 0.0

    sample_rate = 16000
    return (total_payload_bytes // 2) / sample_rate


def download_session_chunks(s3_client, session_id: str) -> bytes:
    """Download all chunks for a session, extract PCM from each, and concatenate
    
    Uses proper WAV parsing with wave.readframes() to handle all WAV metadata chunks correctly.
    Sorts chunks by numeric index (e.g., 000001.wav, 000002.wav) not by full S3 key.
    """
    import re
    
    session_prefix = f"audio/{session_id}/"
    chunk_files = []

    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=session_prefix):
        if "Contents" in page:
            for obj in page["Contents"]:
                key = obj["Key"]
                parts = key.split("/")
                if len(parts) >= 3:
                    filename = parts[2]
                    if re.fullmatch(r"\d+\.wav", filename):
                        chunk_files.append((filename, key))

    chunk_files.sort(key=lambda x: int(os.path.splitext(x[0])[0]))
    all_audio_data = b""

    for filename, chunk_key in chunk_files:
        try:
            obj = s3_client.get_object(Bucket=S3_BUCKET, Key=chunk_key)
            chunk_data = obj["Body"].read()
            
            with io.BytesIO(chunk_data) as bio, wave.open(bio, "rb") as wf:
                params = (wf.getnchannels(), wf.getframerate(), wf.getsampwidth())
                if params != (1, 16000, 2):
                    print(f"Warning: {session_id}/{filename}: unexpected params {params}")
                n = wf.getnframes()
                pcm_data = wf.readframes(n)
                if len(pcm_data) != n * 1 * 2:
                    print(f"Warning: {session_id}/{filename}: data length mismatch")
                all_audio_data += pcm_data
        except Exception as e:
            print(f"Error reading {chunk_key}: {e}")
            pass

    return all_audio_data


def merge_audio_sessions(session_data_list: list[bytes], sample_rate: int = 16000, num_channels: int = 1, sample_width: int = 2) -> io.BytesIO:
    """Merge multiple audio sessions into one WAV file without silence padding"""
    buffer = io.BytesIO()

    with wave.open(buffer, "wb") as wf:
        wf.setnchannels(num_channels)
        wf.setsampwidth(sample_width)
        wf.setframerate(sample_rate)

        for session_data in session_data_list:
            if session_data:
                wf.writeframes(session_data)

    buffer.seek(0)
    return buffer


INDEX_HTML = """<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Статистика — отчёт за день</title>
<link rel="icon" type="image/x-icon" href="/favicon.ico">
<style>
  :root {
    --bg: #f3f5f9;
    --card: #ffffff;
    --text: #1f2937;
    --muted: #6b7280;
    --border: #e5e7eb;
    --accent: #2563eb;
    --accent-hover: #1d4ed8;
    --error-bg: #fef2f2;
    --error-border: #fecaca;
    --error-text: #b91c1c;
  }
  * { box-sizing: border-box; }
  html, body { height: 100%; }
  body {
    margin: 0;
    background: var(--bg);
    color: var(--text);
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto,
      "Helvetica Neue", Arial, sans-serif;
    display: flex;
    align-items: center;
    justify-content: center;
    padding: 24px;
  }
  .card {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 16px;
    box-shadow: 0 1px 3px rgba(16, 24, 40, 0.06), 0 8px 24px rgba(16, 24, 40, 0.06);
    width: 100%;
    max-width: 420px;
    padding: 40px 36px;
  }
  h1 {
    margin: 0 0 8px;
    font-size: 24px;
    font-weight: 650;
    letter-spacing: -0.02em;
  }
  .subtitle {
    margin: 0 0 28px;
    color: var(--muted);
    font-size: 15px;
    line-height: 1.5;
  }
  label {
    display: block;
    margin: 0 0 8px;
    font-size: 14px;
    font-weight: 500;
  }
  input[type=date] {
    width: 100%;
    padding: 11px 12px;
    font-size: 15px;
    color: var(--text);
    background: #fff;
    border: 1px solid var(--border);
    border-radius: 10px;
    outline: none;
    transition: border-color 0.15s, box-shadow 0.15s;
  }
  input[type=date]:focus {
    border-color: var(--accent);
    box-shadow: 0 0 0 3px rgba(37, 99, 235, 0.15);
  }
  button {
    width: 100%;
    margin-top: 20px;
    padding: 12px 16px;
    font-size: 15px;
    font-weight: 600;
    color: #fff;
    background: var(--accent);
    border: none;
    border-radius: 10px;
    cursor: pointer;
    transition: background 0.15s;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    gap: 10px;
  }
  button:hover:not(:disabled) { background: var(--accent-hover); }
  button:disabled { opacity: 0.7; cursor: default; }
  .spinner {
    width: 16px;
    height: 16px;
    border: 2px solid rgba(255, 255, 255, 0.4);
    border-top-color: #fff;
    border-radius: 50%;
    animation: spin 0.8s linear infinite;
  }
  @keyframes spin { to { transform: rotate(360deg); } }
  .alert {
    display: none;
    margin-top: 20px;
    padding: 12px 14px;
    font-size: 14px;
    line-height: 1.45;
    color: var(--error-text);
    background: var(--error-bg);
    border: 1px solid var(--error-border);
    border-radius: 10px;
  }
  .alert.visible { display: block; }
  .hint {
    margin-top: 18px;
    font-size: 13px;
    color: var(--muted);
  }
  .nav-link {
    display: block;
    margin-top: 12px;
    padding: 8px 12px;
    text-align: center;
    color: var(--accent);
    text-decoration: none;
    border-radius: 8px;
    transition: background 0.15s;
  }
  .nav-link:hover { background: rgba(37, 99, 235, 0.1); }
  .nav-links {
    display: flex;
    flex-direction: column;
    gap: 8px;
    margin-top: 12px;
  }
  .page-header {
    display: flex;
    align-items: center;
    gap: 14px;
    margin-bottom: 8px;
  }
  .page-header img {
    width: 44px;
    height: 44px;
    border-radius: 10px;
    object-fit: cover;
    flex: 0 0 auto;
  }
  .page-header h1 { margin-bottom: 0; }
</style>
</head>
<body>
  <main class="card">
    <div class="page-header">
      <img src="/logo" alt="Батарейка" width="44" height="44">
      <h1>Отчёт за день</h1>
    </div>
    <p class="subtitle">Выберите дату — файл отчёта будет сформирован и скачан автоматически.</p>

    <form id="report-form">
      <label for="report-date">Дата отчёта</label>
      <input type="date" id="report-date" name="report_date" required>

      <button type="submit" id="submit-btn">
        <span class="spinner" id="spinner" hidden></span>
        <span id="btn-label">Скачать отчёт</span>
      </button>

      <div class="alert" id="alert" role="alert"></div>
    </form>

    <p class="hint">Отчёт включает все разговоры за выбранную дату (файл Excel).</p>
    <div class="nav-links">
      <a href="/audio" class="nav-link">Скачать аудио по отчётам</a>
      <a href="/audio/time-range" class="nav-link">Скачать аудио по времени</a>
      <a href="/mic-monitoring" class="nav-link">Мониторинг микрофонов</a>
      <a href="/diarization-test" class="nav-link">Стенд офлайн-диаризации (diarization-test)</a>
      <a href="/nemotron-diarization" class="nav-link">Nemotron Diarization</a>
      <a href="/nemotron-offline" class="nav-link">Nemotron Offline Diarization (загрузка файла)</a>
    </div>
  </main>

<script>
(function () {
  var form = document.getElementById("report-form");
  var input = document.getElementById("report-date");
  var button = document.getElementById("submit-btn");
  var label = document.getElementById("btn-label");
  var spinner = document.getElementById("spinner");
  var alertBox = document.getElementById("alert");
  var pending = false;

  var yesterday = new Date(Date.now() - 86400000);
  input.value = yesterday.toISOString().slice(0, 10);
  input.max = new Date().toISOString().slice(0, 10);

  function setLoading(loading) {
    pending = loading;
    button.disabled = loading;
    spinner.hidden = !loading;
    label.textContent = loading ? "Загрузка отчёта..." : "Скачать отчёт";
  }

  function showError(message) {
    alertBox.textContent = message;
    alertBox.classList.add("visible");
  }

  form.addEventListener("submit", async function (event) {
    event.preventDefault();
    if (pending) {
      return;
    }

    var dateValue = input.value;
    if (!dateValue) {
      showError("Выберите дату отчёта.");
      return;
    }

    alertBox.classList.remove("visible");
    setLoading(true);

    try {
      var response = await fetch(
        "/reports/daily?report_date=" + encodeURIComponent(dateValue)
      );

      if (!response.ok) {
        var detail = "report generation failed";
        try {
          var errBody = await response.json();
          if (errBody && errBody.detail) {
            detail = errBody.detail;
          }
        } catch (e) {
          // тело не JSON — используем сообщение по умолчанию
        }
        throw new Error(detail);
      }

      var contentDisposition = response.headers.get("Content-Disposition") || "";
      var fileName = contentDisposition
        .split(";")
        .map(function (part) { return part.trim(); })
        .find(function (part) { return part.indexOf("filename=") === 0; });

      if (fileName) {
        fileName = fileName.substring("filename=".length).replace(/^"|"$/g, "");
      }

      var blob = await response.blob();
      var url = URL.createObjectURL(blob);
      var link = document.createElement("a");
      link.href = url;
      link.download = fileName || ("transcript_report_" + dateValue + ".xlsx");
      document.body.appendChild(link);
      link.click();
      link.remove();
      URL.revokeObjectURL(url);
    } catch (error) {
      showError("Не удалось загрузить отчёт. Попробуйте ещё раз.");
    } finally {
      setLoading(false);
    }
  });
})();
</script>
</body>
</html>
"""

AUDIO_PAGE_HTML = """<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Аудио по отчётам — Audio Analytics</title>
<link rel="icon" type="image/x-icon" href="/favicon.ico">
<style>
  :root {
    --bg: #f3f5f9;
    --card: #ffffff;
    --text: #1f2937;
    --muted: #6b7280;
    --border: #e5e7eb;
    --accent: #2563eb;
    --accent-hover: #1d4ed8;
    --error-bg: #fef2f2;
    --error-border: #fecaca;
    --error-text: #b91c1c;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    background: var(--bg);
    color: var(--text);
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto,
      "Helvetica Neue", Arial, sans-serif;
    padding: 24px;
  }
  .container {
    max-width: 1200px;
    margin: 0 auto;
  }
  .card {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 16px;
    box-shadow: 0 1px 3px rgba(16, 24, 40, 0.06), 0 8px 24px rgba(16, 24, 40, 0.06);
    padding: 32px;
    margin-bottom: 24px;
  }
  h1 {
    margin: 0 0 8px;
    font-size: 24px;
    font-weight: 650;
    letter-spacing: -0.02em;
  }
  .subtitle {
    margin: 0 0 24px;
    color: var(--muted);
    font-size: 15px;
    line-height: 1.5;
  }
  .page-header {
    display: flex;
    align-items: center;
    gap: 14px;
    margin-bottom: 8px;
  }
  .page-header img {
    width: 44px;
    height: 44px;
    border-radius: 10px;
    object-fit: cover;
    flex: 0 0 auto;
  }
  .page-header h1 { margin-bottom: 0; }
  label {
    display: block;
    margin: 0 0 8px;
    font-size: 14px;
    font-weight: 500;
  }
  select, input[type="date"] {
    width: 100%;
    padding: 11px 12px;
    font-size: 15px;
    color: var(--text);
    background: #fff;
    border: 1px solid var(--border);
    border-radius: 10px;
    outline: none;
    transition: border-color 0.15s, box-shadow 0.15s;
    margin-bottom: 16px;
  }
  select:focus, input[type="date"]:focus {
    border-color: var(--accent);
    box-shadow: 0 0 0 3px rgba(37, 99, 235, 0.15);
  }
  .filters {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
    gap: 16px;
    margin-bottom: 24px;
  }
  .filters > div {
    display: flex;
    flex-direction: column;
  }
  table {
    width: 100%;
    border-collapse: collapse;
    margin-top: 16px;
  }
  th, td {
    padding: 12px;
    text-align: left;
    border-bottom: 1px solid var(--border);
  }
  th {
    background: #f9fafb;
    font-weight: 600;
    font-size: 13px;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    color: var(--muted);
  }
  td {
    font-size: 14px;
  }
  tr:hover {
    background: #f9fafb;
  }
  .btn {
    padding: 8px 16px;
    font-size: 14px;
    font-weight: 600;
    color: #fff;
    background: var(--accent);
    border: none;
    border-radius: 8px;
    cursor: pointer;
    transition: background 0.15s;
    text-decoration: none;
    display: inline-block;
    text-align: center;
  }
  .btn:hover:not(:disabled) { background: var(--accent-hover); }
  .btn:disabled { opacity: 0.7; cursor: not-allowed; }
  .audio-controls {
    display: flex;
    flex-direction: column;
    gap: 4px;
  }
  .audio-progress {
    display: flex;
    align-items: center;
    gap: 8px;
    font-size: 12px;
    color: var(--muted);
  }
  .progress-time, .progress-duration {
    min-width: 45px;
  }
  .progress-slider {
    flex: 1;
    height: 4px;
    -webkit-appearance: none;
    appearance: none;
    background: var(--border);
    border-radius: 2px;
    outline: none;
  }
  .progress-slider::-webkit-slider-thumb {
    -webkit-appearance: none;
    appearance: none;
    width: 12px;
    height: 12px;
    background: var(--accent);
    border-radius: 50%;
    cursor: pointer;
  }
  .progress-slider::-moz-range-thumb {
    width: 12px;
    height: 12px;
    background: var(--accent);
    border-radius: 50%;
    cursor: pointer;
    border: none;
  }
  .alert {
    display: none;
    padding: 12px 14px;
    font-size: 14px;
    line-height: 1.45;
    color: var(--error-text);
    background: var(--error-bg);
    border: 1px solid var(--error-border);
    border-radius: 10px;
    margin-top: 16px;
  }
  .alert.visible { display: block; }
  .player-status {
    display: none;
    margin-top: 16px;
    padding: 10px 12px;
    font-size: 13px;
    line-height: 1.4;
    color: #3730a3;
    background: #eef2ff;
    border: 1px solid #c7d2fe;
    border-radius: 10px;
  }
  .player-status.visible { display: block; }
  /* Прогрессбар загрузки аудио: реальные байты, без имитации % */
  .player-load {
    display: none;
    margin-top: 12px;
  }
  .player-load.visible { display: block; }
  .player-load-bar {
    position: relative;
    width: 100%;
    height: 6px;
    background: var(--border);
    border-radius: 3px;
    overflow: hidden;
  }
  .player-load-fill {
    height: 100%;
    width: 0%;
    background: var(--accent);
    border-radius: 3px;
    transition: width 0.15s linear;
  }
  /* Размер неизвестен (нет Content-Length): бегущий индикатор */
  .player-load-bar.indeterminate .player-load-fill {
    width: 35%;
    animation: player-load-slide 1.2s ease-in-out infinite;
  }
  @keyframes player-load-slide {
    0% { margin-left: -35%; }
    100% { margin-left: 100%; }
  }
  .player-load-text {
    margin-top: 6px;
    font-size: 12px;
    color: var(--muted);
  }
  /* Прогрессбар загрузки внутри строки: отступы берёт gap .audio-controls */
  .audio-controls .player-load { margin-top: 0; }
  .audio-controls .player-load-text { margin-top: 2px; }
  /* Блок плеера в строке (виден у активного диалога): скорости и «Скачать»
     одной горизонтальной строкой — [×1][×1.5][×2]        [↓ Скачать] */
  .player-extra {
    display: none;
  }
  .player-extra.visible { display: block; }
  .speed-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
  }
  .speed-group { display: flex; gap: 4px; }
  .speed-btn {
    padding: 2px 7px;
    font-size: 12px;
    font-weight: 600;
    line-height: 1.5;
    color: var(--text);
    background: #f3f4f6;
    border: 1px solid var(--border);
    border-radius: 6px;
    cursor: pointer;
  }
  .speed-btn:hover { background: #e5e7eb; }
  .speed-btn.active {
    color: #fff;
    background: var(--accent);
    border-color: var(--accent);
  }
  .btn-download {
    padding: 3px 10px;
    font-size: 12px;
    font-weight: 600;
    line-height: 1.5;
    color: var(--accent);
    background: #fff;
    border: 1px solid var(--accent);
    border-radius: 6px;
    cursor: pointer;
  }
  .btn-download:hover:not(:disabled) { background: rgba(37, 99, 235, 0.08); }
  .btn-download:disabled { opacity: 0.5; cursor: not-allowed; }
  .nav-link {
    display: inline-block;
    margin-top: 12px;
    padding: 8px 12px;
    color: var(--accent);
    text-decoration: none;
    border-radius: 8px;
    transition: background 0.15s;
  }
  .nav-link:hover { background: rgba(37, 99, 235, 0.1); }
  .loading {
    text-align: center;
    padding: 40px;
    color: var(--muted);
  }
  .spinner {
    width: 24px;
    height: 24px;
    border: 3px solid rgba(37, 99, 235, 0.2);
    border-top-color: var(--accent);
    border-radius: 50%;
    animation: spin 0.8s linear infinite;
    margin: 0 auto 16px;
  }
  @keyframes spin { to { transform: rotate(360deg); } }
  .no-data {
    text-align: center;
    padding: 40px;
    color: var(--muted);
    font-size: 15px;
  }
  .tooltip-cell {
    position: relative;
    cursor: help;
  }
  .tooltip-cell:hover::after {
    content: attr(data-tooltip);
    position: absolute;
    right: 100%;
    top: 50%;
    transform: translateY(-50%);
    background: linear-gradient(135deg, #f8f9ff 0%, #f0f4ff 100%);
    color: #1a1a2e;
    padding: 20px 24px;
    border-radius: 16px;
    font-size: 15px;
    line-height: 1.7;
    min-width: 350px;
    max-width: 600px;
    white-space: pre-wrap;
    word-wrap: break-word;
    z-index: 1000;
    box-shadow: 0 12px 48px rgba(59, 130, 246, 0.25);
    margin-right: 16px;
    border: 2px solid #e8efff;
  }
  .tooltip-cell:hover::before {
    content: '';
    position: absolute;
    right: 100%;
    top: 50%;
    transform: translateY(-50%);
    border: 12px solid transparent;
    border-left-color: #e8efff;
    margin-right: -12px;
    margin-top: -12px;
    z-index: 999;
  }
  .comment-input {
    width: 100%;
    padding: 8px 12px;
    border: 2px solid #e0e7ff;
    border-radius: 8px;
    font-size: 13px;
    transition: all 0.2s ease;
    background: #fafbff;
  }
  .comment-input:focus {
    outline: none;
    border-color: #3b82f6;
    background: #fff;
    box-shadow: 0 0 0 3px rgba(59, 130, 246, 0.1);
  }
  .comment-input::placeholder {
    color: #94a3b8;
  }
  .add-dialog-btn {
    display: block;
    width: 100%;
    text-align: center;
    padding: 6px;
    margin: 4px 0;
    background: linear-gradient(135deg, #f0f4ff 0%, #e8efff 100%);
    color: #3b82f6;
    border: 2px dashed #c7d2fe;
    border-radius: 8px;
    cursor: pointer;
    font-size: 13px;
    font-weight: 500;
    transition: all 0.2s ease;
  }
  .add-dialog-btn:hover {
    background: linear-gradient(135deg, #e8efff 0%, #dbeafe 100%);
    border-color: #3b82f6;
    transform: translateY(-1px);
  }
  .modal-overlay {
    display: none;
    position: fixed;
    top: 0;
    left: 0;
    right: 0;
    bottom: 0;
    background: rgba(0, 0, 0, 0.5);
    z-index: 10000;
    align-items: center;
    justify-content: center;
  }
  .modal-overlay.active {
    display: flex;
  }
  .modal {
    background: #fff;
    border-radius: 16px;
    padding: 24px;
    width: 90%;
    max-width: 500px;
    max-height: 90vh;
    overflow-y: auto;
    box-shadow: 0 20px 60px rgba(0, 0, 0, 0.3);
  }
  .modal h2 {
    margin: 0 0 20px;
    color: #1a1a2e;
    font-size: 20px;
  }
  .form-group {
    margin-bottom: 16px;
  }
  .form-group label {
    display: block;
    margin-bottom: 6px;
    color: #374151;
    font-size: 13px;
    font-weight: 500;
  }
  .form-group input,
  .form-group textarea {
    width: 100%;
    padding: 10px 12px;
    border: 2px solid #e5e7eb;
    border-radius: 8px;
    font-size: 14px;
    transition: all 0.2s ease;
    box-sizing: border-box;
  }
  .form-group input:focus,
  .form-group textarea:focus {
    outline: none;
    border-color: #3b82f6;
    box-shadow: 0 0 0 3px rgba(59, 130, 246, 0.1);
  }
  .form-group textarea {
    min-height: 80px;
    resize: vertical;
  }
  .modal-buttons {
    display: flex;
    gap: 12px;
    margin-top: 20px;
  }
  .modal-buttons button {
    flex: 1;
    padding: 12px;
    border: none;
    border-radius: 8px;
    font-size: 14px;
    font-weight: 500;
    cursor: pointer;
    transition: all 0.2s ease;
  }
  .btn-primary {
    background: linear-gradient(135deg, #3b82f6 0%, #2563eb 100%);
    color: #fff;
  }
  .btn-primary:hover {
    background: linear-gradient(135deg, #2563eb 0%, #1d4ed8 100%);
    transform: translateY(-1px);
  }
  .btn-secondary {
    background: #f3f4f6;
    color: #374151;
  }
  .btn-secondary:hover {
    background: #e5e7eb;
  }
  .error-message {
    background: #fef2f2;
    border: 1px solid #fecaca;
    color: #dc2626;
    padding: 12px;
    border-radius: 8px;
    font-size: 13px;
    margin-bottom: 16px;
    display: none;
  }
  .error-message.active {
    display: block;
  }
  .error-message.info-message {
    background: #eff6ff;
    border-color: #bfdbfe;
    color: #1e40af;
  }
  .error-message.warning-message {
    background: #fef3c7;
    border-color: #fde68a;
    color: #92400e;
  }
  .manual-badge {
    display: inline-block;
    background: linear-gradient(135deg, #3b82f6 0%, #2563eb 100%);
    color: #fff;
    padding: 2px 8px;
    border-radius: 4px;
    font-size: 11px;
    font-weight: 600;
    margin-left: 4px;
  }
  .delete-btn {
    background: #fee2e2;
    color: #dc2626;
    border: none;
    padding: 4px 8px;
    border-radius: 4px;
    font-size: 11px;
    cursor: pointer;
    transition: all 0.2s ease;
  }
  .delete-btn:hover {
    background: #fecaca;
  }
  .edit-btn {
    background: #fef3c7;
    color: #d97706;
    border: none;
    padding: 4px 8px;
    border-radius: 4px;
    font-size: 11px;
    cursor: pointer;
    transition: all 0.2s ease;
    margin-right: 4px;
  }
  .edit-btn:hover {
    background: #fde68a;
  }
  .action-buttons {
    display: flex;
    gap: 2px;
    align-items: center;
  }
  .time-slider-container {
    margin: 16px 0;
  }
  .time-slider-wrapper {
    position: relative;
    padding: 12px 0;
  }
  .time-slider-labels {
    display: flex;
    justify-content: space-between;
    font-size: 11px;
    color: var(--muted);
    margin-bottom: 4px;
  }
  .time-slider-track {
    position: relative;
    height: 4px;
    background: #e5e7eb;
    border-radius: 2px;
  }
  .time-slider-range {
    position: absolute;
    height: 100%;
    background: linear-gradient(90deg, #3b82f6 0%, #2563eb 100%);
    border-radius: 2px;
    pointer-events: none;
  }
  .time-slider-handle {
    position: absolute;
    width: 16px;
    height: 16px;
    background: #fff;
    border: 2px solid #2563eb;
    border-radius: 50%;
    cursor: grab;
    top: 50%;
    transform: translateY(-50%);
    transition: transform 0.1s ease, box-shadow 0.1s ease;
  }
  .time-slider-handle:hover {
    transform: translateY(-50%) scale(1.1);
    box-shadow: 0 0 0 3px rgba(37, 99, 235, 0.2);
  }
  .time-slider-handle:active {
    cursor: grabbing;
    transform: translateY(-50%) scale(1.15);
  }
  .time-slider-handle.time-slider-start {
    border-color: #10b981;
  }
  .time-slider-handle.time-slider-end {
    border-color: #f59e0b;
  }
  .btn-preview {
    background: linear-gradient(135deg, #10b981 0%, #059669 100%);
    color: #fff;
    border: none;
    padding: 8px 16px;
    border-radius: 6px;
    font-size: 13px;
    cursor: pointer;
    transition: all 0.2s ease;
    width: 100%;
  }
  .btn-preview:hover {
    background: linear-gradient(135deg, #059669 0%, #047857 100%);
    transform: translateY(-1px);
  }
  .btn-preview:disabled {
    background: #d1d5db;
    cursor: not-allowed;
    transform: none;
  }
  #audio-preview-container {
    display: none;
  }
  #audio-preview-container.active {
    display: block;
  }
   #audio-preview {
     width: 100%;
     height: 40px;
   }
</style>
</head>
<body>
  <div class="container">
    <div class="card">
      <div class="page-header">
        <img src="/logo" alt="Батарейка" width="44" height="44">
        <h1>Аудио по отчётам</h1>
      </div>
      <p class="subtitle">Выберите дату отчёта, магазин и клиента для просмотра доступных аудиозаписей.</p>

      <div class="filters">
        <div>
          <label for="date-select">Дата отчёта</label>
          <select id="date-select"></select>
        </div>
         <div>
           <label for="store-select">Магазин</label>
           <select id="store-select">
             <option value="all">Все магазины</option>
           </select>
         </div>
       </div>

       <div id="table-container">
         <div class="loading">
           <div class="spinner"></div>
           <div>Выберите дату для загрузки данных</div>
         </div>
       </div>

       <div class="alert" id="alert" role="alert"></div>
       <div class="player-load" id="player-load">
         <div class="player-load-bar" id="player-load-bar"><div class="player-load-fill" id="player-load-fill"></div></div>
         <div class="player-load-text" id="player-load-text"></div>
       </div>
       <div class="player-status" id="player-status" role="status"></div>

         <div class="modal-overlay" id="modal-overlay">
          <div class="modal">
            <h2>Добавить пропущенный диалог</h2>
            <div class="error-message" id="modal-error"></div>
            <form id="manual-dialog-form">
              <div class="form-group">
                <label>Временной интервал</label>
                <div class="time-slider-container">
                  <div class="time-slider-wrapper">
                    <div class="time-slider-labels">
                      <span id="slider-min-label">--:--:--</span>
                      <span id="slider-max-label">--:--:--</span>
                    </div>
                    <div class="time-slider-track" id="time-slider-track">
                      <div class="time-slider-range" id="time-slider-range"></div>
                      <div class="time-slider-handle time-slider-start" id="time-slider-start"></div>
                      <div class="time-slider-handle time-slider-end" id="time-slider-end"></div>
                    </div>
                  </div>
                </div>
              </div>
              <div class="form-group">
                <label for="manual-start-time">Начало сессии</label>
                <input type="time" id="manual-start-time" step="1" required />
              </div>
              <div class="form-group">
                <label for="manual-end-time">Конец сессии</label>
                <input type="time" id="manual-end-time" step="1" required />
              </div>
               <div class="form-group">
                 <button type="button" class="btn-preview" id="modal-preview">▶ Прослушать</button>
                 <div id="audio-preview-container" class="" style="margin-top:8px;">
                   <audio id="audio-preview" controls></audio>
                   <div class="player-load" id="preview-load">
                     <div class="player-load-bar" id="preview-load-bar"><div class="player-load-fill" id="preview-load-fill"></div></div>
                     <div class="player-load-text" id="preview-load-text"></div>
                   </div>
                 </div>
               </div>
               <div class="form-group">
                 <label for="manual-seller">Консультант</label>
                 <input type="text" id="manual-seller" placeholder="Например: Иван Петров" />
               </div>
               <div class="form-group">
                 <label for="manual-dialog-type">Цель миссии</label>
                 <textarea id="manual-dialog-type" placeholder="Например: Покупка товара" required></textarea>
               </div>
              <div class="form-group">
                <label for="manual-result">Итог</label>
                <textarea id="manual-result" placeholder="Например: Клиент совершил покупку" required></textarea>
              </div>
              <div class="modal-buttons">
                <button type="button" class="btn-secondary" id="modal-cancel">Отмена</button>
                <button type="submit" class="btn-primary">Сохранить</button>
              </div>
            </form>
          </div>
        </div>

      <div style="display:flex;gap:8px;flex-wrap:wrap;margin-top:12px;">
        <a href="/mic-monitoring" class="nav-link">Мониторинг микрофонов</a>
        <a href="/audio/time-range" class="nav-link">Скачать аудио по времени</a>
        <a href="/" class="nav-link">← Вернуться к отчётам</a>
      </div>
    </div>
  </div>

<script>
(function () {
  var dateSelect = document.getElementById("date-select");
  var storeSelect = document.getElementById("store-select");
  var tableContainer = document.getElementById("table-container");
  var alertBox = document.getElementById("alert");
  var currentData = null;
  var sliderMinSeconds = 0;
  var sliderMaxSeconds = 86400;
  var isDragging = null;
  var audioPreview = null;
  var previewBlobUrl = null;  // текущий object URL предпросмотра
  var previewReady = false;   // аудио предпросмотра уже загружено (можно play в жесте)

  // Блок плеера в строке (виден только у активного диалога): скорости
  // ×1/×1.5/×2 и кнопка «Скачать» одной горизонтальной строкой, справа
  // от скоростей. Прогрессбар загрузки #player-load вставляется
  // AudioController непосредственно под кнопку Play (между кнопкой и этим блоком).
  var PLAYER_EXTRA_HTML =
    '<div class="player-extra">' +
    '<div class="speed-row">' +
    '<div class="speed-group">' +
    '<button type="button" class="speed-btn" data-rate="1">×1</button>' +
    '<button type="button" class="speed-btn" data-rate="1.5">×1.5</button>' +
    '<button type="button" class="speed-btn" data-rate="2">×2</button>' +
    '</div>' +
    '<button type="button" class="btn-download" disabled>⬇ Скачать</button>' +
    '</div>' +
    '</div>';

  function showError(message) {
    console.log('[SHOWERROR] Вызов showError с сообщением:', message);
    console.log('[SHOWERROR] alertBox:', alertBox);
    console.log('[SHOWERROR] alertBox === null:', alertBox === null);
    if (!alertBox) {
      console.error('[SHOWERROR] alertBox не найден! Создаю элемент.');
      alertBox = document.getElementById("alert");
      if (!alertBox) {
        console.error('[SHOWERROR] alertBox всё ещё null!');
        return;
      }
    }
    alertBox.textContent = message;
    alertBox.style.display = 'block';
    alertBox.style.visibility = 'visible';
    alertBox.style.opacity = '1';
    alertBox.classList.add("visible");
    console.log('[SHOWERROR] Уведомление показано. alertBox.style.display:', alertBox.style.display);
  }

  function hideError() {
    if (alertBox) {
      alertBox.classList.remove("visible");
    }
  }

  window.showError = showError;

  function fmtLoadBytes(n) {
    if (n >= 1048576) { return (n / 1048576).toFixed(1) + ' MB'; }
    if (n >= 1024) { return Math.round(n / 1024) + ' KB'; }
    return n + ' B';
  }

  // Читает тело ответа ПОТОКОМ (fetch + ReadableStream) и считает реально
  // полученные байты — для честного прогрессбара без имитации процентов.
  // onProgress(received, total, done): total = 0, если Content-Length не
  // известен (тогда UI показывает indeterminate). Возвращает Promise<Blob>.
  // Если ReadableStream в браузере недоступен — fallback на blob() без
  // промежуточного прогресса.
  function streamResponseToBlob(response, onProgress) {
    var totalHeader = response.headers.get('Content-Length');
    var total = totalHeader ? parseInt(totalHeader, 10) : 0;
    if (!total || isNaN(total) || total < 0) { total = 0; }
    if (response.body && typeof response.body.getReader === 'function') {
      var reader = response.body.getReader();
      var chunks = [];
      var received = 0;
      var lastTick = 0;
      var TICK_MS = 100; // троттлинг DOM-обновлений: не на каждый chunk
      function tick() {
        return reader.read().then(function(res) {
          if (res.done) {
            var blob = new Blob(chunks, { type: response.headers.get('Content-Type') || 'application/octet-stream' });
            try { onProgress(blob.size, total, true); } catch (e) {}
            return blob;
          }
          chunks.push(res.value);
          received += res.value.byteLength;
          var now = Date.now();
          if (now - lastTick >= TICK_MS) {
            lastTick = now;
            try { onProgress(received, total, false); } catch (e) {}
          }
          return tick();
        });
      }
      return tick();
    }
    return response.blob().then(function(blob) {
      try { onProgress(blob.size, 0, true); } catch (e) {}
      return blob;
    });
  }

  function formatDuration(seconds) {
    var mins = Math.floor(seconds / 60);
    var secs = Math.floor(seconds % 60);
    return mins.toString().padStart(2, "0") + ":" + secs.toString().padStart(2, "0");
  }

  function renderTable(dialogs) {
    // Останавливаем аудио предыдущего контроллера (фикс «призрачного»
    // воспроизведения при перерисовке таблицы: смена даты/магазина,
    // удаление диалога, повторная загрузка отчёта)
    if (window.AudioController) {
      try {
        window.AudioController.stop();
      } catch (e) {}
    }
    var dateStr = dateSelect.value;
    var storeId = storeSelect.value === "all" ? null : storeSelect.value;
    
    if (!dialogs || dialogs.length === 0) {
      if (storeId) {
        tableContainer.innerHTML = '<div style="display:flex;flex-direction:column;gap:4px;"><button class="add-dialog-btn" data-prev-end="08:00:00" data-next-start="20:00:00">+ Добавить диалог</button></div>';
        var addButtons = tableContainer.querySelectorAll('.add-dialog-btn');
        for (var k = 0; k < addButtons.length; k++) {
          (function(btn) {
            btn.addEventListener('click', function() {
              openAddDialogModal(btn.dataset.prevEnd, btn.dataset.nextStart);
            });
          })(addButtons[k]);
        }
      } else {
        tableContainer.innerHTML = '<div class="no-data">Нет данных для отображения</div>';
      }
      return;
    }

    var html = '<div style="display:flex;flex-direction:column;gap:4px;">';

     for (var i = 0; i < dialogs.length; i++) {
       var d = dialogs[i];
       var isManual = d.is_manual === true;
       
       if (storeId) {
         if (i === 0) {
           // Add button before first dialog
           var nextStart = d.start_time;
           html += '<button class="add-dialog-btn" data-prev-end="08:00:00" data-next-start="' + nextStart + '">+ Добавить диалог</button>';
         } else {
           // Add button between dialogs
           var prevDialog = dialogs[i - 1];
           var prevEnd = prevDialog.end_time;
           var nextStart = d.start_time;
           html += '<button class="add-dialog-btn" data-prev-end="' + prevEnd + '" data-next-start="' + nextStart + '">+ Добавить диалог</button>';
         }
       }
      
      var dialogType = isManual ? d.dialog_type : getDialogTypeLabel(d.dialog_type);
       var saleResult = isManual ? d.result : (d.is_sale ? "Покупка" : "Нет покупки");
       var reasoning = d.model_reasoning || "Нет объяснения";
       var reasoningEscaped = escapeHtml(reasoning);
       var recognitionText = d.recognition_text || "Нет текста";
       var recognitionTextEscaped = escapeHtml(recognitionText);
       // Для ручных диалогов используем manual_id, для обычных — client_id
       var commentKey = isManual && d.manual_id 
         ? dateStr + '_' + d.store_id + '_manual_' + d.manual_id
         : dateStr + '_' + d.store_id + '_' + d.client_id;
       var existingComment = userComments[commentKey] || '';
       var existingCommentEscaped = escapeHtml(existingComment);
       
        if (isManual) {
        var sellerName = d.seller_id ? escapeHtml(d.seller_id.replace(/_/g, ' ')) : '—';
        html += '<table style="margin:0;border:2px solid #3b82f6;border-radius:8px;overflow:hidden;"><thead style="background:#dbeafe;"><tr>' +
          '<th>Магазин</th>' +
          '<th>Консультант</th>' +
          '<th>Клиент</th>' +
          '<th>Начало</th>' +
          '<th>Конец</th>' +
          '<th>Длительность</th>' +
          '<th>Цель визита</th>' +
          '<th>Результат</th>' +
          '<th>Комментарий</th>' +
          '<th>Аудио</th>' +
          '<th></th>' +
          '</tr></thead><tbody>' +
          '<tr data-comment-key="' + commentKey + '">' +
            '<td>' + escapeHtml(d.store_id) + '</td>' +
            '<td>' + sellerName + '</td>' +
            '<td>Manual <span class="manual-badge">Ручной</span></td>' +
            '<td>' + d.start_time + '</td>' +
            '<td>' + d.end_time + '</td>' +
            '<td class="tooltip-cell" data-tooltip="' + recognitionTextEscaped + '">' + formatDuration(0) + '</td>' +
            '<td class="tooltip-cell" data-tooltip="' + reasoningEscaped + '">' + escapeHtml(dialogType) + '</td>' +
            '<td>' + escapeHtml(saleResult) + '</td>' +
            '<td style="width: 300px;">' +
              '<input type="text" class="comment-input" placeholder="Добавить комментарий..." value="' + existingCommentEscaped + '" data-comment-key="' + commentKey + '" />' +
            '</td>' +
             '<td><div class="audio-controls" data-dialog-id="' + escapeHtml(dateStr + '-' + d.store_id + '-' + d.start_time + '-' + d.end_time) + '" data-date="' + escapeHtml(dateStr) + '" data-store="' + escapeHtml(d.store_id) + '" data-start="' + escapeHtml(d.start_time) + '" data-end="' + escapeHtml(d.end_time) + '"><button class="btn btn-playpause">▶ Play</button>' + PLAYER_EXTRA_HTML + '<div class="audio-progress"><span class="progress-time">00:00</span><input type="range" class="progress-slider" min="0" max="100" value="0"><span class="progress-duration">00:00</span></div></div></td>' +
            '<td><div class="action-buttons">' +
              '<button class="edit-btn" data-manual-id="' + d.manual_id + '" onclick="editManualDialog(this.dataset.manualId || this.getAttribute(&quot;data-manual-id&quot;))" title="Изменить">✏️</button>' +
              '<button class="delete-btn" data-manual-id="' + d.manual_id + '" onclick="deleteManualDialog(this.dataset.manualId || this.getAttribute(&quot;data-manual-id&quot;))" title="Удалить">❌</button>' +
            '</div></td>' +
          '</tr>' +
          '</tbody></table>';
       } else {
          var sellerName = d.seller_id ? escapeHtml(d.seller_id.replace(/_/g, ' ')) : '—';
          html += '<table style="margin:0;"><thead><tr>' +
            '<th>Магазин</th>' +
            '<th>Консультант</th>' +
            '<th>Клиент</th>' +
            '<th>Начало</th>' +
            '<th>Конец</th>' +
            '<th>Длительность</th>' +
            '<th>Цель визита</th>' +
            '<th>Результат</th>' +
            '<th>Комментарий</th>' +
            '<th>Аудио</th>' +
            '</tr></thead><tbody>' +
            '<tr data-comment-key="' + commentKey + '">' +
              '<td>' + escapeHtml(d.store_id) + '</td>' +
              '<td>' + sellerName + '</td>' +
              '<td>' + escapeHtml(d.client_id) + '</td>' +
              '<td>' + d.start_time + '</td>' +
              '<td>' + d.end_time + '</td>' +
              '<td class="tooltip-cell" data-tooltip="' + recognitionTextEscaped + '">' + formatDuration(d.duration_sec) + '</td>' +
              '<td class="tooltip-cell" data-tooltip="' + reasoningEscaped + '">' + dialogType + '</td>' +
              '<td>' + saleResult + '</td>' +
              '<td style="width: 300px;">' +
                '<input type="text" class="comment-input" placeholder="Добавить комментарий..." value="' + existingCommentEscaped + '" data-comment-key="' + commentKey + '" />' +
              '</td>' +
                '<td><div class="audio-controls" data-dialog-id="' + escapeHtml(dateStr + '-' + d.store_id + '-' + d.start_time + '-' + d.end_time) + '" data-date="' + escapeHtml(dateStr) + '" data-session-ids="' + escapeHtml(d.session_ids.join(",")) + '" data-store="' + escapeHtml(d.session_ids.length > 0 ? d.session_ids[0].split('-')[2] : d.store_id) + '" data-start="' + escapeHtml(d.start_time) + '" data-end="' + escapeHtml(d.end_time) + '"><button class="btn btn-playpause">▶ Play</button>' + PLAYER_EXTRA_HTML + '<div class="audio-progress"><span class="progress-time">00:00</span><input type="range" class="progress-slider" min="0" max="100" value="0"><span class="progress-duration">00:00</span></div></div></td>' +
            '</tr>' +
           '</tbody></table>';
       }
    }
    
    if (storeId) {
      var lastDialog = dialogs[dialogs.length - 1];
      var lastEnd = lastDialog ? lastDialog.end_time : '08:00:00';
      html += '<button class="add-dialog-btn" data-prev-end="' + lastEnd + '" data-next-start="20:00:00">+ Добавить диалог</button>';
    }
    
    html += '</div>';
    tableContainer.innerHTML = html;
    
    var inputs = tableContainer.querySelectorAll('.comment-input');
    for (var j = 0; j < inputs.length; j++) {
      inputs[j].addEventListener('blur', function(e) { saveCommentInput(e.target); });
      inputs[j].addEventListener('change', function(e) { saveCommentInput(e.target); });
      inputs[j].addEventListener('keydown', function(e) {
        if (e.key === 'Enter') {
          e.preventDefault();
          saveCommentInput(e.target);
          e.target.blur();
        }
      });
    }
    
    var addButtons = tableContainer.querySelectorAll('.add-dialog-btn');
    for (var k = 0; k < addButtons.length; k++) {
      (function(btn) {
        btn.addEventListener('click', function() {
          openAddDialogModal(btn.dataset.prevEnd, btn.dataset.nextStart);
        });
      })(addButtons[k]);
    }
    
    // Global AudioController - single audio element with cache for the entire page
    var AudioController = (function() {
      var audio = null;
      var currentState = 'idle';  // idle | loading | ready | playing | paused | error
      var currentDialogId = null;
      var audioDataForCurrent = null;  // audioData текущего диалога (для повторов)
      var isLoading = false;
      var audioCache = {};  // dialogId -> { audio, url, duration }
      var cacheOrder = [];  // dialogId в порядке вставки (LRU)
      var MAX_CACHE_ENTRIES = 8;  // максимум Blob-элементов в кэше
      var requestToken = 0;  // токен для отбрасывания устаревших ответов
      var abortController = null;  // AbortController для in-flight запроса
      // ЖЁСТКОГО таймаута загрузки нет намеренно: длинные диалоги (30+ минут,
      // десятки МБ) легитимно загружаются дольше. Потеря соединения — ошибка
      // fetch в .catch; отмена при переключении диалога — AbortController.
      var retryCount = 0;  // Счётчик попыток перезагрузки
      var MAX_RETRIES = 3;  // Максимум 3 попытки
      var RETRY_DELAY = 2000;  // Задержка между попытками 2 секунды
      
      function getState() {
        return currentState;
      }
      
      function isPlaying() {
        return currentState === 'playing';
      }
      
      function isLoadingState() {
        return isLoading;
      }
      
      function getDuration() {
        return audio ? audio.duration : 0;
      }
      
      function getCurrentTime() {
        return audio ? audio.currentTime : 0;
      }
      
      function setCurrentTime(time) {
        if (audio) {
          audio.currentTime = time;
        }
      }
      
        var statusBox = null;

        function showStatus(message) {
          if (!statusBox) {
            statusBox = document.getElementById('player-status');
          }
          if (!statusBox) {
            return;
          }
          if (message) {
            statusBox.textContent = message;
            statusBox.classList.add('visible');
          } else {
            statusBox.textContent = '';
            statusBox.classList.remove('visible');
          }
        }

        // ---- Прогрессбар загрузки аудио (реальные байты, не имитация) ----
        // Единый узел #player-load живёт В СТРОКЕ активного диалога:
        // непосредственно под кнопкой Play (внутри .audio-controls,
        // вставляется placeLoadProgress). Таблица перерисовывается innerHTML,
        // поэтому узел может быть уничтожен вместе со строкой — в этом случае
        // loadProgressEls восстанавливает его из шаблона.
        var LOAD_BAR_HTML = '<div class="player-load" id="player-load">' +
          '<div class="player-load-bar" id="player-load-bar">' +
          '<div class="player-load-fill" id="player-load-fill"></div></div>' +
          '<div class="player-load-text" id="player-load-text"></div></div>';
        var loadBox = null, loadBarEl = null, loadFillEl = null, loadTextEl = null;
        var hideProgressTimer = null;

        function loadProgressEls() {
          loadBox = document.getElementById('player-load');
          if (loadBox) {
            loadBarEl = loadBox.querySelector('.player-load-bar');
            loadFillEl = loadBox.querySelector('.player-load-fill');
            loadTextEl = loadBox.querySelector('.player-load-text');
            return;
          }
          // Узел уничтожен перерисовкой таблицы — восстанавливаем из шаблона
          var holder = document.createElement('div');
          holder.innerHTML = LOAD_BAR_HTML;
          loadBox = holder.firstChild;
          loadBarEl = loadBox.querySelector('.player-load-bar');
          loadFillEl = loadBox.querySelector('.player-load-fill');
          loadTextEl = loadBox.querySelector('.player-load-text');
        }

        function placeLoadProgress() {
          if (!currentDialogId) { return; }
          var controls = tableContainer.querySelectorAll('.audio-controls');
          var control = null;
          for (var i = 0; i < controls.length; i++) {
            if (controls[i].dataset.dialogId === currentDialogId) {
              control = controls[i];
              break;
            }
          }
          if (!control) { return; }
          var btn = control.querySelector('.btn-playpause');
          if (loadBox.parentNode !== control || loadBox.previousSibling !== btn) {
            control.insertBefore(loadBox, btn ? btn.nextSibling : null);
          }
        }

        function showLoadProgress(received, total) {
          loadProgressEls();
          if (!loadBox) { return; }
          if (hideProgressTimer) { clearTimeout(hideProgressTimer); hideProgressTimer = null; }
          if (total > 0) {
            var pct = Math.min(100, Math.floor(received * 100 / total));
            loadBarEl.classList.remove('indeterminate');
            loadFillEl.style.width = pct + '%';
            loadTextEl.textContent = 'Загрузка аудио: ' + pct + '% — ' + fmtLoadBytes(received) + ' / ' + fmtLoadBytes(total);
          } else {
            // Content-Length неизвестен: indeterminate, без выдуманного %
            loadBarEl.classList.add('indeterminate');
            loadFillEl.style.width = '';
            loadTextEl.textContent = 'Загрузка аудио: ' + fmtLoadBytes(received);
          }
          loadBox.classList.add('visible');
          placeLoadProgress();
        }

        function finishLoadProgress() {
          loadProgressEls();
          if (!loadBox) { return; }
          if (hideProgressTimer) { clearTimeout(hideProgressTimer); hideProgressTimer = null; }
          loadBarEl.classList.remove('indeterminate');
          loadFillEl.style.width = '100%';
          loadTextEl.textContent = 'Загрузка аудио: 100%';
          loadBox.classList.add('visible');
          placeLoadProgress();
          // 100% остаётся на мгновение видимым, затем скрывается
          hideProgressTimer = setTimeout(function() { hideLoadProgress(); }, 600);
        }

        function hideLoadProgress() {
          loadProgressEls();
          if (!loadBox) { return; }
          if (hideProgressTimer) { clearTimeout(hideProgressTimer); hideProgressTimer = null; }
          loadBox.classList.remove('visible');
          loadBarEl.classList.remove('indeterminate');
          loadFillEl.style.width = '0%';
          loadTextEl.textContent = '';
        }

        // ---- Скорость воспроизведения ×1/×1.5/×2 ----
        // Глобальный выбор: применяется немедленно (штатный playbackRate),
        // сохраняется при Pause/Resume (свойство элемента не сбрасывается
        // паузой) и при переключении диалога (применяется к каждому новому
        // или переиспользуемому Audio-элементу — см. startLoad/switchToCached).
        var playbackRate = 1;

        function setPlaybackRate(rate) {
          playbackRate = rate;
          if (audio) {
            try { audio.playbackRate = rate; } catch (e) {}
          }
        }

        function getPlaybackRate() {
          return playbackRate;
        }

        // «Скачать аудио»: отдаёт уже загруженный Blob (object URL из кэша) —
        // без повторного запроса к S3 и без влияния на воспроизведение.
        // Имя файла: audio_<dialog_id>.wav (dialog_id = дата-магазин-начало-конец).
        function downloadAudio(dialogId) {
          var entry = (dialogId && audioCache[dialogId]) ? audioCache[dialogId] : null;
          if (!entry || !entry.url) {
            showStatus('Скачивание недоступно: аудио ещё не загружено');
            return false;
          }
          var name = 'audio_' + String(dialogId)
            .replace(/[:\\\\/]+/g, '-')
            .replace(/[^0-9A-Za-zА-Яа-яёЁ_-]+/g, '_') + '.wav';
          var link = document.createElement('a');
          link.href = entry.url;
          link.download = name;
          document.body.appendChild(link);
          link.click();
          document.body.removeChild(link);
          return true;
        }

        // Единая обработка отклонения play(): NotAllowedError (блокировка
        // автозапуска браузером) НЕ является ошибкой — плеер переходит в READY.
        function handlePlayRejection(err) {
          var name = (err && err.name) ? err.name : '';
          if (name === 'AbortError') {
            // play() отменён (например, вызвали pause()) — не ошибка
            return;
          }
          if (name === 'NotAllowedError') {
            currentState = 'ready';
            isLoading = false;
            showStatus('Аудио загружено. Нажмите Play для воспроизведения.');
            return;
          }
          currentState = 'error';
          showError('Ошибка воспроизведения: ' + ((err && err.message) ? err.message : String(err)));
        }

        function tryPlay(el) {
          var p;
          try {
            p = el.play();
          } catch (e) {
            handlePlayRejection(e);
            return;
          }
          if (p && typeof p.catch === 'function') {
            p.catch(handlePlayRejection);
          }
        }

        function evictCacheEntry(dialogId) {
          var entry = audioCache[dialogId];
          if (!entry) {
            return;
          }
          try { if (entry.audio) { entry.audio.pause(); } } catch (e) {}
          try { if (entry.url) { window.URL.revokeObjectURL(entry.url); } } catch (e) {}
          delete audioCache[dialogId];
          var idx = cacheOrder.indexOf(dialogId);
          if (idx !== -1) {
            cacheOrder.splice(idx, 1);
          }
        }

        function moveCacheEntry(dialogId) {
          var idx = cacheOrder.indexOf(dialogId);
          if (idx !== -1) {
            cacheOrder.splice(idx, 1);
            cacheOrder.push(dialogId);
          }
          while (cacheOrder.length > MAX_CACHE_ENTRIES) {
            var evictId = null;
            for (var i = 0; i < cacheOrder.length; i++) {
              if (cacheOrder[i] !== currentDialogId) {
                evictId = cacheOrder[i];
                break;
              }
            }
            if (!evictId) {
              break;
            }
            evictCacheEntry(evictId);
          }
        }

        function attachPlaybackHandlers(el, dialogId) {
          // Назначаются на конкретный элемент (свойства on* перезаписываются,
          // повторной регистрации слушателей нет)
          el.onplaying = function() {
            if (audio === el) {
              currentState = 'playing';
              showStatus('');
              console.log('[AUDIO] Воспроизведение началось');
            }
          };
          el.onpause = function() {
            if (audio === el && currentState === 'playing') {
              currentState = 'paused';
            }
          };
          el.onended = function() {
            if (audio === el) {
              el.currentTime = 0;
              currentState = 'idle';
              showStatus('Воспроизведение остановлено');
            }
          };
          el.onerror = function() {
            if (audio !== el) { return; }
            var msg = el.error ? el.error.message : 'неизвестная ошибка';
            console.error('[AUDIO] Ошибка медиа/декодирования: ' + msg);
            if (retryCount < MAX_RETRIES && currentDialogId === dialogId) {
              retryCount++;
              currentState = 'loading';
              showStatus('Повторная попытка загрузки (' + retryCount + '/' + MAX_RETRIES + ')...');
              setTimeout(function() {
                if (currentDialogId !== dialogId || !audioDataForCurrent) { return; }
                startLoad(dialogId, audioDataForCurrent);
              }, RETRY_DELAY);
            } else {
              currentState = 'error';
              showStatus('Ошибка воспроизведения аудио: ' + msg);
              showError('Ошибка воспроизведения аудио: ' + msg);
              if (currentDialogId === dialogId) {
                evictCacheEntry(dialogId);
                if (audio === el) { audio = null; }
              }
            }
          };
        }

        function finishLoadIdle(token, message) {
          if (token !== requestToken) { return; }
          isLoading = false;
          currentState = 'idle';
          retryCount = 0;
          hideLoadProgress();
          showStatus('');
          showError(message);
        }

        function finishLoadError(token, message) {
          if (token !== requestToken) { return; }
          isLoading = false;
          currentState = 'error';
          retryCount = 0;
          hideLoadProgress();
          showStatus(message);
          showError(message);
          // Сбрасываем сломанный/кэшированный элемент, следующее Play — новая загрузка
          if (currentDialogId) {
            evictCacheEntry(currentDialogId);
          }
          if (audio) {
            audio = null;
          }
        }

        function startLoad(dialogId, audioData) {
          if (audio) {
            try { audio.pause(); } catch (e) {}
          }
          if (abortController) { try { abortController.abort(); } catch (e) {} }
          abortController = (typeof AbortController !== 'undefined') ? new AbortController() : null;

          currentDialogId = dialogId;
          audioDataForCurrent = audioData;
          isLoading = true;
          currentState = 'loading';
          retryCount = 0;
          var token = ++requestToken;
          showStatus('Аудио загружается...');
          // Прогрессбар виден сразу после начала запроса
          showLoadProgress(0, 0);
          console.log('[AUDIO] Начинаю загрузку аудио (POST JSON)');

          // Колбэк прогресса: только для СВОЕГО токена (старые запросы не
          // трогают UI). Троттлинг 100 мс — без перерисовки на каждый chunk.
          var lastTick = 0;
          var onProgress = function(received, total, done) {
            if (token !== requestToken) { return; }
            if (done) {
              finishLoadProgress();
              return;
            }
            var now = Date.now();
            if (now - lastTick < 100) { return; }
            lastTick = now;
            showLoadProgress(received, total);
          };

          // JSON body: большие списки session IDs передаются в теле запроса,
          // никогда в URL (GET с длинным query string ломал фильтрацию)
          var payload = { date_str: audioData.date };
          if (audioData.sessionIds && audioData.sessionIds.trim() !== '') {
            payload.session_ids = audioData.sessionIds.split(',');
            console.log('[AUDIO] POST JSON с session_ids:', payload.session_ids.length, 'сессий');
          } else {
            payload.store = audioData.store;
            payload.start_time = audioData.start;
            payload.end_time = audioData.end;
            console.log('[AUDIO] POST JSON с store/time:', payload.store, payload.start_time, payload.end_time);
          }

          fetch('/api/audio/download-by-dialog', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(payload),
            signal: abortController ? abortController.signal : undefined
          })
          .then(function(response) {
            if (!response.ok) {
              if (response.status === 404) {
                return response.text().then(function(errorText) {
                  if (token !== requestToken) { return null; }
                  var detail = errorText;
                  try {
                    var errorData = JSON.parse(errorText);
                    detail = errorData.detail || errorText;
                  } catch (e) {
                    console.error('[AUDIO] Ошибка парсинга ответа 404:', e);
                  }
                  // 404-ветка сама завершает состояние и возвращает null —
                  // blob-обработчик её пропускает (нет «пустого ответа» поверх)
                  if (detail && detail.indexOf('No audio sessions found') !== -1) {
                    console.log('[AUDIO] Аудиофайлы не найдены:', detail);
                    finishLoadIdle(token, 'За выбранный период аудиозаписи отсутствуют');
                  } else {
                    finishLoadError(token, 'Ошибка загрузки аудио: ' + detail);
                  }
                  return null;
                });
              }
              throw new Error('Download failed: ' + response.status);
            }
            // Тело читаем потоком: реальный прогресс по полученным байтам
            return streamResponseToBlob(response, onProgress);
          })
          .then(function(blob) {
            if (!blob) { return; } // 404-ветка уже завершила состояние
            if (token !== requestToken) {
              // Устаревший ответ: пользователь уже переключился на другой диалог
              return;
            }
            console.log('[AUDIO] Blob size:', blob.size);
            // Повтор после ошибки: освобождаем старый элемент того же диалога
            if (audioCache[dialogId]) {
              evictCacheEntry(dialogId);
            }
            var audioUrl = window.URL.createObjectURL(blob);
            var el = new Audio(audioUrl);
            // Кэш заполняется ДО play(): если браузер заблокирует автозапуск,
            // следующее нажатие пойдёт по кэшу и запустит звук в жесте
            audioCache[dialogId] = { audio: el, url: audioUrl, duration: 0 };
            moveCacheEntry(dialogId);
            audio = el;
            attachPlaybackHandlers(el, dialogId);
            // Скорость не сбрасывается при (пере)создании Audio-элемента
            try { el.playbackRate = playbackRate; } catch (e) {}
            currentState = 'ready';
            isLoading = false;
            // Единственный вызов play() на загрузку: браузер сам откладывает
            // старт до готовности данных (без дублей из onloadedmetadata/oncanplay)
            tryPlay(el);
          })
          .catch(function(err) {
            if (token !== requestToken) { return; }
            if (err && err.name === 'AbortError') { return; }
            console.error('[AUDIO] Ошибка загрузки: ' + ((err && err.message) ? err.message : err));
            finishLoadError(token, 'Ошибка загрузки аудио: ' + ((err && err.message) ? err.message : String(err)));
          });
        }

        function switchToCached(dialogId) {
          if (abortController) { try { abortController.abort(); } catch (e) {} abortController = null; }
          requestToken++;
          if (audio) {
            try { audio.pause(); } catch (e) {}
          }
          audio = audioCache[dialogId].audio;
          // Глобальная скорость сохраняется при переключении диалога
          try { audio.playbackRate = playbackRate; } catch (e) {}
          currentDialogId = dialogId;
          audioDataForCurrent = null;
          moveCacheEntry(dialogId);
          isLoading = false;
          retryCount = 0;
          hideLoadProgress();
          showStatus('');
          tryPlay(audio);
        }

        function play(dialogId, audioData) {
          // Если уже грузится этот диалог, не дублируем
          if (isLoading && currentDialogId === dialogId) {
            return;
          }

          // У этого диалога уже есть элемент: toggle play/pause прямо в жесте
          if (currentDialogId === dialogId && audio &&
              (currentState === 'playing' || currentState === 'paused' || currentState === 'ready')) {
            if (currentState === 'playing') {
              pause();
            } else {
              tryPlay(audio);
            }
            return;
          }

          // Попадание в кэш: синхронный play() в контексте жеста (работает в Safari/WebKit)
          if (audioCache[dialogId] && audioCache[dialogId].audio) {
            switchToCached(dialogId);
            return;
          }

          // Холодный старт: загрузка Blob и создание элемента
          startLoad(dialogId, audioData);
        }
      
      function pause() {
        if (audio && currentState === 'playing') {
          audio.pause();
          currentState = 'paused';
          showStatus('Воспроизведение приостановлено');
        }
      }

        function resume() {
          if (audio && currentState === 'paused') {
            tryPlay(audio);
          }
        }

        // Полная остановка: отменяем in-flight запрос и останавливаем текущий
        // элемент. Вызывается при перерисовке таблицы (смена даты/магазина) —
        // фикс «призрачного» воспроизведения предыдущего контроллера.
        function stop() {
          requestToken++;
          if (abortController) { try { abortController.abort(); } catch (e) {} abortController = null; }
          if (audio) {
            try { audio.pause(); } catch (e) {}
          }
          isLoading = false;
          currentState = 'idle';
          retryCount = 0;
          hideLoadProgress();
          showStatus('');
        }

        // Удаляем диалог из кэша (например, после удаления ручного диалога)
        function removeCached(dialogId) {
          evictCacheEntry(dialogId);
          if (currentDialogId === dialogId) {
            audio = null;
            currentDialogId = null;
            currentState = 'idle';
            isLoading = false;
            hideLoadProgress();
            showStatus('');
          }
        }
      function isCurrentDialog(dialogId) {
        return currentDialogId === dialogId;
      }
      
      function getCurrentDialogId() {
        return currentDialogId;
      }
      
       return {
         getState: getState,
         isPlaying: isPlaying,
         isLoading: isLoadingState,
         play: play,
         pause: pause,
         resume: resume,
         stop: stop,
         removeCached: removeCached,
         isCurrentDialog: isCurrentDialog,
         getCurrentDialogId: getCurrentDialogId,
         getDuration: getDuration,
         getCurrentTime: getCurrentTime,
         setCurrentTime: setCurrentTime,
         setPlaybackRate: setPlaybackRate,
         getPlaybackRate: getPlaybackRate,
         downloadAudio: downloadAudio
       };
      })();

    // Глобальная ссылка: нужна для остановки аудио при перерисовке таблицы
    // и при удалении ручного диалога (deleteManualDialog)
    window.AudioController = AudioController;
    
    // Add event listeners for play/pause buttons and progress sliders
    function setupAudioControls() {
      var controls = tableContainer.querySelectorAll('.audio-controls');
      for (var c = 0; c < controls.length; c++) {
        (function(control) {
          var playPauseBtn = control.querySelector('.btn-playpause');
          var progressSlider = control.querySelector('.progress-slider');
          var progressTime = control.querySelector('.progress-time');
          var progressDuration = control.querySelector('.progress-duration');
          var dialogId = control.dataset.dialogId;
          var date = control.dataset.date;
           var store = control.dataset.store;
           var start = control.dataset.start;
           var end = control.dataset.end;
           var sessionIds = control.dataset.sessionIds || control.getAttribute('data-session-ids') || '';
          
          // Play/Pause button
          if (playPauseBtn) {
            playPauseBtn.addEventListener('click', function(e) {
              e.preventDefault();
              
              // If already loading this dialog, do nothing
              if (AudioController.isLoading() && AudioController.isCurrentDialog(dialogId)) {
                return;
              }
              
               var audioData = {
                 date: date,
                 sessionIds: sessionIds,
                 store: store,
                 start: start,
                 end: end
               };
               
               AudioController.play(dialogId, audioData);
            });
          }
          
          // Progress slider
          if (progressSlider) {
            progressSlider.addEventListener('input', function(e) {
              var duration = AudioController.getDuration();
              if (duration > 0) {
                var newTime = (progressSlider.value / 100) * duration;
                AudioController.setCurrentTime(newTime);
              }
            });
          }
           
          // Скорость ×1/×1.5/×2: глобальный выбор, применяется немедленно
          var speedBtns = control.querySelectorAll('.speed-btn');
          for (var s = 0; s < speedBtns.length; s++) {
            (function(btn) {
              btn.addEventListener('click', function(e) {
                e.preventDefault();
                var rate = parseFloat(btn.dataset.rate);
                if (!(rate > 0)) { return; }
                AudioController.setPlaybackRate(rate);
                // Немедленная подсветка (poll подхватит в течение 200 мс)
                var allSpeedBtns = tableContainer.querySelectorAll('.speed-btn');
                for (var k = 0; k < allSpeedBtns.length; k++) {
                  if (parseFloat(allSpeedBtns[k].dataset.rate) === rate) {
                    allSpeedBtns[k].classList.add('active');
                  } else {
                    allSpeedBtns[k].classList.remove('active');
                  }
                }
              });
            })(speedBtns[s]);
          }
           
          // «Скачать»: уже загруженный Blob, без повторного запроса
          var downloadBtn = control.querySelector('.btn-download');
          if (downloadBtn) {
            downloadBtn.addEventListener('click', function(e) {
              e.preventDefault();
              AudioController.downloadAudio(dialogId);
            });
          }
        })(controls[c]);
      }
    }
    
    // Format seconds to MM:SS or HH:MM:SS
    function formatTime(seconds) {
      if (isNaN(seconds) || isNaN(parseFloat(seconds))) {
        return '00:00';
      }
      var hrs = Math.floor(seconds / 3600);
      var mins = Math.floor((seconds % 3600) / 60);
      var secs = Math.floor(seconds % 60);
      
      if (hrs > 0) {
        return hrs + ':' + (mins < 10 ? '0' + mins : mins) + ':' + (secs < 10 ? '0' + secs : secs);
      }
      return mins + ':' + (secs < 10 ? '0' + secs : secs);
    }
    
    // Update button states and progress bars based on AudioController state
    function updateAudioControls() {
      var controls = tableContainer.querySelectorAll('.audio-controls');
      var currentState = AudioController.getState();
      var activeDialogId = AudioController.getCurrentDialogId();
      var currentTime = AudioController.getCurrentTime();
      var duration = AudioController.getDuration();
      
      for (var c = 0; c < controls.length; c++) {
        var control = controls[c];
        var dialogId = control.dataset.dialogId;
        var playPauseBtn = control.querySelector('.btn-playpause');
        var progressSlider = control.querySelector('.progress-slider');
        var progressTime = control.querySelector('.progress-time');
        var progressDuration = control.querySelector('.progress-duration');
        var playerExtra = control.querySelector('.player-extra');
        var downloadBtnEl = control.querySelector('.btn-download');
        var speedBtnsEl = control.querySelectorAll('.speed-btn');
        var globalRate = AudioController.getPlaybackRate();
        for (var s = 0; s < speedBtnsEl.length; s++) {
          if (parseFloat(speedBtnsEl[s].dataset.rate) === globalRate) {
            speedBtnsEl[s].classList.add('active');
          } else {
            speedBtnsEl[s].classList.remove('active');
          }
        }
        
        if (dialogId === activeDialogId) {
          // This is the active dialog
          // Блок «скорость + скачать» виден только у активного диалога;
          // скачать доступен, когда аудио уже загружено (есть Blob в кэше)
          if (playerExtra) {
            playerExtra.classList.add('visible');
            if (downloadBtnEl) {
              downloadBtnEl.disabled = !(currentState === 'playing' ||
                currentState === 'paused' || currentState === 'ready');
            }
          }
          if (currentState === 'loading') {
            playPauseBtn.textContent = '⏳ Loading...';
            playPauseBtn.disabled = true;
            if (progressSlider) progressSlider.disabled = true;
          } else if (currentState === 'playing' || currentState === 'paused' || currentState === 'ready') {
            if (currentState === 'playing') {
              playPauseBtn.textContent = '⏸ Pause';
            } else {
              playPauseBtn.textContent = '▶ Play';
            }
            playPauseBtn.disabled = false;
            if (progressSlider) progressSlider.disabled = false;
            
            // Update progress bar
            if (progressSlider && duration > 0) {
              var progress = (currentTime / duration) * 100;
              progressSlider.value = progress;
            }
            
            // Update time display
            if (progressTime) {
              progressTime.textContent = formatTime(currentTime);
            }
            if (progressDuration) {
              progressDuration.textContent = formatTime(duration);
            }
          } else if (currentState === 'error') {
            playPauseBtn.textContent = '▶ Play';
            playPauseBtn.disabled = false;
            if (progressSlider) progressSlider.disabled = false;
            if (progressTime) progressTime.textContent = '00:00';
            if (progressDuration) progressDuration.textContent = '00:00';
            if (progressSlider) progressSlider.value = 0;
          } else {
            // idle
            playPauseBtn.textContent = '▶ Play';
            playPauseBtn.disabled = false;
            if (progressSlider) progressSlider.disabled = false;
            if (progressTime) progressTime.textContent = '00:00';
            if (progressDuration) progressDuration.textContent = '00:00';
            if (progressSlider) progressSlider.value = 0;
          }
        } else {
          // Not the active dialog - reset to default
          playPauseBtn.textContent = '▶ Play';
          playPauseBtn.disabled = false;
          if (progressSlider) {
            progressSlider.disabled = false;
            progressSlider.value = 0;
          }
          if (progressTime) progressTime.textContent = '00:00';
          if (progressDuration) progressDuration.textContent = '00:00';
          if (playerExtra) {
            playerExtra.classList.remove('visible');
            if (downloadBtnEl) { downloadBtnEl.disabled = true; }
          }
        }
      }
    }
    
    // Setup controls and start updating states
    setupAudioControls();
    
    // Poll to update button states and progress (more frequent for smoother progress bar)
    if (window.audioControlsPoll) {
      clearInterval(window.audioControlsPoll);
    }
    window.audioControlsPoll = setInterval(updateAudioControls, 200);
  }

  function getDialogTypeLabel(type) {
    var labels = {
      "help": "Помощь",
      "service": "Сервис",
      "complaint": "Рекламация",
      "buy": "Покупка",
      "other": "Другое",
      "unknown": "Неизвестно"
    };
    return labels[type] || (type || "-");
  }

  var userComments = {};

  function loadComments() {
    fetch('/api/comments')
      .then(function(r) { return r.json(); })
      .then(function(data) {
        userComments = data || {};
      })
      .catch(function() {
        userComments = {};
      });
  }

  function saveCommentInput(input) {
    var commentKey = input.dataset.commentKey;
    var comment = input.value.trim();
    
    if (comment && commentKey) {
      userComments[commentKey] = comment;
      input.style.borderColor = '#10b981';
      input.style.backgroundColor = '#ecfdf5';
      fetch('/api/comments', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({key: commentKey, comment: comment})
      }).then(function() {
        setTimeout(function() {
          input.style.borderColor = '#e0e7ff';
          input.style.backgroundColor = '#fafbff';
        }, 1500);
      }).catch(function() {});
    }
  }

  var modalOverlay = null;
  var modalError = null;
  var manualForm = null;

  function initModal() {
    modalOverlay = document.getElementById('modal-overlay');
    modalError = document.getElementById('modal-error');
    manualForm = document.getElementById('manual-dialog-form');
    
    document.getElementById('modal-cancel').addEventListener('click', closeModal);
    modalOverlay.addEventListener('click', function(e) {
      if (e.target === modalOverlay) {
        closeModal();
      }
    });
    
    manualForm.addEventListener('submit', function(e) {
      e.preventDefault();
      saveManualDialog();
    });
  }

  var editingDialogId = null;

  function prepareModalForTimeSelection(dateStr, storeId, prevEnd, nextStart, startTime, endTime, isEdit) {
    // Calculate slider boundaries based on neighbors
    var defaultMin = timeToSeconds('08:00:00');
    var defaultMax = timeToSeconds('20:00:00');
    
    if (prevEnd && nextStart) {
      sliderMinSeconds = timeToSeconds(prevEnd);
      sliderMaxSeconds = timeToSeconds(nextStart);
    } else {
      sliderMinSeconds = defaultMin;
      sliderMaxSeconds = defaultMax;
    }
    
    // Set initial values
    if (startTime && endTime) {
      // Edit mode: use existing values
      document.getElementById('manual-start-time').value = startTime;
      document.getElementById('manual-end-time').value = endTime;
    } else {
      // Add mode: use full available range
      document.getElementById('manual-start-time').value = secondsToTime(sliderMinSeconds);
      document.getElementById('manual-end-time').value = secondsToTime(sliderMaxSeconds);
    }
    
    initSlider();
    
    var previewBtn = document.getElementById('modal-preview');
    previewBtn.onclick = function() {
      var startVal = document.getElementById('manual-start-time').value;
      var endVal = document.getElementById('manual-end-time').value;
      if (startVal && endVal) {
        playAudioPreview(dateStr, storeId, startVal, endVal);
      }
    };
  }

  function openAddDialogModal(prevEnd, nextStart) {
    if (!modalOverlay) {
      initModal();
    }
    modalError.classList.remove('active');
    modalError.textContent = '';
    manualForm.reset();
    editingDialogId = null;
    document.querySelector('.modal h2').textContent = 'Добавить пропущенный диалог';
    modalOverlay.classList.add('active');
    
    var dateStr = dateSelect.value;
    var storeId = storeSelect.value;
    
    if (dateStr && storeId && storeId !== 'all') {
      prepareModalForTimeSelection(dateStr, storeId, prevEnd, nextStart, null, null, false);
    }
  }

  function editManualDialog(dialogId) {
    if (!modalOverlay) {
      initModal();
    }
    
    // Find the dialog to edit and its neighbors
    var dialogs = currentData ? currentData.dialogs : [];
    var dialogToEdit = null;
    var editIndex = -1;
    for (var i = 0; i < dialogs.length; i++) {
      if (dialogs[i].manual_id === dialogId) {
        dialogToEdit = dialogs[i];
        editIndex = i;
        break;
      }
    }
    
    if (!dialogToEdit) {
      showModalError('Диалог не найден');
      return;
    }
    
    // Calculate boundaries based on neighbors (excluding the dialog being edited)
    var defaultMin = '08:00:00';
    var defaultMax = '20:00:00';
    
    var prevEnd = defaultMin;
    var nextStart = defaultMax;
    
    if (editIndex > 0) {
      prevEnd = dialogs[editIndex - 1].end_time;
    }
    
    if (editIndex < dialogs.length - 1) {
      nextStart = dialogs[editIndex + 1].start_time;
    }
    
    // Fill the form with existing values
    modalError.classList.remove('active');
    modalError.textContent = '';
    
    var sellerName = dialogToEdit.seller_id;
    if (sellerName === '—' || !sellerName) {
      sellerName = '';
    } else if (sellerName.includes('_')) {
      sellerName = sellerName.replace(/_/g, ' ');
    }
    document.getElementById('manual-seller').value = sellerName;
    document.getElementById('manual-dialog-type').value = dialogToEdit.dialog_type;
    document.getElementById('manual-result').value = dialogToEdit.result;
    
    // Set editing mode
    editingDialogId = dialogId;
    document.querySelector('.modal h2').textContent = 'Редактировать диалог';
    
    modalOverlay.classList.add('active');
    
    var dateStr = dialogToEdit.date || dateSelect.value;
    var storeId = dialogToEdit.store_id || storeSelect.value;
    
    if (dateStr && storeId) {
      prepareModalForTimeSelection(dateStr, storeId, prevEnd, nextStart, dialogToEdit.start_time, dialogToEdit.end_time, true);
    }
  }

  function closeModal() {
    if (modalOverlay) {
      modalOverlay.classList.remove('active');
      editingDialogId = null;
      if (audioPreview) {
        audioPreview.pause();
        audioPreview.removeAttribute('src');
        previewReady = false;
        if (previewBlobUrl) {
          try { URL.revokeObjectURL(previewBlobUrl); } catch (e) {}
          previewBlobUrl = null;
        }
        document.getElementById('audio-preview-container').classList.remove('active');
      }
    }
  }

  function timeToSeconds(timeStr) {
    var parts = timeStr.split(':');
    if (parts.length < 2) return null;
    var hours = parseInt(parts[0]) || 0;
    var minutes = parseInt(parts[1]) || 0;
    var seconds = parseInt(parts[2]) || 0;
    return hours * 3600 + minutes * 60 + seconds;
  }

  function secondsToTime(secs) {
    var hours = Math.floor(secs / 3600);
    var minutes = Math.floor((secs % 3600) / 60);
    var seconds = secs % 60;
    return hours.toString().padStart(2, '0') + ':' + 
           minutes.toString().padStart(2, '0') + ':' + 
           seconds.toString().padStart(2, '0');
  }

  function initSlider() {
    var track = document.getElementById('time-slider-track');
    var range = document.getElementById('time-slider-range');
    var startHandle = document.getElementById('time-slider-start');
    var endHandle = document.getElementById('time-slider-end');
    var minLabel = document.getElementById('slider-min-label');
    var maxLabel = document.getElementById('slider-max-label');
    
    if (!track || !range || !startHandle || !endHandle) return;
    
    var startTimeInput = document.getElementById('manual-start-time');
    var endTimeInput = document.getElementById('manual-end-time');
    
    function updateSliderFromInputs() {
      var startSeconds = timeToSeconds(startTimeInput.value) || 0;
      var endSeconds = timeToSeconds(endTimeInput.value) || sliderMaxSeconds;
      
      startSeconds = Math.max(sliderMinSeconds, Math.min(startSeconds, sliderMaxSeconds - 1));
      endSeconds = Math.max(startSeconds + 1, Math.min(endSeconds, sliderMaxSeconds));
      
      var startPercent = ((startSeconds - sliderMinSeconds) / (sliderMaxSeconds - sliderMinSeconds)) * 100;
      var endPercent = ((endSeconds - sliderMinSeconds) / (sliderMaxSeconds - sliderMinSeconds)) * 100;
      
      startHandle.style.left = (startPercent - 0.5) + '%';
      endHandle.style.left = (endPercent - 0.5) + '%';
      range.style.left = startPercent + '%';
      range.style.width = (endPercent - startPercent) + '%';
      
      minLabel.textContent = secondsToTime(sliderMinSeconds);
      maxLabel.textContent = secondsToTime(sliderMaxSeconds);
    }
    
    function updateInputsFromSlider(startSeconds, endSeconds) {
      startSeconds = Math.round(startSeconds);
      endSeconds = Math.round(endSeconds);
      
      startTimeInput.value = secondsToTime(startSeconds);
      endTimeInput.value = secondsToTime(endSeconds);
      updateSliderFromInputs();
    }
    
    function getSecondsFromX(e) {
      var rect = track.getBoundingClientRect();
      var x = e.clientX - rect.left;
      var percent = Math.max(0, Math.min(100, (x / rect.width) * 100));
      var seconds = sliderMinSeconds + (percent / 100) * (sliderMaxSeconds - sliderMinSeconds);
      return Math.round(seconds);
    }
    
    function handleMouseMove(e) {
      if (!isDragging) return;
      e.preventDefault();
      
      var seconds = getSecondsFromX(e);
      var startTime = timeToSeconds(startTimeInput.value) || sliderMinSeconds;
      var endTime = timeToSeconds(endTimeInput.value) || sliderMaxSeconds;
      
      if (isDragging === 'start') {
        seconds = Math.max(sliderMinSeconds, Math.min(seconds, endTime - 1));
        updateInputsFromSlider(seconds, endTime);
      } else if (isDragging === 'end') {
        seconds = Math.max(startTime + 1, Math.min(seconds, sliderMaxSeconds));
        updateInputsFromSlider(startTime, seconds);
      }
    }
    
    function handleMouseUp() {
      isDragging = null;
      document.removeEventListener('mousemove', handleMouseMove);
      document.removeEventListener('mouseup', handleMouseUp);
    }
    
    startHandle.addEventListener('mousedown', function(e) {
      isDragging = 'start';
      document.addEventListener('mousemove', handleMouseMove);
      document.addEventListener('mouseup', handleMouseUp);
      e.preventDefault();
    });
    
    endHandle.addEventListener('mousedown', function(e) {
      isDragging = 'end';
      document.addEventListener('mousemove', handleMouseMove);
      document.addEventListener('mouseup', handleMouseUp);
      e.preventDefault();
    });
    
    startTimeInput.addEventListener('input', function() {
      updateSliderFromInputs();
    });
    
    endTimeInput.addEventListener('input', function() {
      updateSliderFromInputs();
    });
    
    updateSliderFromInputs();
  }

  function loadAudioBoundaries(dateStr, storeId, callback) {
    fetch('/api/audio/boundaries?date=' + encodeURIComponent(dateStr) + '&store=' + encodeURIComponent(storeId))
      .then(function(response) {
        return response.json();
      })
      .then(function(data) {
        callback(data);
      })
      .catch(function(err) {
        console.error('Failed to load audio boundaries:', err);
        callback(null);
      });
  }

  function showPreviewHint(message) {
    var modalError = document.getElementById('modal-error');
    modalError.textContent = message;
    modalError.classList.add('active', 'info-message');
  }

  function playAudioPreview(dateStr, storeId, startTime, endTime) {
    var previewBtn = document.getElementById('modal-preview');
    var previewContainer = document.getElementById('audio-preview-container');
    var modalError = document.getElementById('modal-error');
    
    if (previewBtn.disabled) return;
    
    // Аудио уже загружено: запускать синхронно в контексте жеста.
    // (Safari/WebKit запрещают play() из асинхронных callback)
    if (previewReady && audioPreview && audioPreview.src) {
      modalError.classList.remove('active', 'info-message', 'warning-message');
      previewContainer.classList.add('active');
      pvHideProgress(); // прогресс старой загрузки не должен остаться
      audioPreview.play().catch(function(err) {
        if (err && err.name === 'NotAllowedError') {
          showPreviewHint('Аудио загружено. Нажмите «Прослушать», чтобы запустить воспроизведение.');
        } else {
          showModalError('Ошибка воспроизведения: ' + ((err && err.message) ? err.message : String(err)));
        }
      });
      return;
    }
    
    // Clear any previous error
    modalError.classList.remove('active', 'info-message', 'warning-message');
    modalError.textContent = '';
    
    // Clear previous preview (с освобождением старого object URL)
    if (audioPreview) {
      audioPreview.pause();
      audioPreview.removeAttribute('src');
      previewReady = false;
      if (previewBlobUrl) {
        try { URL.revokeObjectURL(previewBlobUrl); } catch (e) {}
        previewBlobUrl = null;
      }
    }
    previewContainer.classList.remove('active');
    
    previewBtn.disabled = true;
    previewBtn.textContent = '⏳ Загружается...';
    
    // Parse time (HH:MM:SS) and build ISO format
    var startParts = startTime.split(':');
    var endParts = endTime.split(':');
    
    var startSeconds = startParts.length > 2 ? parseInt(startParts[2]) : 0;
    var endSeconds = endParts.length > 2 ? parseInt(endParts[2]) : 0;
    
    // Build ISO format: YYYY-MM-DDTHH:MM:SS
    var startISO = dateStr + 'T' + startTime + (startParts.length === 2 ? ':00' : '');
    var endISO = dateStr + 'T' + endTime + (endParts.length === 2 ? ':00' : '');
    
    var url = '/audio/download?store=' + encodeURIComponent(storeId) + 
              '&start_time=' + encodeURIComponent(startISO) + 
              '&end_time=' + encodeURIComponent(endISO);
    
    // Прогрессбар предпросмотра: те же правила, что у основного плеера
    // (реальные байты; без Content-Length — indeterminate, без имитации %)
    var pvLoadBox = document.getElementById('preview-load');
    var pvLoadBar = document.getElementById('preview-load-bar');
    var pvLoadFill = document.getElementById('preview-load-fill');
    var pvLoadText = document.getElementById('preview-load-text');
    var pvHideTimer = null;
    function pvShowProgress(received, total) {
      if (pvLoadBox) { pvLoadBox.classList.add('visible'); }
      if (!pvLoadBar || !pvLoadFill || !pvLoadText) { return; }
      if (pvHideTimer) { clearTimeout(pvHideTimer); pvHideTimer = null; }
      if (total > 0) {
        var pct = Math.min(100, Math.floor(received * 100 / total));
        pvLoadBar.classList.remove('indeterminate');
        pvLoadFill.style.width = pct + '%';
        pvLoadText.textContent = 'Загрузка аудио: ' + pct + '% — ' + fmtLoadBytes(received) + ' / ' + fmtLoadBytes(total);
      } else {
        pvLoadBar.classList.add('indeterminate');
        pvLoadFill.style.width = '';
        pvLoadText.textContent = 'Загрузка аудио: ' + fmtLoadBytes(received);
      }
    }
    function pvHideProgress() {
      if (pvHideTimer) { clearTimeout(pvHideTimer); pvHideTimer = null; }
      if (pvLoadBox) { pvLoadBox.classList.remove('visible'); }
      if (pvLoadBar) { pvLoadBar.classList.remove('indeterminate'); }
      if (pvLoadFill) { pvLoadFill.style.width = '0%'; }
      if (pvLoadText) { pvLoadText.textContent = ''; }
    }
    // Контейнер виден уже во время загрузки (прогресс + плеер)
    previewContainer.classList.add('active');
    pvShowProgress(0, 0);

    fetch(url)
      .then(function(response) {
        if (response.status === 404) {
          throw { status: 404, message: 'В выбранном интервале нет аудио для прослушивания' };
        }
        if (response.status === 422) {
          throw { status: 422, message: 'Некорректный формат времени. Проверьте значения Start и End' };
        }
        if (!response.ok) {
          throw { status: response.status, message: 'Не удалось загрузить аудио' };
        }
        // Тело читаем потоком — реальный прогресс загрузки
        return streamResponseToBlob(response, pvShowProgress);
      })
      .then(function(blob) {
        pvHideTimer = setTimeout(pvHideProgress, 600);
        previewBlobUrl = URL.createObjectURL(blob);
        audioPreview = document.getElementById('audio-preview');
        audioPreview.src = previewBlobUrl;
        // Отметка ДО play(): при блокировке автозапуска следующее нажатие
        // пойдёт по синхронному пути выше
        previewReady = true;
        previewContainer.classList.add('active');
        previewBtn.disabled = false;
        previewBtn.textContent = '▶ Прослушать';
        // Единственная попытка play() на загрузку; NotAllowedError — не ошибка,
        // а штатная блокировка автозапуска (подсказка вместо alert)
        audioPreview.play().catch(function(err) {
          if (err && err.name === 'NotAllowedError') {
            showPreviewHint('Аудио загружено. Нажмите «Прослушать», чтобы запустить воспроизведение.');
          } else {
            console.error('Playback error:', err);
            showModalError('Ошибка воспроизведения: ' + ((err && err.message) ? err.message : String(err)));
          }
        });
      })
      .catch(function(err) {
        console.error('Preview error:', err);
        previewReady = false;
        if (pvHideTimer) { clearTimeout(pvHideTimer); pvHideTimer = null; }
        if (previewBlobUrl) {
          try { URL.revokeObjectURL(previewBlobUrl); } catch (e) {}
          previewBlobUrl = null;
        }
        previewContainer.classList.remove('active');
        pvHideProgress();
        previewBtn.disabled = false;
        previewBtn.textContent = '▶ Прослушать';
        
        // Show appropriate error message
        var errorMessage = err.message || 'Не удалось загрузить аудио';
        
        if (err.status === 404) {
          // No audio available - show info message, not error
          modalError.textContent = 'ℹ️ ' + errorMessage;
          modalError.classList.add('active', 'info-message');
        } else if (err.status === 422) {
          // Validation error
          modalError.textContent = '⚠️ ' + errorMessage;
          modalError.classList.add('active', 'warning-message');
        } else {
          // Other errors
          showModalError(errorMessage);
        }
      });
  }

  function saveManualDialog() {
    var dateStr = dateSelect.value;
    var storeId = storeSelect.value;
    
    if (!dateStr || !storeId || storeId === "all") {
      showModalError('Выберите дату и магазин');
      return;
    }
    
    var startTimeInput = document.getElementById('manual-start-time').value;
    var endTimeInput = document.getElementById('manual-end-time').value;
    var sellerId = document.getElementById('manual-seller').value.trim();
    var dialogType = document.getElementById('manual-dialog-type').value.trim();
    var result = document.getElementById('manual-result').value.trim();
    
    if (!startTimeInput || !endTimeInput || !dialogType || !result) {
      showModalError('Все поля обязательны');
      return;
    }
    
    // Parse time strings (HH:MM:SS or HH:MM)
    var startParts = startTimeInput.split(':');
    var endParts = endTimeInput.split(':');
    
    var startMinutes = parseInt(startParts[0]) * 60 + parseInt(startParts[1]) + (startParts[2] ? parseInt(startParts[2]) / 60 : 0);
    var endMinutes = parseInt(endParts[0]) * 60 + parseInt(endParts[1]) + (endParts[2] ? parseInt(endParts[2]) / 60 : 0);
    
    if (startMinutes >= endMinutes) {
      showModalError('Время начала должно быть раньше времени окончания');
      return;
    }
    
    var startTime = startTimeInput;
    var endTime = endTimeInput;
    
    // Check if we're editing or creating
    if (editingDialogId) {
      // Update existing dialog
      fetch('/api/manual-dialogs/' + encodeURIComponent(editingDialogId), {
        method: 'PUT',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({
          date: dateStr,
          store_id: storeId,
          start_time: startTime,
          end_time: endTime,
          seller_id: sellerId,
          dialog_type: dialogType,
          result: result
        })
      }).then(function(response) {
        return response.json().then(function(data) {
          return {response: response, data: data};
        });
      }).then(function(res) {
        if (res.response.ok) {
          closeModal();
          loadReportData();
        } else {
          showModalError(res.data.detail || 'Ошибка при сохранении');
        }
      }).catch(function(err) {
        showModalError('Ошибка: ' + err.message);
      });
    } else {
      // Create new dialog
      fetch('/api/manual-dialogs', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({
          date: dateStr,
          store_id: storeId,
          start_time: startTime,
          end_time: endTime,
          seller_id: sellerId,
          dialog_type: dialogType,
          result: result
        })
      }).then(function(response) {
        return response.json().then(function(data) {
          return {response: response, data: data};
        });
      }).then(function(res) {
        if (res.response.ok) {
          closeModal();
          loadReportData();
        } else {
          showModalError(res.data.detail || 'Ошибка при сохранении');
        }
      }).catch(function(err) {
        showModalError('Ошибка: ' + err.message);
      });
    }
  }

  function showModalError(message) {
    modalError.textContent = message;
    modalError.classList.add('active');
  }

  function deleteManualDialog(dialogId) {
    if (!confirm('Удалить этот ручной диалог?')) {
      return;
    }
    
    // ВАЖНО: Останавливаем аудио перед удалением диалога
    console.log('[AUDIO] Остановка аудио при удалении диалога ' + dialogId);
    if (window.AudioController) {
      // Отменяем pending запрос, останавливаем текущее аудио и
      // освобождаем Blob URL кэшированного элемента этого диалога
      window.AudioController.stop();
      window.AudioController.removeCached(dialogId);
      console.log('[AUDIO] Все аудио остановлены');
    }
    
    fetch('/api/manual-dialogs/' + encodeURIComponent(dialogId), {
      method: 'DELETE'
    }).then(function(response) {
      return response.json();
    }).then(function(data) {
      if (data.status === 'ok') {
        loadReportData();
      } else {
        alert('Ошибка при удалении: ' + (data.detail || 'Неизвестная ошибка'));
      }
    }).catch(function(err) {
      alert('Ошибка: ' + err.message);
    });
  }

  function escapeHtml(text) {
    var div = document.createElement("div");
    div.textContent = text;
    return div.innerHTML;
  }

   function loadStores() {
    return fetch("/api/stores")
      .then(function(response) {
        if (!response.ok) {
          throw new Error("Failed to load stores");
        }
        return response.json();
      })
      .then(function(data) {
        storeSelect.innerHTML = '<option value="all">Все магазины</option>';
        for (var i = 0; i < data.stores.length; i++) {
          var option = document.createElement("option");
          option.value = data.stores[i];
          option.textContent = data.stores[i];
          storeSelect.appendChild(option);
        }
      })
      .catch(function(error) {
        showError("Не удалось загрузить список магазинов: " + error.message);
      });
  }

  function loadDates() {
    return fetch("/api/reports/dates")
      .then(function(response) {
        if (!response.ok) {
          throw new Error("Failed to load dates");
        }
        return response.json();
      })
      .then(function(data) {
        dateSelect.innerHTML = "";
        for (var i = 0; i < data.dates.length; i++) {
          var option = document.createElement("option");
          option.value = data.dates[i];
          option.textContent = data.dates[i].split("-").reverse().join(".");
          dateSelect.appendChild(option);
        }
      })
      .catch(function(error) {
        showError("Не удалось загрузить список дат: " + error.message);
      });
  }

  async function loadReportData() {
    var dateStr = dateSelect.value;
    if (!dateStr) return;

    hideError();
    tableContainer.innerHTML = '<div class="loading"><div class="spinner"></div><div>Загрузка данных...</div></div>';

    try {
      var storeFilter = storeSelect.value === "all" ? undefined : storeSelect.value;

      var url = "/api/reports/" + encodeURIComponent(dateStr) + "/data";
      if (storeFilter) {
        url += "?store_filter=" + encodeURIComponent(storeFilter);
      }

      var response = await fetch(url);
      if (!response.ok) {
        throw new Error("Failed to load report data");
      }

      var data = await response.json();
      currentData = data;
      renderTable(data.dialogs);
    } catch (error) {
      showError("Не удалось загрузить данные: " + error.message);
    }
  }

  dateSelect.addEventListener("change", function () {
    localStorage.setItem("audio_date", dateSelect.value);
    loadReportData();
  });

  storeSelect.addEventListener("change", function () {
    localStorage.setItem("audio_store", storeSelect.value);
    loadReportData();
  });

  async function initPage() {
    await loadStores();
    await loadDates();
    loadComments();
    initModal();
    
    // Restore saved date and store after loading options
    var savedDate = localStorage.getItem("audio_date");
    var savedStore = localStorage.getItem("audio_store");
    if (savedDate && dateSelect.querySelector("[value='" + savedDate + "']")) {
      dateSelect.value = savedDate;
    }
    if (savedStore && storeSelect.querySelector("[value='" + savedStore + "']")) {
      storeSelect.value = savedStore;
    }
    
    // Load report data if date is selected
    if (dateSelect.value) {
      loadReportData();
    }
    
    // Make deleteManualDialog globally accessible
    window.deleteManualDialog = deleteManualDialog;
    window.editManualDialog = editManualDialog;
  }
  
  initPage();
})();
</script>
</body>
</html>
"""

AUDIO_TIME_RANGE_HTML = """<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Скачать аудио по времени — Audio Analytics</title>
<link rel="icon" type="image/x-icon" href="/favicon.ico">
<style>
  :root {
    --bg: #f3f5f9;
    --card: #ffffff;
    --text: #1f2937;
    --muted: #6b7280;
    --border: #e5e7eb;
    --accent: #2563eb;
    --accent-hover: #1d4ed8;
    --error-bg: #fef2f2;
    --error-border: #fecaca;
    --error-text: #b91c1c;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    background: var(--bg);
    color: var(--text);
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto,
      "Helvetica Neue", Arial, sans-serif;
    padding: 24px;
  }
  .container {
    max-width: 600px;
    margin: 0 auto;
  }
  .card {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 16px;
    box-shadow: 0 1px 3px rgba(16, 24, 40, 0.06), 0 8px 24px rgba(16, 24, 40, 0.06);
    padding: 32px;
  }
  h1 {
    margin: 0 0 8px;
    font-size: 24px;
    font-weight: 650;
    letter-spacing: -0.02em;
  }
  .subtitle {
    margin: 0 0 24px;
    color: var(--muted);
    font-size: 15px;
    line-height: 1.5;
  }
  label {
    display: block;
    margin: 0 0 8px;
    font-size: 14px;
    font-weight: 500;
  }
  select, input[type="datetime-local"] {
    width: 100%;
    padding: 11px 12px;
    font-size: 15px;
    color: var(--text);
    background: #fff;
    border: 1px solid var(--border);
    border-radius: 10px;
    outline: none;
    transition: border-color 0.15s, box-shadow 0.15s;
    margin-bottom: 16px;
  }
  select:focus, input[type="datetime-local"]:focus {
    border-color: var(--accent);
    box-shadow: 0 0 0 3px rgba(37, 99, 235, 0.15);
  }
  button {
    width: 100%;
    padding: 12px 16px;
    font-size: 15px;
    font-weight: 600;
    color: #fff;
    background: var(--accent);
    border: none;
    border-radius: 10px;
    cursor: pointer;
    transition: background 0.15s;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    gap: 10px;
  }
  button:hover:not(:disabled) { background: var(--accent-hover); }
  button:disabled { opacity: 0.7; cursor: default; }
  .spinner {
    width: 16px;
    height: 16px;
    border: 2px solid rgba(255, 255, 255, 0.4);
    border-top-color: #fff;
    border-radius: 50%;
    animation: spin 0.8s linear infinite;
  }
  @keyframes spin { to { transform: rotate(360deg); } }
  .alert {
    display: none;
    padding: 12px 14px;
    font-size: 14px;
    line-height: 1.45;
    color: var(--error-text);
    background: var(--error-bg);
    border: 1px solid var(--error-border);
    border-radius: 10px;
    margin-top: 16px;
  }
  .alert.visible { display: block; }
  .nav-link {
    display: block;
    margin-top: 12px;
    padding: 8px 12px;
    text-align: center;
    color: var(--accent);
    text-decoration: none;
    border-radius: 8px;
    transition: background 0.15s;
  }
  .nav-link:hover { background: rgba(37, 99, 235, 0.1); }
</style>
</head>
<body>
  <div class="container">
    <div class="card">
      <h1>Скачать аудио по времени</h1>
      <p class="subtitle">Укажите магазин и временной интервал для выгрузки аудио.</p>

      <form id="audio-form">
        <label for="store-select">Магазин</label>
        <select id="store-select" required></select>

        <label for="start_time">Время начала</label>
        <input type="datetime-local" id="start_time" name="start_time" step="1" required>

        <label for="end_time">Время окончания</label>
        <input type="datetime-local" id="end_time" name="end_time" step="1" required>

        <button type="submit" id="submit-btn">
          <span class="spinner" id="spinner" hidden></span>
          <span id="btn-label">Скачать аудио</span>
        </button>

        <div class="alert" id="alert" role="alert"></div>
      </form>

      <a href="/audio" class="nav-link">Скачать аудио по отчётам</a>
      <a href="/" class="nav-link">← Вернуться к отчётам</a>
    </div>
  </div>

<script>
(function () {
  var form = document.getElementById("audio-form");
  var storeSelect = document.getElementById("store-select");
  var startTimeInput = document.getElementById("start_time");
  var endTimeInput = document.getElementById("end_time");
  var button = document.getElementById("submit-btn");
  var label = document.getElementById("btn-label");
  var spinner = document.getElementById("spinner");
  var alertBox = document.getElementById("alert");
  var pending = false;

  function setLoading(loading) {
    pending = loading;
    button.disabled = loading;
    spinner.hidden = !loading;
    label.textContent = loading ? "Обработка..." : "Скачать аудио";
  }

  function showError(message) {
    alertBox.textContent = message;
    alertBox.classList.add("visible");
  }

  function validateForm() {
    var store = storeSelect.value;
    var startValue = startTimeInput.value;
    var endValue = endTimeInput.value;

    if (!store) {
      showError("Выберите магазин.");
      return false;
    }

    if (!startValue) {
      showError("Укажите время начала.");
      return false;
    }

    if (!endValue) {
      showError("Укажите время окончания.");
      return false;
    }

    var start = new Date(startValue);
    var end = new Date(endValue);

    if (start >= end) {
      showError("Время начала должно быть раньше времени окончания.");
      return false;
    }

    return true;
  }

  function toIsoLocal(value) {
    var dt = new Date(value);
    var offset = dt.getTimezoneOffset();
    var localDt = new Date(dt.getTime() - offset * 60 * 1000);
    return localDt.toISOString().replace("\\.000Z$", "");
  }

  async function loadStores() {
    try {
      var response = await fetch("/api/stores");
      if (!response.ok) {
        throw new Error("Failed to load stores");
      }
      var data = await response.json();
      for (var i = 0; i < data.stores.length; i++) {
        var option = document.createElement("option");
        option.value = data.stores[i];
        option.textContent = data.stores[i];
        storeSelect.appendChild(option);
      }
    } catch (error) {
      showError("Не удалось загрузить список магазинов: " + error.message);
    }
  }

  form.addEventListener("submit", async function (event) {
    event.preventDefault();
    if (pending) {
      return;
    }

    if (!validateForm()) {
      return;
    }

    alertBox.classList.remove("visible");
    setLoading(true);

    try {
      var store = storeSelect.value;
      var startTimeIso = toIsoLocal(startTimeInput.value);
      var endTimeIso = toIsoLocal(endTimeInput.value);

      var url = "/audio/download?store=" + encodeURIComponent(store)
              + "&start_time=" + encodeURIComponent(startTimeIso)
              + "&end_time=" + encodeURIComponent(endTimeIso);

      var response = await fetch(url);

      if (!response.ok) {
        var detail = "Ошибка при загрузке аудио";
        try {
          var errBody = await response.json();
          if (errBody && errBody.detail) {
            detail = errBody.detail;
          }
        } catch (e) {}
        throw new Error(detail);
      }

      var contentDisposition = response.headers.get("Content-Disposition") || "";
      var fileName = "audio.wav";
      var filenameMatch = contentDisposition.match(/filename="?([^";]+)"?/);
      if (filenameMatch && filenameMatch[1]) {
        fileName = filenameMatch[1];
      }

      var blob = await response.blob();
      var url = URL.createObjectURL(blob);
      var link = document.createElement("a");
      link.href = url;
      link.download = fileName;
      document.body.appendChild(link);
      link.click();
      link.remove();
      URL.revokeObjectURL(url);
    } catch (error) {
      showError(error.message || "Не удалось загрузить аудио. Попробуйте ещё раз.");
    } finally {
      setLoading(false);
    }
  });

  loadStores();
})();
</script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
def index_page():
    return INDEX_HTML


@app.get("/audio", response_class=HTMLResponse)
def audio_page():
    return AUDIO_PAGE_HTML


@app.get("/audio/time-range", response_class=HTMLResponse)
def audio_time_range_page():
    return AUDIO_TIME_RANGE_HTML


MIC_MONITORING_HTML = """<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Мониторинг микрофонов — Audio Analytics</title>
<link rel="icon" type="image/x-icon" href="/favicon.ico">
  <style>
    :root {
      --bg: #f3f5f9;
      --card: #ffffff;
      --text: #1f2937;
      --muted: #6b7280;
      --border: #e5e7eb;
      --accent: #2563eb;
      --accent-hover: #1d4ed8;
    }
    * { box-sizing: border-box; }
    body {
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: var(--bg);
      color: var(--text);
      margin: 0;
      padding: 24px;
    }
    .container {
      max-width: 1400px;
      margin: 0 auto;
    }
    .header {
      display: flex;
      justify-content: space-between;
      align-items: center;
      margin-bottom: 24px;
    }
    .header h1 {
      font-size: 24px;
      font-weight: 600;
      margin: 0;
    }
    .header a {
      color: var(--accent);
      text-decoration: none;
    }
    .header a:hover {
      text-decoration: underline;
    }
    .monitoring-section {
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 16px;
      box-shadow: 0 1px 3px rgba(16, 24, 40, 0.06), 0 8px 24px rgba(16, 24, 40, 0.06);
      padding: 24px;
    }
    .monitoring-header {
      display: flex;
      justify-content: space-between;
      align-items: center;
      margin-bottom: 16px;
    }
    .monitoring-title {
      font-size: 18px;
      font-weight: 600;
      color: var(--text);
      margin: 0;
    }
    .monitoring-updated {
      font-size: 12px;
      color: var(--muted);
    }
    .monitoring-list {
      display: flex;
      flex-direction: column;
      gap: 12px;
    }
    .monitoring-item {
      display: flex;
      align-items: flex-start;
      gap: 12px;
      padding: 12px 14px;
      background: #f9fafb;
      border-radius: 8px;
      font-size: 14px;
    }
    .monitoring-indicator {
      width: 14px;
      height: 14px;
      border-radius: 50%;
      flex-shrink: 0;
      margin-top: 2px;
    }
    .monitoring-indicator.active {
      background: #10b981;
      box-shadow: 0 0 8px rgba(16, 185, 129, 0.5);
    }
    .monitoring-indicator.inactive {
      background: #ef4444;
    }
    .monitoring-indicator.loading {
      background: #f59e0b;
      animation: pulse 1.5s ease-in-out infinite;
    }
    .monitoring-indicator.error {
      background: #6b7280;
    }
    @keyframes pulse {
      0%, 100% { opacity: 1; }
      50% { opacity: 0.5; }
    }
    .monitoring-content {
      flex: 1;
      display: flex;
      flex-direction: column;
      gap: 4px;
    }
    .monitoring-store {
      font-weight: 500;
      color: var(--text);
      font-size: 15px;
    }
    .monitoring-seller {
      font-size: 13px;
      color: var(--muted);
    }
    .monitoring-time {
      font-size: 12px;
      color: var(--muted);
    }
    .monitoring-error {
      text-align: center;
      padding: 40px;
      color: var(--muted);
      font-size: 14px;
    }
    .monitoring-loading {
      text-align: center;
      padding: 40px;
      color: var(--muted);
      font-size: 14px;
    }
  </style>
</head>
<body>
  <div class="container">
    <div class="header">
      <h1>Мониторинг микрофонов</h1>
      <a href="/audio">← К аудио отчётам</a>
    </div>
    <div class="monitoring-section" id="monitoring-section">
      <div class="monitoring-header">
        <h2 class="monitoring-title">Статус микрофонов (активность за последние 10 минут)</h2>
        <span class="monitoring-updated" id="monitoring-updated"></span>
      </div>
      <div class="monitoring-list" id="monitoring-list">
        <div class="monitoring-loading">Загрузка...</div>
      </div>
    </div>
  </div>

<script>
  function setMonitoringLoading() {
    var list = document.getElementById("monitoring-list");
    var updated = document.getElementById("monitoring-updated");
    if (list) {
      list.innerHTML = '<div class="monitoring-loading">Загрузка...</div>';
    }
    if (updated) {
      updated.textContent = "";
    }
  }

  function formatMonitoringTime(isoString) {
    if (!isoString) return "--:--:--";
    try {
      var date = new Date(isoString);
      var hours = String(date.getHours()).padStart(2, "0");
      var minutes = String(date.getMinutes()).padStart(2, "0");
      var seconds = String(date.getSeconds()).padStart(2, "0");
      return hours + ":" + minutes + ":" + seconds;
    } catch (e) {
      return "--:--:--";
    }
  }

  function renderMonitoringList(data) {
    var list = document.getElementById("monitoring-list");
    var updated = document.getElementById("monitoring-updated");

    if (!data || data.length === 0) {
      if (list) {
        list.innerHTML = '<div class="monitoring-error">Нет данных</div>';
      }
      return;
    }

    var html = "";
    for (var i = 0; i < data.length; i++) {
      var store = data[i];
      var statusClass = store.active ? "active" : "inactive";
      var timeStr = formatMonitoringTime(store.last_audio_at);
      var sellerName = store.seller_id ? store.seller_id.replace(/_/g, ' ') : 'Не определён';
      html += '<div class="monitoring-item">';
      html += '<div class="monitoring-indicator ' + statusClass + '"></div>';
      html += '<div class="monitoring-content">';
      html += '<div class="monitoring-store" title="' + store.store_id.replace(/"/g, "&quot;") + '">' + store.store_id.replace(/</g, "&lt;") + '</div>';
      html += '<div class="monitoring-seller">Консультант: ' + sellerName.replace(/</g, "&lt;") + '</div>';
      html += '<div class="monitoring-time">Последнее обновление: ' + timeStr + '</div>';
      html += '</div>';
      html += '</div>';
    }
    if (list) {
      list.innerHTML = html;
    }
    if (updated) {
      var now = new Date();
      updated.textContent = "Обновлено: " + now.toLocaleTimeString("ru-RU");
    }
  }

  function setMonitoringError(message) {
    var list = document.getElementById("monitoring-list");
    var updated = document.getElementById("monitoring-updated");
    if (list) {
      list.innerHTML = '<div class="monitoring-error">⚠️ Нет связи с сервером</div>';
    }
    if (updated) {
      updated.textContent = "";
    }
  }

  async function loadMonitoringData() {
    try {
      setMonitoringLoading();
      var response = await fetch("/api/audio/monitoring");
      if (!response.ok) {
        throw new Error("Failed to load monitoring data");
      }
      var data = await response.json();
      renderMonitoringList(data);
    } catch (error) {
      console.error("Monitoring error:", error);
      setMonitoringError(error.message);
    }
  }

  function initMonitoring() {
    loadMonitoringData();
    if (window.monitoringPollInterval) {
      clearInterval(window.monitoringPollInterval);
    }
    window.monitoringPollInterval = setInterval(loadMonitoringData, 60000);
  }

  document.addEventListener("DOMContentLoaded", function() {
    initMonitoring();
  });
</script>
</body>
</html>
"""


@app.get("/mic-monitoring", response_class=HTMLResponse)
def mic_monitoring_page():
    return MIC_MONITORING_HTML


@app.get("/reports/daily")
def generate_report(report_date: date):

    REPORT_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    report_date_str = report_date.isoformat()

    final_path = REPORT_DIR / f"final_transcript_report_{report_date_str}.xlsx"

    if not final_path.exists():
        raise HTTPException(
            status_code=404,
            detail=f"Отчёт за дату {report_date_str} не существует",
        )

    return FileResponse(
        path=final_path,
        filename=final_path.name,
        media_type="application/zip",
    )


@app.get("/api/stores")
def get_stores():
    """Get fixed list of all known stores"""
    try:
        stores = get_all_stores()
        return {"stores": stores}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get stores: {str(e)}")


@app.get("/api/comments")
def get_comments():
    """Get all user comments"""
    try:
        if COMMENTS_FILE.exists():
            with open(COMMENTS_FILE, "r", encoding="utf-8") as f:
                comments = json.load(f)
        else:
            comments = {}
        return comments
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get comments: {str(e)}")


@app.post("/api/comments")
def save_comment(comment_data: dict):
    """Save a user comment"""
    try:
        key = comment_data.get("key")
        comment = comment_data.get("comment")
        if not key or not comment:
            raise HTTPException(status_code=400, detail="Missing key or comment")
        
        if COMMENTS_FILE.exists():
            with open(COMMENTS_FILE, "r", encoding="utf-8") as f:
                comments = json.load(f)
        else:
            comments = {}
        
        comments[key] = comment
        with open(COMMENTS_FILE, "w", encoding="utf-8") as f:
            json.dump(comments, f, ensure_ascii=False, indent=2)
        
        return {"status": "ok"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to save comment: {str(e)}")


@app.get("/api/comments/export-gt")
def export_comments_to_gt():
    """Export comments to GT format for training"""
    try:
        if not COMMENTS_FILE.exists():
            raise HTTPException(status_code=404, detail="No comments found")
        
        with open(COMMENTS_FILE, "r", encoding="utf-8") as f:
            comments = json.load(f)
        
        if not comments:
            raise HTTPException(status_code=404, detail="No comments to export")
        
        rows = []
        for key, comment in comments.items():
            parts = key.split("_")
            if len(parts) >= 3:
                date_str = parts[0]
                store_id = parts[1]
                client_id = "_".join(parts[2:])
                rows.append({
                    "date": date_str,
                    "store_id": store_id,
                    "client_id": client_id,
                    "user_comment": comment,
                })
        
        df = pd.DataFrame(rows)
        output_file = REPORT_DIR / "comments_gt_export.xlsx"
        df.to_excel(output_file, index=False)
        
        return FileResponse(
            output_file,
            media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            filename="comments_gt_export.xlsx"
        )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to export comments: {str(e)}")


def load_manual_dialogs():
    """Load manual dialogs from JSON file"""
    if MANUAL_DIALOGS_FILE.exists():
        with open(MANUAL_DIALOGS_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    return []


def save_manual_dialogs(dialogs):
    """Save manual dialogs to JSON file"""
    MANUAL_DIALOGS_FILE.parent.mkdir(parents=True, exist_ok=True)
    with open(MANUAL_DIALOGS_FILE, "w", encoding="utf-8") as f:
        json.dump(dialogs, f, ensure_ascii=False, indent=2)


def parse_time_to_minutes(time_str):
    """Parse time string (HH:MM or HH:MM:SS) to minutes from midnight"""
    parts = time_str.split(':')
    hours = int(parts[0])
    minutes = int(parts[1])
    seconds = int(parts[2]) if len(parts) > 2 else 0
    return hours * 60 + minutes + seconds / 60

def check_time_overlap(start_time_str, end_time_str, existing_dialogs, date_str, store_id):
    """
    Check if new dialog time overlaps with existing dialogs.
    Returns (is_valid, error_message)
    """
    try:
        new_start = parse_time_to_minutes(start_time_str)
        new_end = parse_time_to_minutes(end_time_str)
    except (ValueError, IndexError):
        return False, "Неверный формат времени. Используйте HH:MM или HH:MM:SS"
    
    if new_start >= new_end:
        return False, "Время начала должно быть раньше времени окончания"
    
    for dialog in existing_dialogs:
        if dialog.get("date") != date_str or dialog.get("store_id") != store_id:
            continue
        
        try:
            existing_start = parse_time_to_minutes(dialog["start_time"])
            existing_end = parse_time_to_minutes(dialog["end_time"])
        except (ValueError, KeyError, IndexError):
            continue
        
        if new_start < existing_end and new_end > existing_start:
            return False, f"Интервал пересекается с существующей сессией: {dialog['start_time']} — {dialog['end_time']}"
    
    return True, None


@app.get("/api/manual-dialogs")
def get_manual_dialogs(
    date: str = Query(None, description="Filter by date (YYYY-MM-DD)"),
    store: str = Query(None, description="Filter by store"),
):
    """Get manual dialogs with optional filters"""
    try:
        dialogs = load_manual_dialogs()
        
        if date:
            dialogs = [d for d in dialogs if d.get("date") == date]
        if store:
            dialogs = [d for d in dialogs if d.get("store_id") == store]
        
        return {"dialogs": dialogs}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get manual dialogs: {str(e)}")


@app.post("/api/manual-dialogs")
def create_manual_dialog(dialog_data: dict):
    """Create a new manual dialog"""
    try:
        required_fields = ["date", "store_id", "start_time", "end_time", "dialog_type", "result"]
        for field in required_fields:
            if field not in dialog_data or not dialog_data[field]:
                raise HTTPException(status_code=400, detail=f"Обязательное поле отсутствует: {field}")
        
        date_str = dialog_data["date"]
        store_id = dialog_data["store_id"]
        start_time_input = dialog_data["start_time"]
        end_time_input = dialog_data["end_time"]
        
        # Normalize time format to HH:MM:SS
        def normalize_time(time_str):
            parts = time_str.split(':')
            if len(parts) == 2:
                return time_str + ':00'
            return time_str
        
        start_time = normalize_time(start_time_input)
        end_time = normalize_time(end_time_input)
        
        existing_dialogs = load_manual_dialogs()
        
        is_valid, error_msg = check_time_overlap(start_time, end_time, existing_dialogs, date_str, store_id)
        if not is_valid:
            raise HTTPException(status_code=400, detail=error_msg)
        
        import uuid
        seller_id = dialog_data.get("seller_id", "").strip() or "—"
        new_dialog = {
            "id": str(uuid.uuid4()),
            "date": date_str,
            "store_id": store_id,
            "start_time": start_time,
            "end_time": end_time,
            "dialog_type": dialog_data["dialog_type"],
            "result": dialog_data["result"],
            "seller_id": seller_id,
            "is_manual": True,
            "created_at": datetime.now().isoformat(),
        }
        
        existing_dialogs.append(new_dialog)
        save_manual_dialogs(existing_dialogs)
        
        return {"status": "ok", "dialog": new_dialog}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to create manual dialog: {str(e)}")


@app.put("/api/manual-dialogs/{dialog_id}")
def update_manual_dialog(dialog_id: str, dialog_data: dict):
    """Update a manual dialog"""
    try:
        required_fields = ["date", "store_id", "start_time", "end_time", "dialog_type", "result"]
        for field in required_fields:
            if field not in dialog_data or not dialog_data[field]:
                raise HTTPException(status_code=400, detail=f"Обязательное поле отсутствует: {field}")
        
        dialogs = load_manual_dialogs()
        
        # Find the dialog to update
        dialog_to_update = None
        for dialog in dialogs:
            if dialog.get("id") == dialog_id:
                dialog_to_update = dialog
                break
        
        if not dialog_to_update:
            raise HTTPException(status_code=404, detail="Manual dialog not found")
        
        date_str = dialog_data["date"]
        store_id = dialog_data["store_id"]
        start_time_input = dialog_data["start_time"]
        end_time_input = dialog_data["end_time"]
        
        # Normalize time format to HH:MM:SS
        def normalize_time(time_str):
            parts = time_str.split(':')
            if len(parts) == 2:
                return time_str + ':00'
            return time_str
        
        start_time = normalize_time(start_time_input)
        end_time = normalize_time(end_time_input)
        
        # Check overlap with other dialogs (excluding the one being updated)
        other_dialogs = [d for d in dialogs if d.get("id") != dialog_id]
        is_valid, error_msg = check_time_overlap(start_time, end_time, other_dialogs, date_str, store_id)
        if not is_valid:
            raise HTTPException(status_code=400, detail=error_msg)
        
        # Update the dialog
        dialog_to_update["start_time"] = start_time
        dialog_to_update["end_time"] = end_time
        dialog_to_update["dialog_type"] = dialog_data["dialog_type"]
        dialog_to_update["result"] = dialog_data["result"]
        seller_id = dialog_data.get("seller_id", "").strip() or "—"
        dialog_to_update["seller_id"] = seller_id
        
        save_manual_dialogs(dialogs)
        
        return {"status": "ok", "dialog": dialog_to_update}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to update manual dialog: {str(e)}")


@app.delete("/api/manual-dialogs/{dialog_id}")
def delete_manual_dialog(dialog_id: str):
    """Delete a manual dialog"""
    try:
        dialogs = load_manual_dialogs()
        dialogs = [d for d in dialogs if d.get("id") != dialog_id]
        save_manual_dialogs(dialogs)
        return {"status": "ok"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to delete manual dialog: {str(e)}")


@app.get("/api/reports/dates")
def get_reports_dates():
    """Get list of available report dates"""
    try:
        dates = get_available_dates()
        return {"dates": dates}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get report dates: {str(e)}")


@app.get("/api/reports/{date_str}/data")
def get_report_data(
    date_str: str,
    store: Optional[str] = Query(None, description="Filter by store (optional)"),
    store_filter: Optional[str] = Query(None, description="Filter by store (optional, deprecated)"),
    client_filter: Optional[str] = Query(None, description="Filter by client (optional)"),
):
    """Get report data for a given date with optional filters"""
    # Validate date format
    try:
        datetime.strptime(date_str, "%Y-%m-%d")
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid date format. Use YYYY-MM-DD")

    df = load_report_data(date_str)
    if df is None:
        raise HTTPException(status_code=404, detail=f"No report found for date {date_str}")

    # Use store_filter if provided, otherwise use store
    filter_store = store_filter or store
    
    # Apply filters
    if filter_store and filter_store != "all":
        df = df[df["store_id"].apply(lambda x: match_store_id(x, filter_store))]
    if client_filter and client_filter != "all":
        df = df[df["client_id"] == client_filter]

    if df.empty:
        return {
            "date": date_str,
            "dialogs": [],
            "stores": [],
            "clients": [],
        }

    # Prepare dialog data
    dialogs = []
    for _, row in df.iterrows():
        start_time = row["dialog_start_at"]
        end_time = row["dialog_end_at"]
        session_ids_str = row["session_ids"] if pd.notna(row["session_ids"]) else ""
        session_ids = [s.strip() for s in session_ids_str.split(",") if s.strip()]

        dialogs.append({
            "client_id": row["client_id"],
            "store_id": row["store_id"],
            "seller_id": row["seller_id"],
            "start_time": start_time.strftime("%H:%M:%S") if hasattr(start_time, "strftime") else str(start_time),
            "end_time": end_time.strftime("%H:%M:%S") if hasattr(end_time, "strftime") else str(end_time),
            "duration_sec": row["dialog_duration_sec"],
            "session_ids": session_ids,
            "is_sale": row["is_sale"],
            "dialog_type": row["dialog_type"],
            "model_reasoning": row["model_reasoning"] if pd.notna(row["model_reasoning"]) else "",
            "recognition_text": row["recognition_text"] if pd.notna(row["recognition_text"]) else "",
        })

    # Get unique stores and clients from filtered data
    stores = df["store_id"].unique().tolist() if "store_id" in df.columns else []
    clients = df["client_id"].unique().tolist() if "client_id" in df.columns else []

    # Add manual dialogs for this date and store
    manual_dialogs = load_manual_dialogs()
    for md in manual_dialogs:
        if md.get("date") == date_str:
            md_store_id = md.get("store_id")
            if not filter_store or match_store_id(md_store_id, filter_store):
                dialogs.append({
                    "client_id": "Manual",
                    "store_id": md.get("store_id"),
                    "seller_id": md.get("seller_id", "—"),
                    "start_time": md.get("start_time"),
                    "end_time": md.get("end_time"),
                    "duration_sec": 0,
                    "session_ids": [],
                    "is_sale": md.get("result") == "Покупка",
                    "dialog_type": md.get("dialog_type"),
                    "model_reasoning": "Ручной диалог",
                    "recognition_text": "",
                    "is_manual": True,
                    "manual_id": md.get("id"),
                    "result": md.get("result"),
                })

    # Sort all dialogs by start_time
    dialogs.sort(key=lambda x: x.get("start_time", ""))

    return {
        "date": date_str,
        "dialogs": dialogs,
        "stores": sorted(stores),
        "clients": sorted(clients),
    }


@app.get("/api/audio/monitoring")
async def get_monitoring_status():
    """Get monitoring status for all stores (active/inactive based on last 10 minutes)"""
    try:
        import asyncpg
        
        all_stores = get_all_stores()
        ten_minutes_ago = datetime.now(timezone.utc) - timedelta(minutes=10)
        
        conn = await asyncpg.connect(
            host=os.getenv("POSTGRES_HOST", "localhost"),
            port=int(os.getenv("POSTGRES_PORT", "5432")),
            user=os.getenv("POSTGRES_USER", "speech"),
            password=os.getenv("POSTGRES_PASSWORD", "speech"),
            database=os.getenv("POSTGRES_DB", "speech_db"),
        )
        
        try:
            active_records = await conn.fetch(
                """
                SELECT
                    store_id,
                    MAX(created_at) AS last_audio_at,
                    (ARRAY_AGG(seller_id ORDER BY created_at DESC))[1] AS last_seller_id
                FROM transcripts
                WHERE created_at >= $1
                GROUP BY store_id
                """,
                ten_minutes_ago,
            )
            
            all_last_audio_records = await conn.fetch(
                """
                SELECT
                    store_id,
                    MAX(created_at) AS last_audio_at,
                    (ARRAY_AGG(seller_id ORDER BY created_at DESC))[1] AS last_seller_id
                FROM transcripts
                GROUP BY store_id
                """
            )
        finally:
            await conn.close()
        
        active_stores = {record["store_id"]: {"last_audio_at": record["last_audio_at"], "seller_id": record["last_seller_id"]} for record in active_records}
        all_last_audio = {record["store_id"]: {"last_audio_at": record["last_audio_at"], "seller_id": record["last_seller_id"]} for record in all_last_audio_records}
        
        result = []
        for store in all_stores:
            if store in active_stores:
                store_data = active_stores[store]
                result.append({
                    "store_id": store,
                    "store_name": store,
                    "active": True,
                    "last_audio_at": store_data["last_audio_at"].isoformat() if store_data["last_audio_at"] else None,
                    "seller_id": store_data["seller_id"],
                })
            else:
                store_data = all_last_audio.get(store, {})
                result.append({
                    "store_id": store,
                    "store_name": store,
                    "active": False,
                    "last_audio_at": store_data["last_audio_at"].isoformat() if store_data.get("last_audio_at") else None,
                    "seller_id": store_data.get("seller_id"),
                })
        
        return result
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get monitoring status: {str(e)}")


@app.get("/api/audio/boundaries")
def get_audio_boundaries(
    date: str = Query(..., description="Date (YYYY-MM-DD)"),
    store: str = Query(..., description="Store name"),
):
    """Get audio session boundaries for a store on a given date"""
    try:
        date_str = date.replace("-", "")
        s3_client = get_s3_client()
        all_sessions = list_sessions_for_store(s3_client, date_str, store)
        
        if not all_sessions:
            return {
                "has_audio": False,
                "min_seconds": None,
                "max_seconds": None,
                "sessions": []
            }
        
        # Get time boundaries
        times = []
        for session in all_sessions:
            seconds = get_session_time_seconds(session)
            if seconds is not None:
                times.append(seconds)
        
        if not times:
            return {
                "has_audio": False,
                "min_seconds": None,
                "max_seconds": None,
                "sessions": []
            }
        
        min_seconds = min(times)
        max_seconds = max(times)
        
        # Convert to HH:MM:SS format
        def seconds_to_time(secs):
            hours = secs // 3600
            minutes = (secs % 3600) // 60
            seconds = secs % 60
            return f"{hours:02d}:{minutes:02d}:{seconds:02d}"
        
        return {
            "has_audio": True,
            "min_seconds": min_seconds,
            "max_seconds": max_seconds,
            "min_time": seconds_to_time(min_seconds),
            "max_time": seconds_to_time(max_seconds),
            "sessions": all_sessions
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get audio boundaries: {str(e)}")


@app.get("/audio/download")
def download_audio(
    store: str = Query(..., description="Store name"),
    start_time: datetime = Query(..., description="Start time (ISO format)"),
    end_time: datetime = Query(..., description="End time (ISO format)"),
    session_ids: str = Query(None, description="Comma-separated session IDs (optional, takes precedence)"),
):
    if not store or not store.strip():
        raise HTTPException(status_code=400, detail="Store name is required")

    if start_time >= end_time:
        raise HTTPException(status_code=400, detail="start_time must be before end_time")

    date_str = start_time.strftime("%Y%m%d")
    start_seconds = start_time.hour * 3600 + start_time.minute * 60 + start_time.second
    end_seconds = end_time.hour * 3600 + end_time.minute * 60 + end_time.second

    s3_client = get_s3_client()

    # If session_ids provided, use them directly (takes precedence)
    if session_ids:
        filtered_sessions = [s.strip() for s in session_ids.split(",") if s.strip()]
        if not filtered_sessions:
            raise HTTPException(
                status_code=404,
                detail="No valid session IDs provided",
            )
    else:
        # Fallback to store name and time range search
        all_sessions = list_sessions_for_store(s3_client, date_str, store)

        filtered_sessions = []
        for session in all_sessions:
            session_start = get_session_time_seconds(session)
            if session_start is None:
                continue
            
            # Calculate session end time using duration from S3 chunks
            session_duration = get_session_duration_seconds(s3_client, session)
            session_end = session_start + session_duration
            
            # Include session if it overlaps with requested time range
            # Overlap condition: session_start < end_seconds AND session_end > start_seconds
            if session_start < end_seconds and session_end > start_seconds:
                filtered_sessions.append(session)

        if not filtered_sessions:
            raise HTTPException(
                status_code=404,
                detail=f"No audio sessions found for store '{store}' in time range {start_time.strftime('%H:%M:%S')} - {end_time.strftime('%H:%M:%S')}",
            )

    all_audio_data = []
    for session_id in filtered_sessions:
        audio_data = download_session_chunks(s3_client, session_id)
        if audio_data:
            all_audio_data.append(audio_data)

    if not all_audio_data:
        raise HTTPException(
            status_code=404,
            detail="No audio data available for the selected sessions",
        )

    audio_buffer = merge_audio_sessions(all_audio_data)
    audio_buffer.seek(0)

    safe_store = store.replace(" ", "_").replace("/", "_").replace("\\", "_")
    filename_ascii = ""
    for char in safe_store:
        if ord(char) < 128:
            filename_ascii += char
        else:
            filename_ascii += "_"
    filename = f"audio_{date_str}_{filename_ascii}_{start_time.strftime('%H-%M-%S')}_to_{end_time.strftime('%H-%M-%S')}.wav"

    return Response(
        content=audio_buffer.read(),
        media_type="audio/wav",
        headers={"Content-Disposition": f'inline; filename="{filename}"'},
    )


def _parse_session_ids_raw(raw):
    """Нормализация списка сессий: запятая-разделённая строка (GET/form)
    или массив строк (JSON body)."""
    if raw is None:
        return []
    if isinstance(raw, (list, tuple)):
        return [str(s).strip() for s in raw if str(s).strip()]
    return [s.strip() for s in str(raw).split(",") if s.strip()]


def _session_ids_raw_empty(raw) -> bool:
    if raw is None:
        return True
    if isinstance(raw, (list, tuple)):
        return len(raw) == 0
    return str(raw).strip() == ""


@app.post("/api/audio/download-by-dialog")
async def download_audio_by_dialog(request: Request):
    """Download audio for a specific dialog by session IDs or store/time range.

    Тело запроса — JSON:
        {"date_str": "2026-11-22",
         "session_ids": ["<id1>", "<id2>", ...]   # или строка через запятую
         # либо для ручного диалога:
         "store": "...", "start_time": "HH:MM:SS", "end_time": "HH:MM:SS"}

    Для совместимости принимается и form data
    (application/x-www-form-urlencoded / multipart/form-data, session_ids —
    строка через запятую). Большие списки идентификаторов передаются ТОЛЬКО в
    теле запроса, никогда не в URL: GET /audio/download остаётся для коротких
    запросов (store+time, короткие списки session_ids).
    """
    data = {}
    body = await request.body()
    if body:
        try:
            parsed = json.loads(body.decode("utf-8"))
            if isinstance(parsed, dict):
                data = parsed
        except (ValueError, UnicodeDecodeError):
            try:
                form = await request.form()
            except Exception:
                raise HTTPException(
                    status_code=400,
                    detail="Unreadable request body: expected JSON or form data",
                )
            data = {k: form.get(k) for k in ("date_str", "session_ids", "store", "start_time", "end_time")}

    date_str = data.get("date_str")
    if not date_str or not str(date_str).strip():
        raise HTTPException(status_code=400, detail="date_str is required")
    date_str = str(date_str).strip()
    session_ids_raw = data.get("session_ids")
    store = str(data.get("store")).strip() if data.get("store") else ""
    start_time = str(data.get("start_time")).strip() if data.get("start_time") else ""
    end_time = str(data.get("end_time")).strip() if data.get("end_time") else ""

    # Parse date
    try:
        date_obj = datetime.strptime(date_str, "%Y-%m-%d")
        date_str_s3 = date_obj.strftime("%Y%m%d")
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid date format. Use YYYY-MM-DD")

    # Тяжёлая часть (S3 LIST/GET чанков + merge WAV) — блокирующий код.
    # Работает в threadpool, чтобы НЕ замораживать event loop uvicorn
    # (раньше endpoint был `def` — FastAPI сам гонял его в пуле потоков).
    return await run_in_threadpool(
        _download_audio_by_dialog_impl,
        date_str, date_str_s3, session_ids_raw, store, start_time, end_time,
    )


def _download_audio_by_dialog_impl(
    date_str: str,
    date_str_s3: str,
    session_ids_raw,
    store: str,
    start_time: str,
    end_time: str,
):
    """Тяжёлая синхронная часть /api/audio/download-by-dialog:
    S3 LIST/GET чанков сессий + merge WAV. Вызывается через
    run_in_threadpool из async-обёртки."""
    s3_client = get_s3_client()

    # If session_ids provided, use them directly
    if not _session_ids_raw_empty(session_ids_raw):
        session_list = _parse_session_ids_raw(session_ids_raw)
        if not session_list:
            raise HTTPException(status_code=400, detail="No valid session IDs provided")

        # Download and merge audio for all sessions.
        # Т3/Т5: состав и порядок сессий задаёт единый аудиоманифест
        # (session_ids из отчёта) — здесь скачиваем РОВНО эти сессии
        # в данном порядке, без догадок. Неполные данные не скрываем:
        # отсутствующие/пустые сессии перечисляем в заголовках ответа.
        all_audio_data = []
        present_sessions = []
        missing_sessions = []
        expected_total_sec = 0.0
        for session_id in session_list:
            # FAST-проверка наличия чанков (LIST only, без скачивания)
            expected_total_sec += get_session_duration_seconds(s3_client, session_id)
            try:
                audio_data = download_session_chunks(s3_client, session_id)
            except Exception:
                audio_data = b""
            if audio_data:
                all_audio_data.append(audio_data)
                present_sessions.append(session_id)
            else:
                missing_sessions.append(session_id)

        if not all_audio_data:
            raise HTTPException(
                status_code=404,
                detail="No audio data available for the selected sessions",
            )

        audio_buffer = merge_audio_sessions(all_audio_data)
        size = audio_buffer.seek(0, 2)  # размер итогового WAV (bytes)
        audio_buffer.seek(0)
        # Измеренная длительность воспроизводимого аудио = PCM / sample rate.
        # Это то, что сравнивается с dialog_duration_sec отчёта (T2).
        measured_sec = (size - 44) / 2 / 16000

        safe_date = date_str.replace("-", "")
        filename = f"audio_{safe_date}_dialog.wav"

        headers = {
            "Content-Disposition": f'inline; filename="{filename}"',
            "X-Audio-Duration-Seconds": f"{measured_sec:.3f}",
            "X-Audio-Expected-Duration-Seconds": f"{expected_total_sec:.3f}",
            "X-Audio-Sessions-Total": str(len(session_list)),
            "X-Audio-Sessions-Played": str(len(present_sessions)),
            "X-Audio-Integrity": (
                "OK" if not missing_sessions
                else f"INCOMPLETE:missing={len(missing_sessions)}"
            ),
        }
        if missing_sessions:
            headers["X-Audio-Missing-Sessions"] = ",".join(missing_sessions)
            print(
                f"WARNING: download-by-dialog: неполное аудио: "
                f"missing sessions: {missing_sessions}",
                flush=True,
            )

        return Response(
            content=audio_buffer.read(),
            media_type="audio/wav",
            headers=headers,
        )
    
    # Otherwise use store and time range (for manual dialogs)
    if not store or not start_time or not end_time:
        raise HTTPException(
            status_code=400,
            detail="Either session_ids or (store + start_time + end_time) must be provided"
        )
    
    # Parse time range
    try:
        start_dt = datetime.strptime(f"{date_str}T{start_time}", "%Y-%m-%dT%H:%M:%S")
        end_dt = datetime.strptime(f"{date_str}T{end_time}", "%Y-%m-%dT%H:%M:%S")
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid time format. Use HH:MM:SS")
    
    if start_dt >= end_dt:
        raise HTTPException(status_code=400, detail="start_time must be before end_time")
    
    start_seconds = start_dt.hour * 3600 + start_dt.minute * 60 + start_dt.second
    end_seconds = end_dt.hour * 3600 + end_dt.minute * 60 + end_dt.second
    
    # Get sessions for store
    all_sessions = list_sessions_for_store(s3_client, date_str_s3, store)
    
    filtered_sessions = []
    for session in all_sessions:
        session_seconds = get_session_time_seconds(session)
        if session_seconds is None:
            continue
        
        # Та же overlap-логика, что в /audio/download: включаем сессию,
        # если она пересекает выбранный интервал (в т.ч. если сессия
        # началась до интервала, но продолжается в нём)
        session_duration = get_session_duration_seconds(s3_client, session)
        session_end = session_seconds + session_duration
        if session_seconds < end_seconds and session_end > start_seconds:
            filtered_sessions.append(session)
    
    if not filtered_sessions:
        raise HTTPException(
            status_code=404,
            detail=f"No audio sessions found for store '{store}' in time range {start_time} - {end_time}",
        )
    
    # Download and merge audio
    all_audio_data = []
    for session_id in filtered_sessions:
        audio_data = download_session_chunks(s3_client, session_id)
        if audio_data:
            all_audio_data.append(audio_data)
    
    if not all_audio_data:
        raise HTTPException(
            status_code=404,
            detail="No audio data available for the selected sessions",
        )
    
    audio_buffer = merge_audio_sessions(all_audio_data)
    audio_buffer.seek(0)
    
    safe_store = store.replace(" ", "_").replace("/", "_").replace("\\", "_")
    filename_ascii = ""
    for char in safe_store:
        if ord(char) < 128:
            filename_ascii += char
        else:
            filename_ascii += "_"
    filename = f"audio_{date_str_s3}_{filename_ascii}_{start_time.replace(':','-')}_to_{end_time.replace(':','-')}.wav"
    
    return Response(
        content=audio_buffer.read(),
        media_type="audio/wav",
        headers={"Content-Disposition": f'inline; filename="{filename}"'},
    )


@app.get("/api/reports/{date}/audio-integrity")
def get_report_audio_integrity(date: str):
    """Gate ручной проверки/релиза по диалогам отчёта (T5/T6).

    Читает final-отчёт за дату. Для каждого диалога возвращает
    ``recording_integrity_status`` и готовность к ручной проверке:

    * ``RELEASE_READY`` — целостность пройдена, разрывов нет;
    * ``RELEASE_READY_POWER_NOTE`` — пройдена, есть ПОДТВЕРЖДЁННЫЙ разрыв
      записи (отключение питания/оборудования): НЕ блокируется, но обязан
      быть виден в диагностике;
    * ``RELEASE_BLOCKED_PENDING`` — аудиоманифест не строился (нет S3);
    * ``RELEASE_BLOCKED_INTEGRITY`` — целостность FAILED.

    Для старых отчётов без колонки ``recording_integrity_status``
    статус считается ``AUDIO_INTEGRITY_PENDING`` — молча отпускать нельзя.
    """
    try:
        from stats_service.audio_manifest import IntegrityStatus, release_gate
    except ImportError:  # запуск из каталога stats_service
        from audio_manifest import IntegrityStatus, release_gate

    df = load_report_data(date)
    if df is None:
        raise HTTPException(status_code=404, detail=f"Report for {date} not found")

    have_integrity = "recording_integrity_status" in df.columns
    rows = []
    for _, r in df.iterrows():
        integrity = (
            str(r["recording_integrity_status"])
            if have_integrity and pd.notna(r.get("recording_integrity_status"))
            else IntegrityStatus.PENDING
        )
        gap_reason = (
            str(r["recording_gap_reason"])
            if "recording_gap_reason" in df.columns and pd.notna(r.get("recording_gap_reason"))
            else "NONE"
        )
        row = {
            "store_id": _cell(r.get("store_id")),
            "client_id": _cell(r.get("client_id")),
            "dialog_start_at": _cell(r.get("dialog_start_at")),
            "dialog_end_at": _cell(r.get("dialog_end_at")),
            "dialog_duration_sec": _num(r.get("dialog_duration_sec")),
            "timeline_span_sec": _num(r.get("timeline_span_sec")) if "timeline_span_sec" in df.columns else None,
            "audio_session_count": _num(r.get("audio_session_count")) if "audio_session_count" in df.columns else None,
            "recording_gap_duration_sec": _num(r.get("recording_gap_duration_sec")) if "recording_gap_duration_sec" in df.columns else None,
            "recording_gap_reason": gap_reason,
            "recording_integrity_status": integrity,
            "manual_release_status": release_gate(integrity, gap_reason),
        }
        rows.append(row)

    blocked = sum(1 for x in rows if x["manual_release_status"].startswith("RELEASE_BLOCKED"))
    return {
        "date": date,
        "n_dialogs": len(rows),
        "blocked_for_manual_release": blocked,
        "rows": rows,
    }


def _cell(v):
    if v is None:
        return None
    try:
        if pd.isna(v):
            return None
    except (TypeError, ValueError):
        pass
    if hasattr(v, "isoformat"):
        return v.isoformat()
    return str(v)


def _num(v):
    try:
        if v is None or pd.isna(v):
            return None
        return round(float(v), 3)
    except (TypeError, ValueError):
        return None