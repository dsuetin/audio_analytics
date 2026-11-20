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

from fastapi import FastAPI, HTTPException, Query, Form
from fastapi.responses import FileResponse, HTMLResponse, Response
from stats_service.stores import get_all_stores, match_store_id, normalize_store_id, get_full_store

app = FastAPI(title="Stats Service")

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
    
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=date_prefix):
        if "Contents" in page:
            for obj in page["Contents"]:
                key = obj["Key"]
                parts = key.split("/")
                if len(parts) >= 2:
                    session = parts[1]
                    # Extract store_id from session_id
                    session_store_id = extract_store_id_from_session(session)
                    if session_store_id and match_store_id(session_store_id, full_store_name):
                        if session not in sessions:
                            sessions.append(session)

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
    """Get session duration in seconds by counting samples from S3 chunks.
    
    Returns duration in seconds or 0.0 if unable to calculate.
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

    if not chunk_files:
        return 0.0
    
    chunk_files.sort(key=lambda x: int(os.path.splitext(x[0])[0]))
    total_samples = 0
    sample_rate = 16000

    for filename, chunk_key in chunk_files:
        try:
            obj = s3_client.get_object(Bucket=S3_BUCKET, Key=chunk_key)
            chunk_data = obj["Body"].read()
            
            with io.BytesIO(chunk_data) as bio, wave.open(bio, "rb") as wf:
                total_samples += wf.getnframes()
                sample_rate = wf.getframerate()
        except Exception:
            pass

    return total_samples / sample_rate if sample_rate > 0 else 0.0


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
</style>
</head>
<body>
  <main class="card">
    <h1>Отчёт за день</h1>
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
      <h1>Аудио по отчётам</h1>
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
                 <div id="audio-preview-container" style="display:none;margin-top:8px;">
                   <audio id="audio-preview" controls></audio>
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

  function showError(message) {
    console.log('[SHOWERROR] Вызов showError с сообщением:', message);
    console.log('[SHOWERROR] alertBox:', alertBox);
    console.log('[SHOWERROR] alertBox === null:', alertBox === null);
    if (!alertBox) {
      console.error('[SHOWERROR] alertBox не найден! Создаю элемент.');
      alertBox = document.getElementById("alert");
      if (!alertBox) {
        console.error('[SHOWERROR] alertBox всё ещё null!');
        alert('ОШИБКА: alertBox не найден');
        return;
      }
    }
    alertBox.textContent = message;
    alertBox.style.display = 'block';
    alertBox.style.visibility = 'visible';
    alertBox.style.opacity = '1';
    alertBox.classList.add("visible");
    console.log('[SHOWERROR] Уведомление показано. alertBox.style.display:', alertBox.style.display);
    alert(message);
  }

  function hideError() {
    if (alertBox) {
      alertBox.classList.remove("visible");
    }
  }

  window.showError = showError;

  function formatDuration(seconds) {
    var mins = Math.floor(seconds / 60);
    var secs = Math.floor(seconds % 60);
    return mins.toString().padStart(2, "0") + ":" + secs.toString().padStart(2, "0");
  }

  function renderTable(dialogs) {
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
             '<td><div class="audio-controls" data-dialog-id="' + escapeHtml(dateStr + '-' + d.store_id + '-' + d.start_time + '-' + d.end_time) + '" data-date="' + escapeHtml(dateStr) + '" data-store="' + escapeHtml(d.store_id) + '" data-start="' + escapeHtml(d.start_time) + '" data-end="' + escapeHtml(d.end_time) + '"><button class="btn btn-playpause">▶ Play</button><div class="audio-progress"><span class="progress-time">00:00</span><input type="range" class="progress-slider" min="0" max="100" value="0"><span class="progress-duration">00:00</span></div></div></td>' +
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
                '<td><div class="audio-controls" data-dialog-id="' + escapeHtml(dateStr + '-' + d.store_id + '-' + d.start_time + '-' + d.end_time) + '" data-date="' + escapeHtml(dateStr) + '" data-session-ids="' + escapeHtml(d.session_ids.join(",")) + '" data-store="' + escapeHtml(d.session_ids.length > 0 ? d.session_ids[0].split('-')[2] : d.store_id) + '" data-start="' + escapeHtml(d.start_time) + '" data-end="' + escapeHtml(d.end_time) + '"><button class="btn btn-playpause">▶ Play</button><div class="audio-progress"><span class="progress-time">00:00</span><input type="range" class="progress-slider" min="0" max="100" value="0"><span class="progress-duration">00:00</span></div></div></td>' +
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
      var currentState = 'idle';
      var currentRequestId = null;
      var currentDialogId = null;
      var isLoading = false;
      var audioCache = {};  // dialogId -> { audio, url, duration }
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
      
        function play(dialogId, audioData) {
         // Сброс счётчика при смене диалога
         if (currentDialogId !== dialogId) {
           retryCount = 0;
         }
         
         // If already loading this dialog, do nothing
         if (isLoading && currentDialogId === dialogId) {
           return;
         }
         
         // If already playing or paused this dialog, just resume/toggle
         if ((currentState === 'playing' || currentState === 'paused') && currentDialogId === dialogId) {
           if (currentState === 'playing') {
             pause();
           } else {
             resume();
           }
           return;
         }
         
          // Check cache first
          if (audioCache[dialogId] && audioCache[dialogId].audio) {
            if (audio) {
              audio.pause();
            }
            audio = audioCache[dialogId].audio;
            currentDialogId = dialogId;
            currentState = 'ready';
            isLoading = false;
            retryCount = 0;
            audio.play().catch(function(err) {
              currentState = 'error';
              window.showError('Ошибка воспроизведения: ' + err.message);
            });
            return;
          }
         
         // Stop current audio if playing something else
         if (audio) {
           audio.pause();
         }
         
         currentRequestId = Date.now() + '-' + Math.random();
         currentDialogId = dialogId;
         isLoading = true;
         currentState = 'loading';
         retryCount = 0;
         console.log('[AUDIO] Начинаю загрузку аудио (POST)');
         
         var loadTimeout = setTimeout(function() {
           if (currentDialogId === dialogId && currentState === 'loading') {
             console.error('[AUDIO] Таймаут загрузки (>30s)');
             isLoading = false;
             currentState = 'error';
             if (audio) {
               audio.pause();
               audio = null;
             }
           }
         }, 30000);
         
         var clearLoadTimeout = function() {
           if (loadTimeout) {
             clearTimeout(loadTimeout);
             loadTimeout = null;
           }
         };
         
          // POST запрос для загрузки аудио
          var formData = new FormData();
          formData.append('date_str', audioData.date);
          
          if (audioData.sessionIds && audioData.sessionIds.trim() !== '') {
            formData.append('session_ids', audioData.sessionIds);
            console.log('[AUDIO] POST с session_ids:', audioData.sessionIds);
          } else {
            formData.append('store', audioData.store);
            formData.append('start_time', audioData.start);
            formData.append('end_time', audioData.end);
            console.log('[AUDIO] POST с store/time:', audioData.store, audioData.start, audioData.end);
          }
          
          fetch('/api/audio/download-by-dialog', {
            method: 'POST',
            body: formData
          })
          .then(function(response) {
            clearLoadTimeout();
            
            if (!response.ok) {
              if (response.status === 404) {
                return response.text().then(function(errorText) {
                  try {
                    var errorData = JSON.parse(errorText);
                    var errorMsg = errorData.detail || errorText;
                    
                    if (errorMsg && errorMsg.includes('No audio sessions found')) {
                      console.log('[AUDIO] Аудиофайлы не найдены:', errorMsg);
                      isLoading = false;
                      currentState = 'idle';
                      retryCount = 0;
                      window.showError('За выбранный период аудиозаписи отсутствуют');
                      return;
                    }
                  } catch (e) {
                    console.error('[AUDIO] Ошибка парсинга ответа 404:', e);
                  }
                });
              }
              throw new Error('Download failed: ' + response.status);
            }
            return response.blob();
          })
           .then(function(blob) {
             if (!blob) return;
             console.log('[AUDIO] Blob size:', blob.size);
             var audioUrl = window.URL.createObjectURL(blob);
             console.log('[AUDIO] Creating Audio element');
             audio = new Audio(audioUrl);
             console.log('[AUDIO] Audio element created:', audio !== null);
            
            audio.onloadstart = function() {
              isLoading = true;
              currentState = 'loading';
              console.log('[AUDIO] Загрузка началась');
            };
            
            audio.onloadedmetadata = function() {
              console.log('[AUDIO] Метаданные загружены, duration: ' + audio.duration);
              if (currentDialogId === dialogId && currentState === 'loading') {
                isLoading = false;
                currentState = 'ready';
                retryCount = 0;
                audioCache[dialogId] = { audio: audio, duration: audio.duration };
                audio.play().catch(function(err) {
                  if (currentDialogId === dialogId) {
                    currentState = 'error';
                    window.showError('Ошибка воспроизведения: ' + err.message);
                  }
                });
              }
            };
            
            audio.oncanplay = function() {
              if (currentState === 'loading') {
                isLoading = false;
                currentState = 'ready';
                retryCount = 0;
                audioCache[dialogId] = { audio: audio, duration: audio.duration };
                if (currentDialogId === dialogId) {
                  audio.play().catch(function(err) {
                    if (currentDialogId === dialogId) {
                      currentState = 'error';
                      window.showError('Ошибка воспроизведения: ' + err.message);
                    }
                  });
                }
              }
            };
            
            audio.onprogress = function() {
              if (audio.buffered.length > 0 && audio.duration > 0) {
                console.log('[AUDIO] Прогресс: ' + Math.round(audio.buffered.end(0) / audio.duration * 100) + '%');
              }
            };
            
            audio.onplaying = function() {
              currentState = 'playing';
              console.log('[AUDIO] Воспроизведение началось');
            };
            
            audio.onpause = function() {
              currentState = 'paused';
            };
            
            audio.onended = function() {
              audio.currentTime = 0;
              currentState = 'idle';
            };
            
            audio.onerror = function() {
              console.error('[AUDIO] Ошибка: ' + (audio.error ? audio.error.message : 'unknown'));
              clearLoadTimeout();
              if (retryCount < MAX_RETRIES && currentDialogId === dialogId) {
                retryCount++;
                console.log('[AUDIO] Повтор через 2s (' + retryCount + '/' + MAX_RETRIES + ')');
                setTimeout(function() {
                  play(dialogId, audioData);
                }, RETRY_DELAY);
              } else {
                isLoading = false;
                currentState = 'error';
                if (audio) {
                  audio.pause();
                  audio = null;
                }
                window.showError('Ошибка воспроизведения аудио');
              }
            };
          })
            .catch(function(err) {
              console.error('[AUDIO] Ошибка загрузки: ' + err.message);
              clearLoadTimeout();
              isLoading = false;
              currentState = 'error';
              retryCount = 0;
              window.showError('Ошибка загрузки аудио: ' + err.message);
            });
        
        audio.onplaying = function() {
          currentState = 'playing';
          console.log('[AUDIO] Воспроизведение началось');
        };
        
        audio.onpause = function() {
          currentState = 'paused';
        };
        
        audio.onended = function() {
          audio.currentTime = 0;
          currentState = 'idle';
          // Keep audio in cache, don't nullify
        };
        
        audio.onerror = function() {
          console.error('[AUDIO] Ошибка загрузки аудио: ' + (audio.error ? audio.error.message : 'unknown'));
          clearLoadTimeout();
          
          // Если есть ещё попытки - пробуем снова
          if (retryCount < MAX_RETRIES && currentDialogId === dialogId) {
            retryCount++;
            console.log('[AUDIO] Повторная попытка через ' + (RETRY_DELAY / 1000) + 's (' + retryCount + '/' + MAX_RETRIES + ')');
            
            // Показать что идёт повторная попытка
            isLoading = true;
            currentState = 'loading';
            
            setTimeout(function() {
              // Перезагрузить аудио
              audio = null;
              play(dialogId, url);
            }, RETRY_DELAY);
          } else {
            // Больше нет попыток
            isLoading = false;
            currentState = 'error';
            retryCount = 0;  // Сброс счётчика
            
            // Remove from cache on error
            if (audioCache[dialogId]) {
              delete audioCache[dialogId];
            }
            
            if (currentDialogId === dialogId) {
              console.error('[AUDIO] Не удалось загрузить аудио после ' + MAX_RETRIES + ' попыток');
              window.showError('Не удалось загрузить аудио. Проверьте подключение к интернету.');
            }
          }
        };
      }
      
      function pause() {
        if (audio && currentState === 'playing') {
          audio.pause();
          currentState = 'paused';
        }
      }
      
        function resume() {
         if (audio && currentState === 'paused') {
           audio.play().catch(function(err) {
             currentState = 'error';
             window.showError('Ошибка воспроизведения: ' + err.message);
           });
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
        isCurrentDialog: isCurrentDialog,
        getCurrentDialogId: getCurrentDialogId,
        getDuration: getDuration,
        getCurrentTime: getCurrentTime,
        setCurrentTime: setCurrentTime
      };
     })();
    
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
        
        if (dialogId === activeDialogId) {
          // This is the active dialog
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
        audioPreview.src = '';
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

  function playAudioPreview(dateStr, storeId, startTime, endTime) {
    var previewBtn = document.getElementById('modal-preview');
    var previewContainer = document.getElementById('audio-preview-container');
    var modalError = document.getElementById('modal-error');
    
    if (previewBtn.disabled) return;
    
    // Clear any previous error
    modalError.classList.remove('active');
    modalError.textContent = '';
    
    // Clear previous preview
    if (audioPreview) {
      audioPreview.pause();
      audioPreview.src = '';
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
        return response.blob();
      })
      .then(function(blob) {
        var audioUrl = URL.createObjectURL(blob);
        audioPreview = document.getElementById('audio-preview');
        audioPreview.src = audioUrl;
        audioPreview.load();
        audioPreview.play().catch(function(err) {
          console.error('Playback error:', err);
        });
        previewContainer.classList.add('active');
        previewBtn.disabled = false;
        previewBtn.textContent = '▶ Прослушать';
      })
      .catch(function(err) {
        console.error('Preview error:', err);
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
      // Отменяем pending запрос
      if (window.AudioController.abortController) {
        window.AudioController.abortController.abort();
        window.AudioController.abortController = null;
      }
      
      // Останавливаем все аудио из кэша
      for (var cachedDialogId in window.AudioController.audioCache || {}) {
        var cachedAudio = window.AudioController.audioCache[cachedDialogId].audio;
        if (cachedAudio) {
          try {
            cachedAudio.pause();
            cachedAudio.currentTime = 0;
          } catch(e) {}
        }
      }
      
      // Останавливаем текущее аудио
      if (window.AudioController.audio) {
        try {
          window.AudioController.audio.pause();
          window.AudioController.audio.src = '';
        } catch(e) {}
      }
      
      // Очищаем кэш и состояние
      window.AudioController.audioCache = {};
      window.AudioController.currentDialogId = null;
      window.AudioController.currentState = 'idle';
      window.AudioController.isLoading = false;
      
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


@app.post("/api/audio/download-by-dialog")
def download_audio_by_dialog(
    date_str: str = Form(..., description="Date in YYYY-MM-DD format"),
    session_ids: str = Form(None, description="Comma-separated session IDs (optional)"),
    store: str = Form(None, description="Store name (required if session_ids not provided)"),
    start_time: str = Form(None, description="Start time HH:MM:SS (required if session_ids not provided)"),
    end_time: str = Form(None, description="End time HH:MM:SS (required if session_ids not provided)"),
):
    """Download audio for a specific dialog by session IDs or store/time range"""
    s3_client = get_s3_client()
    
    # Parse date
    try:
        date_obj = datetime.strptime(date_str, "%Y-%m-%d")
        date_str_s3 = date_obj.strftime("%Y%m%d")
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid date format. Use YYYY-MM-DD")
    
    # If session_ids provided, use them directly
    if session_ids and session_ids.strip():
        session_list = [s.strip() for s in session_ids.split(",") if s.strip()]
        if not session_list:
            raise HTTPException(status_code=400, detail="No valid session IDs provided")
        
        # Download and merge audio for all sessions
        all_audio_data = []
        for session_id in session_list:
            try:
                audio_data = download_session_chunks(s3_client, session_id)
                if audio_data:
                    all_audio_data.append(audio_data)
            except Exception:
                continue
        
        if not all_audio_data:
            raise HTTPException(
                status_code=404,
                detail="No audio data available for the selected sessions",
            )
        
        audio_buffer = merge_audio_sessions(all_audio_data)
        audio_buffer.seek(0)
        
        safe_date = date_str.replace("-", "")
        filename = f"audio_{safe_date}_dialog.wav"
        
        return Response(
            content=audio_buffer.read(),
            media_type="audio/wav",
            headers={"Content-Disposition": f'inline; filename="{filename}"'},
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
        if session_seconds is not None and start_seconds <= session_seconds < end_seconds:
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