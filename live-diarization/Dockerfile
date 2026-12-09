# live-diarization — always-on (24/7) Kafka-driven Daily Diarization service.
#
# Обязательный контур (ТЗ):
#   Kafka (audio_events, audio_chunk_saved — «новая запись в S3») ->
#   VAD-сессия -> S3 (audio-sessions, read-only) ->
#   Parakeet Ultra (ASR, интервал ASR_INTERVAL_SECONDS) +
#   Nemotron (диаризация, блоки DIARIZATION_INTERVAL_SECONDS,
#   DIARIZATION_WORKERS параллельных воркеров, изоляция per store+date) ->
#   СОБСТВЕННАЯ PostgreSQL (live_dd, схема live) ->
#   Viewer-совместимые daily JSON (DIARIZATION_REPORTS_DIR).
#
# Периодическая S3-ревизия (S3_RECONCILE_INTERVAL_SECONDS) — источник
# правды: восстановление пропущенных Kafka-событий, авто-детект новых
# магазинов, обработка существующих записей при старте.
#
# Только CPU-процессы. Модели — существующий triton-audio-ai (HTTP binary),
# без нового Triton/контейнеров/копий моделей.
#
# Код подключается bind-маунтом ./live-diarization:/app (основной
# docker-compose.yml) — правка Python без пересборки. COPY ниже — фолбэк.
FROM python:3.12-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

CMD ["python3", "-m", "live_dd.main"]
