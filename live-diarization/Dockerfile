# live-diarization — always-on (24/7) Kafka-driven Daily Diarization service.
#
# Обязательный контур (ТЗ):
#   Kafka (audio_events, audio_chunk_saved — «новая запись в S3») ->
#   VAD-сессия -> S3 (audio-sessions, read-only) ->
#   Parakeet Ultra (ASR, интервал ASR_INTERVAL_SECONDS) +
#   Nemotron (диаризация, блоки DIARIZATION_INTERVAL_SECONDS;
#   2026-12-12: ОДИН накопительный поток на ВСЕ магазины, DIARIZATION_WORKERS
#   УБРАН; 4 инстанса GPU1 (1+3: P+N+N+N, sequence_batching) — блоки
#   пиннятся к инстансу, sequence-batching headers обязательны) ->
#   СОБСТВЕННАЯ PostgreSQL (live_dd, схема live) ->
#   Viewer-совместимые daily JSON (DIARIZATION_REPORTS_DIR).
#
# Периодическая S3-ревизия (S3_RECONCILE_INTERVAL_SECONDS) — источник
# правды: восстановление пропущенных Kafka-событий, авто-детект новых
# магазинов, обработка существующих записей при старте.
#
# Только CPU-процессы. Модели — 4 независимых Triton на GPU1 (HTTP binary;
# services nemotron-triton-1..4 production docker-compose.yml (с 2026-12-13;
# ранее benchmark/nemotron_3replicas_2026-12-11, проект nemotron3);
# LIVE_PARAKEET_HTTP + LIVE_NEMOTRON_ENDPOINTS), без нового Triton/контейнеров/
# копий моделей. Закрепление магазинов — config/live_diarization/
# store_assignment.yaml (гейт старта).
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
