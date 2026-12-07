# daily-diarization — постоянный 24/7 сервис audio_analytics.
#
# ВАРИАНТ original_no_filter (2.0): диаризация ТОЛЬКО из исходного S3
# (audio-sessions) — без SE-AGCNet/MossFormer2/фильтрованных промежуточных
# данных и без Kafka. Один процесс = один жизненный цикл:
#   S3-дискривер (все магазины) -> planner (сессии/блоки/минуты в PG) ->
#   ДВЕ НЕЗАВИСИМЫЕ транзакционные очереди (q_asr, q_nemotron) ->
#   Parakeet/Nemotron по Triton HTTP -> merge (align_words) ->
#   day-finalize (30 мин тишины) -> daily JSON.
#
# Только CPU-процессы (S3/PG + HTTP-клиенты моделей). Весь GPU-инференс —
# на сервисе triton-audio-ai (существующий образ triton-audio-ai-stack:1.0,
# 4 модели; используются parakeet_ultra и nemotron_diarization).
#
# Код подключается в контейнер bind-маунтом ./daily-diarization:/app
# (основной docker-compose.yml) — просмотр/правка/отладка Python без
# пересборки. COPY ниже — только фолбэк для сборки без маунта.
FROM python:3.12-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY daily_diarization ./daily_diarization

# spool (исходные WAV-чанки + pcm.wav сессий) — compose-том dd_spool;
# /reports — daily JSON (bind-маунт reports/diarization_daily);
# /dd_metrics — метрики jsonl.
ENV DD_SPOOL_DIR=/spool
RUN mkdir -p /spool /dd_metrics /reports

# health/API — 8027 (8024 занят стендом exp_ctrl_stand)
EXPOSE 8027

CMD ["python3", "-m", "daily_diarization.main"]
