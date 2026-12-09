"""live_dd — always-on Kafka-driven Daily Diarization service.

Контур: Kafka (audio_events, audio_chunk_saved) -> VAD-сессия ->
S3 (audio-sessions, read-only) -> Parakeet Ultra + Nemotron
(triton-audio-ai) -> собственная PG (live_dd, схема live) ->
Viewer-совместимые daily JSON.

S3-ревизия (S3_RECONCILE_INTERVAL_SECONDS) — источник правды:
восстановление пропущенных Kafka-событий, авто-детект магазинов,
обработка существующих записей при старте.

Документация: docs/diarization_service/LIVE_DIARIZATION_SERVICE.md
"""

__version__ = "1.0.0"
