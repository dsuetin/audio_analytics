"""daily_diarization — постоянный 24/7-сервис дневной диаризации БЕЗ фильтра.

ВАРИАНТ original_no_filter (проверенный, exp_stage1.run_nofilter /
exp_stage1.full_day, 2026-12-01):

  S3 `audio-sessions` (исходный звук, read-only) -> discovery всех магазинов
  -> непрерывные сессии (разрыв СТРОГО > 5 s по timestamp из ID VAD-сессий)
  -> часовые блоки (<= 3600000 ms, целые сессии, без тишины)
  -> ДВЕ НЕЗАВИСИМЫЕ транзакционные очереди (Parakeet 60-s минуты /
     Nemotron 60-min блоки, stateful, 60-s запросы, финализация is_last)
  -> merge (align_words на блоках, speaker-смещение внутри сессии)
  -> day-finalize (30 мин тишины S3, не календарное время) -> daily JSON
     (reports/diarization_daily/<store31>/<date>.json + S3-копия).

Один процесс = один жизненный цикл (discovery + 2 воркера + merge +
day-finalizer + health). Единая БД результатов `daily_dd_nofilter`
(состояние + результаты обеих моделей + очереди + метаданные).
БЕЗ Kafka, БЕЗ SE-AGCNet, БЕЗ MossFormer2, БЕЗ fallback на обработанное
аудио. Reuse-проверка identity ДО inference: сохранённые валидные
результаты НЕ пере-инференсируются (по модели независимо).

Точки входа:
  daily_diarization.main — сервис (autonomous 24/7 или one-shot бэкилл
                           DD_ONE_SHOT + DD_TARGET_DATE [+ DD_TARGET_STORE]).
"""

__version__ = "2.1"
