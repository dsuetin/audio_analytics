# offline_analysis_with_diarization
#
# Изолированная параллельная реализация offline analysis с диаризацией:
# вход — daily-JSON (diarization_daily/v1), а не Excel.
#
# ПРАВИЛА (зафиксировано 2026-12-07):
# - Каталог полностью автономный: свои config, LLM-клиент, адаптер, промпты,
#   пайплайн, отчёты и тесты. Не импортирует offline_analysis/ и stats_service/.
# - Экспериментальные результаты — только в offline_analysis_with_diarization/output/.
# - speaker_id — вспомогательная информация: 0/«неопределен» = снижение
#   уверенности, не запрет и не автоматический клиент; смена/совпадение ID
#   не доказывает смену/тождество человека.
# - Английские фрагменты — не шум автоматически.
#
# Рабочий документ: docs/offline_analysis_with_diarization/WORK_PROGRESS.md
