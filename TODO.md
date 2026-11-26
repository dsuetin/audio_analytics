# TODO — Audio Analytics

Актуальный статус: см. `CURRENT_STATUS.md`. Правила и **главный критерий качества (GT)** — `AGENTS.md`.
Формат: `[ ]` активная, `[x] DONE` — выполнена (оставляем для истории).

> Приоритет задаёт главный критерий: **GT = источник оценки качества; особенно recall реальных покупок**.
> Количество диалогов / coverage / «разумный отчёт» — НЕ метрики качества (см. `AGENTS.md`).

## P0 (критичные — качество клиентских миссий с покупкой)

- [x] **Новый Speaker Embedder (autometrics_tts) в Triton на GPU 1 — DONE (миграция завершена 2026-11-25).**
     Аудит (read-only) завершён: модель = **ECAPA-TDNN (256-dim) на WavLM-Large**
     (`autometrics_tts/models/speaker_similarity/`, 16k mono, `F.cosine_similarity`);
     GPU1 UUID `GPU-f56e8753-…` подтверждён, 7148 MiB free; GPU0 (1078 MiB free) запрещён;
     общий Triton speech-segmentation — на GPU 0, НЕ затрагивается. План: отдельный
     Triton-контейнер `server_triton-embedder-wavlm` на GPU 1 (образ `vad_server:latest`,
     python backend + torch 2.14.1 из nemotron-env, KIND_CPU-инстанс → cuda:0,
     VRAM ≈2.0–2.4 ГБ, модель `embedder_wavlm_ecapa`, контракт входа/выхода как у
     `embedder`: FP32 waveform [-1] → 256-dim). Численная эквивалентность (референс
     autometrics_tts на CPU vs Triton, cosine ≥ 0.999), A/B на том же e2e_492s.wav
     (чанки 30/60/120, 7-категорный UNKNOWN-breakdown, intra/inter cos, re-id между
     чанками), thresholds НЕ менять (ASSIGN_MIN и др. как есть), Resume проверяет
     соответствие embedder, default = existing embedder.
      **Веса (снято 2026-11-25):** скачаны с официального Hugging Face и
      верифицированы (sha256 == LFS oid; fine-tune: загрузка в проектную ECAPA
      missing=0 + forward-дым; база: strict-load + реальный `UpstreamExpert`,
      25 хуков): `autometrics_tts/models/speaker_similarity/checkpoints/
      huggingface/`, без переименования. Fine-tune = `wavlm-large.pt`
      (yfyeung, sha `51f07e3b…`); база = `wavlm_large_base_velikho_WavLM-Large.pt`
      (fairseq `{'cfg','model'}`), альтернатива — синтез из бэкбона fine-tune.
      Подробности: `reports/HUGGINGFACE_WAVLM_CHECKPOINTS.md`. Дальше (НЕ
      начато): копия в имена проекта `wavlm_large{,_finetune}.{pt,pth}` +
      Stages 3–8. MTS Artifactory / `fetch_artifacts.py` — только fallback.
     Отчёт+план: `reports/AUTOMETRICS_TTS_EMBEDDER_AUDIT.md`. Production-система
      (Pseudo-Offline, Triton, VAD, ASR, :8000) НЕ изменена; standalone-сервис
      `embedder-wavlm-gpu1` на GPU 1 запущен (PASS 10/10, см.
      `reports/WAVLM_ECAPA_GPU1_INFERENCE_SMOKE.md`); UI ручного тестирования —
      выполненный пункт ниже (PASS, 2026-11-25).
      **DONE 2026-11-25 (итерация «миграция в Triton 2.75.0»):** standalone
       `embedder-wavlm-gpu1` мигрирован в `triton275-gpu1-nemotron` как модель
       `wavlm_ecapa` (тот же контейнер/nemotron, python backend, KIND_CPU,
       общий env torch 2.14.1+cu130, новые зависимости НЕ добавлялись). Внешний
       контракт :8011 — новый контейнер `wavlm-embedder-shim` (python:3.11-slim,
       без GPU; `/health` `/info` `/embed` `/compare` 1-в-1), :8012 lab
       пересоздан с `EMBEDDER_URL=http://172.17.0.1:8011` (host-gateway).
       Baseline 16/16 трижды: embeddings **бита-в-бит** (cos=1.0, max|d|=0),
       cos(seg_a,seg_b)=0.619844 идентично, error-тексты 1-в-1, parallel 5/5,
       E2E :8012 PASS; nemotron OK, GPU 0 без изменений. Runtime-load моделей
       в этом билде Triton не работает (405) → `--load-model` в compose.
       Старый контейнер Exited/сохранён. Бэкапы+эталон+rollback:
       `diarization-triton-275/rollback/embedder-wavlm/` (ROLLBACK.md);
       план: `diarization-triton-275/EMBEDDER_MIGRATION_PLAN.md`.
       Осталось от этого пункта (отдельно, НЕ начато): A/B на e2e_492s.wav
       (чанки 30/60/120, UNKNOWN-breakdown, re-id) + Resume-check соответствие
       embedder в diarization-пайплайне (сейчас diarization использует ONNX
       `embedder` speech-segmentation на GPU 0 — переключение на wavlm_ecapa
       отдельное решение).

- [x] **employe_db → diarization: замена speaker-ID реальными именами (post-hoc
       enrichment) — DONE, P0 (2026-11-26).**
      Архитектура: `/home/developer/devbox/employe_db/reports/
      STAGE7_INTEGRATION_ARCHITECTURE.md` + `diarization-triton-275/
      DAILY_SPEAKER_IDENTITY_ARCHITECTURE.md`. Реализация P0 (employee-only,
      на стенде `/nemotron-offline`): новый read-only модуль
      `stats_service/employee_identity.py` — после `_finalize()`: склейка
      сегментов одного speaker_id (без тишины/чужой речи, 20 s цель /
      60 s потолок) → embed WavLM/ECAPA :8011 (кэш по sha256) → max-cosine
      по чистым референсам employe_db (test-store/contaminated/excluded
      исключены; force-manual: 15 test/joke + Stage-5 + dynamic mixed_voice)
      → STAGE7-решение 0.65/0.45/0.10 (без изменений) → статусы
      EMPLOYEE_MATCH/AMBIGUOUS/UNKNOWN/NO_MATCH/INSUFFICIENT_AUDIO.
      Имя в UI только при EMPLOYEE_MATCH, технический speaker_id всегда
      виден; backward-compat (только новый ключ в JSON); ошибка шага →
      UNKNOWN, диаризация не страдает; в employe_db ничего не пишется.
      Результаты: 12/12 тестов PASS; E2E 600 s / 6 спикеров — сегменты
      идентичны baseline, +0.63 s; LOO self-consistency 39 сотрудников:
      **26/26 EMPLOYEE_MATCH на себя, 0 ложных назначений**, 3 AMBIGUOUS
      (похожие голоса), 9 UNKNOWN (force-manual). Батчинг не включён
      (max_batch_size=1 + глобальная лочка — отчёт §9).
      **Важно:** production `daily-stats-api` live-маунтит `stats_service`
      — первый его рестарт подхватит P0 (по умолчанию включён); откат/
      отключение — отчёт §12 + `NEMOTRON_EMPLOYEE_IDENTITY=0`.
      Отчёт: `diarization-triton-275/P0_EMPLOYEE_IDENTITY_REPORT.md`;
      бэкап: `backups/p0_employee_identity_20261126_110504/`.
      Осталось (не P0): таблица `speaker_identity` для персистентных
      вердиктов (P2), ручное дожатие MANUAL_REVIEW_TABLE.md ПЕРЕД
      расширением авто-назначений, GT-регрессия на новых выгрузках.

- [ ] **P1 Daily Speaker Identity: all-segment embeddings (В РАБОТЕ, 2026-11-26).**
      Из `diarization-triton-275/DAILY_SPEAKER_IDENTITY_ARCHITECTURE.md`
      (P0 выполнен 2026-11-26, см. пункт выше и отчёт). Готово (детали —
      CURRENT_STATUS.md, сессия 2026-11-26 P1): HTTP 400 offline → binary-
      протокол; **wavlm_ecapa v2** (батч до 16, masked forward; CPU-
      верификация: cos batch-vs-single ∈ [0.9996, 1.0000], frontend
      bit-в-бит, детерминизм бит-в-бит); P1-движок
      `stats_service/speaker_verification.py` (bucketing/волны/агрегация,
      пороги STAGE7 не тронуты, P0-fallback); UI — реальный прогресс SV +
      имена. Осталось: **деплой v2 (рестарт Triton 2.75 — ЖДЁТ СОГЛАСОВАНИЯ
      пользователем; v1 = rollback через explicit load)** → E2E 600 s :8010
      (имена/UNKNOWN, protection-кейсы 0.6707/0.7301 не назначаются) →
      GPU-замеры batch 1/2/4/8/16 (throughput/VRAM) → false match/split/
      merge тесты → Online-накопитель (cumulative SV, session-local ID ≠
      глобальная идентичность) → 20-пунктный отчёт. Далее по пунктам 1–4
      ниже (кэш, GT-регрессия) и P2 (daily registry) / P3 (cross-session)
      / P4 (калибровка порогов) / P5 (full-day test) — по архитектуре.

- [x] **employe_db: изолированная БД голосовых профилей сотрудников (2026-11-25) — DONE (Stages 1–8).**
      Задача: восстановить реальные auth-фразы «имя консультанта ФИО» из
      ASR-транскриптов, извлечь аудио-фрагменты голоса, построить
      изолированную БД профилей + эксперименты качества.
      Результат: 917 транскриптов → 751 auth-кандидат (166 — не auth);
      624/751 (83%) → 63 roster-сотрудника (ASR-варианты + prefix-2);
      31 магазин; 2026-08-27..11-25. Timestamp-пилот PASS 9/9
      (offset 0 ms; word-bounds только с 2026-11-06). S3 751/751 present,
      всё скачано локально (149.7 MB, снапшот от retention-монитора).
      578 WAV-сегментов (precise 96 / approx 482, локальный onset);
      новый PostgreSQL `employe_db` (изолирован; в 3 production-БД
      voice-profile инфраструктуры нет — проверено): `employees` 60,
      `employee_voice_samples` 578 (raw 256-d WavLM+ECAPA :8011 GPU1,
      578/578, 0 err), `employee_voice_profiles` 60. Stage 5: intra 0.832 vs
      inter 0.333 (медианы), 15/537 contaminated, 8 mixed-voice
      (Suetin_Danill = общий аккаунт, ≥2 голоса), 6% тест-магазины.
      Stage 6: Lab UI :8012 пригоден для spot-check, не тронут. Stage 7:
      архитектура интеграции (0 misassignments в симуляции). Изменения
      production — нет, коммитов нет. Отчёты:
      `/home/developer/devbox/employe_db/reports/` (REPORT_EMPLOYE_DB.md,
      STAGE5/6/7, MANUAL_REVIEW_TABLE.md). Скрипты (идемпотентные):
      `/home/developer/devbox/employe_db/scripts/` +
      `/tmp/opencode/employe_db/build_dataset.py` (roster — данные,
      пополнять при новых ASR-вариантах).

- [x] **Voice Review: веб-каталог ручной проверки голосов сотрудников (2026-11-25) — DONE.**
       Сервис `voice-review` (python stdlib, без GPU/модели) на порту **8013**
       (`http://172.16.20.111:8013`); данные —
       `/home/developer/devbox/employe_db/voice_review/` (569 WAV-копий из
       `segments/`, 569×256 эмбеддингов экспортированы из `employe_db` **без
       пересчёта** + центроиды; `manifest.json`, `review/review_results.json`
       — атомарная запись + `.bak`, переживает перезагрузку/рестарт).
       Каталог: **59 сотрудников** + группа UNRESOLVED (28); **Суетин
       Даниил исключён** из кандидатов (`exclusion_status='excluded'`,
       default identity/owner voice; в БД не удалён, в UI скрыт, 9 сэмплов
       не экспортируются). Флаги: 13 contaminated (сходится с Stage 5:
       15 = 13 + 2 собственных Суетина), 10 mixed-voice, 71
       shared-account, 31 test-store. UI: приоритетный список + поиск/
       фильтры, страница сотрудника, карточки сэмплов (плеер, очередь
       prev/next/повтор/пробел/стрелки, один Audio — без наложений),
       ручная оценка сэмпла (6 статусов + комментарий, автосейв) и профиля
       (6 статусов, correct_name, ручное merge_into — без авто-merge),
       сравнение A/B (cosine по сохранённым векторам, сверено вручную),
       вкладка UNRESOLVED. Проверено: 0 (каталог чистый). Production не
       тронут (8011/8012 работают, GPU-процессы не изменились), коммитов
       нет. Отчёт: `/home/developer/devbox/employe_db/reports/
       VOICE_REVIEW.md`.

- [x] **Speaker Similarity Lab: веб-интерфейс ручного тестирования нового embedder (2026-11-25) — DONE (PASS 14/14 + доп., браузерная сессия 15/15).**
      Отдельный контейнер `speaker-similarity-lab` (python:3.11-slim, stdlib,
      **без GPU/модели/ASR/LLM**) на порту **8012** (`http://172.16.20.111:8012`):
      A/B-карточки (DnD + файловый диалог, метаданные, плееры), клиентская
      проверка 16 kHz mono по WAV-заголовку + «Подготовить» (Web Audio, без
      torchaudio), embedding (256-d; по запросу — все значения + копирование),
      сравнение через фактический `/compare` (cosine **0.619844** на паре
      seg_a/seg_b — бито-в-бит с прямым запросом к 8011), история в
      sessionStorage, лимиты 30 MiB / 120 s + понятные ошибки. Браузер **не
      знает про 8011** (frontend чист от адресов); backend = byte-прокси на
      `172.17.0.2:8011` (default bridge имена контейнеров не резолвит — IP из
      `docker inspect`). Дизайн-система переиспользована из `stats_service/`
      (`nemotron_offline_page.py`/`api.py`); autometrics_tts не тронут
      (переиспользован только API-контракт). Изоляция: GPU 0 не тронут,
      production-контейнеры без рестартов, ONNX embedder md5 без изменений,
      модель только на GPU 1. Отчёт:
      `reports/SPEAKER_SIMILARITY_LAB_WEB_UI.md`; проект:
      `/home/developer/devbox/speaker_similarity_lab/` (start.sh/stop.sh).

- [x] **Абсолютные временные метки для слов ASR (2026-11-06).**
     Реализован расчёт и сохранение абсолютного времени начала и окончания каждого распознанного слова.
     Решение:
     - `hhmmss_to_unix_ms()` — конвертация YYYYmmdd-HHMMSS из session_id в Unix timestamp (ms)
     - `get_vad_session_start_ms()` — извлечение времени начала VAD-сессии из session_id
     - `add_absolute_timestamps_to_words()` — добавление absolute_start_ms и absolute_end_ms к каждому слову
     - Формула: `absolute_time = vad_session_start + word_time` (без дополнительных offset)
     - Сохранение в БД: слова с относительными и абсолютными timestamps в JSONB поле `words`
     Тесты: 18 тестов, все пройдены.
     Проверка: `scripts/check_asr_word_timestamps.py`
     Файлы: `asr_worker/repo.py`, `tests/test_asr_word_timestamps.py`, `scripts/check_asr_word_timestamps.py`

- [x] **Абсолютные временные метки для streaming диаризации (2026-11-06).**
     Реализован расчёт и сохранение абсолютного времени сегментов диаризации с учётом gaps между VAD-сессиями.
     Решение:
     - `relative_to_absolute_time()` — конвертация относительного времени в абсолютное с учётом cumulative duration
     - `save_diarization_result()` — немедленное сохранение в БД после каждого ответа от модели
     - Database pool initialization для немедленных сохранений
     - Формула: ищем VAD сессию, содержащую relative_ms, затем `absolute = vad_session.start_ms + offset_in_session`
     - Сохранение в БД: сегменты с абсолютными и относительными timestamps в JSONB поле `speakers`
     Тесты: 22 теста (14 unit + 8 integration), все пройдены.
     Deployment: пересобран образ, перезапущен контейнер с bucket `audio-sessions`
     Проверка: SQL запросы к `diarization_results.speakers`
     Файлы: `diarization_worker/streaming_diarization_worker.py`, `tests/test_diarization_timestamps.py`, `tests/test_streaming_diarization_integration.py`

Приоритет внутри P0:
1. **recall реальных покупок** (каждая GT-продажа найдена как клиентская миссия);
2. **корректное выделение миссии, в которой была покупка** (не сдвинута/не обрублена);
3. **отсутствие ложного объединения** нескольких покупателей в один диалог;
4. **правильное определение `is_sale`**.

- [x] **LLM-based segment merging реализован (2026-10-23).** Новый модуль `segment_merge_llm.py`
   использует LLM для анализа текстов соседних сегментов и принятия решений об объединении.
   Интегрирован в pipeline через флаг `--segment-merge-llm`. Тесты: 15/15 пройдено.
   Отчёт: `REPORT_SEGMENT_MERGE_LLM.md`, документация: `docs/segment_merge_llm.md`.
- [x] **Успешное объединение клиентов 14,15,16 на данных Армавир 371 за 20.10.2026 (2026-10-23).**
    Задача: объединить клиентов 14, 15, 16 (один разговор, разрывы 4s и 143s) без затрагивания остальных.
    Решение: threshold=180s, поддержка цепочек, улучшён промпт (разные авто=разные клиенты).
    Результат: 16→14 клиентов, ТОЛЬКО 14+15+16 объединены, остальные не изменены.
    Отчёт: `reports/test_merve/MERVE_LLM_FINAL_SUCCESS_REPORT.md`.
- [x] **Исправлена недетерминированность LLM через seed=42 (2026-10-23).**
     Проблема: один и тот же текст + prompt давали разные результаты (employee vs customer).
     Решение: добавлен seed=42 в llm.py, обновлён prompt для employee (короткие фразы без клиента).
     Результат: segment_034 (ВЛКСМ 15:58:35) теперь правильно классифицируется как employee.
     Отчёт: `reports/test_merve/final_transcript_report_2026-10-20_vlksm_llm_v6_employee_prompt.xlsx`.
- [ ] **Segmentation prompt для вопросов о стиле вождения (2026-10-23, v12-v17).**
     Проблема: segment с вопросами "сколько в год проезжаете" классифицируется как employee.
     Решение: добавлены правила в segmentation prompt (prompt.py:155-175, 557-571).
     Результат v12: 13→14 строк (как в GT), segment_028 (15:23:14) customer.
     Результат v17: 13 строк, телефон (15:23:14) теперь unknown, но вопрос о пробеге (15:39:00) всё ещё employee.
     Проблема: segmentation LLM игнорирует правила про вопросы о пробеге (confidence 0.9 employee).
     Classification LLM правильно видит это как customer (confidence 0.75).
     Отчёт: `reports/test_merve/final_transcript_report_2026-10-20_vlksm_llm_v17_critical_end.xlsx`.
- [ ] **Построить корректное сопоставление GT-продаж с клиентскими миссиями (08-27).**
  Подход (без `client_id`): `store_id` + время продажи + содержание транскрипции →
  поиск клиентской миссии → проверка сегментации → проверка `is_sale`.
  Сопоставление **не** по `client_id` (это не источник истины).
- [ ] **Поднять recall реальных покупок при устойчивом precision** (не превращая все
  упоминания покупки в buy). Baseline 08-27: strict recall **0.325**, 39/80 NOT_FOUND,
  15 false-positive buy. NOT_FOUND — это в первую очередь **сегментация** (покупка не
  выделена как миссия): см. соседнюю задачу P0.
- [ ] **Не потерять реальную покупку внутри длинного customer dialog.**
  Симптом: отдельные диалоги 100–200+ минут, внутри — несколько клиентов/покупок/посещений
  (на 08-28/09-03 остаются >30 мин; max 09-03 ≈ 41 мин).
  **Нельзя** hard-cut по времени (например «разрезать по 60 минут») — время это **сигнал на
  LLM-review**, а не порог. Долгий сегмент НЕ считается автоматически одной миссией.
- [ ] **Корректные границы клиентской миссии: не объединять, не резать без причины.**
   При LLM-review использовать признаки:
   - завершение покупки (оплата/прощание) и начало новой встречи;
   - новое приветствие («здравствуйте», «добрый день»);
   - смена темы/товара, смена участника / `seller_id` (из raw-строк);
   - длинные паузы без речи;
   - семантическая связность (единая цель миссии).
   Измеримо: каждая GT-продажа 08-27 → ровно одна клиентская миссия; нет двух покупок в одной.
- [ ] **Исправить ложное объединение 09:52:43 и 10:15:22 в ВЛКСМ (20.10.2026).**
   Проблема: segment-merge-llm объединяет прикуривание (09:52:43) и service (10:15:22) в один сегмент, хотя это разные клиенты.
   GT: 09:52:43-09:53:36 (buy) и 10:15:22-10:18:28 (service) — два разных диалога.
   v12: объединены в 09:52:43-10:18:28 (service), 10:15:22 пропущен.
   Нужно: отключить merge для этих сегментов или уменьшить threshold.
- [ ] **Исправить segmentation LLM для вопросов о пробеге (15:39:00 ВЛКСМ 20.10.2026).**
    Проблема: segment_029 (15:39:00-15:43:42) содержит вопрос "сколько в за год проезжаете" но segmentation LLM классифицирует как employee (confidence 0.9).
    Classification LLM правильно видит это как customer (confidence 0.75, mission=Купить).
    Prompt обновлён 5 раз (v12-v17), но segmentation LLM игнорирует правила.
    Нужно: попробовать few-shot примеры или другой подход к prompt.

- [x] **Расчёт абсолютного времени для streaming diarization с учётом gaps между VAD сессиями (2026-11-06).**
    Реализована корректная конвертация относительного времени диаризации в абсолютные Unix timestamps.
    Решение:
    - `hhmmss_to_unix_ms()` — конвертация YYYYmmdd-HHMMSS из session_id в Unix timestamp (ms)
    - `parse_session_id()` — парсинг session_id для извлечения даты и времени
    - `relative_to_absolute_time()` — конвертация с учётом gaps между VAD сессиями
    - `_update_timeline()` — обновление временной шкалы с использованием времени из session_id
    - `save_diarization_result()` — немедленное сохранение сегментов в БД после каждого ответа от модели
    Тесты: 22 теста (14 unit + 8 integration), все пройдены.
    Документация: `docs/streaming_diarization_timestamps.md`
    Файлы: `diarization_worker/streaming_diarization_worker.py`, `tests/test_diarization_timestamps.py`, `tests/test_streaming_diarization_integration.py`

## P1 (следующие — структура и стабильность качества)

- [x] **MINIO RETENTION: scheduler переписан, DRY-RUN задеплоен (2026-11-25) — DONE (ждёт approval на DELETE).**
    Корневая причина «0 авто-запусков» — мёртвая ветка `wait_for_schedule`
    (`if now >= target: target += 1 day` → `wait_seconds > 0` всегда).
    `audio_retention/retention_monitor.py` переписан (1062 стр; бэкап
    `reports/retention/backup_2026-11-25/`): zoneinfo 03:00 Europe/Moscow
    (strictly-after-next), catch-up = один актуальный запуск + double-run
    guard, cutoff = now(UTC)−7d, общий парсер ключей (session c `/`,
    валидирован на 87k реальных ключей), unknown → exclusions (не удалять),
    scan→manifest→safety-gate (manifest age, sane-лимиты, fraction bucket,
    аномалия vs история, HEAD спот-чек; сбой → ABORTED_SAFETY_CHECK) →
    batched delete (1000, stop-on-error, journal), атомарный FileLock
    (O_EXCL + stale-takeover), ошибки не убивают scheduler, SIGTERM.
    Dockerfile/compose: days=7, **DRY_RUN=true по умолчанию**, mounts
    `./reports/retention` + `/mnt/data:ro`; отчёты на каждый запуск
    `reports/retention/retention_YYYY-MM-DD.md/.json` + history.json,
    логи `RETENTION_*`. Тесты 56/56 (fake S3, production не тронут).
    Деплой: build + recreate ТОЛЬКО `audio-retention-monitor`;
    production-контейнеры не тронуты. Первый авто catch-up DRY-RUN упал на
    botocore-1.43 сигнатуру `needs-retry` (`attempts` vs `attempt`) —
    фикс + регрессионный тест; ERROR-отчёт
    `retention_2026-11-25.run1-ERROR.*`; повторный catch-up ~23:17 MSK.
    **Дальше: (1) ✅ DRY-RUN-отчёты 25.11 (23:17 MSK) и 26.11 (03:00 MSK,
    штатный) — candidates=0, gate PASSED; (2) ✅ DELETE ВКЛЮЧЁН по явному
    подтверждению 2026-11-26 12:12 MSK (`DRY_RUN=false`, diff только строка
    DRY_RUN, recreate только retention-контейнер, бэкап
    `reports/retention/backup_2026-11-26/`); (3) в работе: первый
    DELETE-запуск 2026-11-27 03:00 MSK + post-check (предскан-базис
    запущен 26.11 12:12 MSK).**
- [x] **VAD-параметры 0.05/5000: env-config + production-rollout (2026-11-17).**
    `VAD_THRESHOLD`/`VAD_MIN_SILENCE_MS` (default 0.05/5000, валидация при
    старте, `🔥 VAD PARAMS APPLIED: ...`), rollback = 0.1/1500 + recreate
    `vad-client` (без изменения кода, проверено). Изменены только
    `client/client_vad_service.py` + `docker-compose.yml` (сервис vad-client),
    бэкапы `*.bak_vad_env_20261117_134446`. Деплой 13:51 MSK, пересоздан
    только `vad-client`; тесты 10/10 env + 3/3 функциональные vs production
    Triton; S3/Kafka/ASR подтверждены. **24h-мониторинг до 2026-11-18
    14:35 MSK** (cron, `/tmp/opencode/vad_ab/monitor/`), итоговый отчёт —
    там же. Подробности: `CURRENT_STATUS.md`, секция 2026-11-17.
- [x] **VAD pre-roll 3→5 с: env `VAD_PRE_ROLL_SECONDS` + per-mic изоляция (2026-11-20).**
    Default 5.0 (буфер = sec × 16000 = 80000 сэмплов), валидация при старте
    (число > 0, иначе ValueError, без фолбэка), лог `VAD pre-roll: 5.0 seconds` /
    `VAD pre-roll samples: 80000`. Изменены `client/client_vad_service.py` +
    `docker-compose.yml` (vad-client). Найден и исправлен баг: ГЛОБАЛЬНЫЙ
    pre-roll-буфер смешивал чанки всех магазинов — теперь per-mic
    (буфер/счётчик/last_used по `base_session_id`, очистка в finally).
    Тесты: `client/test_pre_roll_env.py` 11/11 (изоляция A/B, ≤5 с своего
    аудио, 1 раз на сессию, 0 дублей, без padding), `client/test_preroll.py`
    8/8, `test_env_params.py` 10/10. **Production НЕ перезапускался** —
    применение по отдельному подтверждению: `docker compose up -d vad-client`;
    откат без кода: `VAD_PRE_ROLL_SECONDS: "3.0"`. Подробности:
    `CURRENT_STATUS.md`, секция 2026-11-20.
- [x] **AUDIO CONTINUITY: P0-1 + empty-guard + per-session метрики (2026-11-21) — DONE.**
    Проект «максимальная непрерывность аудио» закрыт (студии A–E). Коммиты на
    `vad-params-ab` (локально, не запушена): `5b1e88a` — P0-1 (упорядоченная
    обработка `va_marks`: `[END,BEGIN]` в одном чанке больше не теряет аудио
    новой сессии; per-mic pre-roll; env-параметры VAD) + `cd3e809` — Stage D
    (пустой `MicChunk` полностью пропускается: без Triton-вызова, без
    sequence-сдвига, без pre-roll записи; rate-limited `[EMPTY CHUNK]` лог;
    именно 0-байтный запрос убил инстанс `online_vad` 11-21) + Stage 6
    (`[SESSION-BEGIN/END-METRICS]` per-session, O(сессий)) +
    `client/test_audio_continuity.py` (18 тестов: 15 сценариев + S16 guard +
    S17 метрики). Тесты 18/18 + 12/12 + 9/9. Измерения (S3, одно окно
    12:50–14:19 MSK): старый код 11-20 (1559 сессий) — 293 B+E-жертвы,
    потеря 135.0 мин (56.5%); новый код 11-21 (1818 сессий) — 3.2 s (артефакт
    рестарта), 0 нон-континуитетов в обе эпохи; pre-roll p50 150 ms → 0
    (61.8% ноль — всё классифицировано, 0 необъяснённых); post-roll p50 4992 ms,
    обрезки последнего слова нет; 30-с потолок: 21% сессий, 92.6% продолжают
    ≤3 s. Инцидент Triton 11-21: двойной root cause + одобренный рестарт
    10:55:17Z, потери ~13–14 мин (невосстановимы). Осталось (report-only,
    см. отчёт п.13–14): починка `online_vad` в Triton (sticky-window),
    30-с швы, partial pre-roll хвост, watchdog незакрытых сессий,
    store-side reconnects. Подробности:
    `reports/VAD_SESSION_RESEARCH/AUDIO_CONTINUITY_IMPLEMENTATION_REPORT.md`
    (14 пунктов + 12 правил + приложение по инциденту),
    `reports/VAD_SESSION_RESEARCH/AUDIO_CONTINUITY_AUDIT.md`,
    `CURRENT_STATUS.md`, секция 2026-11-21.
- [x] **Pseudo-Offline: пользовательский режим на `/nemotron-offline` (2026-11-21) — DONE.**
    60-с последовательные чанки Nemotron offline с персистентным
    speaker-состоянием между чанками (механизм C, `pseudo_streaming.py`):
    `stats_service/pseudo_offline.py` (router
    `/nemotron-offline/api/pseudo/*`: status/upload/experiments/run/cancel/
    result/audio/files; tail < 1 s сливается в предыдущий чанк; cancel между
    чанками; resume = union «done в experiment.json ∪ фрагменты в day
    state»; partial finalize без сброса, full — после последнего;
    `absolute = local + fragment_offset` без двойного офсета) + UI в
    `nemotron_offline_page.py` (таблица чанков, прогресс, viewer: плеер,
    таймлайн, спикеры с длительностью, UNKNOWN, выбор+фильтр спикера
    (dim-строки), click-to-seek, play-single-segment со стопом в конце).
    Верификация: E2E 492.361 s → exp `20261121_094445_d897b201` (9 чанков,
    10 спк, 214 final/337 raw, coverage 77.73 %, checks ok, кросс-границы
    300000/480000 мс); live resume `20261121_095551_3ad5fb28` (cancel 1/9 →
    resume → done, 214 сегм., дублей нет); offline-регрессия
    `20261121_094725_6af30d7d` (27 сегм., 2 спк, ASR done); UI 24/24
    (Playwright); unit 19/19 + 21/21. Подробности: `CURRENT_STATUS.md`,
    секция 2026-11-21. Не тронуты: Offline/Online-режимы, production
    ASR/VAD, пороги, Triton (без load/unload/restart), GPU1.
 - [x] **Pseudo-Offline v2: полный ASR-отображение + настраиваемый
     размер чанка (2026-11-21) — DONE.** ASR — один раз на ВСЁМ
     исходном файле (тот же `asr_engine.AsrBranch`, gRPC
     `triton-asr:8001`, `emformer_conformer_online_baseline_v1`),
     параллельно с чанками; `asr_words.json` пишется сразу по
     готовности → Resume НЕ перезапускает ASR (`asr_reused=True`;
     resume в том же процессе — из памяти; прерванная ветка —
     перезапуск с нуля). `unified.json` (mode=pseudo_offline,
     chunk_sec, word-level транскрипт через 3-уровневое
     `speaker_alignment`, alignment_stats, asr) → рендер штатным
     Offline-UI (word-level, подсветка текущего слова, sync плеера,
     click-to-seek, автоскролл, UNKNOWN, слушать сегмент); старые
     эксперименты (нет unified.json) — прежний вид. Размер чанка:
     пресеты 10/15/30/60/120/300 c + произвольное целое 5…1800 c,
     дефолт 60 c, заморожен при upload (400/422, 409 в `/run`).
     Speaker-state (механизм C) при любом размере: каждый ID создан
     ровно в одном чанке, без сбросов. Embedder-аудит:
     `reports/EMBEDDER_MODEL_AUDIT.md`. Верификация: unit 61/61
     (40+21); live E2E на :8010 45/45 (30 s → 17 чанков
     16×30 s+хвост, 850 слов, 213 сегм.; 60 s cancel→resume:
     asr_reused, чанки не пересчитаны, финал = референс; Offline —
     ASR 100% по словам 849/849, 244 vs 214 сегм., 3 vs 10 спк —
     объяснимо); UI (Playwright, DOM only) 32/32. Отчёт:
     `reports/PSEUDO_OFFLINE_ASR_CHUNKING_REPORT.md`. Бэкапы:
     `stats_service/pseudo_offline.py.backup.asr_chunks.20261121_134457`,
     `stats_service/nemotron_offline_page.py.backup.asr_chunks.20261121_134457`.
     Не тронуты: Offline/Online, пороги `pseudo_streaming.py`, VAD,
     модели ASR/embedder, кластеризация, Triton, production :8000.
 - [x] **Pseudo-Offline: аудит роста UNKNOWN/AMBIGUOUS + explainability
     (2026-11-25) — DONE (7-stage, только :8010).** (1) «Невидимый» режим —
     серверно виден на :8010/:8000; причина — клиентский кэш; фикс
     `Cache-Control: no-store` на `page()`. (2) Root cause — **фрагментация
     спикеров в per-chunk конвейере**: механизм C не связывает 2-го человека
     между чанками (best_of_local 0.076–0.478 < ASSIGN_MIN=0.55 → 7 ID в
     P60), merge → перекрывающиеся сегменты двух ID → слова в пересечении →
     ничья `margin=0ms<20ms` → AMBIGUOUS; фрагментация старее v2; порога-
     фикса не существует (intra/inter cos пересекаются). (3) Embedder
     **внешний** (`embedder/1/e2e-resnet-voxtube-voxceleb-LM-avg.onnx`,
     md5 6ffe0055…, 256-dim) — в Normal Offline вызов только
     `nemotron_diarization`; встроенных speaker-embeddings в деплойке нет.
     Фиксы — только explainability (алгоритм/пороги НЕ тронуты):
     `alignment_stats` в offline `unified.json`; `classify_unknown()` +
     `unknown_breakdown`/`unknown_flags` (3 непересекающиеся категории +
     флаги) в `speaker_alignment.py`; UI: by_method + UNKNOWN-сплит +
     ссылки `problem_intervals.json` (offline и pseudo), client-side расчёт
     для старых экспериментов. Матрица (то же аудио 492361 ms): C10
     38спк/13AMB/8UNK · C30 16/19/1 · C60 10/47/1 · C120 8/41/0 · OFF
     3/10/11; детерминизм подтверждён (C60 идентичен повторному прогону);
     ASR 849/849 с OFF (≤1 слова недетерминизм); инварианты ок во всех
     прогонах (absolute=local+offset, без дублей; границы — клип+merge 0 ms
     по дизайну); resume: `asr.reused=true`, чанки пропускаются, итог
     идентичен. Регрессия: 40+42+21 = 103/103; UI DOM (Playwright, без
     изображений) 20/20. Отчёт (14 пунктов):
     `reports/PSEUDO_OFFLINE_UNKNOWN_INVESTIGATION.md`. Не тронуты: пороги
     `pseudo_streaming.py`, VAD, модели, production :8000, Triton (без
     restart/load/unload); коммитов нет. Опция (не реализована, требует
     согласования): лучшие representative-окна / глобальное кластеризование
     refs — отчёт п. 13.
- [ ] **Pseudo-Offline: production-rollout на :8000 — только по
    согласованию (2026-11-21; уточнение 2026-11-25).** На 2026-11-21 `:8000`
    работал на старом образе (pseudo-роуты → 404). **С 2026-11-25**
    (live-mount `./stats_service` + рестарт контейнера ~6 ч назад)
    production **уже отдаёт** новую страницу: `/nemotron-offline` → 200
    (83 вхождения «pseudo»), `/api/pseudo/status` → 200 (аудит Stage-1,
    `reports/PSEUDO_OFFLINE_UNKNOWN_INVESTIGATION.md` п. 1). Для
    воспроизводимого деплоя (без зависимости от live-mount) нужна
    пересборка образа `audio_analytics-daily_stats_service` + recreate
    контейнера `daily-stats-api` (кратковременная недоступность stats-API) —
    только по согласованию.
- [ ] **BUG (pre-existing, найден при rollout'е 2026-11-17): same-chunk
    BEGIN+END в `client_vad_service.py`** — при END_n и BEGIN_{n+1} в одном
    Triton-ответе клиент закрывает НОВУЮ сессию, старая остаётся orphan
    (без END). Окно: mark-гэп < 2.4 с; old 0.1/1500: 41.2 % переходов
    (~380/store-день), new 0.05/5000: 31.5 % (~150/store-день). Влияет на
    полноту аудио в S3/ASR → на recall. Репроды: `/tmp/opencode/vad_ab/`
    (`repro_chime.py`, `repro_batching.py` — Triton корректен, ошибка в
    client-маппинге). Фикс — отдельный план (не в этом rollout'е).
- [ ] **Корректные границы + `dialog_type`/`mission`** (не путать service/help/corporate с buy),
  **отсутствие лишних customer dialogs** (лишние повышают false-positive buy).
- [x] **GT для проверки качества segmentation (09-03) — DONE.** Segmentation-only
  iterations на **clean GT**: best = iter_01 (CORRECT=8, SPLIT=9, MERGED=2, PARTIAL=9,
  MISSED=4=noise, EXTRA=22). Взяты обе стороны: «не объединены ли клиенты» (MERGED=2)
  и «правильны ли границы» (CORRECT/PARTIAL). См. `regression_0903/ITERATIONS_0903.md` +
  `compare_clean_gt.csv`.
- [x] **Переаннотировать перекрывающиеся GT-окна 2026-09-03 — DONE (2026-09-12).**
  Построена clean GT: `regression_0903/gt_clean_2026-09-03_v1.xlsx` = **40 миссий, 0 пересечений**
  (91→40; слито 14 дублей, не-клиентские точки → noise). Аудит: реальных покупок не потеряно.
  **Ключевой вывод:** на чистой GT «SPLIT/MERGED»-проблема исчезает (iter_01: SPLIT=9,
  MERGED=2, CORRECT=8, EXTRA=22, MISSED=4) — старые SPLIT=11/MERGED=23 были ARTEFAKTOM
  перекрывающихся GT-окон, а не дефектом AI. 4 MISSED = un-audible/employee → noise floor.
  → Больше НЕ гонять SPLIT/MERGED. Итог: `regression_0903/ITERATIONS_0903.md` +
  `compare_clean_gt.csv`.
- [ ] **Сегментация: снижение EXTRA (ложные клиентские диалоги)** — НОВАЯ цель на clean GT.
  Реальный оставшийся дефект precision: модель выдаёт dialog там, где noise/employee.
  Диагностика: строки `EXTRA` в `regression_0903/iter01_vs_cleanGT_table.csv` → сверить текст
  → точечное (НЕ blind) изменение только при найденных паттернах.
- [ ] **Сегментация: деградация (пустой LLM-ответ → одиночные `unknown`)** — 08-25: 883,
  08-27: 1116, 08-28: 2374. Покрытие строк полное, структура нет. Надёжный retry/fallback,
  диагностика почему LLM молчит на этих чанах (влияет и на recall покупок).
- [ ] **Coverage 2026-09-03: `ok:false` при covered 7969/7969** (+1 `unknown`).
  Разобрать флаг `coverage.ok` (техническая валидность; не заменять качество).
- [ ] **LLM-nondeterminism**: ±1 dialog на одной дате (09-01: 17 vs 18).
  Зафиксировать канонический результат; GT-прогон как стабильный контрольный срез.

- [x] **PARTIAL FINALIZATION по VAD-сессиям в streaming-diarization-worker (2026-11-12).**
    PARTIAL на каждом конце VAD-сессии (состояние модели сохраняется, speaker-ID стабильны),
    JSONB-строка на VAD-сессию (`vad_session_diarization`) + дневное состояние
    (`daily_diarization_state`), одна дневная sequence на магазин, освобождение состояния —
    только дневным FULL. Изолированный тест на реальном Triton (shadow-модель) + тестовой PG:
    **49/49 проверок**, replay идемпотентен (`PF:REPLAY_IGNORED`), сверка
    `absolute = vad_start_time + interval` — 0 расхождений, до FULL `diarization_results` пуст.
    Функция за env-флагом `VAD_SESSION_PARTIAL_FINALIZATION` (default off).
    Отчёт: `reports/VAD_SESSION_PARTIAL_DIARIZATION_INTEGRATION_REPORT.md`.
    Файлы: `diarization_worker/streaming_diarization_worker.py` (1470→2395 строк),
    `diarization_worker/migrations/001_vad_session_diarization.sql`,
    `diarization_worker/tests/test_vad_session_partial_finalization.py`,
    `diarization_worker/requirements.txt` (собственный файл сервиса).
- [x] **VAD BYPASS через Docker Compose (2026-11-23).** `VAD_ENABLED`
    (compose/.env, default `true`): `true` = штатная VAD-фильтрация (без
    изменений), `false` = CONTINUOUS_BYPASS — все непустые чанки (тишина
    включительно) → storage без VAD (0 вызовов Triton), сегменты 30 s
    (`VAD_BYPASS_SESSION_SECONDS`) на границах чанков, агрегированные
    `[BYPASS-METRICS]`, banner `[AUDIO MODE]`, невалидное значение → ошибка
    старта. Подход A (bypass внутри `client_vad_service.py`, один путь на
    поток, существующий storage-транспорт). Файлы: `client/client_vad_service.py`
    (691→1005), `docker-compose.yml`, `.env`, `client/test_audio_continuity.py`
    (pin true), новый `client/test_vad_bypass.py` (16). Тесты: 16+18+12+9+4 =
    59/59. A/B-синтетика: VAD ON 64–90% сохранённого (max_gap до 20 s),
    bypass 100% (max_gap 0), S3 +12…55%. Production НЕ тронут; commit/push —
    нет. Отчёт (12 пунктов): `reports/VAD_SESSION_RESEARCH/VAD_BYPASS_REPORT.md`.
    Дальше (только по подтверждению): recreate `vad-client` с новым кодом;
    A/B в реальном магазине по методике отчёта п. 11–12 (GT-recall — главная
    метрика; time split, чередование дней).
- [x] **CONTINUOUS DAILY RECORDING + production-деплой VAD_ENABLED=false (2026-11-24).**
    Логическая дневная запись на мик: стабильный `recording_id =
    YYYYMMDD-<store>-<worker>` (MSK-дата), глобальный счётчик чанков не
    сбрасывается на границах 30-с технических сегментов, состояние
    (`vad_client_state/continuous_recording.json`, bind `./vad_client_state→/app/state`)
    переживает перезапуск; при перерыве >30 s — `[RECORDING-GAP]` (реальный
    разрыв, не fake-saved). Сбой storage: буферизация в RAM
    (`VAD_BYPASS_BUFFER_SECONDS=600` с аудио/мик, backpressure до
    мик-клиента), health-проб MinIO, повторы с backoff (base 1 s, cap 10 s),
    исчерпание бюджета — явный abort с полным учётом потерь
    (`[BYPASS-STREAM-ABORT]`, инвариант in==empty+out+lost); `=0` —
    fail-fast 2026-11-23. Клиент Triton создаётся только при
    `VAD_ENABLED=true`. Метрики: `[CONTINUOUS-RECORDING]` per-mic каждые
    60 s + финальная (recording_id, chunks_in/saved/pending/lost,
    audio received/saved, gaps, storage_errors, last_saved_chunk_id);
    `[BYPASS-METRICS]` дополнен `chunks_lost`. ASR/storage не менялись
    (9-частные bypass-id парсятся штатно, chunk_id — счётчик
    storage-worker). Файлы: `client/client_vad_service.py` (1005→~1700),
    `.env` (`VAD_ENABLED=false`, 4 новых переменных), `docker-compose.yml`
    (env + state volume), новый `client/test_continuous_recording.py`
    (13: дневной id, 1h/12h потоки, стыки сегментов, S3-сбой/MinIO-down/
    бюджет, restart+gap, rollover, метрики, 0 Triton). Тесты:
    16+18+12+9+4+13 = 72/72. Deploy: `docker compose up -d
    --force-recreate vad-client` 18:42 MSK — только vad-client (остальные
    Up 8 h, Triton/Kafka/MinIO не тронуты), banner
    `VAD_ENABLED=false / Mode=CONTINUOUS_BYPASS / Triton inference
    disabled`, 0 вызовов Triton VAD после recreate (последний — 15:42:07Z
    до него), S3 пишет в реальном времени (сегмент 200 чанков/30 s),
    ASR consome lag ~27. Отчёт (14 пунктов):
    `reports/VAD_SESSION_RESEARCH/CONTINUOUS_DAILY_RECORDING_REPORT.md`;
    backups `*.backup_daily_20261124_180444`. Дальше: наблюдение
    `[CONTINUOUS-RECORDING]` (gaps/pending) и A/B с GT по методике
    `VAD_BYPASS_REPORT.md` п. 11–12 (GT-recall — главная метрика).
- [ ] **Фрагментация VAD: внедрение Level B (post-roll W) — исследование завершено,
    внедрение после согласования (2026-11-16).** 7 стадий: отчёты
    `reports/VAD_SESSION_RESEARCH/STAGE1–STAGE7*.md`, прототип
    `experiments/vad_session_manager/` (тесты 11/11). Корень: Level A закрывает
    сессию сразу по END (min_silence 1500 мс) → дробление клиентских миссий.
    Level B (post-roll W + MAX 60 с + I11 continuation + per-store) проверен на
    байтовом уровне на 3 полных днях: exact match менеджера и событийной модели,
    0 потерянных/дублированных сэмплов, 0 наложений; кандидат W=2000 мс (C):
    −42.1%/−37.6% сессий (3091→1791, 2246→1401), аудио +19.3%/+19.5%, 0 из 688
    слитых гэпов содержит речь (реальное PCM из S3); 12.1-h аномалия ВЛКСМ
    тайлится I11 на 726×60 с без потерь. Внедрение (отдельный план +
    согласование): (1) Level B в production-контур — W=2000 мс, MAX=60 с, I11,
    per-store менеджер; (2) надёжность pre-roll в `client_vad_service.py`:
    per-store буфер + overflow-фикс (Stage 6: 26.6% сессий с pre-roll=0);
    (3) A/B на реальном потоке + GT-регрессия после внедрения (recall реальных
    покупок — главный критерий, AGENTS.md). До того: VAD-параметры/рестарты/S3/
    Kafka/форматы не трогать.
- [ ] **Production-rollout VAD-session PF (diarization).** По отчёту §11 (отдельный план +
    согласование): (1) PF-патч production-модели `diarization_online` — окно перезагрузки
    production Triton; (2) миграция в production-БД `streaming_diarization`;
    (3) флаг `VAD_SESSION_PARTIAL_FINALIZATION=true` в `docker-compose.yml`
    (откат = убрать флаг); (4) алерты `PF:CONTINUITY_LOSS` / `PF:RECOVERY_AFTER_RESTART` /
    `PF:DAILY_STATE_SAVE_FAILED` / `pf_pg_degraded` + мониторинг `identity_lost`;
    (5) A/B-валидация на реальном потоке (дневные `diarization_results` до/после,
    сверка VAD-строк с дневным результатом).
- [ ] **PF-тест-страница: персистентность + production (stop A/B, 2026-11-12).**
    (A) персистентный volume mount `models/diarization_online_pf` в Triton
    (compose + recreate контейнера `server_triton-speech-segmentation`) — план в
    `models/diarization_online_pf/MOUNT.md`; пока модель грузится `docker cp` + gRPC
    (перезагружается после рестарта контейнера). (B) включение страницы в production
    stats (:8000) — пересборка образа stats_service с новыми requirements + recreate
    контейнера; пока страница работает только на `daily-stats-api-test` (:8010).
    Оба пункта — только после согласования; отчёт §7.
- [x] **Production-restart `/vad` (stats :8000, 2026-11-16) — DONE.** `daily-stats-api`
    перезапущен по согласованию; `/vad`, `/api/vad/timeline`, `/api/vad/dates` → 200 (payload
    идентичен :8010: 19 сессий/18 гэпов на 2026-11-16 Армавир 177), регрессия `/`,
    `/api/stores`, `/api/reports/dates`, `/mic-monitoring`, `/audio` → 200. Побочное: найден и
    исправлен pre-existing `NameError` в guarded-fallback `api.py` (Python удаляет имя
    `except ... as` после блока) — при недостающих зависимостях теперь корректный 503 с
    сообщением, а не 500: `/diarization-test` на :8000 → 503 «No module named 'google'»
    (как задумано для этой сборки), :8010 → 200 без изменений.
- [x] **Nemotron 3 Diarization в Triton: standalone-модель `nemotron_diarization` (2026-11-16) — DONE.**
    Официальная HF-модель `nvidia/Nemotron-3-Diarization` (99.2M, sha256-проверена) обёрнута
    в Triton python-backend: стриминговая speaker-диаризация дневных потоков
    `session_id = YYYY-MM-DD_STORE_ID` (speaker-идентичность между VAD-сессиями дня,
    zero-padding гэпов → модельный таймлайн == дневной, `is_last` освобождает состояние,
    кросс-стор изоляция, thread-safe; `t_start` обязателен). Production-модели
    (`diarization`, `diarization_online*`, VAD и др.) НЕ изменены; отдельный execution-env
    `nemotron-diarization-env` (torch 2.14.1+cu130, transformers 5.20.2, **numpy 1.26.4**).
    Тест-матрица 9/9 PASS (gRPC, реальное аудио 146.6 с): health/ready, READY через
    Model Repository API, offline, streaming 73 чанка (86 сегм., 3 спикера, ~200 мс/чанк),
    пауза 5 с (gap_sec=5.0, audio_sec=151.55), два потока не смешиваются, `is_last`
    освобождает состояние, speaker-идентичность 21/21 (single vs 73 chunks), GPU0
    (stub 1082 MiB, +890 MiB VRAM, load 0.48–0.78 s). Выводы по сборке Triton
    (core 2.50 + python-backend 2024-09): KIND_CPU + `dims [-1]` + dynamic_batching,
    numpy 1.26.4, нет `pb_utils.Logger`, terminate stub → рестарт контейнера, пауза ~8 с
    после unload — в документации. Файлы: `models/nemotron_diarization/` (model.py,
    config.pbtxt), `scripts/nemotron_diar_test.py`, `docs/NEMOTRON_DIARIZATION_TRITON.md`,
    диагностика — `models/nemotron_diar_debug/` (не развёрнута). Модель НЕ в
    `--load-model` (грузится вручную через repository API; после recreate контейнера —
    `docker cp` + load заново).
 - [x] **Nemotron 3 Diarization: полный реальный аудиотест 30 мин (2026-11-16) — DONE.**
     Окно 11:53–12:23 магазина `г_Ставрополь_ул_50_лет_ВЛКСМ_43_А` (163 VAD-сессии,
     1043.7 с речи из S3, нулевые паузы → wall-clock WAV 1800 с, mono 16 kHz).
     Стриминг 900 чанков по 2 с через gRPC: **4 спикера, 331 сегмент, 409 с речи
     (22.7% окна), 5.85× realtime** (latency med 401 мс/чанк), валидация 5/5
     (нет отрицательных/вне файла, отсортированы, dur>0), 28 пар пересечений
     (5.7 с одновременной речи), 8 тихих сегментов-всплесков у порога уверенности,
     GPU0 VRAM без изменения (модель уже была загружена), состояние освобождено
     (`freed=true`). Сравнение с `diarization_online` (production-протокол
     vad_marks/chunk_id, та же S3-выгрузка): **6 спикеров, 321 сегмент, 1121 с
     (59% окна — модель полагается на внешний VAD, размечает всё VAD-аудио),
     302.5 с wall** (включая S3-скан/скачивание); speaker_id не сопоставимы,
     точность — только по ручной прослушке. Найден баг штатного
     `diarization_replay.py`: модель отвечает один раз ПОСЛЕ sequence_end, а
     инструмент финализируется через 0.1 с → 0 сегментов; исправленный раннер
     `scripts/nemotron_compare_online_run.py` (production-код не тронут).
     Файлы: `scripts/nemotron_real_audio_download.py`, `nemotron_real_audio_run.py`,
     `nemotron_make_listen_wavs.py`, `nemotron_make_timeline.py`,
     `nemotron_compare_online.py`, `nemotron_compare_online_run.py`; результаты:
     `reports/NEMOTRON_AUDIO_TEST/2026-11-16_г_Ставрополь_ул_50_лет_ВЛКСМ_43_А/`
     (audio.wav, diarization.json/csv, speaker_statistics.csv, timeline.html с
     дорожками/зумом/пер-сегмент-плеером, report.md, experiment.json,
     manifest.json, listen/*.wav, diarization_online_comparison.json).
 - [x] **Веб-стенд «Nemotron Diarization» `/nemotron-diarization` (2026-11-17) — DONE.**
     Автономный bench, повторяющий offline-стенд: выбор магазина/даты/окна +
     availability, запуск/отмена/повтор, прогресс, таймлайн по спикерам
     (zoom/playhead/click-сегмент), плеер (свободный/сегмент/спикер/интервал),
     сегменты + чипы, статистика по спикерам + гистограмма, экспорт, история с
     переоткрытием. Инференс — **Triton HTTP** (`requests`, без gRPC → работает
     и в production-образе :8000); один `session_id` на эксперимент, чанки
     1/2/4/8 с (default 2), последовательно; S3-окно → wall-clock WAV с
     zero-pad реальных пауз (модельный таймлайн == дневной); состояние модели
     освобождается `is_last` при done/cancel; параллельный запуск того же
     `session_id` блокируется; авто-загрузки/рестарта Triton НЕТ (не-READY → 503
     с командой ручной загрузки). Результаты только в
     `reports/NEMOTRON_DIARIZATION_BENCH/<DATE>_<STORE>_<START>_<END>/` (:8010 —
     `tests/reports/...`): audio.wav, diarization.json/csv,
     speaker_statistics.csv, experiment.json, report.md, manifest.json,
     timeline.html, progress.json, diarization_partial.json; registry +
     rehydration с диска. Официальный 20-мин прогон 12:23–12:43 (Ставрополь
     43_А, 2026-11-16): **4 спикера, 224 сегмента, 298,9 с речи, 10,1× realtime**,
     600/600 чанков, `freed=true`, все валидации зелёные; 16-пунктный тест —
     пройдено (вкл. persistence после restart контейнера, error-path, cancel).
     Изменения только additive: `stats_service/nemotron_bench.py`,
     `stats_service/nemotron_bench_page.py`, `api.py` +25/−0 (guarded include +
     nav); production-модели, VAD/ASR, Kafka/PG/S3, compose, git не тронуты.

## P2 (позже — детали и косметика)

- [ ] Остальные классификационные детали (loss_reason, тонкости role/mission) и
      косметические улучшения отчёта (XLSX/PDF) — не в ущерб GT-качеству (P0/P1).
- [ ] Permissions: файлы `reports/final_transcript_report_2026-09-03*` owned by `root` —
  привести к пользователю `developer` (иначе batch может не перезаписать).
- [ ] Удалить из `COMPARISON.md` устаревшие строки (сравнение OLD vs NEW по 8-25…09-01),
  когда появится новый baseline с P0-разделением. Пока оставить как исторический snapshot.
- [ ] Очистка `_experiment_baseline_08-27.json` и `/reports/документы продаж за 27.08.2026.xlsx`
  — решить: держать как эталон, или перенести в `regression_new/`. Пока — не трогать.
- [ ] Тесты: покрывают `client_id` numbering, PDF, segmentation — расширить на сценарии
  «несколько покупок в одном блоке реплик» (связано с P0).

## DONE (история, не активные)

- [x] **PF-модель в репозитории + страница `/diarization-test` (2026-11-12).**
    `models/diarization_online_pf/` — воспроизводимый каталог модели (код md5 `83ac0723…`/
    `691da583…`, diff'ы в `patches/`, PATCH.md/README/CHECKSUMS/MOUNT.md,
    `scripts/prepare_model_dir.sh`). Страница в `stats_service`
    (`stats_service/diarization_test.py` + guarded include в `api.py`): WAV→PCM 16 kHz mono,
    paced gRPC-клиент, PARTIAL/FULL, pause/resume/cancel, экспорты. Тесты — **30/30**
    (реальный WAV, реальный Triton; драйвер `scripts/test_diarization_page.py`).
    Подключение: `docker cp` + gRPC load (вариант A, без перезапуска); модель в READY.
    Production не тронут (md5 production-модели сверены до/после; :8000 не пересобирался).
    Отчёт: `reports/PF_MODEL_REPO_AND_TEST_PAGE_REPORT.md`.
- [x] **LLM-based segment merging (2026-10-23):** реализован новый модуль `segment_merge_llm.py` для
  определения принадлежности соседних сегментов к одному диалогу с помощью LLM:
  - Промпт анализирует тексты двух сегментов и принимает решение об объединении
  - Учитывает семантическую связность, вопрос-ответ, смену тем, продолжение разговора
  - Сохраняет связь с исходными сегментами через `_original_segment_ids`
  - Интегрирован в `run.py` через флаг `--segment-merge-llm`
  - Автоматические тесты в `scripts/test_segment_merge_llm.py` (15/15 пройдено)
- [x] **Вторичная пересегментация (2026-10-23):** переписан `segment_merge.py` для восстановления
  целостных диалогов из первичных сегментов. Новая логика:
  - Объединять сегменты с gap=0 (главный случай проблемы)
  - Использовать семантические признаки (продолжение, вопрос-ответ, общие темы)
  - Сохранять исходные сегменты и классификации через `_original_segment_ids`
  - Автоматические тесты для всех сценариев (A-F) в `scripts/test_segment_merge_scenarios.py`
  - Проверено на реальных данных: найдено проблемные случаи (segment_016+018, segment_074+075)
  - Интегрирован в `run.py` через флаг `--segment-merge` (по умолчанию ВЫКЛЮЧЕНО)
- [x] **Механизм объединения связанных сегментов (2026-10-22, устарел):** старая версия
  `segment_merge.py` была слишком консервативна (не объединяла gap=0, score>=0.95).
  Заменена новой реализацией 2026-10-23.
- [x] **Итерации сегментации 2026-09-03 (segmentation-only):** root-cause по SPLIT
  (`regression_0903/split_analysis_iter01.*`, `overlap_check.py`), две попытки фикса —
  **iter_04** (prompt SPLIT-protection, REGRESSED → reverted) и **iter_04b** (merge-only
  boundary review, SPLIT 11→24 но MISSED 23→14). Итог: **iter_01 = лучший baseline**;
  SPLIT≈11 отчасти лимит GT-качества. Детали: `regression_0903/ITERATIONS_0903.md`.
- [x] **Session 2026-09-04**: полный backfill всех 13 дат через `run.py` (LLM 27b), валидация
  **ALL FINAL VALID + ALL PDF VALID** (coverage 100%, unassigned=0, dup=0, llm_errors=0 по всем),
  бэкап старых finals в `/tmp/opencode/final_backup_20260904_161738/`. Разбор самых длинных
  диалогов **ПОДТВЕРДИЛ** P0-симптом: 08-27 client_3 (3×приветствие) и 08-25 client_11 (2×) —
  несколько клиентов не разделены в одном финальном диалоге. НЕ исправлено (рефакторинг запрещён).
- [x] LLM-сегментация с `client_id` realtime только как debug/нумерации (не источник истины) — в `segmentation.py`.
- [x] PDF-отчёт без session_ids / client_id / raw JSON / CoT; из тех же `final_rows`, без LLM — `pdf_report.py`.
- [x] Backfill всех дат через `batch_run.py` (08-27 и 08-28 в т.ч.), бэкап старых finals в `reports_root_backup/`,
  raw transcripts не тронуты.
- [x] Sales GT эксперимент (`sales_gt.py`, флаг `--sales-ground-truth`) — отдельный режим, по умолчанию off.
- [x] Baseline sales GT 08-27: `_experiment_baseline_08-27.json`.
- [x] Validation-скрипты: `validate_finals.py`, `validate_pdfs.py`, `summary.py`.
- [x] Re-split длинных dialog-сегментов (LLM, включён по умолчанию, `--no-resplit` для отключения) —
  первичный механизм: см. проблему P0 (механизм есть, качество надо поднять).
- [x] Production-конфиг LLM: `qwen3.8:27b` @ `172.18.0.1:11434`, ctx 131072, predict 128000,
  workers 1, retries 2, confidence_min 0.6 — зафиксирован в `CURRENT_STATUS.md`.
- [x] Regression NEW vs OLD — `COMPARISON.md`, `regression_new/` (8 дат, текущий код).
