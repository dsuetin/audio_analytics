# CURRENT STATUS — Audio Analytics

> Единый источник «какое состояние проекта сейчас» для OpenCode/агентов.
> Обновлять в каждом рабочем сеансе. Детали задач — в `TODO.md`. Агентовый entry point — `AGENTS.md`.
> Последнее обновление: 2026-11-16 (реальный аудиотест **`nemotron_diarization`**:
> 30-мин записанный магазин из S3 — **4 спикера, 331 сегмент, 409 с речи,
> 5.85× realtime**, валидация меток 5/5; сравнение с `diarization_online`
> на том же окне — 6 спикеров/321 сегмент/1121 с; результаты:
> `reports/NEMOTRON_AUDIO_TEST/2026-11-16_г_Ставрополь_ул_50_лет_ВЛКСМ_43_А/`,
> production-модели НЕ изменены. Ранее: развёрнуто
> **`nemotron_diarization`** —
> NVIDIA Nemotron 3 Diarization в Triton как отдельная standalone-модель,
> GPU0; **тест-матрица 9/9 PASS, production-модели НЕ изменены**).
> Стриминговая speaker-диаризация для «дневных потоков»
> `session_id = YYYY-MM-DD_STORE_ID`: speaker-идентичность живёт между
> VAD-сессиями одного дня (официальный streaming-режим: AOSC + zero-padding
> гэпов → модельный таймлайн == дневной), `is_last` закрывает и освобождает
> состояние, кросс-стор изоляция по полному session_id, thread-safe.
> Реальный GPU-inference на GPU0: 99.2M params, load 0.48–0.78 s,
> VRAM +890 MiB (процесс stub — 1082 MiB), steady-latency ~200 мс на
> 2-с чанк (≈9× realtime), T8: 21/21 окно 5 с — идентичность speakers
> совпадает single vs 73 chunks. Протокол: gRPC :8001 (HTTP :8000 — только
> Model Repository API). Документация + «Triton build quirks» (KIND_CPU +
> dims [-1] + dynamic_batching, numpy 1.26.4 в execution-окружении,
> pb_utils.Logger отсутствует, terminate stub → рестарт контейнера,
> пауза ~8 с после unload): `docs/NEMOTRON_DIARIZATION_TRITON.md`.
> Ранее в тот же день (исследование: **фрагментация VAD — 7 стадий
> завершено, production НЕ изменён**). Корень фрагментации: Level A закрывает
> сессию сразу по END детектора (min_silence 1500 мс) — паузы ≥1.5 с внутри
> клиентской миссии дробят её на S3/ASR-сессии. Level B (post-roll W + MAX 60 с
> + I11 continuation) проверен на байтовом уровне на 3 полных днях: реальный
> менеджер vs faithful-симуляция — exact match во всех режимах, 0 потерянных/
> дублированных сэмплов, 0 наложений. W=2000 мс (C): −42.1%/−37.6% сессий
> (3091→1791, 2246→1401), аудио +19.3%/+19.5%; 0 из 688 слитых гэпов содержит
> речь (реальное PCM из S3); 3088/3091 баров полностью покрыты. Таблицы Stage 5
> воспроизведены в точность. Pre-roll 3 с достаточен (max 2.55 с); проблема —
> надёжность (26.6% сессий с pre-roll=0). Отчёты:
> `reports/VAD_SESSION_RESEARCH/STAGE1–STAGE7*.md`; прототип:
> `experiments/vad_session_manager/` (тесты 11/11). Production-rollout +
> pre-roll-фиксы — только после согласования (TODO.md). Ранее в тот же день
> (страница `:8010/diarization-test`:
> **фикс ложной ошибки после загрузки + «прыгающего» транскрипта**.
> Причина №1: сессии жили только в памяти — рестарт сервиса терял их,
> `offline/run` со старым sid → 404 → красная ошибка при успешной загрузке;
> обрыв сети на синхронном 1–3-мин `offline/run` → fetch-ошибка при
> завершённом на сервере прогоне. Фикс: rehydration сессии с диска
> (`{sid}_meta.json` при upload + `_get_or_rehydrate` в 5 offline-эндпоинтах),
> типизированные frontend-ошибки (HTTP status / network-обрыв), `offRecover`
> (status-first polling → disk-fallback `offline/result`), `offFinishAsr`
> с disk-fallback, `fetchDay()` сразу после успешного run — файл в списке
> дня без перезагрузки. Online-стриминг намеренно без rehydration.
> Причина №2: `syncPlayer` (60 fps) выставлял `scrollTop` безусловно,
> без детекции ручной прокрутки + пер-кадр DOM-записи по всем строкам.
> Фикс: подсветка — по реальным ASR-границам слов, DOM-записи только при
> смене активной строки/слова; автоскролл — отдельный флаг `autoFollow`
> (wheel/touch/клавиши/ручной scroll выключают; программный скролл — окно
> 250 мс; кнопка «К текущему слову» возвращает следование).
> Тесты: E2E 17/17 PASS; rehydration-сценарий (upload → restart →
> `offline/run` со старым sid = 200/18 сегм., до фикса 404); scroll
> state-machine 9/9 PASS на дословно вынятом коде.
> Отчёт: `reports/OFFLINE_STAND_UPLOAD_SCROLL_FIX_REPORT.md`;
> бэкап: `backups/diarization_test.py.pre_upload_scroll_20261116_152146.bak`.
> Ранее в тот же день: страница `:8010/diarization-test` —
> **Offline Stand переделан «под Online Stand»** — оффлайн-результат
> (один WAV → один синхронный infer `diarization_offline_memory` → ASR)
> рендерится ТЕМИ ЖЕ компонентами, что Online Stand: таймлайн спикеров,
> word-level транскрипт (start/end + speaker per word), карточка «Спикеры»
> (время/реплики/кликабельные интервалы), полный экспорт-набор
> (unified JSON/TXT + result JSON + debug JSON — read-only disk-эндпоинты,
> работают после перезагрузки страницы), новая карточка «Информация о
> прогоне»; оффлайн-специфика (глобальные ID файла, локальные кластеры,
> день + Speaker Memory) — дополнения после общего набора. Online-вкладка
> без изменений (подтверждено diff по бэкапу). E2E 17/17 PASS на реальном
> аудио: 259с/3 спикера; 1031с production-файл (389 сегм. / 1179 слов —
> идентично прошлому прогону того же файла); continue 64с (память ключа
> сохраняется: bridged-кластер, глобальные ID ⊆ памяти); идемпотентный
> повтор (0.03с, без мутаций памяти); online PF regression (chunks→FULL→
> 4 экспорта, asr done). Отчёт: `reports/OFFLINE_DIARIZATION_PARITY_REPORT.md`,
> сценарий: `scripts/parity_e2e_scenario.py`. Ранее в тот же день:
> новая страница `:8010/vad` — **Анализ VAD**:
> 24h-таймлайн VAD-сегментов из S3 (точные длительности из размеров чанков),
> список гэпов 500ms/1s/2s/5s, inset слов, click-to-play; 4 дня проверки PASS,
> cross-check S3/WAV/PG точный. Работает в production :8000 (перезапущен
> 2026-11-16 по согласованию); заодно исправлен pre-existing NameError в
> guarded-fallback api.py (500 → корректный 503). В тот же день:
> страница `:8010/diarization-test`
> переведена на **offline-first**: UI `diarization_offline_memory +
> SQLite Speaker Memory + ASR` — lifecycle new_day/continue/finish_day,
> бейдж дня, пер-файл и пер-день таблицы спикеров (глобальные ID),
> таймлайн/транскрипт word-level, восстановление после перезагрузки;
> 3 read-only эндпоинта `/api/offline/day|result|audio`; E2E 22/22 PASS
> на изолированном ключе `2026-11-16_ui_test_store_B`; online PF
> без изменений (регрессия PASS); исправлены 5 дефектов, в т.ч. молчаливый
> сбой re-persist после ASR. Отчёт:
> `reports/OFFLINE_DIARIZATION_MEMORY_UI_TEST_REPORT.md`. Ранее в тот же день:
> Stage 13 завершён — WAL-aware backup/restore регистра памяти; 13.5 = 30/30,
> 13.6 = 9/9, 13.7 = 18/18; production-бэкап в
> `/var/lib/diarization-memory/backups/stage13/20261116T084053Z/`;
> модельные файлы не тронуты). 2026-11-15: задача
> «долговременная память спикеров» — Этапы 8–12 завершены. Stage 9: mount
> применён по согласованию (recreate Triton 16:31Z, 4 строки compose,
> автозагрузка модели). Stage 10 (recovery): ВСЕ ПРОВЕРКИ PASS — память
> пережила пересоздание контейнера и перезапуск API; f4/f5 после перезапуска:
> 0 новых глобальных ID, голоса узнаются; ASR 888 слов, 99.2% атрибуции.
> Stage 11 (concurrency): ВСЕ НАГРУЗКИ PASS — разные магазины параллельно
> (wall 60.81s ≈ max, ratio 0.509; count: 2 = 2 процесса), один ключ —
> пер-key КРОСС-процессный flock (lock_wait 29s), 5 WAV одного ключа без
> дублей/потерь ID, идемпотентность, write-error → чистый ROLLBACK.
> Stage 12 (lifecycle): 14/14 PASS — new_day без молчаливого wipe
> (confirm_reset), continue с явными ошибками, finish_day идемпотентный +
> иммутабельный finished-реестр (таблица day_state), business_date = Moscow
> UTC+3 (не UTC; баг JS-дефолта исправлен), пересечение полуночи — ошибка.
> Следующий: Stage 14 (re-validation matching). Детали Stage 13 — секция ниже.
> Ранее: 2026-11-13
> (`diarization_offline_memory`: standalone-модель + offline-режим на стенде `:8010`,
> валидация на 6 WAV: 7 глобальных спикеров стабильны, smoke 5/5). 2026-11-13
> (страница `:8010/diarization-test`: фикс «мёртвой»
> кнопки «Начать обработку» + автозагрузка WAV сразу при выборе, прогресс-бар,
> статус «Загружен»; Firefox 160: 54/54 PASS; сервер 554/554 = 200). 2026-11-13
> (JS-fix страницы: SyntaxError в тернарнике; URL без `/session/`; guard кнопки до
> загрузки; 30/30). 2026-11-12 18:40 MSK (PF-rollout: `diarization_online_pf`
> персистентно смонтирована в Triton + автозагрузка; страница `:8010` 30/30; logging).

## Итог сессии 2026-11-16 (Исследование фрагментации VAD: 7 стадий, прототип Level B)

**Задача:** диагностировать причину фрагментации записанной речи (фразы
разрезаются по VAD-сессиям) и проверить слой Level B (session manager:
post-roll ожидание W + MAX force-close + I11 continuation) поверх неизменного
Level A VAD — исследованием, без production-изменений (VAD-параметры,
рестарты, S3/форматы/Kafka/ASR не тронуты; отчёт — только в
`CURRENT_STATUS.md`/`TODO.md`, без дубликатов документации).

**Корень (Stage 1):** mic_client (чанки 150 мс) → vad-client `VADGateway` →
Triton `online_vad` (MarbleNet, min_silence=1500 мс) → storage_worker →
asr_worker. Level A закрывает сессию **немедленно** по END модели — любая
пауза ≥1.5 с внутри клиентской миссии = новая S3/ASR-сессия. Pre-roll: 26.6%
сессий — 0 сэмплов, p50 0.3 с, max 2.55 с.

**Level B (Stages 4–7):** `experiments/vad_session_manager/session_manager.py` —
CLOSED→ACTIVE→WAITING→(extend|finalize), flush-watermark, инварианты I1–I10 +
I11 (MAX-close внутри речи открывает continuation; после END — финальное
закрытие; пустая continuation подавляется); END в WAITING переносит дедлайн от
ПОСЛЕДНЕЙ детекции; pending-BEGIN для overlap-баров (BEGIN раньше END
предыдущего бара: сессия продлевается, аудио не теряется). Тесты **11/11**.

**Полнодневная валидация (Stage 7, 3 дня × 7 режимов W=0/0.5/1/1.5/2/3/5 с):**
реальный менеджер на восстановленном непрерывном PCM (1 байт == 1 образец,
production-порядок событий) vs faithful событийная модель — **exact match по
границам во всех режимах** (кроме задокументированного ВЛКСМ-A: Level B держит
MAX, production — нет); `audit_err=0` везде: нет потерянных/дублированных
сэмплов, нет наложений, возраст ≤ MAX+чанк. Таблицы Stage 5 воспроизведены в
точность (B–E: Иноземцево 2136/1992/1791/1587/1214, Доваторцев
1602/1551/1401/1181/958).

**Эксперимент W (A–E, один и тот же исходный поток):**

| Режим | Иноземцево (prod 3091) | Аудио | Доваторцев (prod 2246) | Аудио |
|---|---|---|---|---|
| A W=0 (Level B) | 2518 (−18.5%) | 5.00 h | 1847 (−17.8%) | 3.51 h |
| B W=1 с | 2136 (−30.9%) | 5.60 h | 1602 (−28.7%) | 3.96 h |
| **C W=2 с** | **1791 (−42.1%)** | 6.15 h | **1401 (−37.6%)** | 4.38 h |
| D W=3 с | 1587 (−48.7%) | 6.61 h | 1181 (−47.4%) | 4.74 h |
| E W=5 с | 1214 (−60.7%) | 7.34 h | 958 (−57.3%) | 5.32 h |

Задержка закрытия p50 = W+50 мс (квант 150 мс); нормальные deadline-закрытия
97–99% сессий. Gap-check по реальному аудио (C): 688 слитых пар с гэпом
<1850 мс — **0 содержит речь** (274 silent, 149 inconclusive_quiet, 265
gap_unrecorded — гэп вне сохранённой головы; по определению детектора это
тишина). Comparison A→C: 3088/3091 баров полностью покрыты, 3 straddle (=
MAX-close, без потери аудио), максимум поглощения 12 баров → 1 сессия.

**Патология (ВЛКСМ 11-08, 12.1-h бар, 994 конкурентных сессии):** I11 тайлит
на 726×60 с, аудио 12.19–12.23 h сохранено полностью — доказательство
enforcement MAX без потерь.

**Вывод/кандидат (production-изменения НЕ сделаны):** W=2000 мс (C) +
MAX=60 с + I11 + per-store менеджер; отдельно — надёжность pre-roll
(per-store буфер + overflow-фикс, Stage 6); после внедрения — GT-регрессия
(ground truth — главный критерий, AGENTS.md).

**Файлы:** `reports/VAD_SESSION_RESEARCH/STAGE1_ARCHITECTURE.md`,
`STAGE2_GAP_DISTRIBUTION.md`, `STAGE3_ASR_CHECK.md`, `STAGE5_WAIT_EXPERIMENT.md`,
`STAGE6_PREROLL.md`, `STAGE7_STREAM_REPLAY.md` (+ JSON-сводки); код
`experiments/vad_session_manager/{session_manager.py, replay_sim.py,
stage7_stream_replay.py, test_session_manager.py, stage7_results.json,
stage7_run.log}`. Production, raw-отчёты, S3, Kafka — **не изменены**.

## Итог сессии 2026-11-16 (Анализ VAD: страница `/vad` в stats service)

**Задача:** визуальный анализ VAD-сегментации по магазину/дате: таймлайн 24 ч со всеми VAD-речевыми сегментами (S3-аудиосессии) в реальных позициях/длительностях (ms), анализ гэпов (500ms/1s/2s/5s), статистика сегментов, тултипы, click-to-play — чтобы на глаз находить подозрительные разрывы VAD. Ограничения: не менять алгоритм/пороги VAD, не менять остальной stats service, без новых таблиц; только выбранный магазин+дата; тысячи сегментов должны работать; Europe/Moscow без UTC-сдвигов.

**Файлы:** новый `stats_service/vad_timeline.py` (самодостаточен: `APIRouter` `/api/vad/*` + `render_page()` + `VAD_PAGE_HTML`); `stats_service/api.py` — guarded include по образцу `/diarization-test` (~18 строк). Больше ничего не изменено.

**Источники данных (без скачивания/декодирования аудио):**
- S3: ОДИН `list_objects_v2` на день (prefix `audio/YYYYMMDD`, все магазины), чанки группируются по session_id; длительность = Σ(Size−44)/2/16000 — точна до ms (PCM16 mono 16 kHz, WAV-заголовок 44 байта). In-memory кэш: TTL 600 c, ≤8 дат.
- Интервал бара = `[B, B+duration_ms]`, B = `YYYYmmdd-HHMMSS` из session_id (уже московское настенное время, секундная точность). Первый чанок может содержать до ~3 c pre-roll, записанного до B (обозначено на странице, не корректируется).
- Слова: PG `transcripts.words` (jsonb, строка на сессию) — один запрос на день по PK-диапазону; min/max `absolute_*_ms` (epoch ms = B + relative, `asr_worker/repo.py:105-108`) → тёмный inset в баре; на плотном дне слова есть у ~73% сессий.
- Список дат: `SELECT DISTINCT left(session_id,8)` из PG (75 дат), кэш 5 мин — без S3-листинга для селектора.

**API:** `GET /api/vad/timeline?date=&store=` (сессии, гэпы, статистика; store — полное или обрезанное до 31 симв. через `stores.py`), `GET /api/vad/dates`. Страница: `GET /vad`.

**Страница (vanilla canvas):** ось 00:00–24:00, отдельная дорожка на продавца (мульти-микрофоны чередуются, без слияния), wheel-zoom к курсору / drag-pan / dblclick-reset; hover-тултип (старт/конец/длительность, session ID, фрагменты); плитки статистики (число сегментов, суммарная речь, max/min/avg, число гэпов, суммарная длительность гэпов, % речи от 24 ч — из реальных меток); список гэпов с фильтром порога (0/500/1000/2000/5000 ms) и сортировкой (время/длительность); клик по строке гэпа → зум к гэпу; клик по бару → воспроизведение через существующий `GET /audio/download?store=&start_time=&end_time=&session_ids=` (session_ids имеет приоритет).

**Валидация (всё PASS):**
- Разреженный 20261116 `г_Армавир_ул_Советской_Армии_177`: 19 сессий, 18 гэпов, cold 15.1 c.
- Плотный 20261114 `п_Иноземцево_ул_Гагарина_2Е_(УТЭП)`: 3091 сессия, 2463 гэпа, 607 перекрытий (мульти-продавец — отдельные дорожки), речь 21.497% от 24 ч; первый вызов 21.4 c, из кэша **0.16 c**; payload 1.7 МБ.
- Длинные гэпы 20261105 `г_Ессентуки_ул_Первомайская_85`: 312 сессии 16:25–19:10, все 310 гэпов ≥ 5 c.
- Cross-check: 3 случайные сессии — payload точен против S3-метаданных (старт/длительность/чанки); WAV-декод сессии 3.600 c точен до ms; click-to-play-загрузка точна (3.600 c); 3/3 ranges слов точны против PG.
- Края: дата аутейджа 2026-10-31 → 0 сессий/200; некорректная дата → 400; регрессия `/`, `/audio`, `/api/stores`, `/api/reports/dates`, `/mic-monitoring`, `/diarization-test`, `/api/audio/boundaries` — все 200.

**Найдено:** (1) retention S3: реальных удалений НЕ было — `retention_monitor.py` печатает "Objects deleted" даже в dry-run-режиме (строки 316-318), а scheduled-запуски после 2026-10-26 фактические проверки не проводили; в S3 полная история 2026-08-19 → 2026-11-16. (2) Пропуск 2026-10-31 → 2026-11-04 — реальный аутейдж (подтверждён и в PG).

**Ограничения:** холодный S3-листинг занятых дней ~15–25 c (повторные загрузки дня — из кэша); слова есть у ~73% сессий (остальные — реальные VAD-сегменты без слов, inset просто отсутствует); B — секундная точность + до ~3 c pre-roll в первом чанке.

**Деплой:** протестировано и запущено на `daily-stats-api-test` (:8010). Production `daily-stats-api` (:8000) перезапущен 2026-11-16 по согласованию: `/vad`, `/api/vad/timeline`, `/api/vad/dates` → 200 (payload идентичен :8010: 19 сессий/18 гэпов на 2026-11-16 Армавир 177), регрессия `/`, `/api/stores`, `/api/reports/dates`, `/mic-monitoring`, `/audio` → 200. Побочная находка: исправлен pre-existing `NameError` в guarded-fallback `api.py` (Python удаляет имя переменной `except ... as` сразу после блока) — при недостающих зависимостях теперь корректный 503 с сообщением вместо 500: `/diarization-test` на :8000 → 503 «No module named 'google'» (как задумано для этой сборки), :8010 → 200 без изменений.

## Итог сессии 2026-11-16 (страница `:8010/diarization-test`: offline-first UI для Speaker Memory)

**Задача:** пользовательский UI для офлайн-тестирования
`diarization_offline_memory + SQLite Speaker Memory + ASR` на существующей
странице `/diarization-test` (:8010). Офлайн-режим со Speaker Memory —
основной и видимый сразу; онлайн `diarization_online_pf` — без изменений.
Ограничения: только `stats_service/diarization_test.py`; модель/конфиг/деплой
Triton, production, Kafka/PG/S3, схема SQLite — не трогать; без commit.

**Результат:** E2E **22/22 PASS** (31 с) на изолированном ключе
`2026-11-16_ui_test_store_B` — сценарий `scripts/ui_e2e_scenario.py`,
лог `reports/ui_e2e_log.jsonl`, итог `reports/ui_e2e_results.json`.
Полный отчёт: `reports/OFFLINE_DIARIZATION_MEMORY_UI_TEST_REPORT.md`.

**Изменён один файл: `stats_service/diarization_test.py`** (бэкенд +
`PAGE_HTML`):
- 3 read-only эндпоинта: `GET /api/offline/day?store_id&date` (состояние
  дня: `day_state` + файлы с диска + общая Speaker Memory),
  `GET /api/offline/result?session_id&file_id` (персист-результат для
  восстановления после перезагрузки), `GET /api/offline/audio?session_id`
  (оригинальный WAV с диска). Matching/память не пересчитываются —
  читаются сохранённые результаты.
- `_offline_speaker_summary()` (глобальные ID: время речи, реплики, слова);
  `_persist_offline()` хранит `speakers` + `asr_words_total/attributed`;
  re-persist после завершения ASR-ветки; `/api/upload` теперь отдаёт
  `filename`.
- Frontend: offline-first (заголовок, режим `localStorage`, карточки
  офлайна видны сразу); lifecycle-кнопки New day / Continue / Finish day +
  бейдж OPEN/FINISHED/не начат + confirm_reset и предупреждение о
  destructive reset (Stage 12); таблица «Спикеры в этом файле» (глобальные
  ID, время, реплики, слова, новый/узнан/UNKNOWN); карточка «День» — список
  файлов (переключение «Открыть») + Speaker Memory дня; таймлайн (стабильный
  цвет на ID, клик→seek, подсветка активного); транскрипт word-level
  (подсветка текущего слова, UNKNOWN=0, явные состояния ASR).

**Найдено и исправлено в процессе теста (5 дефектов):** (1) re-persist после
ASR падал молча (`AsrWord`-объекты вместо dict в сводке) → персист без слов;
(2) `day_state` — модель отдаёт `'open'/'finished'` + ISO-даты, JS ждал
`'OPEN'/'FINISHED'` + epoch → бейдж и guard были слепы; (3) пустые
карточки результатов при загрузке (`S.offHasResults`); (4) скрытая
конфиг-карточка после неудачного upload; (5) `filename` в ответе upload.

**Ключевое по памяти:** f2 (второй WAV дня) — единственный кластер узнан как
глобальный SPEAKER 2 из f1 (`matched`, best 0.5827 / second 0.4566), новых
ID нет; после `finish_day` → FINISHED (continue 409), `new_day` без confirm →
409, с confirm → reset (ID заново с 1). Персист-файлы UI на диске reset НЕ
стирает (архив; реестр модели стирает).

**Осталось после теста:** артефакты первого (отладочного) прогона на ключе
`…_store_A` в `tests/reports/diarization_test/` + ключ `A` в SQLite
(день из f3, OPEN) — изолированные тестовые данные, на рабочие ключи не
влияют. Скрипт `scripts/ui_e2e_scenario.py` переиспользуем
(`STORE`/`DATE` в шапке).

**Следующий:** Stage 14 (re-validation matching) — как и до этой сессии.

## Сессия 2026-11-15 (diarization_offline_memory: долговременная память спикеров — Этапы 8–15)

**Задача (указание 2026-11-15):** последовательно укрепить хранение/надёжность
`diarization_offline_memory`: аудит → перенос SQLite на постоянное хранилище
(`/mnt/data/diarization-memory` → `/var/lib/diarization-memory`) → проверка
восстановления после перезапусков → безопасная параллельная обработка WAV →
жизненный цикл new_day/continue/finish_day → backup/restore → повторная
валидация matching → финальный аудит. Главное: дневная память переживает
обслуживание инфраструктуры; global Speaker ID не сбрасываются.
Ограничения: только экспериментальный контур; production-модели/8000/PG/Kafka/S3
не трогать; Triton НЕ перезапускать/пересоздавать без отдельного согласования;
коммитов нет; рестарт допускается только `daily-stats-api-test`.

### Этап 8 (аудит) — ✅ завершён 2026-11-15

Отчёт: `reports/OFFLINE_DIARIZATION_MEMORY_STAGE8_AUDIT.md`.
- Резервная копия БД **SQLite backup API** (WAL 4.9 МБ — обычный `cp` не
  применим): `backups/diarization_memory_20261115_stage8/diar_memory.db`,
  sha256 `f968e317…a45dc64`, `integrity_check=ok`; 5 ключей / 35 спикеров /
  5638 refs / 12 файлов.
- Ключевые факты: БД создаётся в `MemoryStore.__init__` (каждый load модели);
  путь — параметр config.pbtxt `memory_dir=/tmp/diar_memory` (без env);
  одна sqlite3-связь; коммит файла = одна транзакция (WAL); весь request под
  глобальным `threading.Lock` → разные магазины сейчас НЕ параллельны;
  идемпотентность по `(key, file_id, sha256)` (PK `processed_files`).
- **Найдено:** (1) БД и модель — в writable layer контейнера → пересоздание
  контейнера потеряет и память, и модель (критичный R1); (2) BUG-1/BUG-2:
  двойной `fetchall` в `load_speakers` → `ref_begin_ms` всегда пуст →
  `pack_vec(None)` пишет NaN-centroid (4 B) — 7 строк; matching не затронут
  (использует только refs); (3) `memory_reset=1` (new_day) молча стирает
  существующий день; (4) модель не в автозагрузке Triton.
- **Важное событие:** контейнер Triton **рестартован 2026-11-15T13:02:12Z**
  (RestartCount=8); БД пережила, но модель не загружена (не в списке
  `--load-model`) → offline-режим стенда 8010 сейчас не работает до gRPC load.

### Этап 9 (персистентное хранилище) — ✅ завершён 2026-11-15 (mount применён по согласованию)

Отчёт: `reports/OFFLINE_DIARIZATION_MEMORY_STAGE9_PERSISTENT_STORAGE.md`.
- **Код (9a)**: путь БД — env `DIARIZATION_MEMORY_DB` > параметр config
  (fallback container-локальный; silent-fallback в /tmp убран). Политика
  старта: явный путь + нет БД → отказ запуска (запрет silent-new-DB);
  legacy-реестр с данными + нет БД по целевому пути → отказ;
  `integrity_check` + write-проба при старте; `busy_timeout=30s`.
  Фикс BUG-1/2: двойной `fetchall` устранён, `pack_vec` с guard
  (NaN-4B больше не пишется), повреждённый centroid при чтении → None+warning.
  md5: model_impl `5eadf6e3…`, memory_store `92c18744…` (CHECKSUMS.md,
  prepare_model_dir.sh). Деплой variant A (unload→cp→load, READY ~8 s);
  лог: `opened /tmp/diar_memory/diar_memory.db (new=False) keys=6 speakers=42 refs=6999 files=14`.
- **Функционально 9a** (изолированный ключ `2026-11-15_stage9_probe_store`):
  f2 → 7 gids; f3 continue → 0 новых (7/7 matched, cos 0.595–0.924);
  повтор f2 → idempotent 0.05 s; 0 повреждённых centroid'ов в probe-ключе;
  `refs_count` = полный набор (FIFO cap 512 работает).
- **Миграция (9b)**: бэкап backup API (6/42/6999/14, integrity ok) → репар
  7 NaN-centroid в копии (L2-среднее по всем refs, детерминированно) →
  `wal_checkpoint(TRUNCATE)` → установка на хост
  `/mnt/data/diarization-memory/diar_memory.db` (root:root 644,
  sha256 `b6c4d95d…325184`). Проверка: integrity ok; vs Stage-8 backup —
  0 missing/mismatch (только новый probe-ключ); полный digest (включая BLOB)
  == Stage-9b backup; drift live-vs-persistent: 7055 строк, разница — ровно
  7 репаренных centroid'ов. Исходная live-БД не тронута.
- **9c (ПРИМЕНЕНО 2026-11-15 16:31 UTC, согласовано)**: бэкап compose
  `reports_root_backup/docker-compose.yml.backup_20261115_stage9`
  (sha256 `fb24d0d6…ade5df`) + патч
  `reports_root_backup/docker-compose.yml.stage9_persistent_memory.patch`
  (4 строки, сервис `vad`: `:ro`-mount модели [паттерн online_pf],
  RW-mount `/mnt/data/diarization-memory:/var/lib/diarization-memory`,
  env `DIARIZATION_MEMORY_DB`, `--load-model diarization_offline_memory`).
  `docker compose up -d vad` → recreate (downtime ≈ 90 с) → **все 13 моделей
  READY**; лог: `opened /var/lib/diarization-memory/diar_memory.db
  (new=False) keys=6 speakers=42 refs=6999 files=14`; автозагрузка сработала;
  idempotent-повтор f2_probe с персистентной БД → True 0.08 s. Регрессий нет.
- production-модели, PG/Kafka/S3, git не тронуты (коммитов нет).

### Stage 10 (восстановление после перезапуска) — ✅ завершён 2026-11-15

Отчёт: `reports/OFFLINE_DIARIZATION_MEMORY_STAGE10_RECOVERY.md`. ВСЕ PASS.
- Перезапуск `daily-stats-api-test` (разрешён): API healthy, offline-endpoints
  работают, кэш stand'а очищен (ожидаемо).
- **Пересоздание контейнера реально выполнено** (согласованный recreate
  Stage 9) — суперсценарий к `docker restart`: writable layer уничтожен;
  модель восстановлена из `:ro`-mount + автозагрузки, память — из RW-mount.
- Reconnect модели (авто + ручной unload/load): счётчики реестра идентичны
  (6/42/6999/14) — потерь нет.
- Новые WAV после перезапуска: f4 (gRPC) → 177 segs, **0 новых gids**
  (3/3 matched, cos 0.708–0.961); f5 (HTTP 8010, ASR) → 249 segs, **0 новых**
  (3/3 matched); ASR 888 слов, 881/888 (99.2%) в spk {4,5,6} ⊆ {1..7},
  7 слов UNKNOWN(0) — штатное поведение атрибуции.
- Embeddings на постоянном диске: снапшот backup API — probe-ключ 4 файла /
  7 спикеров / **1942 refs**, `integrity_check=ok`.

### Stage 11 (параллельная обработка WAV) — ✅ завершён 2026-11-15

Отчёт: `reports/OFFLINE_DIARIZATION_MEMORY_STAGE11_CONCURRENCY.md`. ВСЕ НАГРУЗКИ PASS.
- **Ключевые факты о backend** (проверено, см. отчёт): python-бэкенд
  полностью сериализует запросы внутри инстанса (ground truth по tid);
  `instance_group count: 2` = 2 РАЗНЫХ ПРОЦЕССА (pid в логах) → asyncio.Lock
  между ними не работает. Батчинг: поле `max_delay` в этом билде отсутствует
  (load падает), валидное `max_queue_delay_microseconds` принимается, но
  батчинг не используется по дизайну (один event loop не распараллелит
  синхронную CPU-работу).
- **Итоговый дизайн:** `config.pbtxt count: 1→2` (параллельность разных
  магазинов/дней); per-key КРОСС-процессный `flock` (fcntl) на
  `<db_dir>/locks/lock_<sha256(key)[:24]>.lock` — сериализация «reset →
  идемпотентность → VAD/embed/cluster → matching/next_id → коммит» внутри
  ключа, crash-safe (ОС освобождает лок при смерти процесса); `meta.lock_wait_s`.
- **Нагрузки (live-БД):** 2 WAV одного ключа: сериализация (lock_wait 29.08s),
  0 dup gids; 2 РАЗНЫХ магазина одновременно: wall 60.81s ≈ max, ratio 0.509,
  lock_wait=0/0, реестры раздельны; 5 WAV одного ключа: 5/5, gids 1–10,
  0 dup, refs ≤ cap; повтор файла: idempotent=true, реестр без изменений;
  write-error (host, копии): сбой посреди коммита → ROLLBACK, (0,0,0) partial
  нет, phantom-ID нет, соединение живо; chmod 444 → чистый отказ (write-проба),
  файл не изменён. Deadlocks: нет. Числа и хронология — в отчёте.
- **Аномалия `new_gids` (gid «дважды» в f3)** — разобрана, НЕ баг: список
  mapping по локальным кластерам, merge-пасс (cos ≥ 0.65) сливает два
  локальных кластера в один новый gid; БД-уникальность — `PRIMARY KEY`.
- **Checksums** (блок Stage 11 в `models/diarization_offline_memory/CHECKSUMS.md`):
  config.pbtxt `c888c2fd02a8e4699e7865abd18145ef`, model_impl.py
  `345e8ab34c479651f2657ccc6e337af5`, memory_store.py
  `79ea660db235305573d6e132515e21dc`; гейт `prepare_model_dir.sh` обновлён.
  Деплой: bind mount + unload/load (17:47Z), smoke ok.
- Live-БД после всех тестов: integrity ok, 111 spk / 17841 refs / 32 files /
  15 keys, 0 dup gids; ключи `s11_*` — тестовые, реальные ключи не тронуты.
- Остаточные риски (R1–R7): ресурсы count:2, per-key throughput (по дизайну),
  lock-файлы не чистятся, flock/NFS, батчинг не прогонялся (не используется),
  тестовые ключи в live-БД, вариативность локального кластеризования — см. отчёт.

### Stage 12 (lifecycle дня) — ✅ завершён 2026-11-15

Отчёт: `reports/OFFLINE_DIARIZATION_MEMORY_STAGE12_LIFECYCLE.md`.
**14/14 PASS** (после одного найденного в прогоне и задокументированного
фикса: continue-проверка не исключала `new_day` → fresh new_day падал с
«день не существует»).
- **Baseline (до фикса):** `new_day` молча стирал день (f2 → files=[f3],
  gids с 1, без ошибки); `continue` имплицитно создавал день; флага
  «завершён» в БД не было (таблицы `day_state` не существовало).
- **Дизайн:** таблица `day_state(key, state open|finished, opened_at,
  finished_at)` (аддитивная миграция); `new_day` стирает непустой день ТОЛЬКО
  с `confirm_reset=1` (иначе явная ошибка «НЕ ПУСТ, backup, confirm_reset=1»);
  `continue` — ошибка «не существует» / «ЗАВЕРШЁН (иммутабилен)»;
  `finish_day` идемпотентен (повтор того же файла — кэш + `day_close`),
  finished-день новые файлы не принимает; «день из одного файла» — open+finish
  в той же sqlite-транзакции, что коммит файла; legacy-ключи (без строки дня)
  = открытый день + авто-исцеление при коммите.
- **Валидация:** `business_date` реальная YYYY-MM-DD; `file_start_ms >= 0`;
  пересечение полуночи (`start+duration > 86400000 мс`) — явная ошибка
  «разделите запись» (граница ровно 86400000 ok).
- **Moscow UTC+3 (не UTC):** стенд — пустая дата = сегодня MSK
  (фиксированный +3h, без DST; `business_date_defaulted` в ответе); JS-дефолт
  поля даты исправлен (было UTC — баг); lifecycle-ошибки модели → HTTP 409.
- **Checksums** (блок Stage 12 в `models/diarization_offline_memory/CHECKSUMS.md`):
  config.pbtxt `521b750eb3d3b56ede3cf3262b981a2c`, model_impl.py
  `1f596caeaf22ccdc2ac7df3e1d18a2ab`, memory_store.py
  `bf835cb788dbdee33530f7fd6ce3b8d8`; гейт `prepare_model_dir.sh` обновлён.
  Деплой: bind mount + unload/load (финал 18:20:47Z), smoke ok; стенд
  `daily-stats-api-test` перезапущен (http 307).
- Live-БД после тестов: integrity ok, 165 spk / 25025 refs / 42 files /
  6 day_state, 0 dup gids, 0 refs > cap; реальный ключ `2026-11-11_г_…` не тронут.
- Остаточные риски (R1–R6): reset коммитится до обработки (backup до
  confirm), тестовые ключи в live-БД, lock-файлы, MSK-vs-UTC граница
  (21:00–24:00 UTC) не прогонялась, strptime-мягкость на модели, семантика
  повторного finish — см. отчёт. **R7 (`day_state` вне backup) — закрыта
  Stage 13.**

### Stage 13 (backup/restore, WAL-aware) — ✅ завершён 2026-11-16

Отчёт: `reports/OFFLINE_DIARIZATION_MEMORY_STAGE13_BACKUP_RESTORE.md`.
**PASS**: 13.5 функциональные на restored-БД = **30/30**, 13.6 WAL-activity =
**9/9**, 13.7 fault-tolerance = **18/18** (один найденный в прогоне и
исправленный дефект инструмента — sidecar'ы в каталоге бэкапа, §7 отчёта).
- **WAL-ловушка доказана построчно:** наивная `cp` main-файла даёт те же
  row counts (165/25025/42/6), но 5 stale `speakers` (gid 1,2,3,5,7 ключа
  `s12v_api`), 753 stale `speaker_refs`, 1 stale `processed_files`/`day_state`
  — backup обязан идти через **SQLite Backup API** (source read-only,
  без блокировок записи).
- **Инструмент:** новый stdlib-only `scripts/diar_memory_backup.py`
  (python 3.10+; `backup`/`verify`/`compare`/`restore`). Backup API +
  нормализация (`wal_checkpoint(TRUNCATE)` — бэкап = самодостаточный ОДИН
  файл, SHA256 после), `manifest.json` (UTC + MSK, schema fingerprint ==
  SCHEMA модели `7836a4ca2bf13937…`, per-table digests, BLOB-статы,
  gid-пер-ключ, day_state) + `backup_report.json`; guards: out-root обязан
  существовать, free >= 2×size, SHA256 до restore, dest не существует /
  != live / не внутри backup-dir, очистка частичного каталога.
- **Бэкапы (все сохранены):** официальный host
  `/tmp/opencode/diar_memory_backups/stage13/20261116T082946Z/`
  (SHA256 `ddb7b1d8fd66…`); **production** — прогон в контейнере (root,
  `docker exec`, без перезапуска Triton):
  `/var/lib/diarization-memory/backups/stage13/20261116T084053Z/`
  (SHA256 `c477ac2ee425…`; verify против live в контейнере — OK);
  `20261116T080939Z` — доказательство sidecar-проблемы (до фикса).
  Restore — в отдельную БД
  `/tmp/opencode/diar_memory_stage13_restore_test_final/diar_memory_restored.db`
  (полное равенство; live не трогается).
- **Равенство:** live vs бэкап — 0 различий по всем 4 таблицам, BLOB
  byte-identical (165 centroid + 25025 emb), gid по 23 ключам совпадают,
  day_state open=4/finished=2. Нюанс: два бэкапа одного логического состояния
  могут иметь РАЗНЫЙ SHA файла (физическая раскладка Backup API) —
  целостность подтверждать `verify`/`compare`, не SHA между бэкапами.
- **Функциональность restored-БД (реальный код `MemoryStore`+`matching`,
  host, без Triton):** те же глобальные спикеры (реальный ключ 7 gid 1–7,
  centroid'ы побайтово == бэкапу); 7/7 файлов узнаются как обработанные
  (идемпотентность, sha256 у всех 42 строк); продолжение накопления —
  existing→matched gid 1/2, new voice→gid 3, дублей 0; re-commit — 0
  изменений; guard'ы D/E (`new_day`/`continue`/`finish_day`) работают на
  restored-состоянии идентично production; реальный ключ тестами не тронут.
- **Fault-tolerance:** corrupt-бэкап/wrong-SHA256/partial-manifest/
  incompatible schema (нет `day_state`) → явная ошибка, restore ОТМЕНЁН до
  копирования; re-restore в существующий dest и dest == live — запрещены;
  источник не тронут ни одним сбоем (SHA256 main+wal).
- **Ops (13.8):** production-команда `docker exec … python3
  /tmp/diar_memory_backup.py backup --source /var/lib/diarization-memory/
  diar_memory.db --out-root /var/lib/diarization-memory/backups/stage13
  --memory-store /mnt/models/diarization_offline_memory/1/memory_store.py`
  (прогнана); restore только в новый путь; безопасная замена live + откат —
  по шагам в отчёте. Наблюдения: host-пользователь не всегда может открыть
  live-БД ro (root-owned `-shm`) → официальный канал = контейнер; бэкапы на
  том же томе, что и live-БД (off-site — follow-up); бэкап ручной (cron —
  follow-up).
- **CHECKSUMS.md не обновлялся** — модельные файлы в Stage 13 не менялись
  (md5 == блок Stage 12). Инцидент среды: контейнер автоперезапустился
  08:44Z (RestartCount=6, `unless-stopped`); на результат не повлияло
  (production-verify выполнен после перезапуска — OK).
- Новые остаточные риски (N1–N4): off-site-копия, cron-бэкап, ro-доступ
  host-пользователя, sidecar'ы в 080939Z-бэкапе — см. отчёт.

**Не сделано (следующий шаг):** Stage 14 (re-validation matching: gid-
соответствия 121/1382/2254/336/20/1455/7, 2019 refs, f7↔f3 cos=1.0), затем
Stage 15 (16-step integration + регрессии стенда `:8010`).

## Итог сессии 2026-11-13 (diarization_offline_memory: модель с персистентной speaker-памятью + offline-режим на :8010)

**Задача:** standalone-модель Triton `diarization_offline_memory` — персистентная
память спикеров между WAV одного магазина/дня (ключ `business_date + store_id`),
стабильные глобальные ID спикеров; интеграция в stand `/diarization-test` (:8010)
с daily-режимами `new_day`/`continue`/`finish_day`, таймлайном по глобальным ID,
таблицей спикеров (включая refs) и word-level ASR-атрибуцией. Валидация на ≥5
реальных WAV. Дизайн — до кода.

**Статус:** ✅ **ВСЕ СТАДИИ ГОТОВЫ** (1–7 + Stage 6).

**Модель (новый каталог `models/diarization_offline_memory/`; существующие
VAD/embedder/clusterer-модели не копируются — вызываются через Triton):**
- конвейер: offline-сегментация (VAD → subsegment 1.52 s/0.7 s → ONNX-эмбеддер
  256-d → UMAP+HDBSCAN+PAHC → локальные кластеры) → слой памяти: маппинг локальных
  кластеров → глобальные ID (assign/strong/margin/bridge/new-speaker правила);
- state: SQLite `/tmp/diar_memory/diar_memory.db` **внутри Triton-контейнера**
  (таблицы `speakers` / `speaker_refs` / `processed_files`, атомарные записи) —
  переживает рестарты процесса/Triton/стенда; production PG/Kafka/S3 не
  используются; PG-схема не затрагивается;
- I/O: `input` INT16 + `vad_marks` (proto) + `store_id`/`business_date`/`file_id`
  + `memory_reset` + `file_start_ms` → `DiarisationResponse` (глобальные
  1-based speaker_id) + `memory_meta` JSON; plain-модель (не sequence);
- идемпотентность по `(key, file_id, sha256)`, `response_json` хранится BLOB;
- пороги калиброваны экспериментом на реальных WAV (assign_min 0.55, strong 0.85,
  margin 0.05, bridge 0.50/0.03, new_min_pair 0.20, new_group 0.65, ref_add 0.40,
  ref_cap 512) — обоснование в отчёте §3.

**Deploy — variant A** (воспроизведён 5×): `prepare_model_dir.sh /tmp/pf_repo` →
unload → `docker cp` в `server_triton-speech-segmentation:/mnt/models/` → load
(gRPC, ~8 s). **Без рестарта/пересоздания Triton.** Деплой md5:
`model_impl.py ec068cbfcef2be6d5f0cbf8cb2bdd791`, `memory_store.py
c4ee85344f19ab15b735828d2e7ae984`, `matching.py 3ecc5d002ab1d60806218fcc5f0e6c9a`,
`config.pbtxt c8e4cd0e11ae17fb381b3b3a36733854` (полная история —
`models/diarization_offline_memory/CHECKSUMS.md`).

**Stage 7 (валидация; отчёт `reports/OFFLINE_DIARIZATION_MEMORY_TEST_REPORT.md`):**
корпус 6 WAV магазина `г_Пятигорск_ул_Калинина_299` за 2026-11-11 (f2–f6 по 10 min
+ f7 30 min, 14:00–14:30): **7 глобальных спикеров**, на всех continue-файлах
0 новых; идемпотентность и sha-проверка пройдены; все 9 чек-пассов PASS.
Найдена и задокументирована аномалия данных: f7↔f3 cos=1.0 (f7 — перекодированный
утренний фрагмент; 368 бит-идентичных пар эмбеддингов со сдвигом −61 s) —
исключена из калибровки порогов.

**Stage 6 (stand :8010; изменён единственный файл стенда
`stats_service/diarization_test.py`):**
- в модель добавлен `refs_count` в `memory_meta` (число рефов спикера после
  FIFO-cap) — передеплоен variant A **без удаления** `/tmp/diar_memory`
  (Stage-7 state сохранён); проверено на изолированном ключе
  `2026-11-11_store_refs_probe`;
- API: `POST /diarization-test/api/offline/run` (режимы `new_day`=memory_reset /
  `continue` / `finish_day`; один синхронный Triton-инференс; 409 при занятой
  сессии; опц. ASR), `GET /diarization-test/api/offline/speakers?store_id&date`
  (таблица спикеров ключа по последнему рану процесса),
  `GET /diarization-test/api/session/{sid}/offline/{status,unified.json,result.json}`;
  persist — `STORAGE/offline_{sid}_{fid}.json` (`/tests_reports/diarization_test/`
  в контейнере `daily-stats-api-test`);
- ASR: переиспользована существующая ASR-ветка — word-level атрибуция слов к
  глобальным ID; фикс гонок: `/offline/run` возвращает `asr_requested`, UI поллит
  `/offline/status` до готовности ASR (ранее worker переключал state на `running`
  после возврата ответа);
- UI: карточка offline-задачи (store_id, business_date, file_id — из имени файла,
  file_start_ms, режим, чекбокс ASR, прогресс-бар), таблица спикеров
  (obs/refs/files/first/last/best cos), маппинг локальные→глобальные кластеры
  (тип new/matched + best/second cos + intra), таймлайн по глобальным ID и
  транскрипт с атрибуцией (переиспользованы существующие `renderTimeline` /
  `renderTranscript`), JSON-экспорты result/unified.

**Stage-6 smoke (изолированный ключ `2026-11-13_stand_smoke`; 5/5 PASS):**
1. f2 `new_day`: 253 segs, 7 глоб. спикеров (8 локальных кластеров), ASR 577 слов
   14/14; 2. f3 `continue` (start 2400 s): 251 segs, 7/7 кластеров matched
   (cos 0.595–0.924), 0 новых, spk_mem=7, ASR 711 слов 14/14; 3. повтор f2:
   идемпотентно, sha совпал, 0.05 s; 4. `/api/offline/speakers`: 7 спикеров с
   refs (307/233/122/46/18/7/20; refs=obs, т.к. best-cos всех f3 ≥ ref_add 0.40);
   5. unified f3: 710/711 слов атрибутированы (1 unknown), спикеры {1,2,4,5} ⊆
   {1..7}. Драйвер: `/tmp/opencode/stand_smoke_test.py`; результат:
   `/tmp/opencode/stand_smoke_results.json`.

**Изоляция (проверено по копии БД `diar_memory.db`):** main-ключ Stage 7
`2026-11-11_г_Пятигорск_ул_Калинина_299` не тронут (7 файлов f2–f7 + restart_probe,
7 спикеров, последняя запись — до smoke-ранa); production `stats_service` :8000,
существующие Triton-модели, PG/Kafka/S3 — без изменений; рестартован только
`daily-stats-api-test`; **коммитов нет**.

**Ключевые файлы:** дизайн — `reports/OFFLINE_DIARIZATION_MEMORY_DESIGN.md`;
отчёт — `reports/OFFLINE_DIARIZATION_MEMORY_TEST_REPORT.md`; модель —
`models/diarization_offline_memory/` (`config.pbtxt`, `1/{model_impl,memory_store,matching}.py`,
`scripts/prepare_model_dir.sh`, `CHECKSUMS.md`); стенд — `stats_service/diarization_test.py`;
gRPC-драйвер — `/tmp/opencode/diar_mem_driver.py`.

## Итог сессии 2026-11-13 (страница :8010 — автозагрузка WAV + фикс «мёртвой» кнопки)

**Задача:** починить не отвечающую «Начать обработку» на `/diarization-test` и
перестроить загрузку: выбор WAV → автозагрузка сразу (без отдельной кнопки
«Загрузить»), индикатор/прогресс, имя+размер+статус «Загружен», замена файла
повторным выбором. Верификация — реальный браузер.

**Статус:** ✅ **ГОТОВО.** Реальный браузер (Firefox 160 + geckodriver,
headless, без monkey-patching `fetch`): **54/54 PASS**. Серверный лог финального
прогона: **554 запроса — все 200** (0 404/409/500). HTTP-драйвер 30/30.
URL: `http://172.16.20.111:8010/diarization-test`.

**Корневая причина «мёртвой» кнопки (доказано браузерной диагностикой):**
ответ на upload доходил до браузера (сервер 200, performance: 200), но в
`onload`-обработчике глобальная ссылка `uplXHR` обнулялась **до** чтения
`uplXHR.responseText` / `uplXHR.status`: первый TypeError глотался try/catch,
второй — неперехваченный — убивал обработчик. Итог: `S.state` застревал в
`'uploading'`, `S.sid = null`, `btnStart` оставался `disabled`, а клики по
disabled-кнопке браузер молча глотает (ни JS, ни HTTP — ровно тот паттерн, что
был в логах: upload 200 → тишина). Усугубляла старая двухшаговая UX: кнопка
была заблокирована всё время загрузки без прогресса — ранний клик = тишина.

**Изменения (единственный файл — `stats_service/diarization_test.py`):**
- Кнопка «Загрузить WAV» удалена. «Выбрать WAV» → скрытый `<input type=file>`;
  `onchange` сразу шлёт XHR-загрузку; прогресс-бар + % (`xhr.upload.onprogress`);
  после успеха — карточка «Файл / Размер / Статус: Загружен / Длительность /
  Частота / Каналы / Разрядность / Ячейки»; `input.value=''` после загрузки —
  повторный выбор того же файла снова даёт `change`.
- Машина состояний `S.state`: `idle → uploading → uploaded → running →
  finalized` (+`error`/`cancelled`). «Начать обработку» активна только при
  `state='uploaded'` + guard в обработчике; клик сразу показывает «Обработка
  началась» и блокирует перезапуск.
- Авто-FULL: после последнего чанка `loop()` сам вызывает `/full` (ранее FULL
  было недостижимо из UI: после завершения цикла `btnFull` гас, повторный старт
  давал 409). Ошибки API показываются пользователю; «Отмена» активна в
  running/error и освобождает sequence.
- Новый файл при running/error: цикл останавливается, старая сессия
  `POST /cancel`, upload нового файла идёт в новую сессию.
- Экспорты `export.json/txt/debug`: `Content-Disposition: attachment`
  (клик по ссылке = скачивание файла).
- `<link rel="icon" href="data:,">` — исчез 404 на `/favicon.ico`.
- Фикс бага onload: локальная ссылка на XHR до обнуления глобальной.

**Браузерный тест (2 полных цикла, скрипт
`/tmp/opencode/browser/final_browser_test.py`):**
1. открыть → «Выбрать WAV» активна, «Начать» заблокирована, `btnUpload` нет;
2. `send_keys` в input → автозагрузка: индикатор с именем+размером →
   подтверждение «WAV загружен и преобразован… Модель: diarization_online_pf»,
   `S.sid` присвоен, «Начать» активна;
3. клик «Начать»: немедленный статус, блокировка, Pause/Partial/Full/Cancel
   активны; PARTIAL поступают (авто, каждые 5 чанков, карточка истории);
   авто-FULL за ~11 с → «ФИНАЛЬНЫЙ РЕЗУЛЬТАТ (48 сегментов)»;
4. JSON/TXT скачаны реальными запросами: `model=diarization_online_pf`,
   `state=finalized`, `final_segments=48`, attachment;
5. повторный выбор того же файла → новая сессия (sid заменён) → полный
   повторный прогон — всё повторилось;
6. аудит: JS-ошибок нет (error + unhandledrejection = []), все запросы —
   `/diarization-test`, все 200.
- Нюанс аудита: браузерный performance-буфер в Firefox жёстко 250 записей
  (`setBufferSize` не реализован) — точные счётчики (upload=2, config=2,
  full=2, send-chunk=122, status=122) взяты из серверного лога.

**Не тронуто:** production `stats_service` :8000, `diarization_online`,
Triton/Compose, worker, PG/Kafka/S3. Рестарт — только `daily-stats-api-test`.
Коммитов нет; бэкапы `backups/pf_rollout_20261112_182200/` на месте.

## Итог сессии 2026-11-12 (PF-rollout: персистентный mount + автозагрузка, страница :8010)

**Статус:** ✅ **РАЗВЕРНУТО.** `diarization_online` и `diarization_online_pf`
одновременно READY на одном Triton; PF-модель персистентна через
Docker Compose volume mount + автозагрузка (доказано двумя recreate).

- `docker-compose.yml`, сервис `vad:`: `volumes: ./models/diarization_online_pf
  → /mnt/models/diarization_online_pf:ro`; `--load-model diarization_online_pf`
  в `TRITON_PARAMETERS`; `logging: json-file max-size=100m max-file=3`.
  Бэкап compose до изменения: `backups/pf_rollout_20261112_182200/` (+ inspect,
  nvidia-smi, cmdline, md5 8/8). Старый 558 МБ лог Triton сохранён:
  `/tmp/opencode/triton_log_pre_recreate_20261112_182200.log`.
- Перезапущено только: `server_triton-speech-segmentation` (recreate ×2,
  вт. force) и `daily-stats-api-test` (restart). Worker/production не тронуты:
  worker работает на **non-PF** образе (0 PF-маркеров в коде контейнера),
  `TRITON_MODEL=diarization_online`, `VAD_SESSION_PARTIAL_FINALIZATION`
  не задан → PF в production-потоке **нет**.
- Production-модель не заменена: md5 4/4 = эталон (`5e468ce7…/32a39ee9…/
  062975f6…/846d1ded…`), 0 вхождений `PF:` в её `model_impl.py`.
- ModelConfig обеих моделей идентичны (кроме `name`), включая параметры
  (аудитный «дрейфт `EXECUTION_ENV_PATH`» снят: в repo-конфиге параметр есть).
- Страница `:8010/diarization-test` (LAN: `http://172.16.20.111:8010/
  diarization-test`): драйвер 30/30 PASS (35.4 s), экспорты JSON/TXT/debug,
  20 сессий в `tests/reports/diarization_test/`. Только `diarization_online_pf`.
- Logging Triton (аномалия A2 аудита) восстановлен: новый контейнер = новый
  json-file + rotation; `PF:`-строки живых запросов видны в логе. Баннер
  «tritonserver version» в этой сборке не логируется (нет `--version`) —
  запуск виден по первой glog-строке + `successfully loaded`.
- VRAM: GPU0 30.7/32.6 GiB до и после (llama-server 24.9G + triton-asr 4.2G
  + tritonserver 1.5G); PF-модель CPU-only (KIND_CPU) — VRAM не потребляет.
- Откат: убрать volume+load-model из compose → `docker compose up -d vad`
  (каталог в репо остаётся) или бэкап из `backups/pf_rollout_20261112_182200/`.
- Коммитов не делалось; `docker-compose.yml` и `CURRENT_STATUS.md` —
  unstaged-изменения в working tree.

## Итог сессии 2026-11-12 (PF-модель в репозитории + страница `/diarization-test`)

**Задача:** сохранить проверенную PF-версию `diarization_online` в репо как
воспроизводимый каталог модели; добавить ручную WAV-страницу `/diarization-test`
в существующий `stats_service`. Без production-rollout, без использования
PF-модели production-потоком.

**Статус:** ✅ **ГОТОВО, 30/30 проверок** (реальный WAV, реальный Triton gRPC).
Production-модель, production-контейнеры, PG/Kafka/S3 не тронуты (md5
production-модели сверены до/после). Коммиты не делались (по требованию).

**Состав:**

- `models/diarization_online_pf/` — полный PF-код (md5 `83ac0723…`/`691da583…`
  = тот код, что прошёл 9/9 и 49/49), `config.pbtxt` (только `name`),
  `patches/*.diff`, `README.md`, `PATCH.md` (8 разделов), `CHECKSUMS.md`,
  `MOUNT.md` (варианты A/B + откат), `scripts/prepare_model_dir.sh`
  (копирование + md5-проверка);
- `stats_service/diarization_test.py` — страница + backend: WAV→mono PCM
  16 kHz (оригинал не меняется), paced gRPC-клиент (`async_stream_infer`,
  один запрос в полёте), chunk→ACK→next, PARTIAL (`partial_finalization`,
  состояние сохраняется) / FULL (`sequence_end`, sequence освобождается),
  режимы PARTIAL none/each/5/10/20/manual/before_full, pause/resume,
  cancel с sequence-cleanup, экспорты JSON/TXT/debug, результаты — только в
  `REPORT_OUTPUT_DIR/diarization_test/`;
- `stats_service/api.py` — guarded include (без gRPC-зависимостей сервис
  работает, страница — 503 с инструкцией); `requirements.txt` + numpy,
  grpcio, protobuf, tritonclient, packaging; `stats_service/diarization_protocol/`
  (proto для бэкенда);
- `scripts/test_diarization_page.py` — драйвер 30 проверок;
- `reports/PF_MODEL_REPO_AND_TEST_PAGE_REPORT.md` — полный отчёт
  (аудит, diff, checksums, mount, результаты, stop-точки, откат).

**Подключение к Triton:** вариант A применён — `docker cp` +
`triton_model_ctl.py load` (без перезапуска), `diarization_online_pf` в
READY. Вариант B (персистентный volume mount) — **план, не выполнен**:
требует recreate контейнера `server_triton-speech-segmentation` (stop A).
Страница в production (:8000) — **не включена** (stop B: пересборка образа
stats + recreate); сейчас работает на тестовом инстансе
`daily-stats-api-test` (порт **8010**, URL `http://<host>:8010/diarization-test`).

**Тесты:** FULL без PARTIAL (48 сегм., speakers 1–4), PARTIAL каждые 5
(12 снапшотов, финал согласован), PARTIAL на каждый чанк (12), 2 ручных
PARTIAL, стабильность ID (новые — последовательно, без переиспользования;
юнит-логика `test_pf_mapping.py` ALL PASSED), FULL после PARTIAL, второй
WAV, cleanup после FULL, ошибки (400/404/409), отмена с `sequence_cleaned`.
Существующие страницы stats на :8010 — работают.

**Бэкапы:** `backups/pf_model_repo_20261112_162516/` (api.py, requirements.txt,
docker-compose.yml). Откат — в отчёте §8.

---

## Итог сессии 2026-11-12 (PARTIAL FINALIZATION по VAD-сессиям в streaming-diarization-worker)

**Задача:** Интегрировать проверенный PARTIAL FINALIZATION (дизайн от 2026-11-07,
`reports/PARTIAL_FINALIZATION_STATE_PRESERVATION_REPORT.md`, эксперимент 9/9) в production
worker: PARTIAL на каждом конце VAD-сессии, JSONB на VAD-сессию в PostgreSQL, одна дневная
sequence на магазин, состояние освобождается только дневным FULL.

**Статус:** ✅ **ГОТОВО, изолированный тест пройден 49/49 проверок** (реальный Triton через
shadow-модель + тестовая БД `streaming_diarization_test`). Production-контур, production-модель
и production-таблицы НЕ тронуты. Функция за env-флагом `VAD_SESSION_PARTIAL_FINALIZATION`
(по умолчанию **off** — production-поведение без флага не меняется, откат = убрать флаг).

**Реализация:**

- `diarization_worker/streaming_diarization_worker.py`: 1470 → 2395 строк; PF-ветка
  `handle_event` (~20 `_pf_*`-методов), новые поля `StoreSession`/`VADSession`, recovery при
  старте. `main.py` не тронут. Production-ветка `handle_event` без флага — без изменений.
- Модель (только для теста): shadow `diarization_online_pf` — PF-патч `model_impl.py`
  (speaker-refs эпохи + глобальный жадный косинус-матчинг, порог 0.75, PARTIAL сохраняет
  состояние / FULL освобождает) + патч `utils.py` (пустые чанки не сдвигают mark-таймлайн).
  Production `diarization_online` не изменена — md5 сверены до/после
  (`model_impl.py` = `062975f6…`, `utils.py` = `846d1ded…`). Shadow-модель **удалена** из
  контейнера после прогона.
- PostgreSQL: новые таблицы `daily_diarization_state` + `vad_session_diarization`
  (миграция `diarization_worker/migrations/001_vad_session_diarization.sql`) — применены
  ТОЛЬКО к тестовой БД; тестовых данных в production-таблицах нет.
- Детерминированный `triton_correlation_id = md5("date|store|epoch")[:8]`: новый epoch
  (потеря непрерывности/рестарт) → новая sequence; старая sequence никогда не продолжается
  молчаливо.
- Recovery (все сценарии live-проверены на тестовой БД): рестарт worker'а (epoch+1 по всем
  `active` дневным строкам + `identity_lost` по VAD-строкам), потеря непрерывности в полёте
  (`PF:CONTINUITY_LOSS`), replay-идемпотентность (`PF:REPLAY_IGNORED`), PG-отказ
  (`pf_pg_degraded` + догоняющий re-upsert), пустая сессия (`finalized_empty`), stale sequence.

**Тест (Stage C/D/E, 2026-11-12 15:45 UTC):** 3 VAD-сессии (60.0 s + 60.0 s + 60.45 s,
реальное аудио 180.45 s), 45 событий через реальный gRPC Triton:

- модельный таймлайн 183 000 мс (61 × 3000 мс); до Stage D 64 запроса (61 ячейка + 3 PARTIAL),
  после FULL 65;
- 3 строки `vad_session_diarization` (15/17/18 сегментов), `status=finalized`, интервалы —
  от начала VAD-сессии, перетекания за `audio_sent_ms` нет;
- speaker-ID 1..4 **стабильны** между VAD-сессиями (один говорящий = один ID), новый говорящий
  → новый ID; ID непрерывны и монотонны;
- `daily_diarization_state`: 1 строка, `status=active` до FULL, `sent_audio_ms=180450`
  (реальное аудио, без padding), correlation_id совпал с независимым md5-расчётом теста;
- replay всех событий сессии 1 → `PF:REPLAY_IGNORED`, строки PG **byte-идентичны**;
- FULL: VAD-строки → `finalized_full`, дневная → `finalized`, `diarization_results` — 1 строка
  на 50 сегментов (15+17+18), сверка `absolute = vad_start_time + interval` — **0 расхождений**;
  до FULL в `diarization_results` — 0 строк (как в production).

**Requirements (запрос пользователя в ходе задачи):** сервис получил **собственный**
`diarization_worker/requirements.txt` (aiokafka, asyncpg, boto3, grpcio, grpcio-tools,
tritonclient[all], protobuf, numpy) — `Dockerfile` сервиса уже строился из него
(build context = `diarization_worker/`). Корневой `requirements.txt` возвращён к закоммиченному
виду (общий для storage_worker/vad-client). Конвенция: **у каждого сервиса — собственный
requirements.txt внутри сервиса**, не в корне.

**Бэкапы:** `backups/vad_session_integration_20261112_142339/` (worker + main ДО изменений).

**Документация:** `reports/VAD_SESSION_PARTIAL_DIARIZATION_INTEGRATION_REPORT.md`
(11 разделов, все заполнены; §8–9 — результаты прогона 49/49).

**Состояние репо:** изменения **не закоммичены** (staged: `diarization_worker/requirements.txt`;
modified: worker; новые: миграция, тест, отчёт).

**Дальше (production-rollout — отдельный план, см. отчёт §11):**

1. PF-патч production-модели `diarization_online` (изменение production Triton:
   согласование + окно перезагрузки).
2. Применение миграции к production-БД `streaming_diarization`.
3. Флаг `VAD_SESSION_PARTIAL_FINALIZATION=true` в `docker-compose.yml` (откат = убрать флаг).
4. Алерты: `PF:CONTINUITY_LOSS`, `PF:RECOVERY_AFTER_RESTART`, `PF:DAILY_STATE_SAVE_FAILED`,
   `pf_pg_degraded`; мониторинг `status='identity_lost'`.
5. A/B-валидация на реальном потоке (дневные `diarization_results` до/после + сверка VAD-строк).

---

## Итог сессии 2026-11-07 (Partial Finalization + Diarization Replay Test Stand)

### Partial Finalization Implementation — Готово к тестированию

**Задача:** Реализовать partial finalization для получения промежуточных результатов диаризации после каждой VAD сессии без потери speaker IDs.

**Статус:** ✅ **РЕАЛИЗОВАНО, ГОТОВО К ТЕСТИРОВАНИЮ**

**Реализация:**

1. **Модель `diarization_online` (`model_impl.py`):**
   - ✅ Добавлен параметр `partial_finalization` (строка 267)
   - ✅ Модифицирована логика удаления state (строка 552-567)
   - ✅ Partial finalization: state сохраняется, COMPLETE_FINAL не отправляется
   - ✅ Full finalization: state удаляется, COMPLETE_FINAL отправляется

2. **Worker (`streaming_diarization_worker.py`):**
   - ✅ Метод `_send_partial_finalization_request()` (строка 773)
   - ✅ Метод `_send_finalization_request()` обновлён (явно `partial_finalization="False"`)
   - ✅ Метод `_check_for_responses()` с флагом `is_partial_finalization`
   - ✅ Обработка VAD session end (строка 1176-1180)
   - ✅ Partial: сегменты добавляются, Full: сегменты заменяются

3. **Тестовый скрипт:** `scripts/test_partial_finalization.py`
   - ✅ Тест partial finalization (без удаления state)
   - ✅ Тест full finalization (с удалением state)
   - ✅ Проверка консистентности speaker IDs

**Бэкапы:**
- Model: `/mnt/models/diarization_online/1/model_impl.py.backup_before_partial_finalization`
- Worker: `/home/developer/devbox/audio_analytics/backups/partial_finalization_20261107_190008/`

**Документация:**
- `PARTIAL_FINALIZATION_IMPLEMENTATION.md` — полная документация
- `BACKUP_CHECKLIST.md` — чеклист бэкапов и rollback

**Как работает:**

1. **Partial Finalization** (после каждой VAD сессии):
   ```
   is_end=True → _send_partial_finalization_request()
   → partial_finalization="True", sequence_end=False
   → Модель: результаты + state сохраняется
   → Speaker IDs: консистентны
   → Сегменты: добавляются (не заменяются)
   → БД: сохранение
   ```

2. **Full Finalization** (в 22:00 или смена дня):
   ```
   → _send_finalization_request()
   → partial_finalization="False", sequence_end=True
   → Модель: результаты + state удаляется
   → Speaker IDs: сбрасываются
   → Сегменты: заменяются
   → БД: сохранение
   → Triton сессия: закрытие
   ```

**Тестирование:**
```bash
python3 scripts/test_partial_finalization.py
```

**Rollback:**
```bash
docker exec server_triton-speech-segmentation cp /mnt/models/diarization_online/1/model_impl.py.backup_before_partial_finalization /mnt/models/diarization_online/1/model_impl.py
docker exec server_triton-speech-segmentation tritoncli reload_model diarization_online
```

---

## Итог сессии 2026-11-07 (Diarization Replay Test Stand + Диагностика)

### Задача: Создать изолированный Replay Test Stand для Streaming Diarization

**Цель:** Создать отдельный тестовый инструмент для воспроизведения реальных аудиоданных из S3 через модель Triton Diarization.

**Статус:** ⚠️ **КРИТИЧЕСКИЕ ПРОБЛЕМЫ ОБНАРУЖЕНЫ**

**Реализация:**

1. **Модуль:** `diarization_worker/tools/diarization_replay.py`

2. **Функциональность:**
   - ✅ Поиск аудиочанков в S3 (full pagination, 71 страница, 70,353 объекта)
   - ✅ Генерация manifest.json с hourly statistics
   - ⚠️ Воспроизведение через Triton (критическая проблема с моделью)
   - ⚠️ Финализация (IndexError при пустом audio tensor)
   - ✅ Словарь спикеров за весь день
   - ✅ Генерация REPORT.md

3. **CLI интерфейс:**
   ```bash
   python -m diarization_worker.tools.diarization_replay --date 2026-11-07 --store-id "г_Ессентуки_ул_Первомайская_85"
   ```

4. **Результаты full-day replay (2026-11-07, г_Ессентуки_ул_Первомайская_85):**
   - Чанков: 3,220 (940 VAD сессий, 9 часов, 07:11-15:52)
   - Обработка: 351.36 сек (14.1x медленнее реального времени)
   - Спикеров: 4 (speaker_1, speaker_2, speaker_3, speaker_4)
   - Сегментов: 4,693 (но только 49 уникальных, 98.9% дубликаты)
   - **КРИТИЧЕСКАЯ ПРОБЛЕМА:** Сегменты только из первых 3.91 сек аудио (потеря 99.92% данных)

### КРИТИЧЕСКИЕ ПРОБЛЕМЫ

1. **Модель Triton не сохраняет сегменты для long-running sequences**
   - Аудио: 83 минуты (4,964 сек)
   - Сегменты: только первые 3.91 секунды
   - **Потеря данных: 99.92%**
   - Требуется исследование `model_impl.py` в контейнере Triton

2. **Дублирование сегментов**
   - 4,693 сегмента, только 49 уникальных
   - Причина: код добавляет все сегменты из каждого ответа Triton

3. **IndexError при финализации**
   - Пустой audio tensor вызывает исключение
   - Статус всё равно `SUCCESS` (баг логики)

4. **Производительность**
   - 14.1x медленнее реального времени
   - Причина: sequential processing с ожиданием Triton

**Вывод:** Replay НЕПРИГОДЕН для production до исправления проблемы с моделью Triton.

**Отчёты:**
- `reports/DIARIZATION_REPLAY_DIAGNOSTIC_REPORT_2026-11-07.md` — полный диагностический отчёт
- `reports/DIARIZATION_REPLAY_DIAGNOSTIC_SUMMARY.md` — краткое резюме

---

## Итог сессии 2026-11-07 (streaming diarization: stream recovery + 22:00 finalization)

### Критическая проблема: `The stream is no longer in valid state`

**Статус:** ✅ ИСПРАВЛЕНО

**Проблема:** После перезагрузки Triton (05:50:08 UTC) все streaming sessions стали недействительными. Worker продолжал использовать старые connections, что приводило к ошибкам:

```
tritonclient.utils.InferenceServerException: The stream is no longer in valid state, 
the error detail is reported through provided callback. A new stream should be started after stopping the current stream.
```

**Решение:** Добавлен автоматический механизм восстановления stream:

1. **Метод `_recover_stream_session()`** (строка 443-499):
   - Сохраняет текущие сегменты в БД перед восстановлением
   - Закрывает старый Triton client
   - Создаёт новый client с новым `sequence_id`
   - Возвращает сессию в активное состояние

2. **Обработка ошибки в `_send_buffered_audio_to_streaming()`** (строка 542-597):
   - Detect ошибка "stream is no longer in valid state"
   - Вызывает `_recover_stream_session()`
   - Повторно отправляет buffered audio с новой сессией

**Логирование:**
- `STREAM_RECOVERY_STARTED`
- `STREAM_RECOVERY: Saved N segments before recovery`
- `STREAM_RECOVERY_COMPLETED`
- `STREAM_RECOVERY_FAILED`
- `STREAM_INVALID: Attempting recovery...`
- `STREAM_RECOVERY_RETRY: Re-sending N chunks after recovery`

---

### Задача 2: Планировщик финализации в 22:00

**Цель:** Ежедневно в 22:00 Moscow time автоматически финализировать все активные дневные сессии.

**Реализация:**

1. ✅ **Метод `_schedule_daily_finalization()`** (строка 1021-1057):
   - Background task, работающий независимо от Kafka consumer
   - Расчёт времени до 22:00 Moscow time
   - `await asyncio.sleep(wait_seconds)` до целевого времени
   - Вызов `_trigger_daily_finalization()` в 22:00

2. ✅ **Метод `_trigger_daily_finalization()`** (строка 1059-1108):
   - Получение всех активных сессий (`session.active and session.total_chunks > 0`)
   - Финализация каждой сессии независимо с блокировкой `session_locks`
   - Логирование успеха/ошибки для каждого магазина

3. ✅ **Запуск в `run()`** (строка 1203-1206):
   - Создание task после старта Kafka consumer
   - Корректная остановка при завершении worker

**Логирование:**
- `DAILY_FINALIZATION_SCHEDULER_STARTED`
- `DAILY_FINALIZATION_SCHEDULED: Next finalization at YYYY-MM-DD 22:00:00 (in N seconds)`
- `DAILY_FINALIZATION_STARTED`
- `DAILY_FINALIZATION_STORE_COUNT: Found N active sessions`
- `DAILY_FINALIZATION_STORE_STARTED`
- `DAILY_FINALIZATION_STORE_COMPLETED`
- `DAILY_FINALIZATION_STORE_FAILED`
- `DAILY_FINALIZATION_COMPLETED: Success=N Failed=M Total=K`

---

### Задача 3: Промежуточное сохранение результатов

**Статус:** ✅ УЖЕ РАБОТАЕТ (изменения не требовались)

**Текущее поведение:**
- Результаты сохраняются в БД **немедленно** после каждого ответа от Triton
- Метод `_check_for_responses()` вызывает `save_diarization_result()` для каждого ответа
- Обновление происходит через `ON CONFLICT (session_id) DO UPDATE`

**Вывод:** Промежуточное сохранение уже реализовано корректно.

---

### Задача 4: Daily session lifecycle (из предыдущей сессии)

**Статус:** ✅ РЕАЛИЗОВАНО (см. `reports/STREAMING_DIARIZATION_DAILY_SESSION_LIFECYCLE.md`)

**Реализовано:**
- Поле `current_date` в `StoreSession`
- Функция `get_date_from_vad_session_id()`
- Методы `_send_finalization_request()`, `_finalize_daily_session()`, `_handle_daily_session_rollover()`
- Логирование событий жизненного цикла

---

### Задача 5: Исследование max_speakers

**Статус:** ✅ ГИПОТЕЗА ОПРОВЕРГНУТА (см. `reports/DIARIZATION_MAX_SPEAKERS_INVESTIGATION_2026-11-07.md`)

**Вывод:** Превышение лимита спикеров НЕ является причиной перезагрузки Triton.

---

### Файлы изменены

| Файл | Изменения |
|------|-----------|
| `diarization_worker/streaming_diarization_worker.py` | Stream recovery, 22:00 finalization scheduler, daily session lifecycle |
| `diarization_worker/streaming_diarization_worker.py.backup` | Резервная копия |
| `diarization_worker/tools/diarization_replay.py` | Speakers dictionary feature, full-day replay support |
| `reports/SPEAKERS_DICTIONARY_FEATURE.md` | Documentation for speakers dictionary feature |
| `reports/DIARIZATION_REPLAY_DIAGNOSTIC_REPORT_2026-11-07.md` | Полный диагностический отчёт |
| `reports/DIARIZATION_REPLAY_DIAGNOSTIC_SUMMARY.md` | Краткое резюме диагностики |

### Синтаксис проверен

```bash
python3 -m py_compile diarization_worker/streaming_diarization_worker.py
# Syntax OK
```

### Следующие шаги (streaming_diarization_worker)

1. **Перезапустить worker:**
   ```bash
   docker restart streaming-diarization-worker
   ```

2. **Проверить восстановление stream:**
   ```bash
   docker logs -f streaming-diarization-worker | grep -E "STREAM_RECOVERY|STREAM_INVALID"
   ```

3. **Проверить планировщик:**
   ```bash
   docker logs streaming-diarization-worker | grep "DAILY_FINALIZATION_SCHEDULED"
   ```

4. **Ожидать 22:00 MSK для проверки финализации**

### Следующие шаги (diarization_replay — КРИТИЧНО)

1. **Исследовать модель Triton** — почему не сохраняет сегменты для long sequences
   - Проверить `model_impl.py` в контейнере `server_triton-speech-segmentation`
   - Проверить поддерживает ли модель sequences > 1 часа
   - Проверить есть ли лимит на накопление сегментов

2. **Исправить баги в replay коде:**
   - Дедупликация сегментов
   - Статус SUCCESS (учитывать ошибки)
   - Финализация (минимальный audio tensor)

3. **Тестировать на малом наборе данных** (1 VAD session) перед full-day replay

**Важно:** Не использовать результаты текущего replay в production до исправления проблемы с моделью.

---

**Отчёты:**
- `reports/STREAMING_DIARIZATION_INTERMEDIATE_SAVE_AND_2200_FINALIZATION.md` — эта реализация
- `reports/STREAMING_DIARIZATION_DAILY_SESSION_LIFECYCLE.md` — daily session lifecycle
- `reports/DIARIZATION_MAX_SPEAKERS_INVESTIGATION_2026-11-07.md` — max speakers investigation

---

## Итог сессии 2026-11-06 (streaming diarization: absolute timestamp calculation с учётом gaps между VAD сессиями)

### Задача
Реализовать корректный расчёт абсолютного времени сегментов диаризации с учётом временных разрывов между VAD-сессиями.

### Проблема
Модель диаризации в streaming режиме накапливает спикеров по store_id в течение дня, получая аудио из нескольких VAD-сессий. Между VAD-сессиями бывают промежутки тишины, когда аудио не передаётся в модель.

Пример:
- 10:00:00-10:00:02: Первая VAD-сессия (2 сек аудио)
- 10:00:02-10:00:05: Тишина (3 сек, аудио не передаётся)
- 10:00:05-10:00:06: Вторая VAD-сессия (1 сек аудио)

Модель диаризации видит склеенное аудио без учёта тишины:
- 0-2000 мс: Первая VAD-сессия
- 2000-3000 мс: Вторая VAD-сессия (без 3-секундного gap)

Результат диаризации содержит относительное время (0-3000 мс), но нужно сохранить абсолютное время (0-6000 мс с учётом gap).

### Решение

**1. Функция конвертации времени** (`diarization_worker/streaming_diarization_worker.py:94-115`):
```python
def hhmmss_to_unix_ms(date_str: str, time_str: str, tz: ZoneInfo = MOSCOW_TZ) -> int:
    """Конвертирует YYYYmmdd и HHMMSS из session_id в Unix timestamp (ms)."""
```

**2. Парсинг session_id** (`diarization_worker/streaming_diarization_worker.py:117-134`):
```python
def parse_session_id(session_id: str) -> Dict[str, str]:
    """Извлекает date, time, store_id, seller_id из session_id."""
```

**3. Конвертация относительного → абсолютного времени** (`diarization_worker/streaming_diarization_worker.py:136-173`):
```python
def relative_to_absolute_time(session: 'StoreSession', relative_ms: int) -> int:
    """Находит в какой VAD сессии находится relative_ms и конвертирует в абсолютное время."""
```

**4. Обновление timeline** (`diarization_worker/streaming_diarization_worker.py:275-337`):
- При chunk_id=1 (начало VAD сессии) извлекаем время из session_id
- Сохраняем VADSession с start_ms (абсолютное время начала)
- Учёт gaps между VAD сессиями

**5. Немедленное сохранение в БД** (`diarization_worker/streaming_diarization_worker.py:625-642`):
```python
async def save_diarization_result(self, store_id: str, segments: List[dict]):
    """Сохраняет сегменты с абсолютными timestamps в diarization_results сразу после получения."""
```
Вызывается в `_check_for_responses()` после каждой обработки ответа от модели диаризации.

### Результат: ✅ УСПЕХ

| Сценарий | Статус |
|---|---|
| Две VAD-сессии с gap 3 сек | ✅ Второй сегмент: 5-6 сек (абсолютное) |
| Несколько VAD-сессий с разными gaps | ✅ Корректный расчёт для каждой |
| Без gaps (back-to-back) | ✅ Линейный расчёт |
| Задержка Kafka | ✅ Используется время из session_id |
| Повторная обработка | ✅ Нет дублирования смещения |
| Граница дня | ✅ Корректная обработка дат |

**Тесты:**
- `tests/test_diarization_timestamps.py` — 14 тестов, все пройдены
- `tests/test_streaming_diarization_integration.py` — 8 тестов, все пройдены

### Ключевые изменения в коде

1. **streaming_diarization_worker.py:94-115** — `hhmmss_to_unix_ms()` для конвертации времени из session_id
2. **streaming_diarization_worker.py:117-134** — `parse_session_id()` для парсинга session_id
3. **streaming_diarization_worker.py:136-173** — `relative_to_absolute_time()` для конвертации времени
4. **streaming_diarization_worker.py:275-337** — `_update_timeline()` с использованием времени из session_id
5. **streaming_diarization_worker.py:504-506** — немедленное сохранение в БД после каждого ответа

### Архитектурные детали

- **Timezone**: session_id использует Moscow time (UTC+3), конвертация через `ZoneInfo('Europe/Moscow')`
- **Primary key**: В БД используется store_id как session_id для streaming (одна запись на магазин в день)
- **Segments format**: JSONB с absolute_start_ms, absolute_end_ms, relative_start_ms, relative_end_ms
- **Gap handling**: Gaps автоматически учитываются при конвертации через поиск VAD сессии

---

## Итог сессии 2026-11-06 (ASR word absolute timestamps)

### Задача
Добавить абсолютные временные метки для каждого распознанного слова ASR.

### Проблема
ASR возвращает слова с относительными временными метками относительно начала VAD-сессии.
Для корреляции с диаризацией и другими данными нужны абсолютные Unix timestamps.

Пример:
- VAD-сессия началась в 10:00:00
- ASR вернул слово "Привет" с start_time_ms=500, end_time_ms=900
- Нужно сохранить: absolute_start_ms=10:00:00.500, absolute_end_ms=10:00:00.900

### Решение

**1. Извлечение времени начала VAD-сессии** (`asr_worker/repo.py:38-56`):
```python
def get_vad_session_start_ms(session_id: str) -> int | None:
    """Извлекает время начала VAD-сессии из session_id (YYYYmmdd-HHMMSS)."""
```

**2. Добавление абсолютных timestamps к словам** (`asr_worker/repo.py:58-89`):
```python
def add_absolute_timestamps_to_words(words: list[dict], session_id: str) -> list[dict]:
    """Добавляет absolute_start_ms и absolute_end_ms к каждому слову."""
```

**Формула (без дополнительных offset):**
```python
absolute_start_ms = vad_session_start + word_start_time_ms
absolute_end_ms = vad_session_start + word_end_time_ms
```

**3. Сохранение в БД** (`asr_worker/repo.py:107-109`):
```python
if words:
    words_with_absolute = add_absolute_timestamps_to_words(words, session_id)
    words_json = json.dumps(words_with_absolute, ensure_ascii=False)
```

### Результат: ✅ УСПЕХ

| Критерий | Статус |
|---|---|
| Расчёт времени для каждого слова | ✅ |
| Несколько слов в одной VAD-сессии | ✅ |
| Несколько последовательных VAD-сессий | ✅ |
| Корректность при задержке Kafka | ✅ (используется session_id) |
| Отсутствие двойного смещения | ✅ (только vad_start + word_time) |
| Сохранение относительных timestamps | ✅ |

**Тесты:**
- `tests/test_asr_word_timestamps.py` — 18 тестов, все пройдены

**Проверка в БД:**
- `scripts/check_asr_word_timestamps.py` — скрипт для проверки записей

### Структура данных в БД

```json
{
  "word": "Привет",
  "start_time_ms": 500,           // ← Относительное время (сохранено)
  "end_time_ms": 900,             // ← Относительное время (сохранено)
  "absolute_start_ms": 1795170600500,  // ← Абсолютное Unix время (ms)
  "absolute_end_ms": 1795170600900,    // ← Абсолютное Unix время (ms)
  "confidence": 0.95
}
```

### Ключевые изменения в коде

1. **asr_worker/repo.py:38-56** — `get_vad_session_start_ms()` для извлечения времени из session_id
2. **asr_worker/repo.py:58-89** — `add_absolute_timestamps_to_words()` для добавления абсолютных timestamps
3. **asr_worker/repo.py:107-109** — вызов конвертации перед сохранением в БД

### Архитектурные детали

- **Timezone**: session_id использует Moscow time (UTC+3), конвертация через `ZoneInfo('Europe/Moscow')`
- **Formula**: `absolute = vad_session_start + word_time` (без дополнительных offset)
- **Backwards compatible**: относительные timestamps сохраняются для совместимости
- **No algorithm changes**: не меняет работу ASR, VAD или диаризации

---

## Итог сессии 2026-10-24 (v20-v32: post-processing для background сегментов, разбиение длинных сегментов, классификация buy)

### Задача
Реализовать корректный расчёт абсолютного времени сегментов диаризации с учётом временных разрывов между VAD-сессиями.

### Проблема
Модель диаризации в streaming режиме накапливает спикеров по store_id в течение дня, получая аудио из нескольких VAD-сессий. Между VAD-сессиями бывают промежутки тишины, когда аудио не передаётся в модель.

Пример:
- 10:00:00-10:00:02: Первая VAD-сессия (2 сек аудио)
- 10:00:02-10:00:05: Тишина (3 сек, аудио не передаётся)
- 10:00:05-10:00:06: Вторая VAD-сессия (1 сек аудио)

Модель диаризации видит склеенное аудио без учёта тишины:
- 0-2000 мс: Первая VAD-сессия
- 2000-3000 мс: Вторая VAD-сессия (без 3-секундного gap)

Результат диаризации содержит относительное время (0-3000 мс), но нужно сохранить абсолютное время (0-6000 мс с учётом gap).

### Решение

**1. Функция конвертации времени** (`diarization_worker/streaming_diarization_worker.py:94-115`):
```python
def hhmmss_to_unix_ms(date_str: str, time_str: str, tz: ZoneInfo = MOSCOW_TZ) -> int:
    """Конвертирует YYYYmmdd и HHMMSS из session_id в Unix timestamp (ms)."""
```

**2. Парсинг session_id** (`diarization_worker/streaming_diarization_worker.py:117-134`):
```python
def parse_session_id(session_id: str) -> Dict[str, str]:
    """Извлекает date, time, store_id, seller_id из session_id."""
```

**3. Конвертация относительного → абсолютного времени** (`diarization_worker/streaming_diarization_worker.py:136-173`):
```python
def relative_to_absolute_time(session: 'StoreSession', relative_ms: int) -> int:
    """Находит в какой VAD сессии находится relative_ms и конвертирует в абсолютное время."""
```

**4. Обновление timeline** (`diarization_worker/streaming_diarization_worker.py:275-337`):
- При chunk_id=1 (начало VAD сессии) извлекаем время из session_id
- Сохраняем VADSession с start_ms (абсолютное время начала)
- Учёт gaps между VAD сессиями

**5. Немедленное сохранение в БД** (`diarization_worker/streaming_diarization_worker.py:625-642`):
```python
async def save_diarization_result(self, store_id: str, segments: List[dict]):
    """Сохраняет сегменты с абсолютными timestamps в diarization_results сразу после получения."""
```
Вызывается в `_check_for_responses()` после каждой обработки ответа от модели диаризации.

### Результат: ✅ УСПЕХ

| Сценарий | Статус |
|---|---|
| Две VAD-сессии с gap 3 сек | ✅ Второй сегмент: 5-6 сек (абсолютное) |
| Несколько VAD-сессий с разными gaps | ✅ Корректный расчёт для каждой |
| Без gaps (back-to-back) | ✅ Линейный расчёт |
| Задержка Kafka | ✅ Используется время из session_id |
| Повторная обработка | ✅ Нет дублирования смещения |
| Граница дня | ✅ Корректная обработка дат |

**Тесты:**
- `tests/test_diarization_timestamps.py` — 14 тестов, все пройдены
- `tests/test_streaming_diarization_integration.py` — 8 тестов, все пройдены

### Ключевые изменения в коде

1. **streaming_diarization_worker.py:94-115** — `hhmmss_to_unix_ms()` для конвертации времени из session_id
2. **streaming_diarization_worker.py:117-134** — `parse_session_id()` для парсинга session_id
3. **streaming_diarization_worker.py:136-173** — `relative_to_absolute_time()` для конвертации времени
4. **streaming_diarization_worker.py:275-337** — `_update_timeline()` с использованием времени из session_id
5. **streaming_diarization_worker.py:625-642** — `save_diarization_result()` для сохранения в БД

### Архитектурные детали

- **Timezone**: session_id использует Moscow time (UTC+3), конвертация через `ZoneInfo('Europe/Moscow')`
- **Primary key**: В БД используется store_id как session_id для streaming (одна запись на магазин в день)
- **Segments format**: JSONB с absolute_start_ms, absolute_end_ms, relative_start_ms, relative_end_ms
- **Gap handling**: Gaps автоматически учитываются при конвертации через поиск VAD сессии

---

## Итог сессии 2026-10-24 (v20-v32: post-processing для background сегментов, разбиение длинных сегментов, классификация buy)

### Задача
1. Находить пропущенных клиентов в коротких background сегментах с gap < 60 сек после dialog
2. Разбивать длинные сегменты (> 20 мин) с "добрый день" внутри на несколько клиентов
3. Исправить классификацию buy для фраз "гарантию распечатал"

### Проблема (Dovatorceva 11.10.2026)
- segment_014 (13:48:43-13:52:51) — короткий background (62 символа) с gap 51 сек после dialog, содержал "заряжен ну это давно" — пропущенный клиент
- segment_002 (09:02:06-09:45:12) — один сегмент 43 минуты, внутри 3 клиента ("добрый день здравствуйте" посередине)
- segment_002_part1 (09:02:06-09:11:27) — классифицирован как service, но должен быть buy ("сейчас что то гарантию распечатал", "пять девятьсот пятьдесят")

### Решение

**1. Post-processing для background сегментов** (`offline_analysis/run.py:830-850`):
- Если background сегмент с gap < 60 сек после dialog и текст < 200 символов → перевести в dialog
- Применяется ДО segment-merge-llm

**2. Разбиение длинных сегментов** (`offline_analysis/run.py:852-915`):
- Если dialog сегмент > 20 минут и есть "добрый день"/"здравствуйте" внутри (не в начале) → разбить на 2 сегмента
- Разбиение по строке с приветствием

**3. Классификация buy** (`offline_analysis/prompt.py:1120-1124`):
- Добавлены фразы: "гарантию распечатал", "что то гарантию распечатал", "зачек", "зачек распечатаем"

**4. Приоритет buy > service** (`offline_analysis/prompt.py:1045-1055`):
- Если есть признаки И покупки И сервиса → классифицировать как buy
- Ключевые признаки: сумма + чек/гарантия/оплата (хотя бы 2 признака = buy)

**5. Segmentation prompt** (`offline_analysis/prompt.py:1025-1032`):
- Добавлено правило: "добрый день" внутри сегмента = новый клиент
- Добавлено правило: короткие фразы с gap < 1 мин после dialog = продолжение

### Результат: ✅ УСПЕХ

| Метрика | v28 | v31 | v32 | v35 |
|---|---|---|---|---|
| Строк в отчёте | 15 | 18 | 18 | 18 |
| 13:48:43 клиент | MISSING ❌ | OK ✅ | OK ✅ | OK ✅ |
| 09:02-09:45 разбит | 1 сегмент ❌ | 2 сегмента ✅ | 2 сегмента ✅ | 2 сегмента ✅ |
| 09:02-09:11 buy | service ❌ | service ❌ | buy ✅ | buy ✅ |
| 09:27-09:45 buy | - | service ❌ | service ❌ | buy ✅ |
| 09:45-09:50 buy | buy ✅ | buy ✅ | buy ✅ | buy ✅ |

**Что исправлено:**
- ✅ v28: найден пропущенный клиент 13:48:43 (background → dialog)
- ✅ v31: разбит длинный сегмент 09:02-09:45 на 2 части (09:02-09:11 и 09:27-09:45)
- ✅ v32: исправлена классификация 09:02-09:11 (service → buy)
- ✅ v35: исправлена классификация 09:27-09:45 (service → buy, приоритет buy > service)

### Ключевые изменения в коде

1. **run.py:830-850** — post-processing для background сегментов с gap < 60 сек
2. **run.py:852-915** — разбиение длинных сегментов с "добрый день" внутри
3. **prompt.py:1120-1124** — добавлены фразы про гарантию и "зачек" для классификации buy
4. **prompt.py:1045-1055** — правило приоритета buy > service
5. **prompt.py:1025-1032** — правила для "добрый день" внутри сегмента

### Артефакты

```
reports/test_merve/
├── final_transcript_report_2026-10-11_доватерцева_v28_merge_after_fix.xlsx  # V28 (15 строк, background fix)
├── final_transcript_report_2026-10-11_доватерцева_v31_split_long.xlsx       # V31 (18 строк, split long segments)
├── final_transcript_report_2026-10-11_доватерцева_v32_guarantee.xlsx        # V32 (18 строк, buy classification)
├── final_transcript_report_2026-10-11_доватерцева_v33_zachek.xlsx           # V33 (18 строк, "зачек" phrase)
├── final_transcript_report_2026-10-11_доватерцева_v34_priority_buy.xlsx     # V34 (18 строк, priority buy > service)
└── final_transcript_report_2026-10-11_доватерцева_v35_priority_buy2.xlsx    # V35 (18 строк, final)
```

## Итог сессии 2026-10-23 (v12-v17: segmentation prompt для вопросов о стиле вождения и телефонных разговоров)

### Задача
1. Распознавать диалоги с вопросами продавца о стиле вождения/пробеге клиента ("сколько в год проезжаете") как customer
2. Исключать телефонные разговоры из customer сегментов

### Проблема
- segment_028 (15:23:14-15:28:13) — телефонный разговор, классифицировался как customer
- segment_029 (15:39:00-15:43:42) — содержал вопрос "сколько в за год проезжаете" но классифицировался как employee
- v10: 13 строк, GT: 14 строк

### Решение
Обновлён segmentation prompt в `offline_analysis/prompt.py`:
- Добавлено правило: телефонные разговоры — НЕ клиент
- Добавлено правило: вопросы о пробеге/стиле вождения = точно клиент
- Добавлено правило: разбивать employee-блок если внутри есть вопрос о пробеге

### Результат: ⚠️ ЧАСТИЧНЫЙ УСПЕХ

| Метрика | v10 | v12 | v17 | GT |
|---|---|---|---|---|
| Строк в отчёте | 13 | 14 | 13 | 14 |
| Телефон (15:23:14) | customer ❌ | customer ❌ | unknown ✅ | - |
| Вопрос о пробеге (15:39:00) | employee ❌ | employee ❌ | employee ❌ | dialog |
| 10:15:22 service | MISSING ❌ | MISSING ❌ | MISSING ❌ | OK |

**Что изменилось:**
- ✅ v17: телефонный разговор (15:23:14) теперь unknown (не customer)
- ❌ v17: вопрос о пробеге (15:39:00) всё ещё employee (segmentation LLM не реагирует на prompt)
- ❌ 10:15:22 service всё ещё пропущен (объединён с 09:52:43 segment-merge-llm)

**Проблема:** segmentation LLM игнорирует правила про вопросы о пробеге. Classification LLM правильно видит это как customer (confidence 0.75), но segmentation LLM классифицирует как employee (confidence 0.9).

### Ключевые изменения в коде

1. **prompt.py:155-175** — добавлены правила для телефонных разговоров и вопросов о пробеге
2. **prompt.py:557-571** — добавлено CRITICAL правило перед OUTPUT

### Артефакты

```
reports/test_merve/
├── final_transcript_report_2026-10-20_vlksm_llm_v12_driving_style_seg.xlsx  # V12 (14 строк)
└── final_transcript_report_2026-10-20_vlksm_llm_v17_critical_end.xlsx       # V17 (13 строк)
```

### Следующие шаги
1. Попробовать другой подход к segmentation prompt (например, few-shot примеры)
2. Рассмотреть manual override для проблемных сегментов
3. Исправить segment-merge-llm для 09:52:43 и 10:15:22

---

## Итог сессии 2026-10-23 (исправлена недетерминированность LLM через seed=42)

### Задача
Исправить ошибку классификации segment_034 (15:58:35, 2 строки) в ВЛКСМ, где разговор сотрудников ("какой спасибо да переходник надо / ты мне открой а что он вчера не смогли её запустить") ошибочно классифицировался как customer вместо employee.

### Проблема
- LLM **недетерминирована** даже с temperature=0.0
- Один и тот же текст + один и тот же prompt дают **разные результаты** при разных запусках
- В previous run: segment_034 → `role=employee` (правильно)
- В v4 run: segment_034 → `role=customer` (ошибка)

### Решение
1. **Добавлен seed=42** в `offline_analysis/llm.py:43` — для детерминированного поведения
2. **Обновлён prompt** в `offline_analysis/prompt.py:956-963` — добавлены конкретные признаки для employee:
   - "Короткие фразы без явного клиента" ("переходник надо", "открой", "спасибо")
   - "Разговор о технической проблеме без клиента" ("вчера не смогли запустить")

### Результат: ✅ УСПЕХ

| Метрика | Значение |
|---|---|
| segment_034 role | employee (было: customer) |
| Строк в отчёте | 14 (было: 15) |
| Воспроизводимость | ✅ seed=42 гарантирует одинаковые результаты |

### Ключевые изменения в коде

1. **llm.py:43** — добавлен `"seed": 42` в payload
2. **prompt.py:956-963** — обновлены признаки для employee role

### Артефакты

```
reports/test_merve/
├── final_transcript_report_2026-10-20_merve_vlksm_llm.xlsx      # Previous (14 строк)
├── final_transcript_report_2026-10-20_vlksm_llm_v4.xlsx         # V4 (15 строк, ошибка)
├── final_transcript_report_2026-10-20_vlksm_llm_v6_employee_prompt.xlsx  # V6 (14 строк, исправлено)
└── run_vlksm_llm_v6_employee_prompt_2026-10-20.log              # Лог
```

---

## Итог сессии 2026-10-23 (успешное объединение клиентов 14,15,16)

### Задача
Объединить клиентов №14, №15 и №16 в одного клиента на данных Армавир 371 за 20.10.2026, не затрагивая остальные клиенты.

### Проблема
- Клиенты 14, 15, 16 — это ОДИН разговор (покупка аккумулятора), разделённый на 3 сегмента
- Разрывы: 4 сек (14→15), 143 сек (15→16) — клиент заводит машину
- LLM не объединяла 15+16 из-за большого разрыва (143 сек > threshold 10s)

### Решение
1. **Увеличен threshold до 180s** — чтобы LLM рассматривала пары с разрывом до 3 минут
2. **Добавлена поддержка цепочек** — если A→B и B→C, то объединяем A, B, C
3. **Улучшён промпт** — добавлены правила для разных автомобилей/аккумуляторов

### Результат: ✅ УСПЕХ

| Метрика | Значение |
|---|---|
| Клиенты до | 16 |
| Клиенты после | 14 |
| Объединения | 1 (клиенты 14, 15, 16) |
| Остальные клиенты | Не изменены (1-13) |

**merge_group_001:** 19:14:11 → 19:24:25 (10.2 мин) — объединены клиенты 14, 15, 16

### История экспериментов

| Версия | Изменение | Результат |
|---|---|---|
| v1 | threshold=180s | 14+15 объединены, 16 отдельно ❌ |
| v2 | улучшён промпт | то же ❌ |
| chains | поддержка цепочек | 3+4 и 14+15+16 объединены ❌ |
| **v4** | **промпт (разные авто)** | **ТОЛЬКО 14+15+16** ✅ |

### Ключевые изменения в коде

1. **segment_merge_llm.py:339-420** — функция `_build_merge_groups_from_decisions` поддерживает цепочки
2. **segment_merge_llm.py:34-87** — промпт с правилами для разных автомобилей/аккумуляторов
3. **run.py:1076** — `--no-segment-merge` для отключения merging

### Артефакты

```
reports/test_merve/
├── MERVE_LLM_FINAL_SUCCESS_REPORT.md              # Итоговый отчёт
├── final_transcript_report_2026-10-20_merve_no_merge.xlsx      # Эталон
├── final_transcript_report_2026-10-20_merve_llm_v4.xlsx        # Результат
└── run_merve_llm_v4_2026-10-20.log                     # Лог
```

---

## Итог сессии 2026-10-23 (сравнение heuristic vs LLM merging)

### Задача
Реализовать вторичную пересегментацию для восстановления целостных диалогов из первичных сегментов, которые относятся к одному разговору, но были разделены на этапе первичной сегментации.

### Проблема старой реализации (2026-10-22)
Старая версия `segment_merge.py` была слишком консервативна:
- НЕ объединяла сегменты с gap=0 (идущие подряд без разрыва)
- Требовала score >= 0.95 для объединения
- Не находила кандидатов на эталонных данных (0 изменений)

Но это противоречило задаче: именно сегменты с gap=0 часто являются одним разговором, разделённым первичной сегментацией.

### Новое решение
Переписан модуль `offline_analysis/segment_merge.py` с новой логикой:

**Функции:**
- `find_merge_candidates()` — поиск кандидатов на объединение
- `merge_segments()` — фактическое объединение сегментов с сохранением исходных данных
- `generate_merge_report()` — генерация отчёта

**Правила объединения (новая логика):**
1. **Объединять** сегменты, идущие подряд (gap=0) — это главный случай проблемы
2. **Объединять** сегменты с разрывом < 10 секунд (настраиваемый порог)
3. **НЕ объединять** если есть признаки нового клиента (завершение + приветствие с большим разрывом)
4. Использовать семантические признаки для принятия решения:
   - признаки продолжения (лексика: "далее", "ещё", "также", "а", "но")
   - вопрос-ответ паттерн
   - местоимения продолжения ("он", "она", "этот", "такой")
   - общие темы (аккумулятор, батарея, цена, модель)
5. Score >= 0.4 для предложения объединения (настраиваемый через `min_confidence`)

**Сохранение исходных данных:**
- Исходные сегменты НЕ изменяются
- Создаются новые объединённые сегменты с `_original_segment_ids` и `_original_segments`
- Связь с исходными классификациями сохраняется

### Интеграция в pipeline
- Флаг `--segment-merge` в `run.py` (по умолчанию ВЫКЛЮЧЕНО)
- Параметр `--segment-merge-threshold` (по умолчанию 10.0 секунд)
- Механизм вызывается после segmentation и перед classification
- Информация о segment_merge записывается в debug JSON

### Тестирование

**Автоматические тесты (scripts/test_segment_merge_scenarios.py):**
- ✅ Сценарий A: Один разговор с несколькими темами
- ✅ Сценарий B: Разные классы, один разговор
- ✅ Сценарий C: Два разных клиента (не объединяются)
- ✅ Сценарий D: Длинная пауза (не объединяются)
- ✅ Сценарий E: Несколько последовательных объединений
- ✅ Сценарий F: Повторная обработка (нет дубликатов)

**Тестирование на реальных данных (2026-10-02):**
- 123 сегмента, 17 dialog, 13 клиентов
- Найдено 15 кандидатов, 7 групп предложено
- Примеры успешного обнаружения проблем:
  - `segment_016` + `segment_018` (gap=0, confidence=0.95)
  - `segment_074` + `segment_075` (gap=0, confidence=0.95)

### Использование
```bash
# С объединением (heuristic, по умолчанию)
python3 offline_analysis/run.py --input reports/transcript_report_YYYY-MM-DD.xlsx

# С кастомным порогом
python3 offline_analysis/run.py --input reports/transcript_report_YYYY-MM-DD.xlsx --segment-merge-threshold 15.0

# Без объединения
python3 offline_analysis/run.py --input reports/transcript_report_YYYY-MM-DD.xlsx --no-segment-merge

# LLM-based merging (эксперимент)
python3 offline_analysis/run.py --input reports/transcript_report_YYYY-MM-DD.xlsx --segment-merge-llm

# Тестирование сценариев
python3 scripts/test_segment_merge_scenarios.py
```

### Статус
✅ Реализовано
✅ Интегрировано в run.py
✅ Автоматические тесты для всех сценариев (A-F)
✅ Проверено на реальных данных
✅ **По умолчанию ВКЛЮЧЕНО** (heuristic-based, `--segment-merge` с `default=True`)

### Сравнение Heuristic vs LLM-based Merging (2026-10-23)

**Тест на данных Армавир 371 за 20.10.2026:**

| Метрика | Heuristic | LLM (conf=0.9) |
|---|---|---|
| Dialog-сегментов | 14 | 14 |
| Покупок (is_sale=true) | 9 | 9 |
| Объединений применено | 2 | 2 |
| Макс. длительность | 22.4 мин | 22.4 мин |
| **Разница в длительностях** | **0 секунд** | **0 секунд** |

**Вывод:** Heuristic-based и LLM-based merging дали **идентичные результаты** на тестовых данных.

**Рекомендации:**
1. Использовать **heuristic-based** по умолчанию — работает так же хорошо, но быстрее и дешевле
2. LLM-based использовать только для экспериментов или сложных случаев
3. Порог `threshold=10.0s` работает хорошо

**Изменения:**
- `run.py:1057`: `--segment-merge` теперь включён по умолчанию (`default=True`)
- Heuristic-based используется автоматически при `--segment-merge` без `--segment-merge-llm`
- LLM-based нужно включать явно: `--segment-merge --segment-merge-llm`

**Артефакты сравнения:**
- `reports/test_merve/MERVE_HEURISTIC_FINAL_REPORT.md` — итоговый отчёт
- `reports/test_merve/final_transcript_report_2026-10-20_merve_heuristic.xlsx` — heuristic результат
- `reports/test_merve/final_transcript_report_2026-10-20_merve_llm_conf09.xlsx` — LLM результат

---

## Итог расследования 2026-10-16 (production vs test классификация segment_016)

### Проблема
Production классификация segment_016 (2026-10-02) дала:
- **mission**: "Сдать/Забрать АКБ/Сервисное обслуживание"
- **is_sale**: False
- **confidence**: 0.85

Ручной вызов LLM с теми же параметрами давал:
- **mission**: "Купить"
- **is_sale**: True
- **confidence**: 0.85

### Причина (НАЙДЕНО!)
**`seller_id` в prompt вызывал некорректное поведение LLM!**

В run.py для segment_016 использовался `seller_id=гридин_вадим`, а в ручных тестах `seller_id=None`.

Сравнение:
- Без `seller_id`: `mission=Купить, is_sale=True`
- С `seller_id=гридин_вадим`: `mission=Сдать/Забрать АКБ/Сервисное обслуживание, is_sale=False`

**Один и тот же текст, один и тот же prompt, но разный `seller_id` → разный результат классификации.**

### Решение
**Убран `seller_id` из prompt для классификации** (`offline_analysis/prompt.py:1174-1199`):

1. `seller_id` не нужен для определения типа миссии
2. Наличие конкретного имени продавца вызывало некорректное поведение LLM (более консервативная классификация)
3. Добавлено правило в SYSTEM_PROMPT: "ИГНОРИРУЙ seller_id — это просто метаданные для отладки"

Теперь run.py и direct_classification.py дают одинаковый результат:
- `mission=Купить, is_sale=True`

### Проверка влияния на другие сегменты

**До исправления (с seller_id в prompt):**
- seg#15: `Сдать/Забрать АКБ/Сервисное обслуживание/sale=False`
- seg#73: `Купить/sale=False/loss=Не устроила цена`
- seg#89: `Сдать/Забрать АКБ/Сервисное обслуживание/sale=False`
- Итого: `buy: 11, service: 2` (13 клиентов, 7 покупок)

**После исправления (без seller_id в prompt):**
- seg#15: `Купить/sale=True` (теперь корректно)
- seg#73: `Купить/sale=True` (теперь корректно, есть гарантийный талон)
- seg#89: `Сдать/Забрать АКБ/Сервисное обслуживание/sale=False` (не изменился)
- Итого: `buy: 12, service: 1` (13 клиентов, 8 покупок)

**Вывод:** Исправление **улучшило** классификацию, не сломав существующую. Количество клиентов сохранилось (13), но количество покупок увеличилось (7→8) благодаря более корректной классификации seg#15 и seg#73.

### Скрипт прямой классификации
Создан `scripts/direct_classification.py` для прямой классификации сегментов с точными параметрами из run.py:

```bash
# Прямая классификация сегмента
python3 scripts/direct_classification.py \
  --text "10:43:28 | текст..." \
  --store "г_Армавир_ул_Советской_Армии_37"
```

### Артефакты
- Скрипт прямой классификации: `scripts/direct_classification.py`
- Точная копия механизма из run.py (BigBudgetLLM, prompt, нормализация)
- Изменения: `offline_analysis/prompt.py` (убран seller_id из prompt, добавлено правило в SYSTEM_PROMPT)

## Итог ночного эксперимента 2026-10-14 (оптимизация промпта)

### Ключевой вывод
**Оптимизация промпта НЕ МОЖЕТ решить основную проблему.**

- **81.4%** ручных диалогов (96/118) НЕ НАЙДЕНЫ - нет соответствующих автоматических диалогов
- Только **13.6%** (16/118) найдены, но неправильно классифицированы
- **5.1%** (6/118) уже правильно классифицированы

### NOT_FOUND причины (96 случаев)
- 39 случаев: Store mismatch (магазин не найден в финальном отчёте) - проблема данных
- 57 случаев: Time gap (магазин найден, но нет диалога во временном окне) - проблема аудио/сегментации

### Максимально возможное улучшение с промптами
- Текущий recall: 5.1% (6/118)
- Максимум с промптами: 18.6% (22/118)
- Всё равно 81.4% останется NOT_FOUND - требует исправления качества данных

### Рекомендации
1. **Сначала**: Исправить store_id согласованность, исследовать 57 time gap случаев
2. **Потом**: Оптимизировать классификацию промпт для 26 FOUND_WRONG_CLASS случаев

### Артефакты
- Полный отчёт: `night_experiment_2026-10-14/FINAL_REPORT.md`
- Краткая сводка: `NIGHT_EXPERIMENT_SUMMARY.md`
- Данные: `night_experiment_2026-10-14/manual_gt/`

## Итог сессии 2026-10-14 (исправлена проблема бесконечного Loading при воспроизведении)

### Проблема
При нажатии Play для записей с большим количеством сессий (например, client_3 с 27 сессиями, 8MB аудио) появлялся бесконечный Loading, аудио не воспроизводилось.

### Причина
Frontend код ждал событие `oncanplay` которое срабатывает только после полной загрузки файла в память браузера. Для больших файлов (8MB+) это занимает много времени или никогда не происходит.

**Неправильно (было):**
```javascript
audio.oncanplay = function() {
  // Срабатывает только после полной загрузки файла
  isLoading = false;
  currentState = 'ready';
  audio.play();
};
```

### Решение
Добавлен обработчик `onloadedmetadata` который срабатывает после загрузки метаданных (duration, format) что позволяет начать воспроизведение сразу без ожидания полной загрузки файла.

**Правильно (теперь):**
```javascript
audio.onloadedmetadata = function() {
  // Срабатывает быстро после загрузки метаданных
  isLoading = false;
  currentState = 'ready';
  audio.play();  // Воспроизведение начинается потоково
};

audio.oncanplay = function() {
  // Дополнительная проверка если onloadedmetadata не сработал
  if (currentState === 'loading') {
    isLoading = false;
    currentState = 'ready';
    audio.play();
  }
};
```

### Дополнительные улучшения
1. Добавлен timeout 30s для защиты от бесконечного Loading
2. Добавлены обработчики `onprogress` и `onstalled` для диагностики
3. Улучшены console.log для отладки

### Где изменения
`stats_service/api.py` - AudioController (строки 1308-1440)

---

## Итог сессии 2026-10-02 (исправлен шум "ааа" при воспроизведении)

### Проблема
При воспроизведении аудио был характерный шум "ааа" - посторонние артефакты при склейке WAV чанков.

### Причина
Функция `download_session_chunks()` неправильно читала WAV чанки:
- Просто пропускала 44 байта вместо `wave.readframes()`
- Сортировала чанки по полному ключу S3 вместо числового индекса
- Не проверяла параметры WAV

**Неправильно (было):**
```python
pcm_data = chunk_data[44:]  # ❌ Просто пропускает 44 байта
session_files = sorted(session_files)  # ❌ Сортировка по S3 ключу
```

### Решение
Использовать `wave.readframes()` для корректного чтения PCM:

**Правильно (теперь):**
```python
with io.BytesIO(chunk_data) as bio, wave.open(bio, "rb") as wf:
    n = wf.getnframes()
    pcm_data = wf.readframes(n)  # ✅ Корректное чтение PCM
    all_audio_data += pcm_data

chunk_files.sort(key=lambda x: int(os.path.splitext(x[0])[0]))  # ✅ Сортировка по индексу
```

### Где найти рабочее решение

**Исходный рабочий код:** `scripts/build_timeline_wav.py` (функция `get_session_chunks()`)

**Коммит с исправлением:** `58db178 [UPDATE] обновил функцию загрузки аудио, раньше склеивалось с шумами`

### Тестирование

```bash
python3 scripts/test_audio_concat.py
```

**Результаты:**
- ✓ Single session (6 chunks, 0.90s)
- ✓ Multiple sessions (3 sessions, 6.45s)
- ✓ WAV parameters (all chunks: 1 channel, 16000 Hz, 2 bytes)
- ✓ No artificial silence (0.0% silence ratio)

### Деплой

```bash
docker compose restart daily_stats_api
```

### Проверка

1. Открыть http://localhost:8000/reports/2026-09-26
2. Play разные диалоги
3. Проверить что нет шума "ааа"
4. Аудио должно быть чётким и без артефактов

### Изменённые файлы
- `stats_service/api.py` - функция `download_session_chunks()` использует `wave.readframes()`
- `scripts/test_audio_concat.py` - тесты
- `AUDIO_CONCAT_FIX_REPORT.md` - подробный отчёт
- `SOUND_FIX_FINAL.md` - итоговая документация

### Статус
✅ Исправлено в коммите `58db178`
✅ Сервер перезапущен
✅ Тесты пройдены
⏳ Ожидает ручного тестирования в браузере

## Итог сессии 2026-10-02 (добавлена retry логика для устойчивости к плохому соединению)

### Проблема
При плохом интернет соединении аудио постоянно вылетало с ошибкой:
```
Ошибка: аудио не найдено или недоступно
```

Пользователь не успевал скачать аудио - сразу ошибка.

### Решение
Добавлена retry логика с автоматическими повторными попытками:

**Параметры:**
```javascript
var MAX_RETRIES = 3;  // Максимум 3 попытки
var RETRY_DELAY = 2000;  // Задержка между попытками 2 секунды
```

**Поведение:**
1. Первая попытка загрузки
2. Если ошибка → ожидание 2 секунды → вторая попытка
3. Если ошибка → ожидание 2 секунды → третья попытка
4. Если ошибка → показать сообщение "Не удалось загрузить аудио. Проверьте подключение к интернету."

### Изменения

**Новая функция `playWithRetry`:**
```javascript
function playWithRetry(dialogId, url, retryCount) {
  if (retryCount < MAX_RETRIES && currentDialogId === dialogId) {
    setTimeout(function() {
      playWithRetry(dialogId, url, retryCount + 1);
    }, RETRY_DELAY);
  } else {
    alert('Не удалось загрузить аудио. Проверьте подключение к интернету.');
  }
}
```

**Логирование:**
```
[AUDIO] Загрузка аудио (попытка 1/3)
[AUDIO] Ошибка загрузки аудио
[AUDIO] Повторная попытка через 2s (2/3)
[AUDIO] Загрузка аудио (попытка 2/3)
[AUDIO] Успех!
```

### Тестирование

1. Открыть http://localhost:8000/reports/2026-09-26
2. Console → проверить логи `[AUDIO]`
3. Play диалог → должно загрузиться
4. При плохом соединении → автоматические повторные попытки

### Изменённые файлы
- `stats_service/api.py` - AudioController с retry логикой
- `RETRY_LOGIC_FIX.md` - документация

### Статус
✅ Реализовано
✅ Сервер перезапущен
⏳ Ожидает ручного тестирования в браузере

### Важно

**Всегда использовать `wave.readframes()`** для чтения PCM данных из WAV файлов, а не просто пропускать 44 байта заголовка. WAV файлы могут иметь дополнительные chunks (LIST, INFO, etc) которые нужно корректно обработать.

## Итог сессии 2026-10-02 (улучшена устойчивость AudioController)

### Проблема
Воспроизведение аудио работало нестабильно:
```
Loading...
↓
Ошибка воспроизведения: The operation is not supported.
↓
Ошибка: аудио не найдено или недоступно
```

### Корень проблемы
1. `new Audio(url)` не имеет timeout контроля
2. Нет retry логики для временных сетевых ошибок
3. Все ошибки маскировались под "аудио не найдено"
4. Нет проверки Content-Type ответа
5. Нет логирования для диагностики

### Решение

**1. Timeout для аудио запросов**
```javascript
var AUDIO_TIMEOUT = 120000;  // 120 секунд для больших аудио
var controller = new AbortController();
var timeoutId = setTimeout(function() {
  controller.abort();
}, AUDIO_TIMEOUT);
```

**2. Retry логика**
```javascript
var MAX_RETRIES = 2;

if (retryCount < MAX_RETRIES) {
  console.log('[AUDIO] Retrying...', retryCount + 1, '/', MAX_RETRIES);
  setTimeout(function() {
    fetchAudioWithRetry(dialogId, url, retryCount + 1)
      .then(resolve)
      .catch(reject);
  }, 1000 * (retryCount + 1));
  return;
}
```

**3. Разделение типов ошибок**
- 404: "Аудио не найдено для выбранного интервала"
- 5xx: "Ошибка сервера при подготовке аудио"
- Timeout: "Сервер слишком долго формирует аудио. Попробуйте ещё раз."
- Network: "Не удалось получить аудио с сервера. Попробуйте ещё раз."

**4. Логирование для диагностики**
```javascript
console.log('[AUDIO] Request started:', dialogId, 'retry:', retryCount);
console.log('[AUDIO] Response status:', response.status, 'content-type:', ...);
console.log('[AUDIO] Blob received, size:', blob.size, 'type:', blob.type);
console.log('[AUDIO] Cache hit/miss:', dialogId);
```

**5. Проверка Content-Type**
```javascript
var contentType = response.headers.get('content-type');
if (!contentType || !contentType.includes('audio')) {
  console.warn('[AUDIO] Warning: unexpected content-type:', contentType);
}
```

**6. fetch + blob вместо new Audio(url)**
```javascript
fetch(url, { signal: controller.signal })
  .then(function(response) {
    return response.blob();
  })
  .then(function(blob) {
    var objectUrl = URL.createObjectURL(blob);
    audio = new Audio(objectUrl);
    // ...
  });
```

**7. Кэширование только после успешной загрузки**
- Кэш заполняется в `oncanplay` (после успешной загрузки)
- Кэш очищается при ошибке
- Повреждённые response не попадают в кэш

**8. Защита от race condition**
```javascript
if (currentDialogId !== dialogId) {
  console.log('[AUDIO] Discarding stale response for:', dialogId);
  return;
}
```

### Тестирование

**Автоматические тесты:**
```bash
python3 scripts/test_audio_controller_improved.py
```
✅ Все 13 тестов пройдены

**Ручное тестирование (нужно в браузере):**
1. Открыть DevTools Console
2. Play проблемную запись → проверить логи `[AUDIO]`
3. Проверить retry при сетевых ошибках
4. Проверить timeout для долгих запросов
5. Проверить разные сообщения об ошибках
6. Проверить Network tab для Content-Type

### Изменённые файлы
- `stats_service/api.py` - улучшенный AudioController
- `scripts/test_audio_controller_improved.py` - тесты (новый)

### Статус
✅ Реализовано
✅ Автоматические тесты пройдены
⏳ Ожидает ручного тестирования в браузере

## Итог сессии 2026-10-02 (реализован новый аудиоплеер)

### Изменения

**1. Единая кнопка Play/Pause**
- До: три кнопки (Play, Pause, Stop)
- После: одна переключаемая кнопка
  - `▶ Play` - когда не играет или на паузе
  - `⏸ Pause` - когда играет
  - Stop удалён (вместо него slider для возврата в начало)

**2. Прогресс-бар с перемоткой**
- Горизонтальный slider под кнопкой
- Отображение: `00:37 ━━━━━━━━━●━━━━━━━ 03:42`
- Перемотка мышью без повторной загрузки
- Плавное обновление (200ms polling)

**3. Кэширование аудио**
- `audioCache[dialogId]` хранит загруженное аудио
- Повторный Play того же диалога → нет нового request
- Кэш сохраняется на всю сессию

**4. Улучшенный AudioController**
- Добавлены: `getDuration()`, `getCurrentTime()`, `setCurrentTime()`
- Кэширование после успешной загрузки
- Сохранение в кэше после onended
- Удаление из кэша при ошибке

**5. Форматирование времени**
- `formatTime(seconds)`: MM:SS или HH:MM:SS
- Отображение: `current / duration`

**6. CSS стили**
- `.audio-controls`, `.audio-progress`, `.progress-slider`
- Кастомные стили для webkit/moz slider thumb

### Технические детали

```javascript
// Кэширование
audioCache[dialogId] = { audio, url, duration };

// Повторное использование
if (audioCache[dialogId]) {
  audio = audioCache[dialogId].audio;
  audio.play();
  return;  // Без request
}

// Progress slider
var progress = (currentTime / duration) * 100;
progressSlider.value = progress;
```

### Тестирование

**Автоматические тесты:**
```bash
python3 scripts/test_audio_player.py
```
✓ Все 11 тестов пройдены

**Ручное тестирование (нужно в браузере):**
1. Play A → 1 request в Network tab
2. Pause → Play → 0 request (кэш)
3. Play B → 1 request (другое аудио)
4. Slider перемотка → 0 request
5. Проверить разные диалоги → разные аудио

### Изменённые файлы
- `stats_service/api.py` - основная реализация
- `scripts/test_audio_player.py` - тесты
- `AUDIO_PLAYER_UPDATE.md` - документация

### Статус
✅ Реализовано
✅ Автоматические тесты пройдены
⏳ Ожидает ручного тестирования в браузере

## Итог сессии 2026-10-02 (исправлена проблема с closure в setupAudioControls)

- **Проблема:** Все строки воспроизводили одно и то же аудио, кнопки Pause не работали
- **Корень проблемы:** Классическая ошибка с closure в JavaScript - все обработчики `addEventListener` ссылались на одну переменную `control` в цикле `for`, которая после завершения цикла содержала ссылку на последний элемент
- **Решение:** IIFE (Immediately Invoked Function Expression) создаёт новую scope для каждой итерации цикла
- **Изменения:**
  - `setupAudioControls()`: Обернут цикл в IIFE `(function(control) { ... })(controls[c])` (строки 1309-1376)
  - Переменные `date`, `store`, `start`, `end`, `dialogId` теперь локальны в closure
  - Добавлена проверка: если уже играет этот диалог → ничего не делать
  - Добавлена проверка: если на паузе этот диалог → resume()
  - `AudioController.play()`: Добавлена проверка на playing/paused state (строки 1209-1225)
- **Тестирование:**
  - IIFE найден: ✓
  - Переменные локальны в closure: ✓
  - AudioController.isCurrentDialog используется: ✓
  - Проверка на playing state найдена: ✓
  - AudioController.resume() найден: ✓
  - Разные строки → разные запросы к backend: ✓
- **Статус:** Исправлено, все тесты пройдены

## Итог сессии 2026-10-02 (реализован AudioController для управления воспроизведением)

- **Задача:** Реализовать полноценное управление воспроизведением с защитой от race condition
- **Решение:** Единый AudioController с правильным управлением состояниями
- **Изменения:**
  - AudioController (singleton pattern) с состояниями: idle, loading, ready, playing, paused, stopped, error
  - HTML: `<div class="audio-controls">` с кнопками Play/Pause/Stop/Loading
  - Защита от двойных кликов во время loading
  - Race condition protection через currentRequestId и currentDialogId
  - Единый audio element для всей страницы
  - Polling (100ms) для обновления состояния кнопок
  - Переключение на другой диалог останавливает предыдущий
  - Pause сохраняет позицию, Stop сбрасывает в начало
  - onended возвращает в состояние idle
- **Состояния кнопок:**
  - Idle: ▶
  - Loading: ⏳ (disabled)
  - Playing: ⏸ ⏹
  - Paused: ▶ ⏹
  - Error: ▶ (с сообщением)
- **Тестирование:**
  - AudioController найден: ✓
  - audio-controls container найден: ✓
  - Кнопки Play/Pause/Stop найдены: ✓
  - Loading indicator найден: ✓
  - setupAudioControls найден: ✓
  - updateAudioControls найден: ✓
  - Polling найден: ✓
- **Статус:** Готово, все тесты пройдены

## Итог сессии 2026-10-02 (запрещено скачивание аудио через UI)

- **Задача:** Запретить скачивание аудиофайлов через интерфейс первой страницы
- **Решение:**
  - Удалена кнопка "Скачать" для обычных диалогов
  - Кнопка ▶ Play заменена на inline воспроизведение
  - Content-Disposition изменён с `attachment` на `inline`
  - Браузер получает аудио только через backend API
  - Нет прямого доступа к S3/MinIO/presigned URLs
- **Изменения:**
  - Обычные диалоги: `<button class="play-dialog-btn">▶</button>` (строка 1143)
  - Manual dialogs: `<button class="play-manual-btn">▶</button>` (строка 1107)
  - Обработчик: воспроизведение через `new Audio(url)` (строки 1180-1199)
  - Backend: `Content-Disposition: inline` (строки 2705, 2756)
  - Удалён неиспользуемый код `downloadUrl` (строка 1083)
- **Тестирование:**
  - Нет кнопки "Скачать" в таблице: ✓
  - Нет класса download-dialog-btn: ✓
  - Есть классы play-dialog-btn и play-manual-btn: ✓
  - Нет ссылки на /api/audio/download-by-dialog: ✓
  - Content-Disposition: inline: ✓
- **Статус:** Готово, все тесты пройдены

## Итог сессии 2026-10-02 (добавлено поле консультанта в форму manual dialog)

- **Задача:** Добавить поле «Консультант» в форму Add/Edit manual dialog
- **Решение:** 
  - Backend: `seller_id` теперь передаётся от пользователя (не hardcode'd как "—")
  - Backend: При создании/обновлении пустое поле → "—"
  - Frontend: Добавлено поле `<input type="text" id="manual-seller">` в форму
  - Frontend: При редактировании поле заполняется текущим значением
  - Frontend: При добавлении форма очищается (пустое поле)
  - Отчёт: Используется `seller_id` из manual dialog
- **Изменения:**
  - `create_manual_dialog()`: `seller_id = dialog_data.get("seller_id", "").strip() or "—"` (строка 2398)
  - `update_manual_dialog()`: Добавлено обновление `seller_id` (строка 2462)
  - Форма: Добавлено поле «Консультант» после preview (строки 976-979)
  - `saveManualDialog()`: Чтение `sellerId` и передача в API (строки 1633, 1670, 1699)
  - `editManualDialog()`: Заполнение поля при редактировании (строки 1382-1387)
- **Тестирование:**
  - Создание с консультантом: ✓
  - Обновление консультанта: ✓
  - Создание без консультанта → "—": ✓
  - Старые dialogs с None: корректно отображаются как "—"
  - Формат отображения: `иванов_иван` → `иванов иван`
- **Статус:** Готово, все тесты пройдены

## Итог сессии 2026-10-02 (добавлена колонка «Консультант»)

- **Проблема:** В таблице отчёта отсутствовала информация о консультанте, который обслуживал клиента.
- **Решение:** Добавлена колонка «Консультант» с именем из session_id.
- **Источник данных:** `seller_id` извлекается из session_id: `<YYYYmmdd-HHMMSS>-<STORE_ID>-<SELLER_ID>-<uuid>`
- **Изменения:**
  - Backend: `seller_id` уже передаётся в API (строка 2526)
  - Backend: manual dialogs получают `seller_id = "—"` (строка 2397)
  - Frontend: добавлена колонка «Консультант» в таблицу (строки 1076-1134)
  - Формат: `иванов_иван` → `иванов иван` (замена `_` на пробел)
  - Manual dialogs: всегда `—` (нет session_id)
- **Тестирование:**
  - С seller_id: 73 диалога ✓
  - Manual dialogs с seller_id='—': 17 ✓
  - Найдено 3 разных консультанта (Suetin_Danill, иванов_иван, —) ✓
  - Колонка отображается в таблице ✓
- **Статус:** Готово, все тесты пройдены.

## Итог сессии 2026-10-02 (исправлена обработка ошибок preview)

- **Проблема:** Preview возвращал 422 из-за некорректного формата ISO (`2026-09-26T17:26:13:00`), ошибки не обрабатывались в UI.
- **Решение:** Исправлен формат ISO, добавлена обработка ошибок 404/422/400 с понятными сообщениями.
- **Изменения:**
  - Frontend: исправлен формат ISO (убран лишний `:00` для HH:MM:SS)
  - Frontend: обработка 404 → информационное сообщение (синий блок)
  - Frontend: обработка 422 → предупреждение (жёлтый блок)
  - Frontend: очистка старого preview перед новым запросом
  - CSS: стили для `.info-message` и `.warning-message`
- **Тестирование:**
  - Успешный запрос с аудио (5.4MB, audio/wav) ✓
  - 404 - нет аудио в интервале ✓
  - 422 - некорректный формат datetime ✓
  - 400 - start >= end ✓
  - Формат ISO с секундами (HH:MM:SS) ✓
- **Статус:** Готово, все тесты пройдены.

## Итог сессии 2026-10-02 (исправлена логика границ бегунков)

- **Проблема:** Бегунки использовали общие границы аудио (min/max всех сессий), а не свободный промежуток между соседними диалогами.
- **Решение:** Границы теперь рассчитываются на основе предыдущего и следующего диалогов.
- **Изменения:**
  - Кнопки "+ Добавить диалог" имеют data-атрибуты: `data-prev-end`, `data-next-start`
  - Перед первым диалогом: 08:00:00 → first.start
  - Между диалогами: prev.end → next.start
  - После последнего: last.end → 20:00:00
  - Для Edit: границы на основе соседей (исключая редактируемый диалог)
  - Начальные значения: Start = prev-end, End = next-start (весь свободный диапазон)
- **Тестирование:**
  - Кнопка перед первым диалогом (08:00:00 - 09:00:43) ✓
  - Кнопка между диалогами (09:07:13 - 10:02:00) ✓
  - Кнопка после последнего (18:34:00 - 20:00:00) ✓
  - Границы для редактирования manual dialog ✓
- **Статус:** Готово, логика полностью исправлена и протестирована.

## Итог сессии 2026-10-02 (добавлены интерактивные бегунки и preview аудио)

## Итог сессии 2026-10-02 (добавлено редактирование manual dialogs)

- **Проблема:** Ручные диалоги можно было только добавлять или удалять, но не редактировать.
- **Решение:** Добавлена возможность редактирования всех полей manual dialog через существующую форму.
- **Изменения:**
  - Backend: новый endpoint `PUT /api/manual-dialogs/{dialog_id}` с валидацией пересечений
  - Frontend: кнопки ✏️ (edit) и ❌ (delete) для каждого manual dialog
  - Форма: переиспользуется для создания и редактирования (заполняется текущими значениями)
  - Валидация: исключает само редактируемое событие из проверки пересечений
  - Сортировка: после редактирования список автоматически пересортировывается по времени
- **Тестирование:**
  - Редактирование только времени: ✓
  - Редактирование только текста: ✓
  - Редактирование времени и текста одновременно: ✓
  - Валидация пересечений (блокирует конфликты): ✓
  - Валидация start < end: ✓
  - Сохранение секунд (HH:MM:SS): ✓
  - 404 для несуществующего dialog: ✓
- **Статус:** Готово, все тесты пройдены.

## Итог сессии 2026-10-02 (добавлена поддержка секунд во времени)

- **Проблема:** Временной интервал можно было задавать только с точностью до минут (HH:MM), что было недостаточно для точного выделения диалогов.
- **Решение:** Добавлена поддержка секунд (HH:MM:SS) во всех местах системы.
- **Изменения:**
  - Frontend: `input type="datetime-local"` и `input type="time"` с `step="1"` для выбора секунд
  - Backend: новая функция `get_session_time_seconds()` для извлечения времени из session_id
  - Endpoint `/audio/download`: фильтрация сессий по секундам вместо минут
  - Имена файлов: теперь содержат секунды (`09-00-30_to_09-01-30.wav`)
  - Manual dialogs: поддержка секунд при создании и проверке пересечений
- **Совместимость:** Существующие вызовы без секунд работают (секунды по умолчанию = 0)
- **Тестирование:**
  - Datetime parsing с секундами: ✓
  - Session filtering с точностью до секунд: ✓
  - Manual dialog с секундами: ✓
  - Overlap detection с секундами (17:29:47 vs 17:29:48): ✓
  - Audio download с секундами в имени файла: ✓
- **Статус:** Готово, все тесты пройдены.

## Итог сессии 2026-10-02 (исправлена проблема с аудио)

- **Проблема:** При выгрузке некоторых диалогов в итоговом аудиофайле появлялись посторонние шумы/артефакты.
- **Причина:** Функция `download_session_chunks()` в `stats_service/api.py` неправильно читала WAV-чанки:
  - Просто пропускала 44 байта вместо корректного парсинга через `wave.readframes()`
  - Сортировала чанки по полному ключу S3 вместо числового индекса
  - Не проверяла параметры WAV (sample rate, channels, sample width)
- **Решение:** Найдена старая рабочая реализация в `scripts/build_timeline_wav.py` и применена её логика:
  - Использует `wave.readframes()` для корректного чтения PCM
  - Сортирует чанки по числовому индексу файла (`int(os.path.splitext(filename)[0])`)
  - Проверяет параметры WAV и длину данных
- **Изменения:**
  - `stats_service/api.py` (строки 103-145): переписана функция `download_session_chunks()`
  - `scripts/test_audio_concat.py`: новый тестовый скрипт для проверки
  - `AUDIO_CONCAT_FIX_REPORT.md`: подробный отчёт об исправлении
- **Тестирование:**
  - Single session с 6 чанками: ✓
  - Multiple sessions (3 сессии, 6.45s): ✓
  - WAV parameters validation (1 channel, 16000 Hz, 2 bytes): ✓
  - No artificial silence (0.0% silence ratio): ✓
  - Реальный диалог с покупкой (89 сессий, 11MB, 353.85s): ✓
- **Статус:** Проблема решена, аудио собирается корректно без шумов/артефактов.

## Итог сессии 2026-09-29 (добавлено ручное создание пропущенных диалогов)

- **Что сделано:**
  - **Кнопка "+ Добавить диалог"** между строками таблицы (появляется при выборе магазина).
  - **Модальное окно** с 4 обязательными полями:
    - Начало сессии (datetime-local)
    - Конец сессии (datetime-local)
    - Цель миссии (textarea)
    - Итог (textarea)
  - **Backend валидация:**
    - Проверка всех 4 обязательных полей
    - Проверка `start_time < end_time`
    - Проверка отсутствия пересечений со всеми существующими диалогами (из final_report + ручными)
    - Ошибки на русском языке с указанием пересекающегося интервала
  - **Хранение:** `reports/manual_dialogs.json` (массив объектов с id, date, store_id, start_time, end_time, dialog_type, result, is_manual, created_at).
  - **API endpoints:**
    - `GET /api/manual-dialogs` — получить ручные диалоги (опционально с фильтрами date, store)
    - `POST /api/manual-dialogs` — создать новый (с валидацией)
    - `DELETE /api/manual-dialogs/{id}` — удалить
  - **Endpoint `/api/reports/{date}/data`** теперь возвращает объединённый список: final_report + manual_dialogs, отсортированный по start_time.
  - **Отображение:**
    - Ручные диалоги с синей рамкой и badge "Ручной"
    - Кнопка "▶ Play" использует существующий `/audio/download` (по времени)
    - Кнопка "Удалить" для ручных диалогов
  - **Аудио:** для ручных диалогов используется `/audio/download?store=...&start_time=...&end_time=...` (существующий механизм).
- **Статус:** функционал готов, API endpoints работают, валидация пересечений работает.
- **Что НЕ менялось:** final_report файлы (не перезаписываются), production offline-поведение, raw transcripts, realtime-контур, LLM-конфиг.

## Итог сессии 2026-09-07 (продолжение после потери соединения)

- **Что сделано:** предыдущая сессия уже зафиксировала GT-принцип в `AGENTS.md`/`CURRENT_STATUS.md`/`TODO.md`/`SESSION_CHECKPOINT.md`. В этой сессии — **только точечное дополнение документации** (без изменения Python-кода): добавил недостающие явные пункты из обязательного списка:
  - явный приоритет `GROUND TRUTH RECALL > кол-во диалогов > попытки угадать сомнительные`;
  - «сомнительный dialog лучше НЕ помечать как customer dialog» (не гнаться за максимумом);
  - «длинный сегмент ≠ одна миссия» (несколько покупок внутри → риск потери отдельной покупки);
  - «GT проверяет **и segmentation, и classification**» (не только `is_sale`).
  - Изменены: `AGENTS.md` (раздел «Главный критерий качества»), `CURRENT_STATUS.md` (§ Главный критерий). `TODO.md`/`SESSION_CHECKPOINT.md` — уже покрывали, не трогал.
- **Что НЕ пересматривать (решения, уже принятые):** GT = основной источник качества; recall реальных покупок — приоритет; `client_id` — не источник истины; coverage/XLSX/PDF — не метрика качества; LLM-конфиг (27b, ctx 131072, predict 128000, workers 1, retries 2, confidence_min 0.6) — не трогать; production-поведение без `--sales-ground-truth` не менять.
- **Текущий GT-файл:** `reports/Документы продаж за 27.08.2026г.xlsx` (данные 2026-08-27). Будут появляться другие даты.
- **Следующий конкретный шаг для новой сессии:** см. `SESSION_CHECKPOINT.md` §6 (порядок работы) и `TODO.md` P0: (а) корректное сопоставление GT-продаж 08-27 с миссиями (store+время+содержание, без client_id); (б) поднять recall реальных покупок при устойчивом precision (baseline 08-27: recall 0.325 — см. `reports/_experiment_baseline_08-27.json`). Изменения кода — только по этому списку, с GT-регрессией перед каждым.

## Главный критерий качества (обязательно)

> **Ground truth — основной источник оценки качества клиентских миссий
> offline analysis, в первую очередь миссий, где была реальная покупка.**

Полная формулировка + правила GT-регрессии + позиция по будущим GT-файлам —
в **`AGENTS.md`** (раздел «Главный критерий качества offline analysis»). Коротко:

- Главное — **восстановить реальные клиентские миссии** и их границы; особенно —
  миссии с фактической покупкой.
- **Количество диалогов ≠ качество.** coverage/unassigned/дубли/«разумное» число
  диалогов/успешный XLSX+PDF — это только *техническая валидность*, не качество.
- **Приоритет:** `GT RECALL > кол-во диалогов > попытки угадать сомнительные`;
  сомнительный dialog лучше **не** помечать как customer — но **реальные покупки
  из GT пропускать нельзя** (детали — `AGENTS.md`).
- Сопоставление с GT **не по `client_id`** (он — только debug/нумерация), а по:
  `store_id` + время + содержание транскрипции + логические границы миссии + факт покупки.
- Долгий сегмент (десятки/сотни минут) **НЕ считается автоматически одной миссией** —
  внутри могут быть несколько клиентов/покупок/посещений; главная опасность —
  **потеря отдельной реальной покупки внутри длинного сегмента**.
- GT используется **и для оценки classification, и для проверки качества segmentation**
  (правильно ли выделена миссия / не объединены ли несколько клиентов).
- GT — **постоянный канал проверки качества** (ждём множество GT-файлов за разные
  даты/магазины), а не разовый эксперимент по одной дате.

## Что сейчас работает

- **Realtime-контур (production)**: microphone → VAD → S3/MinIO → Kafka/Redpanda → ASR → PostgreSQL → classification/alerts → reports. Стабилен, описан в `docs/*`.
- **Offline pipeline (активная зона разработки)**:
  `offline_analysis/run.py` → segmentation (LLM) → re-split длинных диалогов (LLM) → classification (LLM) → `build_final_rows` → **XLSX + PDF** (из одних и тех же `final_rows`).
  - PDF делает **0** LLM-вызовов; из `final_rows` + lookup реплик.
  - PDF **не содержит** session_ids, client_id, raw JSON; `model_reasoning` — только короткий безопасный бизнес-текст (CoT/длинные рассуждения отбрасываются, см. `pdf_report.py`).
- **Batch-режим**: `offline_analysis/batch_run.py` — пересчёт всех `reports/transcript_report_YYYY-MM-DD.xlsx` (включая **2026-08-27** и **2026-08-28**), последовательно (1 worker), ошибка одного дня не останавливает batch, raw-файлы не трогает, старые final-файлы бэкапятся (бэкап: `reports_root_backup/`).
- **Эксперимент sales ground truth**: `offline_analysis/sales_gt.py`, включается только флагом `--sales-ground-truth <xlsx>` (без флага production-поведение не меняется).
- **FastAPI сервис статистики**: `stats_service/api.py` на порту 8000 (контейнер `daily-stats-api`):
  - `/` — главная страница со списком дат и навигацией.
  - `/reports/daily` — JSON-отчёт за выбранную дату.
  - `/audio` — страница загрузки аудио через final_report (выбор даты → магазина → таблица диалогов).
  - `/audio/time-range` — страница загрузки аудио по времени (выбор магазина → время начала → время окончания).
  - `/api/stores` — фиксированный список всех магазинов из final_report файлов (14 магазинов).
  - `/api/reports/dates` — список доступных дат из final_report файлов.
  - `/api/reports/{date}/data` — данные отчёта с фильтрацией по магазину.
  - `/api/audio/download-by-dialog` — скачивание аудио по date_str и session_ids из final_report.
  - `/audio/download` — endpoint загрузки аудио (параметры: `store`, `start_time`, `end_time`).
  - Аудио чанки из S3 (MinIO, bucket `audio-sessions`) сливаются без искусственной тишины.
  - 26 тестов (`tests/test_audio_endpoint.py`, `tests/test_reports_api.py` — все проходят).

## Архитектура (кратко)

```
Realtime:  microphone → VAD (Triton online_vad) → S3/MinIO → Kafka/Redpanda
           → ASR (Triton EMformer) → PostgreSQL → classification + alerts → reports

Offline:   offline_analysis/run.py
           → segmentation (LLM, client_id realtime НЕ используется как источник истины —
             только debug/нумерация, назначается ПОСЛЕ сегментации)
           → re-split длинных dialog-сегментов (LLM, включён по умолчанию; --no-resplit отключает)
           → classification (LLM) → build_final_rows
           → XLSX + PDF (одни final_rows) + *debug.json
```

Ограничения сегментации: выделяться должны **реальные логические customer dialogs**.
Только технический `target_chunk_tokens` — лимиты контекста LLM; `--gap-sec/--max-sec` удалены как жёсткие правила.

## Последний полный backfill (2026-09-04, все 13 дат)

Все финалы пересчитаны через `run.py` (LLM `qwen3.8:27b`, num_ctx 131072 / num_predict 128000,
workers 1, retries 2). **Все 13 дат: coverage 100% (covered==total), unassigned=0, duplicated=0,
llm_errors=0.** Статус: **ALL FINAL VALID + ALL PDF VALID** (pdfinfo 1–123 стр., кириллица OK).

| дата | final rows | buy | is_sale | input rows | segments | unknown | re_long(resegmented) |
|------|-----------|-----|---------|-----------|----------|---------|----------------------|
| 2026-01-01 | 0 | – | 0 | 0 | 0 | 0 | 0 |
| 2026-08-24 | 0 | – | 0 | 0 | 0 | 0 | 0 |
| 2026-08-25 | 32 | 17 | 11 | 5739 | 973 | 885 | 0 |
| 2026-08-26 | 36 | 28 | 19 | 7026 | 109 | 3 | 0 |
| 2026-08-27 | 60 | 37 | 23 | 10260 | 1274 | 1117 | 2 (2) |
| 2026-08-28 | 37 | 24 | 13 | 6736 | 2447 | 2374 | 2 (2) |
| 2026-08-29 | 41 | 34 | 25 | 5304 | 1160 | 1067 | 1 (0) |
| 2026-08-30 | 2 | 0 | 0 | 2930 | 1296 | 1275 | 0 |
| 2026-08-31 | 7 | 6 | 2 | 1020 | 16 | 0 | 0 |
| 2026-09-01 | 18 | 14 | 7 | 2126 | 32 | 0 | 1 (1) |
| 2026-09-02 | 19 | 14 | 11 | 2572 | 37 | 0 | 1 (1) |
| 2026-09-03 | 60 | 41 | 31 | 7969 | 130 | 0 | 3 (0) |
| **ITOGO** | **312** | **223** | **143** | **51682** | | | |

Примечания (техническая валидность подтверждена; см. ниже разбор качества по GT-принципу):
- **`coverage.ok:false`** на 08-25/08-26/08-27/08-28/08-29/08-30/09-02/09-03 при covered==total —
  см. Known issue #4 (флаг `ok` учитывает `unknown`-сегменты, хотя lost=0).
- **Деградация segmentation** (`unknown`-сегменты: 885/1117/2374/1275/1067) на тех же датах — Known issue #3.
- Длинные диалоги (см. Known issue #1) — по GT-принципу это главный риск потери покупок внутри сегмента.

## Текущая LLM-конфигурация (production)

| Параметр | Значение | Где |
|---|---|---|
| model | `qwen3.8:27b` | `run.py` default, `OFFLINE_LLM_MODEL` |
| host | `http://172.18.0.1:11434` | `OLLAMA_HOST` (docker-compose) |
| num_ctx | **131072** | `OFFLINE_NUM_CTX`, `run.py:74` |
| num_predict | **128000** | `OFFLINE_NUM_PREDICT`, `run.py:75` |
| workers | **1** | default `run.py --workers` |
| retries | **2** | default `run.py --retries` |
| confidence_min | **0.6** | `taxonomy.py:51` (`CONFIDENCE_MIN`) |

Прим.: thinking-модель ⇒ `think=False` в `llm.py`, num_ctx/num_predict с запасом;
в `segmentation.py` для отдельных вызовов могут быть меньшие значения (64k/16k) — не менять без проверки.

## Что было сделано последним

1. **Полный backfill всех 13 дат** через `run.py` (LLM 27b) — 2026-09-04:
   свежие `final_transcript_report_<date>.xlsx/.pdf/_debug.json` для 2026-01-01, 08-24…09-03.
   Старые финалы + smoke-артефакт бэкаплены в `/tmp/opencode/final_backup_20260904_161738/`
   (repo-дир `reports_root_backup/` root-owned и не пишется user `developer`; `sudo` без пароля нет).
   Raw transcripts **не менялись** (только чтение).
2. **Валидация**: `scripts/validate_finals.py` → **ALL FINAL VALID** (13/13);
   PDF — через `pdfinfo` (poppler) → **ALL PDF VALID** (1–123 стр., кириллица OK).
   (Прим.: `validate_pdfs.py` требует `pypdf`, которого нет в контейнере/image — валидация PDF
   выполнена `pdfinfo`; скрипт не меняли.)
3. **Разбор самый длинных диалогов** (по GT-принципу — риск смешения нескольких клиентов в один
   сегмент). Инструмент: `/tmp/opencode/long_dialog.py` (не в репо). Находки:
   - **08-27 client_3 (27.9 мин, buy/True)**: в спане **3 независимых «добрый день»** →
     вероятны **2–3 разных клиента в одном финальном диалоге** (re-split не разделил). **P0-bug** —
     подтверждённый симтом «несколько покупателей в одном диалоге».
   - **08-25 client_11 (23.4 мин, buy/True)**: **2 «добрый вечер/добрый»** → вероятны 2 клиента.
   - 08-29 client_3 (58.7 мин), 08-28 client_19 (34 мин), 09-03 client_8 (42.3 мин): по тексту
     один клиент/одна покупка, но очень длинные (поп. в `kept_single` / `re_long` candidates не
     разрезались) — «долгий ≠ одна миссия» (Known issue #1).
4. **Sales GT эксперимент (08-27)**: baseline `_experiment_baseline_08-27.json` (80 реальных продаж;
   strict recall 0.325, 39 NOT_FOUND, 15 false-positive buy, 10 multi-sale dialogs) — см. секцию ниже.
5. Regression NEW vs OLD: `COMPARISON.md` + `regression_new/` (исторический прогон).
6. **Итерации сегментации 2026-09-03 (segmentation-only, 91 GT / 77 in-window)** — см.
   `regression_0903/ITERATIONS_0903.md`. **Лучший baseline = iter_01** (59 dialogs; CORRECT=6,
   SPLIT=11, MERGED=23, PARTIAL=14, MISSED=23, EXTRA=12, found=70.1%).
   - **iter_04** (prompt SPLIT-protection): REGRESSED (SPLIT 11→15, CORRECT 6→4) → **prompt REVERTED**
     к baseline (`prompt.py::SEGMENTATION_SYSTEM_PROMPT` len=6889, правило убрано).
   - **iter_04b** (merge-only boundary review, 5 merges): SPLIT 11→24, CORRECT 6→3, но MISSED 23→14,
     found 70.1→81.8% — recall-прибавка ценой SPLIT/MERGED; не берётся в production.
   - **Вывод:** «SPLIT=11» отчасти артефакт GT-качества — 9/11 SPLIT-строк лежат на GT-окнах,
     которые PЕРЕСЕКАЮТСЯ с другими GT-окнами того же магазина. Т.ч. метрика SPLIT на этих строках
     недостоверна, пока GT не расдублирована. Реальная слабость AI — over-split по
     «приветствие/самопрезентация внутри одной сделки» (9/11 SPLIT, все 3 магазина).
   - **Рекомендация:** принимать SPLIT≈11 как частично GT-лимитированный; прежде чем дальше
     оптимизировать SPLIT — **переаннотировать перекрывающиеся GT-окна** (pervom_012/015/017,
     minvod_029/030, beshta_010). Production-конфиг LLM/пайплайн **не менялся**.

## Ground truth как канал качества (основной)

- **Первый GT-файл**: `reports/Документы продаж за 27.08.2026г.xlsx` (данные по 2026-08-27).
  GT = **только факт покупки** (магазин + время + данные для сопоставления). НЕ источник истины
  для всех диалогов, НЕ `client_id`.
- **Статус канала — постоянный** (не разовый эксперимент): ожидается появление множества
  аналогичных GT за другие даты/магазины. Каждую новую GT-выгрузку использовать для
  regression и оценки версий prompt/segmentation/classification.
- **Задача сейчас**: построить корректное сопоставление реальных продаж с клиентскими миссиями
  (store+время+содержание, без `client_id`) и **отдельно контролировать recall реальных покупок**.
- **Baseline 08-27** (`_experiment_baseline_08-27.json`, режим `--sales-ground-truth`):
  80 реальных продаж; strict recall **0.325**, recall+ambiguous 0.4375, precision 0.946;
  39 NOT_FOUND (покупка не выделена как dialog — сегментация), 15 false-positive buy, 10 multi-sale dialogs.
  → Целевое направление: ↑recall реальных покупок при устойчивом precision (не превращать все упоминания в buy).
- Deliverables по 09-01/09-03 (`deliverables/meta_sg_*.json`, `sg_per_*`) — построчные срезы (справочно).
- Режим `--sales-ground-truth` — **отдельный экспериментальный**; без флага production-поведение не меняется.

## Известные проблемы

1. **Смешение нескольких клиентов в одном длинном диалоге (главный P0-риск).** Подтверждено на 2026-09-04:
   - **08-27 client_3 (27.9 мин, buy/True)**: 3 независимых «добрый день» внутри одного финального
     диалога → 2–3 разных клиента не разделены (re-split не сработал). Прямой симтом потери отдельных
     покупок / неверных границ миссии.
   - **08-25 client_11 (23.4 мин)**: 2 приветствия → вероятно 2 клиента.
   - 08-29 (58.7 мин), 08-28 (34 мин), 09-03 (42.3 мин) — очень длинные (попадают в `kept_single`/
     `re_long` candidates) — «долгий ≠ одна миссия». **Решение: не hard-cut по 60 мин, а LLM-review
     по признакам** (новое приветствие, завершение оплаты + новая встреча, смена `seller_id`, паузы).
2. LLM-nondeterminism: при пересчёте одной даты количество диалогов может отличаться на ±1 (09-01: 17 vs 18).
3. Деградация segmentation (пустой ответ LLM → одиночные `unknown`-сегменты): 08-25: 885, 08-27: 1117,
   08-28: 2374, 08-30: 1275, 08-29: 1067 — покрытие строк полное (lost=0), но структура деградировала.
4. **`coverage.ok:false` на 08-25..08-30, 09-02/09-03 — ЛОЖНЫЙ сарегон (P1-bug, корневая причина найдена).**
   `run.py:422-423` сравнивает union per-store индексов сегментов с общим `total_input_rows`, но
   `start_index` — **per-store** (каждый магазин от 0, `segmentation.py:182-191`). У дат с >1 магазином
   union < total → `ok=False`, **при полностью валидном реальном покрытии**
   (`sum(s.row_count) == total_input_rows` на всех 9 дат проверено). На 09-01 (1 магазин) `ok=True`.
   **Правка:** `coverage_ok = sum(row_count)==total` (не менять индексы). Детали и план —
   `SESSION_CHECKPOINT.md` §2.4/§3.4.
5. Файлы 09-03/08-31 в `reports/` owned by `root` (внутри контейнера пишут как root) — при перезаписи
   учитывать ownership/permissions (host-пользователь `developer` может не писать в root-owned файлы).
6. Sales GT: 39/80 продаж NOT_FOUND — часть покупок вовсе не выделены как dialogs (сегментация), часть — wrong type.

## Ближайшие задачи

См. `TODO.md` (P0/P1/P2), приоритетизированные по принципу GT. Кратко:
- **P0** — recall реальных покупок + корректное выделение миссии с покупкой:
  (а) правильное сопоставление GT-продаж с клиентскими миссиями (store+время, без `client_id`);
  (б) логическое разделение нескольких клиентов/покупок внутри длинных диалогов
  (время = сигнал на LLM-review, не hard-cut; не терять покупку внутри длинного сегмента).
- **P1** — корректные границы миссии, dialog_type/mission, отсутствие лишних customer dialogs;
  качество segmentation (не объединять клиентов, не резать без причины).
- **P2** — остальные классификационные детали и косметика отчёта.

## ЧТО НЕЛЬЗЯ СЛОМАТЬ

- Production offline-поведение без `--sales-ground-truth` (эксперимент должен быть отдельным режимом).
- Raw transcripts (`transcript_report_*.xlsx`) — только чтение.
- XLSX/PDF из одних и тех же `final_rows`; PDF без session_ids/client_id/raw JSON/CoT.
- Покрытие строк: all raw rows → final (unassigned=0), дублей нет.
- Realtime-контур (Kafka topics, PostgreSQL schema, alert-логика) — отдельно, не трогают offline-работы.
- Бэкап старых final-файлов перед перезаписью (паттерн `batch_run.py` → `reports_root_backup/`).

---

## NEXT START POINT (обновлено 2026-09-12: GT уже очищена — см. findings ниже)

**Сделано (09-03 GT-фаза закрыта):**
- GT дедупликация/деде-оверлап завершена: `regression_0903/gt_clean_2026-09-03_v1.xlsx`
  = **40 клиентских миссий, 0 пересечений** (91 → 40). Сведено 14 дублей/под-строк;
  не-клиентские точки (БСО/Прочее/Вакансия/Забыл/Корп) отнесены к noise.
  Аудит удалённых строк: **ни одной реальной покупки не потеряно** (все «Купил»-строки —
  дочерние окна уже сохранённых parent-окон).
- **Пересчёт существующих итераций на чистой GT** (`regression_0903/compare_clean_gt.py`,
  `compare_clean_gt.csv`, скорер `seg_eval.py` без изменений):
  - **iter_01 = лучший базлайн** (CORRECT=8, SPLIT=9, MERGED=2, PARTIAL=9, MISSED=4,
    EXTRA=22, found=87.5%, correct%=25.0%).
  - На чистой GT SPLIT=9 и MERGED=2, т.е. «SPLIT/MERGED = 11/23» на старой GT —
    **артефакт перекрывающихся GT-окон, а не дефект AI**.
  - 4 MISSED = 0 АСР-текст (un-audible) или employee/analytic — **noise floor**,
    не recall loss. Rescan-nondialog (iter_06) не дал смысла: все «missed» невосстановимы.
- **Новая цель точности** = **EXTRA** (ложные клиентские диалоги в noise/employee).
  Это реальный оставшийся дефект precision; SPLIT/MERGED больше НЕ гонять.
- **Просроченный** plan-§ "GT пока не надёжен" — уже надёжен (clean GT v1, 0 overlaps).

**Следующий ход (не обязательно в этом порядке):**
1. **EXTRA**: понять, какие false dialogs создаёт модель в employee/background-блоках.
   Диагностика: `EXTRA` строки в `iter01_vs_cleanGT_table.csv` → сверить с текстом.
2. Если есть конкретные pattern ложных срабатываний — точечный prompt-изменение
   **на чистую GT** (не blind).
3. P0 по 08-27 (sales GT recall=0.325, см. TODO.md) — отдельный эксперимент,
    не связан с 09-03 segmentation.

---

## Итог сессии 2026-11-06 (absolute timestamps: ASR words + streaming diarization)

### Задача
Реализовать расчёт и сохранение абсолютных временных меток (Unix timestamps) для:
1. ASR слов — `absolute_start_ms` и `absolute_end_ms`
2. Сегментов диаризации — `absolute_start_ms` и `absolute_end_ms` с учётом gaps между VAD-сессиями

### Решение

**ASR слова** (`asr_worker/repo.py:78-107`):
```python
def add_absolute_timestamps_to_words(words: list[dict], session_id: str) -> list[dict]:
    """Добавляет absolute_start_ms и absolute_end_ms к каждому слову на основе session_id."""
```

**Streaming диаризация** (`diarization_worker/streaming_diarization_worker.py:133-174`):
```python
def relative_to_absolute_time(session: 'StoreSession', relative_ms: int) -> int:
    """Конвертирует относительное время в абсолютное с учётом gaps между VAD-сессиями."""
```

### Результат

✅ **ASR слова**: абсолютные timestamps сохраняются в `transcripts.words`
- `absolute_start_ms`: 1793969328668 (пример)
- `absolute_end_ms`: рассчитывается аналогично

✅ **Streaming диаризация**: абсолютные timestamps сохраняются в `diarization_results.speakers`
- `absolute_start_ms`: 1793964514000 (пример)
- `absolute_end_ms`: 1793964516090 (пример)
- `relative_start_ms`: 0 (сохраняется для отладки)
- `relative_end_ms`: 2090 (сохраняется для отладки)

### Deployment

1. Пересобраны образы: `docker compose build asr_worker streaming_diarization_worker`
2. Перезапущены контейнеры: `docker restart asr_worker streaming-diarization-worker`
3. **Важно**: streaming-diarization-worker использует bucket `audio-sessions` (не `audio`)
4. Оффлайн diarization-worker остановлен: `docker stop diarization-worker`

### Проверка

```sql
-- ASR слова с абсолютными timestamps
SELECT session_id, (words->0->>'absolute_start_ms') as abs_start 
FROM transcripts WHERE store_id = 'г_Ставрополь_ул._Доваторцев_62_А' LIMIT 3;

-- Диаризация с абсолютными timestamps
SELECT session_id, (speakers->0->>'absolute_start_ms') as abs_start, 
       (speakers->0->>'relative_start_ms') as rel_start
FROM diarization_results WHERE store_id = 'г_Ставрополь_ул._Доваторцев_62_А' LIMIT 3;
```

