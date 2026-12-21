# TODO — Audio Analytics

Актуальный статус: см. `CURRENT_STATUS.md`. Правила и **главный критерий качества (GT)** — `AGENTS.md`.
Формат: `[ ]` активная, `[x] DONE` — выполнена (оставляем для истории).

> Приоритет задаёт главный критерий: **GT = источник оценки качества; особенно recall реальных покупок**.
> Количество диалогов / coverage / «разумный отчёт» — НЕ метрики качества (см. `AGENTS.md`).

## P0 (критичные — качество клиентских миссий с покупкой)

- [x] **v22: пересчёт 6 магазинов 12-12 с речью + просмотр в viewer (19.12, запрос пользователя «те магазины за двенадцатое пересчитай с новым промптом, дай глазами посмотреть»).**
      Очередь `/tmp/queue_v22_1212.sh` ЗАВЕРШЕНА 19:01: out `..._v22-bridgemerge`
      (Пятигорск 299, Ставрополь 43, Кисловодск 40 лет Октября, Новокубанск,
      Лермонтов, Арм 378; 9 пустых «Подтвердите личность!» — не пересчитаны).
      1С — `/tmp/1C 12.12.2026.xlsx` (отфильтровано по 12-12 из
      «Выгрузка из 1С.xlsx»: 1C-POST в run.py сравнивает только время суток,
      мульти-дневная выгрузка засорила бы recall).
      **Первый реальный bridge-merge — Ставрополь 43 d13 13:40:07-13:52:24
      (sale=1, звонок-вставка 1132-1156 исключён)**; 9 остальных кандидатов
      отклонены с причинами (прощание/закрытие сделки = не тот же клиент).
      Пят 299: 33dlg/17sale, gt_audit = **18/19 OK_SALE, 1С 21/22, FP 0
      (в точности база)**. Ставрополь 43: 14dlg/5sale, 1С 3/16 (7 NF
      14:44-15:11 = разрыв записи — в old-прогоне там тоже пусто).
      Кисловодск 23/6, Новокубанск 27/7, Лермонтов 10/4, Арм 378 10/5
      (dlg/sale; в 1С по ним на 12-12 нет операций — только EXTRA-SALE).
      Viewer 8026 (F5): каталоги `_v22-bridgemerge` 12-12 готовы.
- [x] **v22-bridgemerge: пересчёт Армавир 378 + Ессентуки 85 (12-10) + верификация + GT-батч — ЗАВЕРШЕНО 19.12 15:20 (решения пользователя 18.12: все 3 вопроса «да»).**
      Live: v18 `eb21b173` → v19 `45eea473` (V118: спикерский контроль перед
      разбивкой) → v20 `5d9f0acf` (`prompt_versions/v20-v53fix7/`) → v21
      `9e44af15` (`prompt_versions/v21-phonefix/`: звонок в середине
      обслуживания = вставка, не граница) → **v22 `98db7b30` (live;
      `prompt_versions/v22-bridgemerge/`): +BRIDGE_MERGE-промпт (diff
      v21→v22 чисто аддитивный)**.
      **Bridge-merge ВНЕДРЁН в pipeline.py** (решение (2)): тройка
      dialog→employee(звонок)→dialog — PHONE_RE-gate + LLM по трём частям
      (тот же S-ID/сделка, нет приветствия/прощания; conf≥0.5, иначе не
      склеиваем) → ОДИН dialog (`source="bridge-merge"`, `exclude=[звонок]`),
      звонок остаётся отдельным employee-сегментом, реплики звонка вне
      текста/классификации/XLSX/coverage (union) — Seg.exclude + seg_ranges;
      rescan-guard для поглощённых звонков; exclude в debug.json
      (run.py/reclassify.py). Smoke 6/6 PASS (`/tmp/smoke_bridge.py`).
      **Очередь v22 ЗАВЕРШЕНА 15:20** (`/tmp/queue_v22.sh`, лог
      `/tmp/queue_v22.log`, out `..._v22-bridgemerge`, parent v21,
      `prompt_sha256=98db7b30` проверен в обоих run, снапшот в out-каталоге):
      Армавир 378 → Ессентуки 85, 12-10, GT `history_data/1C 10.12.2026.xlsx`.
      **Верификация (все пункты пройдены):**
      (1) **GT-базы НЕ деградировали**: Армавир **10/16 = база** (nf=1:
      19:00:20, аудио на этот час нет; extra=0), Ессентуки **7/16 = база**
      (nf=3 = data-gaps; extra=1: d06 13:23:02-13:26:42 «два клиента»).
      (2) **is_sale не деградировал**: Армавир 9 (=база), Ессентуки 8 (=база).
      (3) **Bridge-merge: склеено 0** (Армавир candidates=2, Ессентуки
      candidates=4 — LLM отклонил ВСЕ тройки, консервативно). «Аномалия»
      rescan 475-514 в логе Армавира ОБЪЯСНЕНА: тройка отклонена → звонок
      остался отдельным employee-сегментом → обычный rescan (guard для
      ПОГЛОЩЁННЫХ звонков не срабатывал — поведение верное, не баг).
      (4) **«+»-разметка пользователя НЕ потеряна**: Армавир 13 OK / 2 РАСТЁЛ
      (d09 +48с, d20 +37с — обычный merge) / 1 СПЛИТ (old d13 → 7с-фрагмент
      d13 + d14) / 0 ЛОСТ; Ессентуки 13 OK / 2 РАСТЁЛ (d07→d05 +120с до;
      d19→d16 +162с до, sale=1 сохранён) / 0 СПЛИТ / 0 ЛОСТ.
      (5) **E85 d08 «два клиента»**: по-прежнему ОДИН dialog (новый d06
      13:23:02-13:26:42, sale=1) — resplit не разбил на 2 (кандидат на
      ручное решение, как и раньше).
      (6) **ARM d03 «это покупка» (09:51:24-09:52:33)**: 1С ПОДТВЕРЖДАЕТ
      (продажа #59 09:52:24), но классификация Помощь conf 0.85 → WRONG_TYPE:
      классификатор не видит покупку. Правка — только по решению пользователя.
      **GT-батч (решение (3), 15:06):** Пят 299 12-12 = **18/19 OK_SALE,
      1С 21/22, FP 0** (в точности база). 4 store-day без речи — все NF
      (проблема записи, не пайплайн): Арм 177 12-12 (52 мисс./1С 0/22),
      Арм 177 12-13 (36/0/19), Ставрополь 43А 12-14 (20/0/7), Есс В27
      12-14 (18/0/8).
      **Фикс (19.12, после очереди):** дубль LLM-вызовов на отклонённую
      bridge-тройку (повторные проходы merge_adjacent) — добавлен
      bridge_rejected-набор (не перепроверяем); `bridge_decisions`
      (merge/conf/reason по каждой тройке) → `metrics.bridge_merge.decisions`
      в debug.json. Smoke 6/6.
      **Viewer 8026 (F5):** каталоги `_v22-bridgemerge` ГОТОВЫ для просмотра
      (Армавир 378 + Ессентуки 85, 12-10).
      Коммит — только по явному решению пользователя (uncommitted:
      prompts.py/pipeline.py/report.py/run.py/reclassify.py/viewer,
      gt_audit.py, rediarize_splits.py, prompt_versions/v22-bridgemerge/).
      Остались (не блокируют, правки только по решению пользователя):
      разбор SALE_MISS 10:28 (d12, Пят 12-12) и ARM d03 WRONG_TYPE — по тексту.
- [x] **V53-фиксация Ставрополь 43 (12-09/12-10) — v18 ФИНАЛЕН, очередь пересчёта ЗАВЕРШЕНА 7/7 (18.12 13:37).**
      live: v18-v53fix5 `eb21b173cb71ed45` (parent v17 `cf0a429d`);
      снапшот `prompt_versions/v18-v53fix5/`; верификация
      `/tmp/verify_v18_source.py` ALL OK. Очередь v18 (PID 3603490,
      `/tmp/queue_v18_all.sh`, лог `/tmp/queue_v18.log`): 7 run, 12-10
      ПЕРВЫМИ (Пятигорск, E85, Армавир, Ставрополь 43) → 12-09 (NK, E85,
      Ставрополь 43), out `..._v18-v53fix5`, GT везде, identity — стандартно
      (гейт имени v3-name-gate, см. ниже).
      **Итог v18 (GT diff v17→v18):** Ставрополь 12-10 7→**9/11** (+2: откат
      #6 сработал — 15:18:59 СЕРВИС WT→MATCHED service, 15:19:34 ПРОДАЖА
      AMB→MATCHED sale-окно 15:25:08–15:47:29); Ставрополь 12-09 12→**13/19**
      (+1: 18:47:13 ПРОДАЖА AMB→MATCHED d40); остальные 5 = (NK 14/34,
      E85 12-09 0/14 NF=10, Пятигорск 12/31, E85 12-10 7/16, Армавир 10/16);
      NF=0 и extra_sales=0 во всех run. «+»-чеки: 12-09 ×22 и 12-10 ×17 →
      0 деградаций. Зоны: телефоны 12-09 4/4 ✓ employee; d80 ✓ split на 2;
      d47 ❌ не split (12:44:09 СЕРВИС WRONG_TYPE, покупка 12:40:17 ✓
      MATCHED); Nissan ◐ (хвост 17:34:12–17:36:39 dialog «Купить» — в
      отчёте); 12-10 телефоны 5/5 ✓ employee. Identity: Армавир 12-10
      enabled (Гридин Вадим, 10 CONFIRMED); Ставрополь 12-09 enabled (Максим
      Великий, 0 CONFIRMED — auto-эталон 2.27s плохой, 3/4 REFERENCE_INVALID);
      5 disabled «имя не произнесено».
      **Остатки для v19 (не блокер):** (1) Nissan-хвост 12-09 dialog в
      отчёте; (2) d47 12-09 не split → СЕРВИС WRONG_TYPE (recall потерь нет);
      (3) Пятигорск 12-10 визит 10:46:19–10:58:44 снова employee (галлюцинация
      не исправлена; GT не пострадало — ops засчитаны в d13 10:58:55–11:07:38).
      Просмотр: viewer 8026, каталоги `_v18-v53fix5`.
      live-цепочка до v18: v17-v53fix4 `cf0a429d227a4b86` (parent v16
      `e179407c`); снапшоты `prompt_versions/v17-v53fix4/` + in-run по всем 7
      каталогам. Очередь v17 7/7 завершена 23:40 (лог `/tmp/queue_v17.log`).
      **Итог оценки v17 (GT v16→v17):** NK 12-09 14/34 (=); E85 12-09 0/14
      NF=10 (=, разрыв 14:00–19:00); Ставрополь 12-09 12/19 (+1, реальное:
      ложная sale 16:34–17:02 → service, 16:30:43 AMB→MATCHED); Пятигорск
      12-10 12/31 (+2, ЧАСТИЧНО ЛОЖНОЕ: визит 10:46:19–10:58:44 с 2 1С-сервис
      (10:49:10/10:52:33) помечен employee из-за галлюцинации LLM на шумном
      ASR; ops засчитаны по ±600s в следующий сервис-диалог); E85 12-10 7/16
      (=, NF=3 — все data-gaps: нет аудио 07–11, ASR-тишина 15:07:50–15:19:09
      (ТВ), нет аудио после 19:00); Армавир 12-10 10/16 (=); **Ставрополь
      12-10 7/11 (−2) — РЕГРЕСС от правки #6** (v17 «чек за любой товар →
      sale»): визит 15:00:11–15:19:24 (V53-d34, «чек на водичку» 15:19:18)
      v16=service → v17=sale; 1С в визите: 15:18:59 СЕРВИС + 15:19:34
      ПРОДАЖА; split визита не улучшает recall (matcher ±600s, n_typed=1 →
      8/11 < 9/11). **Правка #6 ОТКАТЫВАЕТСЯ в v18.**
      Зоны V53: 12-09 — телефоны 4/4 ✓, «+»×22 ✓; d47 ❌ не split (12:44:09
      WT; АКБ снят ДО оплаты, правка #3 требует сдачи ПОСЛЕ); d80 ◐ граница
      17:11:04 (прощание третьего S58), S61 (свой АКБ+номер 17:31:05) внутри;
      Nissan ❌ хвост 17:33:03–17:36:39 dialog (звонок S60, 4-сек разрыв).
      12-10 — d03 ✓, телефон-2 16:27:11–16:28:23 ✓ employee (правка #2),
      «+»×17 ✓.
      **v18-v53fix5 (parent `cf0a429d`):** (1) ОТКАТ #6 (classification →
      v16-текст); (2) d47: граница после оплаты+чека — разговор о СТАРОМ АКБ
      (приём на проверку, «заезжайте завтра»), даже если АКБ снят до оплаты;
      (3) d80: «вставка/прощание ТРЕТЬЕГО спикера ≠ граница» + «свой номер+
      свой АКБ = другой клиент» — в SEGMENTATION (resplit на <30 мин не
      запускается); (4) Nissan: звонок продолжается через секундные разрывы.
      Ожидание: 12-10 → 9/11; 12-09 → 13–14/19; 5 остальных run без
      изменений (проверить по GT).
      **Identity — ГЕЙТ ИМЕНИ v3-name-gate (решение пользователя 18.12, DONE
      локально):** имя консультанта произнесено в записи (надёжно извлечена
      фраза «Имя консультанта <Имя Фамилия>») либо эталон задан вручную →
      стадия работает; НЕ произнесено → стадия НЕ запускается (disabled с
      причиной), payment anchor отключён. `SELLER_IDENTITY_ALGO_VERSION =
      "seller_identity/v3-name-gate"`; тесты 48 (gate-тесты вместо
      anchor-тестов), oawd-свит 122 passed/1 skipped. Preflight на реальных
      daily-JSON: имя есть только у Армавир 12-10 (Гридин Вадим) и
      Ставрополь 12-09 → на остальных 5 днях очереди v18 стадия будет
      disabled; Армавир 12-10 — enabled (10 CONFIRMED). Очередь v18 идёт БЕЗ
      `--no-seller-identity` (стандартный режим); отдельный identity-прогон
      больше не нужен. Смысл на будущее: другой продавец не зачислял себе
      продажи продавца, на котором микрофон.
      Чек-листы: `/tmp/v14_eval_1209.md`, `/tmp/v14_eval_1210.md`,
      `/tmp/v15_eval.md`, `/tmp/v16_eval.md`; скрипт `/tmp/eval_v15.py`.
      Ограничение механики (не промпт): merge-через-телефонный фрагмент —
      2 dialog; фикс = правка `pipeline.py` (отдельный task, пока НЕ делать).
- [ ] **S3↔spool retention sync (2026-12-11): АКТИВАЦИЯ + РЕШЕНИЯ пользователя.**
      Код готов и offline-тестирован (124/124: 69 retention + 55 live_dd),
      отчёт `docs/live_diarization_retention_spool_sync.md`.
      (a) Активировать retention-синк: `docker compose up -d --force-recreate
      audio_retention_monitor` (образ пересобран: psycopg2-binary +
      spool_sync.py; без команды — поведение «только S3», spool не трогается).
      (b) Проверить следующий 03:00 MSK run: раздел «Spool sync» в
      `reports/retention/retention_*.md`, события `SPOOL_SYNC_*`, маркеры
      `reports/retention/erased/<day8>/<sid>`.
      (c) Перезапуск `live-diarization` (`docker start live-diarization`) —
      отдельно, по решению (см. §8 отчёта; учсть также требование
      sequence-заголовков live-клиента для nemotron 4×GPU).
      (d) Старые sole-copy в spool 413 G (~35 000 сессий, S3 стёрт
      11-25…12-10, маркеров нет) — отдельное решение: верифицированная
      миграция в холодное хранилище / селективный аудит / оставить.
      Автоматическим путём НЕ удаляются (сценарий 9 ТЗ).
      Откат: `git revert` 8 файлов (отчёт §2.2) или `SPOOL_SYNC_ENABLED=false`.

- [ ] **live-diarization PRODUCTION (2026-12-13): 4 Nemotron в Compose, 20 магазинов 5×4, Kafka catch-up 12.11/12.12 + live-поток 12.13.**
      DONE 13.12 ~01:40 MSK: (a) 4 nemotron-triton-1..4 задекларированы в главном
      `docker-compose.yml` (якорь `x-nemotron-prod`; migration из проекта nemotron3
      выполнена 01:35 MSK — down nemotron3 → up main, все 4 healthy, parakeet
      18203 ready, `restart: unless-stopped`); (b) `config/live_diarization/
      store_assignment.yaml` 5×4 + валидатор (гейт старта, exit 2) + volume :ro;
      пиннинг NemotronPool по МАГАЗИНУ; (c) 20:00 MSK hard end (`end_of_day_reached`);
      (d) TEST_STORES: discovery/kafka фильтры + очистка очередей (2882+147
      cancelled, 9 store_days skipped) + JSON main_store → quarantine; (e)
      `LIVE_PRIORITY_DAY=2026-12-11`; (f) pytest 69/69; (g) образ пересобран
      (PyYAML); (h) сервис RUNNING: Kafka с committed 17 607 340, 400-ошибок 0,
      ASR/Nemotron/finalize/merge работают (первый JSON: Лермонтов 12-01,
      coverage 86.59%). Осталось:
      (1) DONE 14.12 — catch-up вычищен: Kafka 5.63M событий (max offset
      20 306 767), 0 ошибок «correlation ID», финализация 12.11 16/16,
      12.12 15/15, 12.13 16/16 (из 20 магазинов 4 без клиентской машины);
      синхронный разрыв 12-13 11:12:52–11:35:00 MSK во всех 16 магазинах
      (~22 мин, возобновление ровно в 11:35 — централизованное событие на
      стороне клиентов); МинВоды Московская: 3 разрыва > 5 мин (макс
      ~3.75 ч); хронический «0 слов» (3–7 магазинов/день с 12.01,
      клиентская сторона — не конвейер: ASR 681 мин done у Лермонтова);
      (2) DONE 14.12 19:41 MSK — ЭТАП 9 PASS: `docker compose restart
      live-diarization` — graceful (signal 15, exit 0), crash-recovery
      global, гейт 20×4 sha256=8172faff3926, rejoin live-dd-v1, max offset
      без регрессии (20 306 767), health :8028 → 200, 0 ошибок;
      (3) DONE 14.12 — финальный отчёт: см. «Итог сессии 2026-12-14» в
      `CURRENT_STATUS.md` (финализация, синхронный разрыв, МинВоды,
      OOM-инцидент + чистка ~88 ГБ + triton-asr memcg-килл 17:10, OAD
      29/29 DONE, ночное расписание, Этап 9 PASS);
      (4) DONE 14.12 — git: правки 12–14.12 закоммичены (7c9f435, 176 файлов:
      live-diarization/*, docker-compose.yml, config/, AGENTS/CURRENT_STATUS/
      TODO, offline_analysis_with_diarization batch_run/nightly/viewer +
      output 09/10.12 с prompt-снапшотами); НЕ включены: models/ (веса),
      speaker-similarity/, старые скрипты, *.bak;
       (5) DONE 14.12 15:03 MSK — main_store-клиент остановлен: юнит
       `audio-analytics-client.service` (user scope, `mic_client`, OOM-цикл)
       `disable`'нут пользователем (symlink убран), клиент пал сам ~14:15 MSK,
       user manager не работает; верифицировано по S3 (12.14: 111 сессий,
       последняя 14:15:04) и Kafka-аудиту (последнее событие 14:17:38 MSK) —
       новых main_store-событий нет.

- [x] **Ночное расписание OAD (2026-12-14): offline-analysis-with-diarization ежесуточно в 00:30 MSK за вчера + catch-up 7 дней — DONE (2026-12-14).**
      Запрос пользователя: отчёты OAD должны появляться на 8026 сами. Установлено:
      daily-JSON live-diarization final'ятся ДО полуночи — конец дня 20:00 MSK
      (`LIVE_DAY_HARD_END_HOUR`) + 30 мин тишины (`LIVE_DAY_IDLE_MS`); эмпирика
      12.10–12.14: последнее аудио 19:31–19:36 MSK, JSON легли 19:28–20:00 MSK.
      Реализация: (1) новый `offline_analysis_with_diarization/nightly.py` —
      cron-обёртка: кандидаты = вчера (MSK) + `--catchup 7` дней, у которых есть
      daily-JSON (тестовые стенды исключены); ready-gate (JSON-driven) на
      каждый день — для КАЖДОГО магазина с daily-JSON строка `live.store_days`
      `status='finalized'` (или 'skipped' — тестовый стенд) И `finalized_at`
      старше 35 мин (день, переоткрытый поздним аудио, ждёт повторной
      финализации); магазин БЕЗ JSON не блокирует день (категория
      «без записей»); сопоставление БД↔каталог — `LEFT(store_id,31)`
      (в БД полные store_id);
      повторные проверки каждые 15 мин до 05:30 MSK; неготовый день НЕ
      прогоняется (частичный JSON не должен стать канонической версией на 8026)
      — в log ошибка + команда ручного допрогона; rc=3 (другой batch работает)
      — ожидание освобождения; состояние запуска →
      `/tmp/opencode/oad_nightly/last_run.json`. Прогон — штатный
      `batch_run.main` (resumable: валидный result.json → SKIP; FAILED-магазины
      пересобираются в пределах catch-up-окна). (2) `batch_run.py`: lock
      перенесён в стабильный `/tmp/opencode/oad_batch/batch.lock`
      (env `OAD_BATCH_LOCK`) — общий для ручных и ночных прогонов (один batch
      одновременно). (3) crontab (developer): `30 0 * * * cd
      /home/developer/devbox/audio_analytics && ./.venv/bin/python3 -m
      offline_analysis_with_diarization.nightly >> /tmp/opencode/oad_nightly/cron.log
      2>&1`; бэкап прежнего crontab — `/tmp/opencode/oad_nightly/crontab.bak-20261214`.
      Верификация: `--check-only` 12.13 READY (16/16 finalized) / 12.14 NOT READY
      (16 строк); lock-отказ на живом PID (батч 910386); `py_compile` OK; docker
      в PATH cron. Первый автоматический прогон — 15.12 00:30 MSK (12.14 +
      catch-up, вкл. 12.13 — daily-JSON есть, OAD-отчётов ещё нет).
      Docs: `CURRENT_STATUS.md` (блок-квотация 2026-12-14 вверху).
      Уточнение 14.12 20:27 MSK (запрос пользователя: отчёт должен
      появляться вечером того же дня): VADMON-20261117 удалён из crontab
      (решение пользователя); расписание 21:00 MSK (основной) + 00:30 MSK
      (страховка, resumable); `nightly.py`: даты от новых к старым (base
      первой, `ready = sorted(ready, reverse=True)`); отчёт за 12.14
      запущен вручную 20:27 MSK (PID 1780624; 84 новых прогона, 12.14
      первым). Завершено 23:16 MSK: done=84, skip=29, failed=0, 169 мин;
      все 8 дат (12-07…12-14) на 8026 (HTTP 200, см. CURRENT_STATUS).

- [ ] **live-diarization 12-09: авто-финализация живого дня + завершение восстановления истории.**
      Сервис RUNNING (restart #6, ~15:52 UTC), live-day priority в claim, dupkeys=0.
      (a) Ждём реальной остановки записи 12-09 (19:14 UTC ещё пишется, 25 226 сессий)
      → штатный idle 30 мин → finalize_poll → JSON по ВСЕМ магазинам. **ETA 19:35 UTC
      (пересчёт по замеру one-shot 151 с, 19:27 UTC)**: Nemotron = 31 с/запрос (live,
      4 воркера) ≈ 465 запросов/ч; работа считается по аудио (1 запрос = 60 с; ср.
      блок 27 мин — старый расчёт 480×60 запросов был 2× пессимистичен). 12-09: ASR
      ~01:30 UTC 12-10 (7 400 pend), Nemotron 11 480 запросов → ~00:00–01:00 UTC
      12-10 → **JSON 18 магазинов ~01:00–03:00 UTC 12-10**; 12-08: ASR ~10:00 UTC
      12-10, Nemotron 11 033 запроса → **JSON 15 магазинов ~01:00–03:00 UTC 12-11**
      (Московская 12-08 уже finalized — 3 мин аудио, магазин офлайн). Резерв: nem-gap
      17:42–18:52 (70 мин без claim'ов) — следить за монотонным снижением nem_pend.
      Никаких ручных триггеров.
      (b) DONE 17:57 UTC: repair_tail_minutes.py — 20/20 NMIN-блоков (NMIN 20→0,
      missing-sids 16→0, непрерывность/орфаны = 0, 20×`tail_repair`).
      (c) Backfill 03–07.12 — с 18:52 UTC НЕ конкурируют (LIVE_PRIORITY_DAY):
      новые задачи не ставятся (discovery floor = 12-08) и claim их не берёт
      (tier 2 — только после дренажа 08/09.12): 12-03 (8 331 pend), 12-04
      (11 363), 12-05 (11 201), 12-06 (12 132), 12-07 (15 pend; остальное не
      планируется — вне задачи). 12-08 (10 891 pend) — tier 1, после live-дня.
      (g) DONE 18:52 UTC (recreate `up -d`): триуровневый приоритет —
      `LIVE_PRIORITY_DAY=2026-12-08` (config.py), claim asr_worker/nem_worker
      (CASE tier 0/1/2), discovery.py `_priority_floor_day`, compose env;
      42 теста passing; проверено: catch-up days=1 (только 12-08, new=0),
      вся работа воркеров — 12-09, новых dupkeys = 0.
      (d) DONE: 12-07 one-shot НЕ нужен — штатный catch-up покрывает все дни
      (переоткрыто 17:55 UTC: S3 12-02…12-09 ВСЕ на месте).
      (f) DONE 18:19 UTC (restart #8): spool-GC `live_dd/spool_gc.py` —
      освобождает (store31, day) ТОЛЬКО finalized-дни, день < живой, все
      магазины обрезки finalized, нет pending/active/failed; **S3-гард**:
      11-30 (S3: 2 vs 2721 closed) и 12-01 (S3: 10 vs 23070) — retention
      стёр S3, spool = единственная копия — GC их НЕ трогает
      (спец-событие spool_gc_skip_s3). Тест 41 passing.
      (e) Финальный отчёт: обнаруженные/обработанные магазины, JSONs, время
      авто-детекта конца записи, время финиша последнего магазина, сессии, ошибки.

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

- [x] **P1 Daily Speaker Identity: all-segment embeddings — DONE (2026-11-26, стенд :8010).**
      Итоговый отчёт: `P1_SPEAKER_IDENTITY_REPORT_20261126.md` (20 пунктов);
      детали — `CURRENT_STATUS.md`. Готово: HTTP 400 offline → binary-
      протокол (макс. загрузка 200 MB подтверждена); **wavlm_ecapa v2**
      (батч до 16, masked forward; B==1 бит-в-бит v1, B>1 cos 1.0,
      реальные grouped forwards в логе Triton); P1-движок
      `stats_service/speaker_verification.py` (bucketing/волны/агрегация,
      пороги STAGE7 не тронуты, P0-fallback, фикс bare-import — молчаливое
      деградирование в P0); Online = `CumulativeIdentityEngine` (≥5 s /
      ≥10 s, no-flip gate, trailing-flush); UI — реальный прогресс SV +
      имена, Pseudo-Offline-статус удалён. E2E: offline 600 s
      (exp 20261126_161729_770aeabf): 82/82 embedded, 0 ошибок, 11 волн,
      0 ложных назначений, protection-кейсы держатся; online
      (exp 20261126_164554_ad716db5): 71/71, 17 верификаций, 0 флипов.
      GPU-свип B=1/2/4/8/16: 16/16 OK, пик VRAM B=16 +678 MiB без OOM,
      выбор **B=8** (252× realtime). **Незакрыто (требует согласования):**
      рестарт production :8000 (активировать P1-import-fix); MATCH-E2E с
      реальным сотрудником (employee WAV'ов в репо нет — MATCH доказан на
      decision-level); rollback v2→v1 = version_policy specific:1 +
      рестарт Triton 2.75. Далее: P2 (daily registry) / P3 (cross-session)
      / P4 (customer profiles) / P5 (full-day test) + кэш embeddings +
      GT-регрессия — см. отчёт п. 20.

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

- [ ] **OOM-риск машины (14.12): аудит потребителей RAM — по решению пользователя.**
      RAM 118/123 GiB, swap 23 GiB полон; ядро OOM-убивало main_store-клиент
      (13.12 13:45, 13.13 13:17/13:29, 14.12 ~14:15) — клиент теперь
      отключён (см. P0 live production, пункт (5)), но сам риск остаётся:
      при следующем OOM-событии кандидат на kill — любой крупный процесс,
      включая production-контейнеры. Аудит без вреда для production:
      `ps -eo pid,rss,args --sort=-rss | head -30`, `docker stats --no-stream`,
      `free -h`; решение (лимиты/убор/swap) — за пользователем.

- [ ] **live-diarization 4 инстанса + Speaker Similarity (2026-12-12): АКТИВАЦИЯ по решению.**
      Кодовая база готова (CURRENT_STATUS, 2026-12-12): sequence-batching headers
      обязательны (Triton 2.75 без них — 400), DIARIZATION_WORKERS убран
      (один накопительный поток на ВСЕ магазины), NemotronPool 4×GPU1
      (18203/18206/18209/18212, пиннинг per блок), Parakeet — инстанс P (18203);
      Speaker Similarity — модель в `models/speaker_similarity/`, сервис
      `speaker-similarity/` (CPU-only, порт 8033), 42/42 pytest, runtime-смоук
      на CPU хоста PASS. НЕ запускалось: (a) `docker start live-diarization`
      (сейчас Exited) — только по решению, после этого health обязан показать
      `nemotron_stream=accumulator`, `nemotron_endpoints[4]`,
      `nemotron_sequence_params=true`; следить за `nem_inferred` (endpoint) и
      отсутствием 400 «correlation ID»; (b) speaker-similarity: собрать образ
      (`docker compose build speaker-similarity`) и `up -d` — по решению;
      (c) интеграция speaker-similarity в конвейер (авто-замена speaker_id в
      daily JSON вместо CLI `scripts/identify_seller.py`) — отдельная задача.
      Откат: бэкапы `*.bak-20261212`.

- [ ] **Nemotron: Sequence Batching (4×GPU1) + 4-х-магазинный launcher — READY к ручному запуску бенчмарка (2026-12-10).**
      Этапы 1–4 PASS в одобренном safe window (17:51–18:10Z): остановлен
      единственный активный отправщик (`live-diarization`, 17:51:59Z; с
      17:52:00Z — 0 nemotron-infer), `docker restart triton-audio-ai`
      17:53:42Z (StartedAt 17:53:53.231Z, RestartCount=0), served-конфиг =
      sequence_batching (`max_batch_size: 8`, без dynamic), 4 stub-PID на
      GPU1 (2518867/2518870/2518875/2518877), smoke test PASS (12/12+8/8
      HTTP 200, speedup 3.74×/3.88×, pmon — 4 инстанса параллельно,
      failures=0). Этапы 5–6 DONE: `scripts/run_nemotron_four_store_benchmark.sh`
      (+`scripts/bench4s_launcher.py`) — 2026-12-09, 4 магазина
      (Ессентуки/Новокубанск/Пятигорск/Ставрополь, 1402/1393/1445/1371
      сессий), 4 параллельные one-shot задачи (`--no-deps`, sequence-
      заголовки), GPU-телеметрия, publish/verify на viewer 8025, RESUME-safe;
      preflight PASS 12/12 (18:24:19Z). Остаток (за пользователем):
      (a) запустить `scripts/run_nemotron_four_store_benchmark.sh run`
      вручную; (b) после бенчмарка — решение о `docker start
      live-diarization` (только после обновления live-клиента на
      sequence-заголовки, иначе 400). Детали/доказательства —
      `docs/nemotron_four_store_benchmark_launcher.md` §11–12.

- [x] **Сервис `live-diarization` — always-on Kafka-driven Daily Diarization — DONE (2026-12-08: реализация + тесты + 24/7-запуск + отчёт).**
     ТЗ: Kafka-детект новых записей → VAD-сессии из S3 → аудио из S3 →
     Parakeet Ultra + Nemotron (существующий `triton-audio-ai`) → СОБСТВЕННАЯ
     PostgreSQL → Viewer-совместимый JSON. Готово: (1) пакет `live_dd`
     (19 модулей; copy-and-modify с проверенного `daily_diarization`,
     логгеры `ld.*`); (2) Kafka `audio_events` группа `live-dd-v1`, manual
     commit, дедуп PK `(topic,partition,kafka_offset)`; (3) S3-ревизия =
     источник правды: полная инвентаризация при старте + периодическая
     (`S3_RECONCILE_INTERVAL_SECONDS`, охват `LIVE_RECONCILE_DAYS`),
     per-day try/except, восстановление без Kafka; (4) очереди q_asr/
     q_nemotron: атомарный claim, store-balanced выбор (аудио разных
     магазинов не смешивается), retry/backoff `base*2^(n-1)` с капом;
     (5) БД `live_dd`/схема `live` — авто-создание, изоляция от
     `streaming_diarization`/`speech_db`/`daily_dd_*` (проверено
     статически + `pg_stat_activity`); (6) JSON — по структуре =
     Viewer-референсу (интеграция #1: 496 сессий, exit 0; 0 слов =
     цифровая тишина S3-аудио этого магазина, проверено амплитудой);
     (7) юнит-тесты 23 passing; (8) compose-блок `live-diarization`
     (health :8028, интервалы/воркеры/ретраи через env); (9) интеграция
     #2 на магазине с реальным звуком (Калинина_299, 1275 сессий) —
     ASR даёт слова; итог — 34 468 слов / 636 минут, 10 828 сегментов,
     151 спикер (день финализирован, Viewer `GET /api/open` ok).
     Баги исправлены (8 шт., все с регресс-тестами): `kafka_offset`,
     порядок аргументов Kafka-потока + type-guard, `unknown ->> unknown`
     (поля в Python), `LIVE_S3_ART_ENABLED=0`, лог мс/с, скоуп one-shot,
     ASR clamp слова в конце ввода, planner out-of-order (livelock +
     race: `prev_closed_before` + чистая `decide_seq` + race-safe
     `_plan_block`). Завершено: 24/7-контейнер Up healthy (health :8028,
     Kafka end-to-end, startup reconcile — полная инвентаризация S3,
     catch-up в фоне), юнит-тесты 23 passing, финальный отчёт
     `docs/diarization_service/LIVE_DIARIZATION_IMPLEMENTATION_REPORT.md`.
     Production `daily-diarization` STOPPED, не тронут.
- [x] **Viewer :8025 v5 — непрерывная транскрипция ВЕСЬ ДЕНЬ внизу + визуальная очистка таймлайна блока — DONE (2026-12-06).**
    Задача: (A) нижняя область — ОДНА непрерывная лента дня (от первого
    слова до последнего, без разбивки на блоки; виртуализация допустима:
    логическая непрерывность, отрисовка по требованию, стабильные
    позиции); верхняя — один текущий блок Nemotron с дорожками спикеров;
    области синхронизированы по времени и переключаются независимо:
    скролл ленты в паузе → блок по верхней видимой строке (скролл не
    сбрасывается), ручной ◀/▶ → лента не двигается, воспроизведение →
    блок следует за курсором без прерывания, подсветка слова/строки
    идёт по непрерывной ленте, автоскролл и ручной скролл не конфликтуют.
    (B) три визуальные очистки: слова с дорожек спикеров убрать; серые
    пунктирные вертикали минут (+подписи) убрать (красные границы
    Nemotron и данные JSON — сохранить); подписи времени повернуть на
    ~45° вверх без наложений (интервал тиков — автоматически).
    Реализация (только `dd_viewer/viewer.html`; `viewer.py` без
    изменений; механика воспроизведения v3/v4 без изменений):
    - непрерывная лента: `words` — один глобальный массив всего дня;
      `linesAll` (строки дня, группировка «блок:display-спикер» +
      разрыв >3 s), `wordLine`, `lineH` (измеренные высоты),
      `trPrefix` (префиксные суммы), `trInner` (spacer полной высоты);
      `trRender()` — в DOM только видимое окно (+буфер 320 px,
      гистерезис 4 строки) + корректировка scrollTop при смене высот;
      `trScrollToLine` — явное центрирование (без scrollIntoView).
    - `showBlock()` больше НЕ перестраивает транскрипцию (v4 —
      `renderTranscript`); скролл-обработчик ленты (rAF): в паузе
      верхняя видимая строка → `blockAt` → `showBlock`; `stepBlock` в
      паузе — seek к началу блока + подвешивание автоскролла на 800 ms
      (seek не дёргает ленту); при воспроизведении блок =
      `blockAt(playhead)` (без прерывания); подсветка — бинарный поиск
      по глобальному `words`; wheel/touch/клавиши → подвешивание
      автоскролла на 2.2 s (аудио не трогается).
    - чипы спикеров — только opacity (`.tlDim`/`.spkOff`), rebuild
      ленты нет; `jumpToLine` — для строки ЛЮБОГО блока (сначала
      показать его блок, затем центрировать окно).
    - таймлайн: строка «слова» удалена (только дорожки + сегменты
      диаризации); `.tlMinLine`/`.tlMinLab` убраны (массив `minutes`
      заполняется — данные не тронуты); подписи шкалы −45° (у правого
      края — origin 100%), высота шкалы 16→52 px, шаг тиков по
      пиксельной ширине (≥44 px/подпись, 1 s … 6 ч).
    Верификация (живой 8025, реальный 01.12 JSON, 25/25 PASS): лента
    = весь день (23 227 слов = Σ 13 блоков, 3 283 строки,
    1-я/последняя строка = 1-е/последнее слово дня); в DOM — окно
    (29 строк / 161 слово, DOM 711); 8 дорожек без слов; серые линии
    0/0; красные границы blk01 ['100%'] / последний блок ['0%'];
    тики 12, повёрнуты, наложений 0; скролл в конец → cb=12,
    scrollTop не сброшен (84 897/84 898); скролл 45% → cb=6;
    ручной ◀/▶ — scrollTop не изменился (25 585); воспроизведение —
    playhead монотонен, playing на всех сэмплах, подсвеченное слово
    сверено с playhead (все корректны), автоскролл с 0 к слову;
    авто-switch blk11→blk12 (speech-gap 0.6 s) без прерывания +
    подсветка после границы; wheel: +600 px удержан 2.2 s, затем
    автоскролл возобновился (73 365→72 902), аудио не прервано;
    seek — подсветка слова/строки/дорожки (С3 · blk05); клик по слову
    — playhead ≈ t0; разрыв 302 s 17:03:32→17:08:40 MSK без
    прерывания; «Загрузить» 02.12 (12 блоков, 26 832 слов, DOM-окно,
    очистка универсальна); 0 ошибок JS.
    Perf (01.12): первый рендер 1 785 → 197 ms; DOM 3 577 → 711.
    Факты данных (учтены в тесте): первое слово дня на t≈11.8 s;
    тишина у некоторых границ (blk01|blk02 — 114 s, blk07|blk08 —
    642 s); последней границы дня в `boundaries` нет.
    Изоляция: 8024 не тронут (pid 1360759, HTTP 200), sha256 JSON
    не изменились (7dd79078… / ebe4b802…), inference = 0.
    Docs: `docs/diarization_service/viewer_8025_whole_day_transcript_2026-12-06.md`.
    Тест: `.venv/bin/python3 /tmp/opencode/test_8025_v5.py
    http://127.0.0.1:8025` (25 проверок).
- [x] **Viewer :8025 v4 — режим «один блок Nemotron», удалена всядневная статистика, безопасный выбор папки, быстрый загруз — DONE (2026-12-06).**
    Задача: показывать ровно ОДИН блок Nemotron за раз (между существующими
    красными пунктирными границами) с кнопками ◀/▶ и авто-переключением при
    Play (без прерывания воспроизведения); убрать весь статистический блок
    (число слов дня/по спикерам) и вседневную таблицу слов/8 спикеров;
    сделать папку/магазин/дата + «Загрузить» однозначными; ускорить загрузку
    по ИЗМЕРЕННОМУ perf-аудиту (без «оптимизации приложения целиком»).
    Аудит (измерено ДО): 22.3 МБ на загрузку, из них 9.1 МБ (41%) =
    `audio_pieces`, которые UI не используют НИКОГДА (аудио —
    `/api/stream_audio`, backend читает полный JSON сам); 85 128 DOM-элементов
    всего дня (26 832 слова ×2 + 8 800 сегментов); ~1.7 млн filter-операций
    для чипов; первый рендер 2 691 ms.
    Реализация (только `dd_viewer/`):
    - `viewer.html`: view = [block.t0, block.t1] (границы Nemotron, не
      фиксированный интервал), красные пунктирные границы на обеих краях;
      ◀/▶: пауза — курсор к началу блока (навигация всегда корректна),
      воспроизведение — перемотка к началу + продолжение; авто-switch в
      rAF-цикле по `blockAt(playhead)` — без прерывания/сброса позиции
      (окно аудио — отдельная механика v3/8024); таймлайн/слова/дорожки/
      чипы — только текущего блока (данные — готовые по-блочные массивы,
      без повторной обработки JSON при переключении); зум внутри блока;
      статистический блок и вседневная таблица удалены; «файл (источник)»
      свёрнут (провенанс, не статистика); цепочка Папка → Магазин (только
      этой папки) → Дата → «Загрузить» (единственный ручной триггер);
      «Добавить папку» — безопасный backend-механизм.
    - `viewer.py`: `GET/POST /api/roots` — безопасное добавление корня:
      только области сканирования (по умолчанию корень репозитория и home,
      `--scan-bases`), realpath против symlink-выхода, каталог содержит
      ≥1 `<store31>/<YYYY-MM-DD>.json`; произвольного доступа к ФС нет.
      `/api/open?slim=1` — без `audio_pieces` (22.3 → 10.0 МБ, −55%;
      аудио-эндпоинты используют полный кэшированный JSON).
    Верификация (живой 8025, реальный 01.12 JSON, 22/22 PASS):
    автозагрузка 01.12; фильтр магазин/дата по папке; view == границы blk01
    из JSON [0, 3 575 100]; слова 1 188 (не 23 227 дня), сегменты 280
    (279+аудио); prev/next (курсор = начало блока); авто-switch blk01→blk02
    без прерывания (playing на всех сэмплах, playhead монотонен); sync
    слово/строка/дорожка; клик по слову → seek+play; разрыв записи 302 s
    17:03:32→17:08:40 MSK без прерывания (blk10→blk11); «Загрузить» 02.12
    (12 блоков, 41 875 200 ms) — универсальность; 0 ошибок JS.
    Perf: первый рендер 2 691 → 1 785 ms (−34%); DOM 85 128 → 3 577
    (−96%); transfer 22.3 → 10.0 МБ (−55%); `/api/open` 199 → 73 ms.
    Изоляция: 8024 не тронут (pid 1360759), sha256 JSON не изменились
    (7dd79078… / ebe4b802…), inference = 0, scratch 8026 остановлен.
    Docs: `docs/diarization_service/viewer_8025_block_mode_2026-12-06.md`.
    Тесты: `.venv/bin/python3 /tmp/opencode/test_8025_block.py
    http://127.0.0.1:8025` (22 проверки); perf: `/tmp/opencode/perf_8025.py`.
- [x] **Viewer :8025 v3 — полная функциональная реплика stream-плеера 8024 (Play/курсор/подсветка) + обоснование различия сегментов 01.12 — DONE (2026-12-06).**
    Задача: 8025 — полная функциональная копия 8024 (синхронное
    воспроизведение оригинального аудио: движущийся вертикальный
    таймлайн-курсор, подсветка/автопереключение текущего
    сегмента/спикера/текста; pause/resume; seek; клик по сегменту —
    старт с начала сегмента; точные wall-время; пересечение границ
    фрагментов; реальные разрывы — без искусственной тишины/сдвига),
    8025 остаётся универсальным (селекторы магазин/дата, без
    захардкоженных дат, inference=0).
    Реализация (только `dd_viewer/`, ничего вне 8025):
    - `viewer.py`: `/api/stream_audio?path=&t0=&t1=` — окно дневного
      потока (конкатенация всех VAD-сессий дня БЕЗ тишины, координаты
      0..`summary.total_audio_ms`): t -> сессия -> блок (порядок
      `vad_sids`) -> VAD (`dur_ms`) -> piece (bisect по `stream_start_ms`
      внутри VAD, куски тайлят [0,dur)) -> s3_key -> чанки S3 ->
      WAV 16k mono s16 (32 B/ms + 44 B hdr); окно ≤420 s (300+60+запас);
      разрыв/непокрытие — явная 502; кэш карты (mtime+size).
      `/api/open` теперь возвращает `sha256` файла.
    - `viewer.html`: порт stream-механики 8024 1:1 — окно 300 s +
      prefetch 60 s с бесшовной сменой src (`currentTime = позиция в
      момент запроса + время загрузки`), rAF-тик (часы t+/wall MSK,
      курсор, слово, спикер), `wallOf`/`wallToStream` — цепочка
      VAD-сессий (реальные wall-разрывы между сессиями НЕ в потоке),
      единый таймлайн (аудио + 8 спикер-дорожек + слова), границы
      блоков Nemotron (красный пунктир, display-нумерация сбрасывается),
      РАЗРЫВЫ ЗАПИСИ (оранжевая двойная линия — тишина не вставляется),
      чипы спикеров (изолированно внутри блока: ранг `speaker_model_id`
      по первому появлению — воспроизводит 8024 на 01.12 на 100%),
      транскрипция `groupLines` (подсветка текущего слова/строки/
      дорожки/сегмента, жёлтый пунктир — UNKNOWN), перемотка кликом
      (слово/сегмент/дорожка/шкала), ▶ у сегмента (`jumpToLine`: зум к
      контексту ≤10 мин + flash 2.5 s), зум рамкой/колесом/кнопками.
    Верификация (Playwright/DOM против живого 8025, данные 01.12):
    **45/45 PASS, 0 ошибок консоли** — play/курсор (±2 px)/подсветка
    (слово «Вакалов» .now, строка, дорожка С1·blk01, сегмент), pause
    (drift 0.0 ms)/resume, клик по слову (t0=4392540) и по сегменту
    (t0=11800), trGo (контекст 600 000 ms), mid-window seek + бесшовная
    смена окна (11760→251765 на winEnd-LEAD), пересечение разрыва
    302 s (ph 33856378→33862390, wall 17:03:36→17:08:40, без
    прерывания), зум, чипы, `wallOf` сверен с JSON (1796101190167 /
    1796134119000 / 1796141640349). Backend byte-exact: окно
    [5000,7000) == склейка чанков S3 (64 000 B), [0,5850) == чанк
    целиком; размеры окон точны (32 B/ms+44).
    Обоснование «сегменты 01.12 отображаются по-разному 8024 vs 8025»:
    `docs/diarization_service/viewer_8024_8025_comparison_2026-12-01.md`
    (данные+хэши из `/tmp/opencode/cmp8024/`) — на общем интервале
    07:39:19→17:03:36 diarization ИДЕНТИЧНА (5358/5358 (start,end),
    4 вырожденных end<start в ОБЕИХ; spk/conf/display-нумерация
    100%); различие = ПОКРЫТИЕ (8024 nofilter останавливается на
    разрыве 302 s: 5362 сегм.; 8025 продолжает: 7432 сегм. до
    19:14:00) + display-лейблы (8024 — номера внутри блока, daily
    JSON — глобальные id дня 1..48) + вкладка «filtered» = другой
    конвейер (enhanced SE-AGCNet+MossFormer2, не сопоставим).
    Т.е. «результаты различаются (покрытие)», а не только отображение.
    Изоляция: 8024 не тронут (pid 1360759 с 12-05, mtime файлов
    без изменений, index 200), JSON 12-01 (`7dd79078…209f`) и 12-02
    (`ebe4b802…753`) sha256 до==после, inference=0, новых артефактов
    в daily-каталогах нет, `triton-audio-ai` не перезапускался.
    Тест: `/tmp/opencode/test_8026.py` (параметр BASE; запуск:
    `.venv/bin/python3 /tmp/opencode/test_8026.py http://127.0.0.1:8025`).
- [x] **Универсальный Viewer daily-JSON на :8025 (UI 1:1 по эталону 8024) — DONE (2026-12-06).**
    `dd_viewer/` v2: универсальность — магазины/даты из хранилища
    (`<root>/<store31>/<YYYY-MM-DD>.json`), `/api/list` перечитывает
    корни на каждый запрос (новый JSON без кода/рестарта — проверено
    `test_universal_detect.py`); отсутствующий JSON — 404 + явное
    сообщение, inference = 0. UI 1:1 по эталону 8024
    (`exp_ctrl_stand/static/index.html`): светлая тема, те же
    CSS-переменные/классы, спикеры-чипы (палитра 18 цветов,
    display-нумерация по сессиям), сессии→блоки→сегменты, ▶-механика
    (fetch окна → blob → `<audio>`, seq-отмена). Добавлено: селекторы
    Магазин/Дата + «Обновить список»; карточка «Весь день» —
    календарные сутки `[day_start_ms, day_end_ms]`, абсолютное время
    MSK, покрытие = merge `audio_pieces`, разрывы >5 s — красные
    полосы с точными границами (без склейки/сжатия/тишины/сдвига).
    `/api/daily_audio` — оригинальный S3-аудио абсолютного wall-окна
    (конкатенация `audio_pieces`, без тишины; разрыв/непокрытие —
    явная 502; макс. окно 600 c). Независимая S3-земля 02.12
    (`s3_gaps_20261202.py`, `s3_keys_20261202.py`, read-only):
    31 429 S3-объектов = 31 429 `audio_pieces` (set 1:1, dur 0
    расхождений, 41 875.2 с diff 0.00 c); разрывов >5 с в записи 02.12
    **0** (макс межчанковый 3 250 мс; chunk_id 1..N без пропусков);
    per-chunk ts_ms old-service: единственный >5 s — 6.20 с
    07:35:09.034→07:35:15.234 MSK внутри первой VAD-сессии (внутри-
    сессионная wall-дыра — свойство формата daily JSON, суммарное PCM
    сохранено). Ожидание «два разрыва >5 s» = разрывы 01.12
    (17:03:36→17:08:38, 302 с; 19:07:52.750→19:11:28, 215.25 с) —
    на 02.12 отсутствуют; данные не подгонялись. AGENTS.md правило 7
    (постоянные правила Viewer/тестовых стендов). Docs:
    `docs/diarization_service/universal_diarization_viewer_8025.md`.
    Изоляция: 8024/production/24-7/JSON 12-01+12-02 не тронуты
    (sha256 до==после), inference в моменте = 0.
- [x] **daily-diarization (original_no_filter) v2.1 — переписанный 24/7-сервис + one-shot catch-up + progress API + daily JSON + Viewer :8025 — DONE (2026-12-05).**
    Сервис `daily-diarization` (образ 2.0, код bind-mount, БД
    `daily_dd_nofilter`/schema `nf`) переписан с чистого листа: один
    процесс без Kafka — S3-дисквери (исходный `audio-sessions`, read-only)
    → планировщик (непрерывные сессии gap>5 c; часовые блоки ≤3 600 000 ms;
    минуты 60 c) → транзакционные PG-очереди q_asr/q_nemotron → Parakeet
    Ultra + Nemotron (Triton GPU1) → merge → finalize (30 мин тишины) →
    самодостаточный daily JSON
    `reports/diarization_daily/<store31>/<day>.json`. One-shot-режим
    `DD_ONE_SHOT=1` + `DD_TARGET_DATE`/`DD_TARGET_STORE`: произвольная
    дата, все магазины или один, те же алгоритмы, reuse валидных
    результатов по identity ДО inference (без пере-инференса), scope-изоляция
    от чужих прогонов. Критические фиксы v2.1: (1) **nem-persistence bug** —
    `nem_worker` теперь атомарный `tx_multi` (upsert nemotron_blocks + done
    + completed; mismatch — invalidation stale); результаты v5 терялись;
    (2) percent API из канонических `blocks`+queue; (3) `_crash_recovery` —
    one-shot-scope + integrity-репар (done без результата → pending);
    (4) изоляция параллельных one-shot (scoped fetch + guarded claims);
    (5) `health.py`. API v2.1 на :8027: `/health`, `/api/store-days`,
    `/api/progress` (state-based: discovered/read/processed/processing/
    remaining, stage, errors+last cause, reuse отдельно, 100%+final stats),
    `/api/daily`, `POST /api/run`. Viewer `dd_viewer/` — отдельный процесс,
    порт 8025 (8024 занят stand'ом): список/открытие JSON как статичный
    артефакт, таймлайн (абс-таймстампы, разрывы, спикеры), клик сегмента →
    ИСХОДНЫЙ S3-чанк с seek (только original), панели run/модели/источники/
    reuse, чистые ошибки (400/404/502, traversal-защита).
    Верификация: Stage-9 `scripts/test_stage9.py` **61/61 PASS** (разовая
    БД, fake inference; +9 — worker-level ASR-reuse по identity);
    v6b (one-shot 12-01, МинВоды, 17:42 UTC exit 0): 13/13 nem-блоков,
    q_asr 690/690, finalized, JSON 22 059 097 байт
    (sha `7dd79078…d90d16209f`), 1344 VAD / 3 сессии / 23 227 слов /
    7 432 сегмента / 62 спикера / coverage 84.37 %; `compare_verified.py`
    **37/37 PASS** (coverage эталона по формуле чекера = 83.73 %, старое
    83.09 — другая методика; 4 инверсии Nemotron end<=start — нативные,
    идентичны эталону). Изолированный тест 12-02 (МинВоды) в отдельном
    пространстве `reports/diarization_daily_test_20261202/`: one-shot
    18:01→19:22 UTC exit 0, 1 374/1 374 VAD-сессии, 1 непрерывная, 12
    блоков, 701 минута, 26 832 слова, 8 799 сегментов, 72 спикера,
    coverage 84.64 %, JSON 25 708 921 байт
    (sha `ebe4b802…25e25e753`); `compare_20261202.py` **7/7 PASS**
    (аудио == реальные размеры S3 41 875 c diff 0.00 c; конец дня +26.1 с =
    хвост последней сессии, который old-service не принял — 3 из 22
    чанков, audio_pieces 31 429 = 31 410 + 19; 34 сессии
    `Подтвердите личность!` с 1–2 заполняющими токенами realtime — 0 слов
    offline, разница ASR-моделей на шумовом участке, не потеря контента;
    token-совпадение xlsx vs offline 49.6 % — ИНФО, разные движки).
    Ограничения соблюдены: 24/7-контейнер в этом окружении не запускался
    (Stage-1 audit) — запуск `up -d` инициировал бы multi-store catch-up на
    общем Triton (решение отдельное); stand :8024 и данные не тронуты;
    без сбросов БД; без пере-инференса валидных результатов.
    Docs: `docs/diarization_service/STREAMING_NO_FILTER_IMPLEMENTATION_REPORT.md`
    (полный отчёт), `STREAMING_NO_FILTER_ARCHITECTURE.md`,
    `STAGE1_AUDIT_REPORT.md`.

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
- [x] **Жёсткий кап 30.000 s для CONTINUOUS_BYPASS-сегментов: root cause + sample-level
     split + регрессионные тесты (2026-12-04) — DONE (production НЕ деплоен).**
     Root cause: в `_bypass_stream_failfast`/`_bypass_stream_buffered`
     (`client/client_vad_service.py`) чанк прибавлялся целиком, проверка `is_end` —
     постфактум → сессии до 33.750 s (read-only: 2487/3526 finalized > 30 s, превышения
     кратны 150 мс). Фикс: `_bypass_slice_chunk` (L983) + пер-часть циклы: crossing-чанк
     режется на уровне сэмплов (голова → ровно на капе, хвост → новый сегмент,
     is_begin/is_end корректны); `is_end` — только ровно 480000 сэмплов; метрика
     `chunks_split` + инвариант
     `chunks_in + chunks_split == chunks_empty + chunks_out + chunks_lost`. Тесты:
     НОВЫЙ `client/test_vad_max_duration.py` 16/16 (60 s / 5 мин / 1 ч / 150-мс / crossing
     / 90 s chunk / flush 30 s / flush past-limit / timeout+chunk / residual / silence /
     restart + fail-fast); max сессия по всем тестам — ровно 30.000 s; байт-идентичная
     реконструкция (no-loss/no-dup/order). Существующие 78/78 — 0 регрессий (итого 94/94).
     Исторический (read-only): 2487 превышающих → 2487×30.000 s + 2487 остатков
     0.150–3.750 s, >30.000 s — 0. Rollout: только `client/client_vad_service.py` +
     recreate `vad-client`; верификация `duration_ms <= 30000` в `[BYPASS-SEGMENT-END]`
     + `chunks_split` в `[BYPASS-METRICS]`; rollback = бэкап
     `client/client_vad_service.py.backup_vad_max_dur_20261204-074940`. Подробности:
     `VAD_MAX_DURATION_FIX_REPORT_2026-12-04.md`.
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

  - [x] **One-shot validation 2026-12-01 (МинВоды) — PASS, 0 diffs (2026-12-06).**
      Текущий one-shot-код точно воспроизводит эталонный daily JSON:
      `DD_FORCE_REFINALIZE=1` на копии БД `daily_dd_nofilter_validation`
      (инференс переиспользуется из БД, JSON собирается после-редакционным
      кодом — НЕ тавтология: эталон собран снапшотом 15:05 MSK 05.12, код
      правили 19:25–19:48). Сопоставлено пословно/посегментно: 23 227 слов
      (speaker/text/start/end/method + порядок), 7 432 сегмента, 1 344
      vad_sessions, 28 831 audio_pieces, gaps/summary/49 speaker-текстов — всё
      совпало; различий только в 3 структурных метаполях
      (`generated_at_ms`, `processing.finalized_at`,
      `processing.n_finalizations`) — задокументированы. Эталон не тронут
      (sha `7dd79078…`). Ограничение: GPU-инференс не переигрывался; инференс
      верифицирован отдельно 05.12 (v6b 37/37 PASS). Результат:
      `reports/diarization_daily_validation_20261201/`; сравнение:
      `docs/diarization_service/comparison_20261201.json`; отчёт:
      `docs/diarization_service/ONE_SHOT_VALIDATION_20261201.md`.
  - [x] **S3 spool: параллельная загрузка чанков (2026-12-06).**
      Серийный GET в `spool.py` → ограниченный пул
      `DD_SPOOL_DOWNLOAD_WORKERS` (дефолт 8; 1 = серийный путь для A/B).
      `parts`-порядок, size-check и RuntimeError при изменении S3-объекта
      сохранены; `pcm.wav`/`meta.json`/`pcm_sha256` побайтово идентичны
      серийной загрузке (проверено на 100 сессиях: sha256 всех сессий
      serial == parallel). Замер: чистая загрузка 596→876 req/s (1.47×),
      полный spool 3.75→3.22 s (1.16×); потолок ~880 req/s — minio (16
      воркеров без прироста → дефолт 8). Бенч:
      `daily-diarization/scripts/bench_s3_download.py`; детали — в отчёте
      one-shot-валидации §5.
  - [x] **Legacy-уборка пост-`original_no_filter` (2026-12-06).**
      Удалено 8 доказанно неиспользуемых компонентов (~14,6 ГБ) с полными
      бэкапами в `backups/legacy_cleanup_20261206/`: 6 старых compose
      (n01/prod/t3/t5/test-g/test) + 2 завершённых Triton-эксперимента
      GPU-1 (`diarization-triton/` 548 МБ, `diarization-triton-275/` 14 ГБ —
      root-owned venv 6 ГБ удалён одноразовым alpine-контейнером, existing
      runtime не тронут). Сохранены: underscore-дерево `daily_diarization/`
      (live-зависимость `exp_stage1`: `ddb`, `speaker_alignment`,
      `NemotronClient`), `docker-compose.experimental.yml` (стандартный
      historical one-day канал), realtime-архитектура, `models/`, живые
      БД/образы/томы. Runtime-ресурсы не изменялись; рекомендации по
      image/volume/PG-уборке — в отчёте §6. Аудит:
      `docs/diarization_service/DIARIZATION_LEGACY_CLEANUP_AUDIT.md`.

## P2 (позже — детали и косметика)

- [ ] **Disk cleanup (2026-12-11): root-команды + root-диагностика image store**
      (отчёт `docs/disk_cleanup_verified.md`):
      (a) `rm -rf /tmp/opencode/spool_bench` (4812 root-owned `chunk_*.wav`, 380 M);
      (b) опц. `rm -f /mnt/data/vad_server.tar /mnt/data/asr.tar` (~47 G — только после
      `docker images | grep -Ei 'vad_server|^asr'`); опц. `journalctl --vacuum-size=1G`;
      (c) root-инвентаризация imagedb (команды в отчёте §Аномалия) — до этого
      дальнейший rmi/prune образов НЕ выполнять (в dangling-окне есть triton-образы с весами);
      (d) [x] DONE 14.12 20:20 MSK — устаревший cron `VADMON-20261117`
      (цель `/tmp/opencode/vad_ab/` уже отсутствует) — строка удалена из
      crontab (решение пользователя; бэкап `crontab.bak-20261214`).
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

- [x] **oawd: Seller Identity — ДО LLM + маркер [S?✓] в промпте, имя не
      передаётся (2026-12-17, Этап 12, DONE).** Стадия вынесена до
      `run_pipeline` (карта зависит только от daily-JSON); CONFIRMED-реплики
      продавца-носителя микрофона помечаются только `[S?✓]` (фактический
      technical ID + ✓) во всех 5 LLM-шагах; `SPEAKER_LEGEND`/`MULTI_SELLER_RULE`
      + новый раздел «СЧИТАЕМ ТОЛЬКО носителя микрофона» в
      `CLASSIFICATION_SYSTEM_PROMPT` (is_sale); продажи/сервис ДРУГОГО
      продавца не считаем и не приписываем; `identity=None`/OFF → без
      маркеров; `config.SELLER_PROMPT_MARK`; +2 теста (render_lines/легенда);
      тесты 99 passed / 1 skipped; dry-run Армавир 12-10: 1092 помеченных
      реплик, identity-карта идентична Этапу 11. **GT-регрессия (МинВоды
      06.12) — PASS**: прогон `2026-12-06_minvody_moskovskaya_prompt_v5_identity_mark`
      (prompt `44b11203…`, снапшот + manifest, parent `105cba0d…`; identity
      OFF — нет эталона у Минвод) = v4-baseline 1:1: 21 dialog / 6 is_sale,
      21/23 GT-строк с кандидатом, 7/7 реальных покупок с кандидатом,
      6/7 → is_sale=true (GT08 неоднозначная — false в обеих), FP=0.
- [x] **oawd: Seller Identity + mic_wearer «кто носит микрофон» (2026-12-17, DONE).**
      Интеграция Speaker Similarity в `offline_analysis_with_diarization`
      (обычный `offline_analysis/` не тронут): имя продавца вместо S1/S2
      (только CONFIRMED; speaker_id=0 никогда в карте; ID локальные per
      VAD-сессия; технический ID нигде не заменяется — имя только
      display), гарантия «продажа покупателя никогда не атрибутируется
      продавцу» (`attribute_sale()`: только при якоре «акт оплаты» +
      CONFIRMED-реплике в непрерывном обмене, иначе `sales_unattributed`
      — сохраняется), mic_wearer — амплитуда (RMS) **только между
      CONFIRMED-продавцами** в сессии (семантика 2026-12-17: «не
      отделяем покупателей от продавцов, а продавцов от продавцов»;
      покупатель кандидатом не является). Файлы: `seller_identity.py`
      (новый), `report.py` (+4 XLSX-колонки, speakers_display,
      speaker_identity, sale_attribution, sales_split, meta.seller_identity),
      `run.py` (флаги, печать), `config.py` (`SELLER_IDENTITY_ENABLED=True`,
      `--no-seller-identity` отключает), `tests/test_seller_identity.py`
      (22 теста: 9 обязательных сценариев + S3b mic_wearer-among-sellers +
      auto-ref/refs/req-B/sales_split/CPU-env). Тесты oawd: 97 passed / 1
      skipped. Реальный прогон БЕЗ LLM (CPU + read-only S3, Seg из baseline
      debug.json, вход b3a6aeeb…): `output/2026-12-10_armavir_seller_identity_v1/`
      — content_diff=0, prompt_sha256=63b36f73… (без изменений; drift
      working-tree prompts.py 105cba0d… — другая задача, не использовался),
      identity vs known-good 8/8 блоков (speaker_id 1:1), embed=29,
      mic_wearer: s1=null / s2=spk5 / s3=spk25 «Гридин Вадим» (max RMS),
      sales_split: 4 attributed / 5 unattributed. CPU-only:
      `CUDA_VISIBLE_DEVICES=""` до импорта torch. Подробности:
      `docs/offline_analysis_with_diarization/WORK_PROGRESS.md` (Этап 11).
- [x] **Disk cleanup AudioServer (2026-12-11): безопасная чистка, модели не тронуты.**
      Освобождено: builder cache 147.6 GB (`docker builder prune -f`), `uv` cache
      14.6 GiB, 346 dangling-образов (батчи 145/111/88 + 2 canary; provenance:
      llama.cpp engine builds без весов + superseded-пересборки сервисов; каждый ID
      верифицирован `inspect → GONE`, resurrection-проверка = 0), selective-очистка
      `/tmp/opencode` (19 scratch-записей + побайтовый дубль `warmup-data.json`;
      cEG-данные и каталоги с весами сохранены; `spool_bench` удалён частично —
      root-остаток 4812 wav в P2).
      `df /`: ~300 G → 469 G free. Контейнеры/spool/MinIO/БД — не тронуты.
      Аномалия перечисления dangling-окна задокументирована, rmi приостановлены
      (root-команды и root-диагностика — в P2). Полный отчёт с доказательствами
      по ресурсам: `docs/disk_cleanup_verified.md`.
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
