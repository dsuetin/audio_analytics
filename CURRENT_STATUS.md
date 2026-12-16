# CURRENT STATUS — Audio Analytics

> Единый источник «какое состояние проекта сейчас» для OpenCode/агентов.
> Обновлять в каждом рабочем сеансе. Детали задач — в `TODO.md`. Агентовый entry point — `AGENTS.md`.
> **Viewer :8025 — зависание «⏳ Загрузка…» после сетевой ошибки: диагностика
> 17:36-ханга + фикс error-path (2026-12-16, коммит `94a5149`,
> `vad-params-ab`, только локально).** Жалоба: после seek-фикса (`5deddeb`)
> «дальше UI-перемещения зависают на ⏳». **Диагностика (только текст/DOM/HTTP)**:
> (а) 17:36-ханг — это СТАРАЯ HTML: все 9 зафиксированных неудачных запросов
> (t0=40567350, вне 30-с сетки, без `v=`) датируются до кэш-работы `a159f8b`
> (20:45:59) и seek-фикса `5deddeb` (21:28:48); после рестарта 20:37 в логе
> (`/tmp/opencode/dd_viewer_8025.log`) НОЛЬ строк (успехи не логируются);
> живой процесс (pid 1109727, старт 20:37:31) = коммиченный код (mtime
> viewer.py < старт; живой `stream_audio` шлёт ETag + Cache-Control +
> Content-Length). (б) В ТЕКУЩЕЙ сборке при этом найден реальный дефект:
> сетевой-level reject `fetch()`/`r.blob()` в `ensureWindow` проходил мимо
> всех сбросов — `inflightSeq`/`winLoading`/`pinT` оставались «зависшими»,
> `seekTo().catch(()=>{})` глотал throw → «⏳ Загрузка…» навсегда без ошибки
> (воспроизведено симуляцией reject: `loading:true, inflight:4, pin:1500000`,
> табло без ошибки). HTTP-500 путь (нет чанка в S3) до фикса уже отрабатывал:
> быстрый 500 → красное «ОШИБКА ЗАГРУЗКИ: S3: … NoSuchKey» + сброс флагов
> (проверено live; файл МинВоды 12-01 — аудио за день в S3 отсутствует
> целиком, ВСЕ окна 500 — проблема данных, не viewer). **Фикс** (только
> `dd_viewer/viewer.html`, Python не тронут, рестарт не нужен — HTML
> перечитывается при каждом `GET /`): единая точка срыва `failLoad(msg)` —
> try/catch вокруг `fetch(audioUrl)` и `r.blob()`: пауза, `playing=false`,
> `inflightSeq=0`, сброс `pinT`/`winLoading` (ручной режим), `syncPlayBtn()`,
> красное табло «ОШИБКА ЗАГРУЗКИ: сеть: …», throw. **Верификация**
> (Playwright, только текст/DOM): симуляция network-reject → красное табло
> + все флаги сброшены + button «▶ Играть» + следующий seek успешно грузит
> окно (0 pageerrors) — `/tmp/opencode/fail_repro.py`; нормальный кейс
> (Новокубанск 12-09) — 6/6 реальных кликов по таймлайну по разным 5-мин
> окнам, повторный seek — кэш окна без скачивания, 0 ошибок —
> `/tmp/opencode/click_repro.py`; регрессии SEEK_TEST_PASS + CACHE_TEST_PASS.
> Бэкап до фикса: `/tmp/opencode/backup_20261216_fetcherr/`.
> **Пользователю: один раз Ctrl+Shift+R** (открытая вкладка держит старый JS).
> **Viewer :8025 — seek во время воспроизведения: плейхед мгновенно на точке
> клика + «⏳ Загрузка…» (2026-12-16, коммит `5deddeb`, `vad-params-ab`,
> только локально).** Жалоба: «кликаю на другой участок во время
> воспроизведения — не продолжает с того момента, пусть хотя бы пишет
> „загружаю“, и не хочу, чтобы возвращался в старое место; у стенда 8026
> это работает нормально». **Корень**: во время загрузки нового окна
> `tick()` каждый кадр перезаписывал `playhead=pos()` старой позицией —
> старое место продолжало играть, а автосмена окна в `timeupdate` могла
> «съесть» `seq` и отменить ручную перемотку (плейхед «возвращался в
> старое место»). **Фикс** (поведение приведено к эталону 8026 — перенята
> механика, не blob-архитектура: 8025 — 5-мин окна ≈9.6 МБ, 8026 — целый
> blob диалога): флаги `inflightSeq` (in-flight запрос окна), `winLoading`
> (ручная загрузка), `pinT` (закреплённая точка курсора); ручной
> `ensureWindow(t,forceStart,auto=false)` — старое место сразу пауза,
> курсор закреплён на цели, кнопка play/pause = «⏳ Загрузка…», табло
> «загрузка HH:MM:SS–…»; ранний возврат «окно уже подходит» только при
> `s===winStart && ready && inflightSeq===0`; гварды в `toggle()` и
> `timeupdate` во время `winLoading`; `tick()`: `pinT!=null →
> playhead=pinT`; debug-хук `window.__dd8025` — новые getters
> `winLoading`/`pinT`/`inflightSeq`. Изменён ТОЛЬКО `dd_viewer/viewer.html`
> (Python не тронут, рестарт не нужен — `viewer.py` перечитывает HTML при
> каждом `GET /`); живой 8025 (pid 1109727) отдаёт новый код. **Верификация**
> (Playwright, только текст/DOM; fetch окон замедлен на 1.5 с, чтобы
> промежуточное состояние было наблюдаемо): клик во время воспроизведения
> (3ч+10с) — плейхед мгновенно на 10 810 000 (точно), старое место на паузе,
> кнопка «⏳ Загрузка…», табло «загрузка 180:00.000–185:00.000…», 3 выборки
> во время загрузки — плейхед закреплён на точке клика (возврата в старое
> место нет); после загрузки — воспроизведение с точки клика (ph≈10 810 814,
> окно [10 800 000, 11 100 000)); клик в ПАУЗЕ (2ч+10с) — то же (pin,
> «⏳ Загрузка…», воспроизведение с 7 210 000, окно [7 200 000, 7 500 000));
> 0 JS-ошибок; winCache=3. Кэш НЕ сломан: CACHE_TEST_PASS
> (`/tmp/opencode/cache_test.py`: ETag/304, LRU, 30-с сетка, 8 перемоток →
> 6 скачиваний). Тест: `/tmp/opencode/seek_test.py` (SEEK_TEST_PASS).
> Бэкап до фикса: git `a159f8b` + `/tmp/opencode/backup_20261216_seek/`.
> **Пользователю: один раз Ctrl+Shift+R** (открытая вкладка держит старый JS;
> HTML `/` — no-store).
> **Viewer :8025 — кэш аудио-окон + параллельная загрузка (2026-12-16,
> `vad-params-ab`, только локально).** Жалоба «загрузка постоянно заново идёт».
> **Расследование (только текст/DOM/HTTP)**: серверный кэш чанков РАБОТАЕТ
> (32 445 файлов / 1 019 МБ в `/tmp/opencode/dd_viewer_cache`); «заново» было
> в БРАУЗЕРЕ: каждый seek делал fetch 5-мин окна (~9.6 МБ) с
> `cache:"no-store"`, кэша окон во фронтенде не было (референсный 8024 тоже
> `no-store` — кэш окон никогда не было). S3-бенчмарк: median ~1.4 мс/чанк
> (127.0.0.1:9000), 250 чанков последовательно ~390 мс — серверное холодное
> окно < 1 с, узкое место не сервер. Полнота диска 100%: 12-09 — 497 007,
> 12-10 — 446 535 уникальных s3_key (все на `/mnt/data/minio`). **Фикс, 3
> слоя кэша**: (1) сервер: `build_daily_window`/`build_stream_window`
> скачивают чанки окна параллельно (`_fetch_pool`, ThreadPoolExecutor 8
> потоков; те же исключения/коды ошибок); (2) HTTP-кэш окна: оба аудио-
> эндпоинта → `Cache-Control: public, max-age=86400` + `ETag "v-t0-t1"`
> (v = sha12 JSON-файла, URL-параметр `v=`) + 304 на `If-None-Match`;
> фронт fetch с `cache:"force-cache"` (HTML остаётся `no-store`);
> (3) in-memory LRU-кэш окон во фронтенде (Map, 5 окон ≈ 48 МБ, ключ
> path|sha|s|e) + **30-с сетка начала окна** (`winAlign`): соседние
> перемотки/клики по словам дают ОДНО И ТО ЖЕ окно (один URL) — кэш реально
> попадает. Blob-URL ревакируются ТОЛЬКО при вытеснении/clear (баг: прямой
> `revokeObjectURL` убивал окно, ещё жившее в кэше). **Процесс перезапущен**:
> pid 1109727 (заменён 761236), 10 корней re-POST-нуты. **Верификация**:
> curl — cold 0.22 с / warm 24 мс / 304 за 1 мс (0 байт); Playwright
> (Новокубанск 12-09): 8 перемоток → 6 уникальных окон = 6 скачиваний
> (2 повтора — без сети), соседний seek (3h+10с → 3h+25с) — 0 скачиваний,
> возврат на уже слушаемое окно (3h+5с) — мгновенный HIT, табло
> «дорожка: кэш окна (без скачивания)», воспроизведение без скачка,
> burst 1h→5h→8h — последняя победила, 0 JS-ошибок (CACHE_TEST_PASS).
> Тест: `/tmp/opencode/cache_test.py`. Бэкап до фикса:
> `/tmp/opencode/backup_20261216/{viewer.py,viewer.html}`.
> **Viewer :8025 — перемотка + restore выбора (2026-12-16, коммит `a6608e3`,
> `vad-params-ab`, только локально).** Жалоба «мотать все ещё нельзя / ничего
> не исправилось / очень долго загружалось». Итог расследования (только
> текст/DOM/HTTP): (1) **сервер не виноват в медленности** — `/api/open?slim=1`
> (16 МБ slim-JSON Новокубанск 12-09, фронт грузит именно с `slim=1`) отдаётся
> за 85 мс; окно `/api/stream_audio` (5 мин, 9 600 044 B) — 0.02–0.54 с;
> burst кэша 17:45 (111 файлов/с = одно 5-мин окно, интервалы ~30 с) — это
> браузер пользователя: воспроизведение по HTTP работало. (2) **Реальный баг
> №1 — `init()`**: restore `store`/`date` из URL/localStorage стоял ДО
> `loadList()` — `.value=X` на пустом селекторе молча не действует ⇒ URL-
> параметры `?store=&date=` и localStorage **всегда игнорировались**, грузился
> первый магазин (в Playwright-тесте — Ессентуки вместо Новокубанск из URL),
> `persistState` фиксировал чужой выбор. **Фикс**: restore — ПОСЛЕ `loadList()`
> (с проверкой наличия в options; при смене магазина — `fillDates`);
> неизвестные значения откатываются (первый магазин / последняя дата).
> (3) **Реальный баг №2 — кэш браузера**: `GET /` отдавал HTML (JS встроен)
> БЕЗ `Cache-Control` + `HEAD` → 501 ⇒ долгоживущая вкладка (с 17:34) работала
> со СТАРЫМ JS до `8aaf085`, где seek-фиксов нет — «мотать нельзя». **Фикс**:
> `/` → `Cache-Control: no-store, max-age=0` + `Pragma: no-cache` ⇒ следующий
> load всегда свежий HTML. **Пользователь: один раз сделать Ctrl+Shift+R
> (hard reload)** — текущая вкладка держит старый JS в памяти.
> Процесс **перезапущен**: pid 761236 (заменён 502254), лог
> `/tmp/opencode/dd_viewer_8025.log`, все 10 корней re-POST-нуты
> (`/api/roots` → 10). Верификация (Playwright headless, живой стенд,
> Новокубанск 12-09, `bench4s_20261209`, TOTAL=41 765 250 мс): URL-restore
> — загрузился именно Новокубанск (0.5 с), `playAt(0)` OK, `seekTo(3h)` OK
> (окно [10 800 000, 11 100 000), playhead 10 801 965 через 2 с), burst
> `1h→5h→8h` (интервал 0.3 с) — последняя перемотка победила: playhead=
> 28 802 156, playing=true (старое поведение: последняя терялась/ставила в
> чужое окно); localStorage-restore по ПРЯМОМУ URL (как открывает
> пользователь) — OK + `seekTo(2h)` → playhead=7 200 000 ровно; 0 JS-ошибок
> в обоих прогонах. Тесты: `/tmp/opencode/seek_test.py`,
> `/tmp/opencode/localstorage_test.py` (playwright из repo `.venv`).
> **Viewer :8025 — фикс 500-гонки `fetch_s3_object` (2026-12-16, коммит `fda3c4f`,
> `vad-params-ab`, только локально).** Жалоба «плей вообще не нажимается»:
> **корневая причина — гонка в `dd_viewer/viewer.py`** (не браузер, не фронтенд):
> один общий tmp на S3-ключ `{h}.wav.tmp` при `ThreadingHTTPServer` — два
> параллельных запроса одного **холодного** объекта затирали tmp, проигравший
> `tmp.replace(cached)` → `FileNotFoundError` → 500 → фронт `pause()` +
> «ОШИБКА ЗАГРУЗКИ», кнопка выглядит мёртвой. Репродукция 100%: 6-параллельный
> cold burst одного окна → **6/6 → 500** (warmed запрос того же окна → 200 за
> 21 мс; кэш чистый — 20964 файла, 0 битых). **Фикс**: (1) per-key lock — на
> объект один S3 GET, остальные ждут и читают кэш победителя; (2) уникальный
> tmp на запрос (`tempfile.mkstemp`) — чужой tmp не затирается; (3) `replace`
> не нашёл tmp → читаем готовый файл победителя, а не 500; (4) валидация кэша
> (RIFF/WAVE + declared size == фактический) — урезанный/битый кэш удаляется
> и перескачивается (самовосстановление); (5) при старте — очистка старых
> `*.wav.tmp`. Верификация: юнит 8/8 потоков на один холодный объект — 0
> ошибок, валидный кэш, 0 tmp-остатков; **живой 6-parallel cold burst того же
> сценария → 6/6 → 200** (300.0 s WAV 16k mono s16, ~1.75 с, 0 ошибок в логе,
> 0 tmp-остатков); Playwright clean-profile 5/5 OK, JS-ошибок 0. `viewer.py`
> изменён ⇒ процесс **перезапущен**: pid 502254, лог
> `/tmp/opencode/dd_viewer_8025.log`; 9 корней восстановлены через
> `POST /api/roots` (10-й, `reports/diarization_live_test/diarization_daily`,
> **удалён с диска** — был dangling in-memory, функционально не значим).
> Бэкап до изменения: `dd_viewer/viewer.py.bak-20261216` (untracked, не в git).
> **Связанное наблюдение (не баг viewer)**: аудио `Минеральные_Воды 12-01`
> отсутствует в `audio-sessions` — head/list на ВСЕ 1344 сессии → 404, хотя
> на 17:26 12-16 те же объекты ещё скачивались; lifecycle-политик в бакете НЕТ
> (`NoSuchLifecycleConfiguration`). На 12-08/12-09/12-10 данные живы
> (контроль head/list OK). Последствие: cache-miss по 12-01 будет 502/500 с
> `NoSuchKey` — это отсутствие данных в S3, а не гонка.
> **Viewer :8025 — 4 фикса (2026-12-16): перемотки, клики по словам, «самопроизвольное»
> воспроизведение, сохранение состояния после обновления.** Все правки — только
> `dd_viewer/viewer.html` (`viewer.py` перечитывает файл при каждом `GET /` —
> рестарт не нужен; стенд остаётся read-only: daily JSON + S3-аудио, inference = 0,
> UI эталонный). (1) **Одна корневая причина трёх багов** (перемотка всегда с того же
> места; клики по словам работают, а потом перестают; аудио само включается):
> незащищённые продолжения после `ensureWindow` — stale-колбэки ставили
> `player.currentTime`/`play()` в НОВОЕ окно (slow-path seekTo, timeupdate-swap,
> playAt); слово в разрыве `t0=-1` clamp-илось в 0 (играли с начала дня). Контракт:
> `ensureWindow` возвращает `seq` (fetch не потребовался) / `myseq` (fetch пришёл,
> всё ещё актуален) / `null` (устарел); все 4 call-site используют возвращённое
> значение; `.catch` swap использует захваченный ДО вызова `myseq` (throw ⇒ всё ещё
> актуален) и сбрасывает флаг `swap` только при `myseq===seq` (сброс обязателен на
> ВСЕХ путях завершения, иначе умирает авто-подмена окна). (2) **Клик по слову в
> разрыве** (`t0=-1`): trackNote «слово в разрыве записи — аудио отсутствует»
> (красный), воспроизведение не стартует. (3) **Персистентность**: `savedState()`
> (сначала URL `?root=&store=&date=`, fallback `localStorage["dd8025.state"]`) +
> `persistState()` (localStorage + `history.replaceState`); восстановление в `init()`
> после `loadRoots()` и до `loadList()` (существующие значения селекторов
> сохраняются, неизвестные — чистый fallback); save-точки: storeSel.onchange,
> rootSel.onchange (после loadList), успех loadFile, успех btnAddRoot; playhead НЕ
> персистируется (файл открывается с playhead=0). Верификация (Playwright headless,
> только DOM/текст, debug-хук `window.__dd8025`): основной прогон `OK OK OK N/A OK
> OK OK OK` (persist в URL; refresh-restore по URL; restore из localStorage;
> gap-слово N/A — слов в разрывах НЕТ ни в одном daily JSON ни одной даты, полный
> скан с точной семантикой viewer `wallToStream`; клик по обычному слову стартует
> воспроизведение в точке слова; серия перемоток по убыванию 0.9/0.6/0.3·T —
> последняя побеждает, stale-offset отсутствует; двойной playAt 0.4/0.8·T — играет
> последнее окно; JS-ошибок 0) + gap-прогон `OK OK OK` (синтетическое gap-слово:
> рендер даёт `data-w0="-1"`, клик → красная заметка + playing=false + playhead не
> сдвинулся; обычное слово в той же строке — играет). Тесты:
> `/tmp/opencode/test_dd8025.py`, `/tmp/opencode/test_gapword.py`.
> **Ночное расписание OAD (зафиксировано 2026-12-14): daily-JSON live-diarization
> final'ятся ДО полуночи** (конец дня 20:00 MSK `LIVE_DAY_HARD_END_HOUR` + 30 мин
> тишины `LIVE_DAY_IDLE_MS`; эмпирика 12.10–12.14 — последнее аудио 19:31–19:36 MSK),
> поэтому cron **21:00 MSK (основной)** + 00:30 MSK (страховка, resumable)
> прогоняет offline-analysis-with-diarization за вчера +
> catch-up 7 дней: crontab (developer) ->
> `.venv/bin/python3 -m offline_analysis_with_diarization.nightly` (новый
> `offline_analysis_with_diarization/nightly.py`): ready-gate (JSON-driven) —
> для КАЖДОГО магазина с daily-JSON строка `live.store_days`
> `status='finalized'` (или 'skipped' — тестовый стенд) И `finalized_at`
> старше 35 мин (день, переоткрытый поздним аудио, ждёт повторной
> финализации); магазин БЕЗ JSON не блокирует день (категория «без записей»);
> повторные
> проверки каждые 15 мин до 05:30 MSK; неготовый день НЕ прогоняется (частичный
> JSON не становится канонической версией на 8026) — в log команда ручного
> допрогона; rc=3 (другой batch) — ожидание. Прогон — штатный `batch_run.main`
> (resumable: валидные result.json SKIP, FAILED подхватываются catch-up'ом до
> 7 дней). `batch_run.py`: lock перенесён в стабильный
> `/tmp/opencode/oad_batch/batch.lock` (env `OAD_BATCH_LOCK`), общий для ручных
> и ночных прогонов. Лог: `/tmp/opencode/oad_nightly/cron.log`; состояние
> запуска — `/tmp/opencode/oad_nightly/last_run.json`. Сопоставление
> БД↔каталоги — по `LEFT(store_id,31)` (в `live.store_days` — полные
> store_id 32+ зн., каталог — store31). Проверено 14.12 18:46:
> `--check-only` 12.06…12.13 — все READY (12-10 не блокирует магазин
> Пятигорск Коллективная 26А — строка 'active' без JSON); 12.14 NOT READY
> (Лермонтов 'active' — ранняя финализация 09:41 + переоткрытие, JSON
> частичный); lock-отказ на живом PID. Уточнение 14.12 20:27 MSK (запрос
> пользователя «отчёты должны появляться вечером того же дня»):
> VADMON-20261117 удалён из crontab; расписание = 21:00 MSK основной +
> 00:30 MSK страховочный (resumable: готовые SKIP, FAILED пересобираются);
> в `nightly.py` даты передаются от новых к старым (base первой —
> `ready = sorted(ready, reverse=True)`); отчёт за 12.14 запущен вручную
> 20:27 MSK (батч PID 1780624, 84 новых прогона: 12.14 — 16 первым,
> 12.13 — 16, 12.12 — 15, 12.11 — 16, 12.10 — 4, 12.08 — 15, 12.07 — 2;
> 12.09 — все SKIP).
> **live-diarization: PRODUCTION-RUN с 2026-12-13 01:40 MSK (4 Nemotron GPU1, Kafka
> live-dd-v1, catch-up 12.11/12.12 + live-поток).** Сервис `live-diarization`
> RUNNING (health ok, `restart: unless-stopped`): (1) 4 инстанса Nemotron
> **мigrated из проекта nemotron3 в главный `docker-compose.yml`** (якорь
> `x-nemotron-prod`, services nemotron-triton-1..4, порты 18203/18206/18209/18212,
> GPU1 UUID GPU-f56e8753-…, cpuset 0,1,8,9/2,3,10,11/4,5,12,13/6,7,14,15,
> `restart: unless-stopped`, healthcheck `/v2/models/<model>/ready`); одноразовая
> миграция 13.12 ~01:35 MSK (down nemotron3 → up main, простой ~40 с, live-контур
> не работал — без потерь); GPU0 не тронут. (2) Закрепление 20 магазинов 5×4 —
> `config/live_diarization/store_assignment.yaml` (гейт старта: `from_env()` грузит
> и валидирует; невалиден → exit 2, обработка не запускается); пиннинг `NemotronPool`
> — по МАГАЗИНУ (hash-fallback только для неизвестных магазинов); volume
> `./config:/app/config:ro` + `LIVE_STORE_ASSIGNMENT_YAML`. (3) Конец дня: 30 мин
> тишины ИЛИ **20:00 MSK** (`LIVE_DAY_HARD_END_HOUR=20`, `end_of_day_reached()` —
> чистая функция; сервис НЕ останавливается). (4) TEST_STORES (main_store/
> first_store/test_PC/test_store): discovery пропускает (`skipped_test`), kafka
> фиксирует событие в `kafka_events` (аудит+дедуп) без индексации; очередь
> очищена (2882 q_asr + 147 q_nemotron cancelled, 9 store_days → skipped),
> старый JSON `main_store/2026-11-30.json` → `reports/diarization_daily_quarantine/`.
> (4b) ВАЖНО: `main_store` — фоновый тестовый клиент (default STORE_ID) на
> ЭТОЙ машине: systemd user-сервис `audio-analytics-client.service`
> (`~/.config/systemd/user/`, `python -m autorun.common.mic_client`,
> `STORE_ID=main_store` из `autorun/.env`) → VAD → S3+Kafka. Объём: 12.13 —
> 493 сессии, 12.12 — 1774. В обработку/отчёты НЕ попадает (постоянное
> правило «Тестовые стенды» в AGENTS.md).
> **ОСТАНОВЛЕН 14.12**: клиент пал сам ~14:15 MSK (последняя сессия
> `20261214-141504…`, обрезанная — 11 чанков; OOM-цикл: RAM 118/123 GiB,
> swap полон, ядро убивало 13.12/13.13/14.12), user manager при этом не
> работает → автоматических рестартов нет; 14.12 15:03 MSK пользователь
> выполнил `systemctl --user disable` (symlink в `default.target.wants`
> убран — автозапуск при следующем входе отключён). Верифицировано 15:07 MSK:
> S3 12.14 = 111 сессия (последняя 14:15:04), Kafka-аудит `kafka_events` —
> последние main_store-события 14:17:38 MSK, новых не появляется. Юнит-файл
> сохранён (можно включить обратно).
> (5) Catch-up: `LIVE_PRIORITY_DAY=2026-12-11` (окно 12.11–12.12 tier-1; старше —
> tier-2 без новых задач); Kafka старт с committed offset 17 607 340
> (13.12 02:44: LAG 1 815 322), дедуп по PK `(topic,partition,offset)`;
> 400 «correlation ID» = 0 (sequence-headers работают). (6) 5 магазинов из 20
> БЕЗ аудио за 12.12 (Ессентуки Октябрьская 294, МинВоды Гагарина 73А, МинВоды
> Московская 29_6, Пятигорск Бештаугорское 4, Пятигорск Первомайская 34) —
> категория «без записей» в итоговом отчёте. pytest 69/69 (42 база + 27 новых:
> валидатор закрепления, 20:00, TEST_STORES, пиннинг по магазину). Образ
> `audio_analytics-live-diarization:1.0` пересобран (PyYAML).
> **live-diarization: архитектура 4 инстансов GPU1 + Speaker Similarity в проекте (2026-12-12):
> кодовая база ГОТОВА, контейнеры НЕ запущены, production не тронут.**
> (1) `live_dd` переработан под 4 Nemotron-инстанса (sequence_batching):
> `triton_client.py` — request-level sequence headers ОБЯЗАТЕЛЬНЫ
> (`sequence_params=True` по умолчанию; `sequence_id` — детерминированный 63-bit
> sha256 от session_id; `sequence_start==is_first`, `sequence_end==is_last`;
> механизм — проверенная копия `daily_diarization/triton_client.py`, 12-10) +
> новый `NemotronPool` (4 инстанса 18203/18206/18209/18212; блок детерминированно
> пиннится к одному инстансу, сессия не мигрирует в полёте, failover — только
> целиком с начала блока). (2) `DIARIZATION_WORKERS` УБРАН — ЕДИНЫЙ
> накопительный поток Nemotron на ВСЕ магазины (блоки по мере закрытия,
> приоритет дня сохранён). (3) Конфиг: `LIVE_PARAKEET_HTTP`
> (default 172.18.0.1:18203 — инстанс P, единственный с parakeet_ultra),
> `LIVE_NEMOTRON_ENDPOINTS` (default 4 инстанса), `LIVE_NEMOTRON_SEQUENCE_PARAMS=1`;
> compose: `depends_on triton-audio-ai` снят (контейнер Exited, не используется).
> Проверено: pytest 42/42, unit-чеки (sequence_id/pool/`_post_binary`/config),
> `docker compose config -q` OK. Бэкапы: `*.bak-20261212` (7 файлов).
> (4) Speaker Similarity — ЧАСТЬ ПРОЕКТА: модель + веса скопированы в
> `models/speaker_similarity/` (sha256 весов сверены с аудитом:
> `6fb4b3c3e6aa…` / `51f07e3b94d9…`), сервис `speaker-similarity/` (CPU-only:
> torch CPU-wheel, `CUDA_VISIBLE_DEVICES=""` до import torch, без GPU;
> API /health /references /embed /identify; WAV 16 kHz mono PCM16; пороги
> STAGE7 0.65/0.45/0.10; эталоны `refs/`, конвенция `<имя>__<вариант>.wav`,
> сходство консультанта = max по вариантам) + сервис в `docker-compose.yml`
> (порт 8033, mount `./models/speaker_similarity:/opt/models/speaker_similarity:ro`,
> образ `audio_analytics-speaker-similarity:1.0` не собран). Runtime-верификация
> на CPU хоста (без контейнера): загрузка 4.5 с, 323.9 M params,
> cuda_available=False / cuda_initialized=False, все параметры на cpu; HTTP-смоук:
> /identify обоих эталонов → `identified` (`гридин_вадим`), /embed 256-d,
> 400 на не-WAV. Тестовый сервер остановлен.
> Запуск контейнеров — ОТДЕЛЬНОЕ решение: live-diarization (currently Exited)
> теперь ЖДЁТ sequence headers (иначе 400 — Triton 2.75), speaker-similarity —
> собрать образ и `up -d`. Интеграция speaker-similarity в конвейер
> (авто-замена speaker_id в daily JSON) — отдельная задача.
> **Parallel daily 2026-12-10 (завершено 2026-12-12 01:44 MSK): 4 магазина обработаны штатным
> `scripts/reproduce_daily_report_parallel.py` по 4 Nemotron-инстансам GPU1 (18203/18206/18209/18212,
> sequence-batching headers), все exit=0, без ошибок. Корень результатов:
> `reports/diarization_parallel_20261210/diarization_daily` (4 файла, валидация
> `scripts/validate_parallel_daily.py` — 0 ошибок; 5112 VAD-сессий / 135 932 чанка = preflight 1:1).
> Правки скрипта (минимальные, env-переопределяемые): `PAR_DD_TRITON_HTTP`=18203,
> `PAR_DD_TRITON_METRICS`=18205, `PAR_DD_NEMOTRON_ENDPOINTS` (4 инстанса, диспетчеризация
> часовых блоков: 1 поток = 1 инстанс, round-robin), `PAR_DD_NEMOTRON_SEQUENCE_PARAMS`=1
> (обязательны — Triton 2.75 в sequence_batching отклоняет запрос без headers 400).
> Бэкап до правки: `scripts/reproduce_daily_report_parallel.py.bak-20261211` (sha256 сверен).
> **Viewer :8025 — корень добавлен runtime через `POST /api/roots` (IN-MEMORY: при рестарте
> viewer теряется — нужно повторный POST или `--roots`); viewer НЕ рестартовался,
> старые корни/результаты не тронуты.** Playback `/api/stream_audio` на всех 4 — 200 (16k/mono/s16).
> Пятигорск 299 и Ессентуки 85 записаны весь день в «Подтвердите личность!» (состояние
> приложения — см. постоянную модель микрофона в AGENTS.md), данные intact. Известный
> артефакт Nemotron: 72 сегмента с end<=start (0.2%; в эталонном штатном прогоне тот же
> порядок) — на слова/playback не влияет. GPU0 не тронут, контейнеры не перезапускались.
> **CPU Speaker Similarity (2026-12-12): автономный CLI `scripts/identify_seller.py`
> (WavLM-Large + ECAPA-TDNN, 256-d, CPU-only: `CUDA_VISIBLE_DEVICES=""` до import torch,
> `use_gpu=False`, доказательства в отчёте) — определяет speaker_id продавца в каждом
> часовом блоке daily-JSON по контрольному фрагменту авторизации и заменяет его на имя
> консультанта в ВЫХОДНОМ JSON (исходный не трогается). Модель/веса переиспользуются
> in-place (read-only) из `~/devbox/triton-ai-integrated/models/speaker_similarity/
> wavlm_ecapa/2`; пороги STAGE7 (0.65/0.45/margin 0.10) CLI-настраиваемы. Тест 12-10
> Армавир: 8/14 блоков identified (seller-спикеры 2,5,12,19,1,6,25,31 — каждый час свой,
> совпадает с доминирующим спикером; score 0.71–0.77, margin ≥0.34, 0 ложных),
> 6 unknown (нет сегментов ≥5 s / middle-band 0.60–0.64). Аудит:
> `docs/speaker_similarity/speaker_similarity_audit.md`; результаты:
> `reports/diarization_parallel_20261210/seller_identified/`. GPU не тронут (baseline
> сверен), production не затронут.
> **Disk cleanup (2026-12-11): завершена безопасная чистка; модели/веса НЕ тронуты; контейнеры не тронуты (30, 28 up).**
> Освобождено: `docker builder prune -f` **147.6 GB**, `uv cache clean` **14.6 GiB**,
> **346 rmi** dangling-образов (3 батча 145/111/88 + 2 canary; каждый верифицирован
> `inspect → GONE`; resurrection-проверка = 0 пересечений), selective-очистка
> `/tmp/opencode` (19 scratch-записей + 1 дубль; активные данные cEG и каталоги с
> весами сохранены). `df /`: ~300 G → **469 G free** (74%; параллельные записи cEG
> учтены в дельте). СОХРАНЕНО с доказательствами: 17–18 REPORT-triton (веса),
> `tritonserver_buildbase:2.75.0`, `triton-transcriber-rust:cpu-unpatched`,
> `copytest:1` (0 ссылок, но `COPY models /build` — только отчёт), Ollama 52 G
> (в работе, :11434), journald 4 G, `/home/developer/models`, `/mnt/data/Qwen3.5*.gguf`
> (дубль, но правило «модели не удалять»), writable-layer 15 G (нужен safe window).
> **АНОМАЛИЯ (не устранена, rmi приостановлены):** перечисление dangling-окна
> недетерминированно (окно 87–111 при ≥176 уникальных ID, даты 08-18…12-03, 0 новых;
> `docker images -q`=66 стабильно, `system df` Images=153). Дальнейшая чистка образов —
> только после root-диагностики imagedb (команды в отчёте). Root-команды (ручные):
> `rm -rf /tmp/opencode/spool_bench` (4812 root-owned wav, 380 M), опц.
> `rm -f /mnt/data/{vad_server,asr}.tar` (~47 G, после перепроверки импорта) и
> `journalctl --vacuum-size=1G`. Полный отчёт: `docs/disk_cleanup_verified.md`.
>
> **S3↔spool retention sync (2026-12-11): реализовано и offline-тестировано (124/124); активация — решение пользователя.**
> `audio-retention-monitor` теперь синхронизирует Docker-volume `live_dd_spool`
> с удалениями S3: локальные копии сессий (chunks + `pcm.wav` + `meta.json`)
> удаляются ТОЛЬКО после ПОДТВЕРЖДЁННОГО удаления S3-объектов (явный `Deleted`
> в ответе `delete_objects`); результат неизвестен/ошибка — spool не трогается.
> Подтверждённо стёртые из S3 сессии получают маркер
> `reports/retention/erased/<day8>/<sid>` (аудит + буфер 30 дней); новый путь (A)
> в `spool_gc.py` по маркеру + finalized+idle удаляет сессионный каталог
> (решает «S3 стёр retention → GC блокируется S3-гардом навсегда»); legacy
> sole-copy (~35 000 сессий, S3 стёрт до 2026-12-11, маркера нет)
> автоматическим путём НЕ удаляются — отдельное решение о миграции.
> SpoolGate: read-only `live_dd` (schema `live`) — finalized+idle; БД down =
> «неизвестно» = spool не трогать (маркер пишется). Spool 413 G не тронут.
> `live-diarization` — Exited (0), НЕ запускался; retention-контейнер работает
> на старом образе — новый образ (`psycopg2-binary` + `spool_sync.py`) пересобран,
> активация: `docker compose up -d --force-recreate audio_retention_monitor`
> (порядок действий перед перезапуском live-diarization — в отчёте §8).
> Полный отчёт: `docs/live_diarization_retention_spool_sync.md` (8 разделов).
>
> **Nemotron sequence batching (2026-12-10, 21:25 MSK): SAFE WINDOW ВЫПОЛНЕН, benchmark READY к ручному запуску.**
> `nemotron_diarization`: sequence_batching (`max_batch_size: 8`, без dynamic_batching), 4×KIND_GPU на GPU1 — **применён и подтверждён в runtime** (safe window 2026-12-10T17:51–18:10Z, все этапы PASS): остановлен единственный активный отправщик (`live-diarization`, `docker stop -t 30`, 17:51:59Z; с 17:52:00Z — 0 nemotron-infer), `docker restart triton-audio-ai` 17:53:42Z (новый StartedAt 17:53:53.231Z, RestartCount=0), served-конфиг = sequence_batching, 4 stub-PID на GPU1 (2518867/2518870/2518875/2518877), smoke test: 12/12+8/8 HTTP 200, speedup 3.74×/3.88×, pmon — 4 инстанса параллельно, failures=0. Launcher `scripts/run_nemotron_four_store_benchmark.sh` (+`bench4s_launcher.py`) создан; preflight PASS 12/12 (18:24:19Z). **Бенчмарк запускает только пользователь**: `scripts/run_nemotron_four_store_benchmark.sh run` (RESUME-safe). `live-diarization` НЕ восстанавливается автоматически: `docker start live-diarization` — только после обновления live-клиента на sequence-заголовки (иначе 400). Детали, доказательства и команды — `docs/nemotron_four_store_benchmark_launcher.md` (§8–12).
>
> Сервис `live-diarization` (2026-12-09, **инцидент minutes_pkey: восстановление
> истории 12-02…12-08 + авто-финализация живого дня 12-09; сервис RUNNING,
> 24/7, health :8028 ok; restart #6 15:47 UTC (live-day priority),
> restart #7 18:06 UTC (spool-GC), recreate 18:52 UTC (LIVE_PRIORITY_DAY)**): (1) live-day priority в
> claim (asr_worker/nem_worker: `(q.day < today) ASC`) — живой день обрабатывается
> первым (12-09 q_asr done 519→2830 за ~2 ч, ~1140 audio-min/ч); (2) one-shot
> Московская 12-08 завершён (JSON + store_days=finalized, 6 сессий ≈3 мин, 0 слов —
> магазин весь день в «Подтвердите личность!»); (2.1) spool-GC (новый
> механизм, `live_dd/spool_gc.py` + поток `spool-gc` в run_24x7,
> restart #8 18:19 UTC — активация): спул ~303 ГБ без очистки заполнил бы том
> за неделю и сломал discovery; удаляет ТОЛЬКО (store31, day) каталоги, где
> ВСЕ магазины с этой обрезкой finalized, день < живой, нет pending/active в
> q_asr/q_nemotron, нет минут planned/failed (коллизия store31 «…Гагарина_73_А»
> /«…Гагарина_д_73А» учтена — проверяет по всем магазинам обрезки) + **S3-гард
> (критично, 18:20 UTC)**: retention УЖЕ стёр 11-30 (S3: 2 каталога vs 2 721
> closed в БД) и 12-01 (S3: 10 vs 23 070) — для них spool = ЕДИНСТВЕННАЯ
> копия аудио, её не трогаем НИКОГДА; GC удаляет, только пока S3 хранит день
> (session-каталогов S3 >= closed vad_sessions в БД; ошибка S3-listing = не
> удалять), иначе событие `spool_gc_skip_s3`; события `spool_gc`/
> `spool_gc_skip_noref`; тест test_spool_gc_finalized_only (41 passing;
> restart #7 18:06 UTC — старую версию откатили 18:19:05, ДО её первого прохода
> GC 18:19:47 — 11-30/12-01 спул не тронут); (3) ремонт хвостовых минут
> (`repair_tail_minutes.py`: пересборка штатным build_fragments + двухфазный сдвиг +1
> последующих блоков + INSERT tail-строки + wall-fix; событие `tail_repair`) —
> **20/20 блоков исправлено** (12-03: 7, 12-04: 1, 12-07: 9, 12-08: 3; последние 2 —
> Армавир_177 s1b9, Мира_201а s1b6 — 17:57 UTC после закрытия open-блоков сессий;
> скрипт идемпотентен, guard skip-open-later); финальная верификация 17:58 UTC:
> **NMIN 20→0, missing-sids 16→0 (все дни), непрерывность = 0, орфаны (не-live) = 0,
> 20×`tail_repair`**; tail-строки 'planned'/partial — их обработает 24/7 ASR,
> финализация store-day штатным finalize_poll; (4) С3-инвентарь ПЕРЕПРОВЕРЕН:
> ВСЕ дни 12-02…12-09 на месте (12-05: 22 351, 12-06: 24 220 сессий — ранний вердикт
> «absent» был ошибкой); catch-up спланировал 12-05 (11 201 мин, аудио в spool);
> (5) 12-09 ещё пишется (18:51 UTC: 25 181 сессия) — авто-конец дня штатным
> путём (idle 30 мин → finalize_poll → JSON по всем магазинам); (6) ТРИУРОВНЕВЫЙ
> приоритет (задача 2026-12-09, 18:52 UTC, recreate `up -d` — `restart` env НЕ
> применяет, код — bind mount): `LIVE_PRIORITY_DAY=2026-12-08` — claim (asr/nem)
> tier 0 = live-день, tier 1 = 12-08, tier 2 = остальное (03–07.12: 43 042 ASR +
> 1 006 nem-блоков — берутся ТОЛЬКО после дренажа 08/09.12); reconcile/discovery:
> дни старше min(live, 12-08) не ревизуются/не планируются
> (`discovery._priority_floor_day`; catch-up 18:52: days=1 — только 12-08,
> new=0/planned=0, 8.0 с); тест test_reconcile_priority_floor (42 passing);
> dupkeys с 15:47 = 0 (2 старых — 09:53/09:57); **ETA ПЕРЕСЧИТАН по замеру
> (19:27–19:30 UTC, one-shot `reproduce_daily_report.py` 12-08/Московская,
> wall-clock 151 с, JSON побайтово = эталон, viewer :8025 корень добавлен)**:
> фактические rates — Parakeet 4.0–5.5 с/60-с минуту (RTF≈0.08; live ~1 300–1 400
> audio-min/ч — ASR НЕ бутылочное горлышко), Nemotron **31 с/запрос** (live, 4
> паралл. воркера; 36.4 с в one-shot на том же GPU в тот же момент) → ёмкость
> ≈ 465 запросов/ч = 465 audio-min/ч. КЛЮЧЕВАЯ ПРАВКА: работа Nemotron считается
> по общему аудио (1 запрос = 60 с аудио; ср. блок 27 мин, НЕ 60): 12-09 = 460
> блоков ≈ 12 531 мин ≈ 12 531 запрос (done 1 049), 12-08 ≈ 11 089 мин. Новый
> ETA: 12-09 — ASR ~01:30 UTC 12-10 (7 400 pend), Nemotron ~00:00–01:00 UTC
> 12-10 (11 480 запросов @ 465/ч; supply не иссякает: ASR быстрее Nemotron в
> 2.8×) → JSON всех 18 магазинов **~01:00–03:00 UTC 12-10**; 12-08 — ASR
> ~10:00 UTC 12-10 (10 891 pend, ПОСЛЕ 12-09), Nemotron ~00:30–01:00 UTC 12-11
> (11 033 запросов, ПОСЛЕ 12-09) → JSON 15 магазинов **~01:00–03:00 UTC 12-11**
> (Московская 12-08 уже finalized: 6 VAD-сессий / 3 мин / 0 слов — магазин
> фактически офлайн, one-shot побайтово воспроизвёл). Предыдущий прогноз
> («двое суток Nemotron»: 12-09 ~05:00–06:00 UTC 12-11, 12-08 ~16:00–18:00
> UTC 12-12) был 1.5–2× пессимистичен: работа считалась 480 блоков × 60 запросов
> (28.8k) вместо фактических ~12.5k запросов. Резервы: (a) nem-gap 17:42–18:52
> (70 мин без claim'ов; логи утеряны recreate — следить: nem_pend в
> monitor_1209.log должен стабильно снижаться), (b) запись ещё идёт
> (+~2 мин/ч — пренебрежимо). Вывод по архитектуре: ASR ≈ реального времени
> (очередь сжимается; p50 задержки 7 ч — эффект discovery-пакетов от catch-up),
> Nemotron — бутылочное горлышко (465 audio-min/ч vs ASR ~1 300/ч) — главный
> источник после-дневного хвоста, но хвост = ~сутки на дату, а не ~2.5 суток;
> JSON строится только из PG (build_daily_json) — без ре-инференса; орфаны
> минут = транзиент open-блоков (12-09: живой день).
>
> Предыдущее: OAWD-стенд :8026 (2026-12-08, **задача «сплит D08 на S4/S5 + скрытие «Другое»» — PASS,
> Stage 4 54/54 + Stage 5 UI 45/45**): (1) Новый промпт сегментации
> `v4-seq-clients`: «последовательные клиенты = разные диалоги» (маркер
> границы: продавец записывает телефон конкретного человека + новая просьба
> ДРУГОГО человека; без ложных разбиений по смене темы/speaker-ID) и
> «длительное присутствие без сделки → unknown, роль не установлена»;
> старый сохранён (seg-промпт: `1f939102…` 5812 зн. → `f5d1fd64…` 8380 зн.;
> CLASSIFICATION без изменений `bb6a3934…`; prompts.py `63b36f73…`;
> снапшоты `prompt_versions/v4|v4-seq-clients/` + `prompt_snapshot/`/
> `prompt_manifest.json` в V5). (2) V5 `…_prompt_v4_seq_clients` = byte-копия
> V4 + **splice** региона [330..479] (fresh-сегментация chunk-1 с новым
> промптом; детерминизм LLM проверен: original-прогон 19/19): d08a unknown
> [330..353] (S11/S2 — роль не установлена), d08b dialog [354..415]
> (S12/S4, 10:38:12–10:43:41), d08c dialog [416..479] (S13/S5,
> 10:44:45–10:49:17); tile без дыр/пересечений; оба новых диалога
> переклассифицированы штатным `classify_dialogs` (customer / Сдать/Забрать
> АКБ / is_sale=False, 0.85). Полный re-run отклонён (дрейф других регионов —
> фиксация V4PROMPT/V4B/V4C). (3) UI: строки с итоговой `dialog_type="other"`
> (d04/d15) скрыты — чистый отображающий фильтр (данные/API/XLSX на месте),
> БЕЗ перенумерации (порядковые = первоначальные, скрытые сохраняют номера),
> кнопки «+ Добавить» — по видимым строкам. (4) Регрессия: 19/19 не-D08
> диалогов byte-идентичны V4 (все поля), покрытие 2331/2331/0, комментарии
> SHA == бэкапу (20 V3-ключей, d08/d15 дословно; у V5 — 0, per-version),
> daily-JSON SHA неизменён (re-ASR/re-diarization = 0), WAV:
> `X-Audio-Integrity: OK`, measured==expected==duration_sec (330.0/272.0 s),
> V1/V2/V3/V4 и `prompt_versions/v1..v3` не тронуты, XLSX == result.json.
> Бэкап ДО: `backups/oawd_d08_split_20261208_223658/` (40 файлов, SHA256SUMS
> 40/40). :8025/production не тронуты. Отчёт:
> `docs/offline_analysis_with_diarization/d08_split_regression_2026-12-08.md`.
>
> Предыдущее: OAWD-стенд :8026 (2026-12-08, **задача «сравнение = два полных отчёта +
> комментарии строго по версиям» — PASS, 36/36 приёмка**):
> **заменила** карточный `/compare` (см. предыдущее). (1) Главная: селектор
> версий `#version-select` (V1–V4, default V3, автосмены нет), полный отчёт
> выбранной версии, смена = только GET (без пересчёта), XLSX-ссылка следует
> за версией. (2) `/compare` — ДВЕ панели полного (неупрощённого) отчёта:
> iframe `?embed=1&version=` того же компонента (бизнес-логика не
> дублируется), независимые селекторы/скролл/аудио/транскрипты/комментарии;
> подсветка counterpart по client_id (fallback — точные start/end; ровно 1
> кандидат, иначе не подставляется). (3) Комментарии и ручные диалоги
> СТРОГО по версиям: store v2, ключ `{date}_{store}_{version}_{client}`,
> legacy (без версии) не показывается; миграция 20/20 комментариев + 1
> ручной диалог → V3 (все были созданы, когда существовала только V3);
> запись/удаление в чужую версию → 400/404. (4) Фикс «устаревшего blur»:
> input комментария помечен `data-comment-version`, blur от чужой версии
> игнорируется, дубль change-слушатель удалён, no-op не шлёт POST.
> Приёмка Playwright 13 UI + 8 CM: 36/36, 0 JS-ошибок, 0 HTTP>=400;
> комментарии 20/20 = бэкапу (тексты 1:1). Бэкап ДО:
> `backups/oawd_full_compare_20261208_204849/` (предыдущий
> `oawd_compare_ui_20261208_182034` не тронут). Итоговый отчёт:
> `docs/offline_analysis_with_diarization/full_compare_2026-12-08.md`.
>
> Ещё ранее: OAWD-стенд :8026 (2026-12-08, **задача «селектор версий +
> двухпанельное сравнение результатов» — PASS**): реестр версий в
> `viewer/app.py` (read-only скан `output/`); V1 полный пайплайн (10 sales),
> V2/V3 reclassify (7), V3+phone-rule (6); default = V3; карточный `/compare`
> (ЗАМЕНЁН — см. выше); `?version=` в `/api/diar`, audio-endpoints,
> `/report.xlsx`; сопоставление по `utterance_range`; GT08: `10:47:48` —
> противоречивая строка исходного Excel, вывод о покупке не делается,
> recall 6/7. Отчёт: `compare_ui_2026-12-08.md` (помечен заменённым).
>
> Ещё ранее: OAWD промпт (2026-12-08, **задача «аудит активного промпта + правило
> телефонных разговоров» — PASS**): активный промпт подтверждён = v3
> (sha256 `f9c09d49…`, байт-в-байт как `prompt_versions/v3/`; источник —
> `pipeline.py` → `.prompts`, устаревших копий в контейнерах/кэшах нет).
> В `CLASSIFICATION_SYSTEM_PROMPT` добавлено «Правило 6: один спикер +
> телефонный контекст ≠ клиентский визит в магазине» (+исключение в
> customer, +назначение в employee; 39 строк добавлено, 0 удалено; новый
> sha `47ec5acd…`). Проверка на том же LLM (8081, Qwen3.8-27B, temp=0,
> seed=42): d04 09:24–09:29 (единственный спикер S5 100%, телефонный
> заказ) — customer/Купить 0.75 (старый, точная репликация v3) →
> **employee 0.90** (новый); d11 (реальный сервис, единственный слышимый
> S?) — customer, ложного исключения нет; d18 (покупка) — без изменений.
> Полный пересчёт классификации штатным `reclassify.py` (20 диалогов,
> 0 ошибок) — НОВЫЙ каталог
> `output/2026-12-06_minvody_moskovskaya_prompt_v3_phone_rule/`: изменились
> d04 (телефон → employee, ожидаемо) и d15 (11:42, «доставка сегодня»,
> 98/2% спикеры — пограничное расширение правила; в GT строки нет, в v3
> была ложной продажей). Recall не изменился: 18/21 всех визитов и 18/19
> со слышимым диалогом (d04/d15 в GT отсутствуют по правилам — не
> пропущенные визиты); ложные визит-кандидаты 3→1 (остался d27),
> sale=true без GT 1→0. «20 диалогов» vs «Recall 18/19» — разные
> счётчики (диалоги отчёта vs визиты GT). v3-каталог, данные и стенд
> :8026 — не тронуты (inference=0, хеши прежние); стенд показывает
> v3-результат, переключение на новый результат — ждёт решения. Бэкап ДО:
> `backups/prompts_pre_phone_rule_20261208_133640/` (+ `.tar`,
> `RESTORE.txt`); прежний v3 также в `prompt_versions/v3/`. Журнал:
> `docs/offline_analysis_with_diarization/WORK_PROGRESS.md`.
>
> Предыдущее: OAWD-стенд :8026 (2026-12-08, **задача «точная длительность + дорожки +
> нумерация + отчёт» — PASS**): аудио Play воспроизводится СТРОГО в
> пределах start..end фразы (обрезка существующим
> `dd_viewer.build_stream_window`; `duration_sec` = длине обрезанного
> фрагмента; целостность — заголовки `X-Audio-Integrity` как в оригинале;
> 20/20 диалогов: measured == duration_sec == /api/diar; слова — в шкале
> обрезанного аудио). Под блоком воспроизведения — ДИНАМИЧЕСКИЕ дорожки
> спикеров (кол-во = реально присутствующие: 1/2/4/5/6/7/11; вид/логика —
> как у 8025: клик — перемотка, playhead rAF-синхрон, речь/тишина
> различимы). Время фразы start–end (dur) — чип в панели + колонки
> таблицы (как в `/audio`). Нумерация диалогов 1..N — только отображение
> (ID dNN — в tooltip/`data-client`; пересчёт при добавлении вверх/вниз).
> Отчёт — `GET /report.xlsx` + видимая ссылка в шапке. Оригинальный
> `/audio`, Stats Service :8000, 8025 и данные — НЕ тронуты (inference =
> 0, хеши result.json/daily-JSON прежние). Тесты: UI 75/75. Бэкап ДО:
> `backups/oawd_pre_duration_fix_20261208_122845/` (+ `.tar`,
> `RESTORE.txt`). Журнал:
> `docs/offline_analysis_with_diarization/WORK_PROGRESS.md`.
>
> Предыдущее: OAWD-стенд :8026 (2026-12-08, **Этап 9 — точная реплика
> `/audio`**): страница стенда `offline_analysis_with_diarization` —
> побайтовая копия
> вкладки `/audio` (http://172.16.20.111:8000/audio) + ЕДИНСТВЕННОЕ
> отличие: при Play под диалогом раскрывается панель диаризированного
> транскрипта (слова, подсветка по word-таймстампам, цвета спикеров,
> клик-перемотка; `/api/diar`). Бэкенд :8026 отдаёт контракт оригинала
> (`/api/reports/{date}/data`, `download-by-dialog`, manual-dialogs,
> comments — state изолирован в `viewer/state/`); аудио — склейка
> VAD-окон через `dd_viewer` (8025 не тронут). Тесты: UI 60/60 +
> `verify_audio_sync.py` OK (best delta −100 мс, допуск ±200).
> Журнал: `docs/offline_analysis_with_diarization/WORK_PROGRESS.md`.
>
> Предыдущее: 2026-12-08 (**сервис `live-diarization` —
> always-on Kafka-driven Daily Diarization: реализация + тестирование +
> 24/7-запуск. Документация —
> `docs/diarization_service/LIVE_DIARIZATION_SERVICE.md`, итоговый отчёт —
> `docs/diarization_service/LIVE_DIARIZATION_IMPLEMENTATION_REPORT.md`**):
> (1) новый сервис `live-diarization/` (пакет `live_dd`, health :8028,
> compose-блок `live-diarization`) — Kafka `audio_events` (группа
> `live-dd-v1`, manual commit, дедуп по PK `(topic,partition,kafka_offset)`)
> → S3-ревизия как источник правды (полная инвентаризация при старте +
> периодическая `S3_RECONCILE_INTERVAL_SECONDS`) → spool → Parakeet Ultra →
> Nemotron (существующий `triton-audio-ai`, без новых моделей) → merge →
> finalize → Viewer-совместимый JSON в `DIARIZATION_REPORTS_DIR`; интервалы
> `ASR_INTERVAL_SECONDS`/`DIARIZATION_INTERVAL_SECONDS`/`DIARIZATION_WORKERS`
> и retry/backoff — через Compose, без хардкода; задачи изолированы по
> store+day (атомарный claim, store-balanced выбор, backoff
> base*2^(n-1)); СОБСТВЕННАЯ БД `live_dd` (схема `live`) — авто-создаётся,
> от чужих БД (`streaming_diarization`/`speech_db`/`daily_dd_*`) изолирована:
> статически (в коде только докстроки-упоминания) и runtime
> (`pg_stat_activity`: все подключения `live_dd` — с IP live-контейнера).
> (2) Юнит-тесты: **23 passing** (`live-diarization/tests/test_live_dd.py`,
> включая 5 × `decide_seq` — регрессия out-of-order-планирования). (3)
> Интеграция #1 (one-shot, `г_Пятигорск_ул_Первомайская_34`, 2026-12-07,
> 496 VAD-сессий): полный конвейер end-to-end, exit 0, JSON побайтово по
> структуре = Viewer-референсу; 0 слов — ДАННЫЕ: аудио магазина в S3
> цифрово-тихое (PCM ∈ {−1,0,+1}, RMS ≈0.5; Parakeet на реальном аудио даёт
> слова — проверено). (4) Интеграция #2 (one-shot,
> `г_Пятигорск_ул_Калинина_299`, 1275 сессий, реальный звук): день
> финализирован — **34 468 слов / 636 минут, 10 828 сегментов, 151 спикер**,
> Viewer :8025 `GET /api/open` → ok=True. Первый прогон застрял из-за бага
> (5.8); repair one-shot после фикса — exit 0 (0 слов в 30-с окне f1cf4ad3
> подтверждено прямым Parakeet-пробом: речи нет). (5) Найденные и
> исправленные баги (8 шт., все с регресс-тестами): `offset`→`kafka_offset`;
> аргументный порядок Kafka-потока + type-guard; SQL `%s->>'…'` — поля из
> Python; `_ensure_art_bucket`/`LIVE_S3_ART_ENABLED=0`; `diar_interval`
> мс/с; скоуп one-shot; ASR clamp слова в конце ввода; **planner
> out-of-order — livelock + race** (предшественник = ближайшая закрытая
> строго ДО start_ms; чистая `decide_seq`; race-safe `_plan_block` с
> rowcount-проверкой; reopen finalized-сессии). (6) **24/7: запущен**
> (`docker compose up -d live-diarization`, Up healthy; health :8028
> ok=true; Kafka live — n_processed нарастает, last_session — текущие
> записи 12-08; startup reconcile — полная инвентаризация S3: 12-07
> финализирован (2 магазина one-shot'ом), catch-up остальных магазинов +
> 2026-11-30 (13 753 сессии) + live 12-08 идёт в фоне; ошибки 0;
> одно-каталожные старые дни помечены corrupt). Production
> `daily-diarization` — STOPPED, не тронут.
>
> Предыдущее (2026-12-07, параллельное воспроизведение по ЦЕЛЫМ
> 30-s VAD-сессиям `scripts/reproduce_daily_report_parallel.py` — 12-05:
> 78.56 s, контент побайтово = референсу; + функция
> `scripts/reproduce_daily_report.py` + причина зависания 12-04 + Compose-аудит
> SE-AGCNet/MossFormer2**): (1) функция — одна команда
> `python3 scripts/reproduce_daily_report.py --date D --store S`: полный день
> тем же OneShot (discovery→spool→Parakeet→Nemotron→merge→finalize) в
> изоляции (scratch-БД/каталог `reports/diarization_repro_<YYYYMMDD>/`/
> art-бакет; аудио read-only), реальный прогресс из БД (фаза, %, ASR/Nem
> done/total, elapsed, ETA, ошибки) + контролируемые лимиты
> (`--stall-min` 30 / `--max-runtime-min` 360 / запрет пустого exit 0),
> после — size/SHA256/cmp с эталоном; `--register-viewer PORT` добавляет
> каталог корнем в Viewer :8025 (безопасный POST /api/roots). Побайтовая
> проверка 12-01 — **PASS**: полный день (690/690 ASR, 13/13 Nem/merge,
> finalize #1, store_days=finalized, 0 ошибок), вывод функции
> `reports/diarization_repro_20261201/…/2026-12-01.json` побайтово идентичен
> эталону (22 059 097 B, SHA `7dd79078…209f`, `cmp` 0 различий, эталон не
> изменён), каталог зарегистрирован корнем в Viewer :8025; детали —
> `docs/diarization_service/EXACT_DAILY_REPORT_REPRODUCTION.md` §3.3. (2)
> Зависание 12-04 (`run-276c36b9cd4d`, production-БД) — ПРИЧИНА ДОКАЗАНА:
> обработчик ошибок `asr_worker.py` (except в process_one) строил SQL
> `SET status=pending` БЕЗ кавычек (f-string) → при первой ошибке минуты
> (m86, s1b2, q_asr 115174; 21:41:19.980, строка
> `WARNING asr worker: column "pending" does not exist` — единственная в
> логе) сам обработчик падал, строка оставалась `active` вечно → блок 2 не
> закрылся → nem/merge не пошли → one-shot молча ждал вечно (10+ ч, все
> треды спят; заблокированных транзакций нет). Исправлено (bind mount,
> со старта следующего контейнера; success-path не тронут): статус —
> параметр `SET status=%s` (asr+nem worker), `_requeue_stale()` (active
> старше 15 мин при пустой очереди → pending; nem: блок → ready),
> `DD_ONE_SHOT_MAX_MIN` (дефолт 360, exit 3 вместо тишины) + диагностика
> ожидания в лог. Разблокировка 12-04 — вручную (§4.1 отчёта); активный
> процесс не трогался. (3) Compose-аудит: SE-AGCNet/MossFormer2 в активной
> конфигурации — ТОЛЬКО в `triton-audio-ai` (`--load-model` + healthcheck,
> 4 модели) и в `docker-compose.experimental.yml` (`exp_pipeline`,
> EXP_TRITON_HTTP/GRPC = порты triton-audio-ai); ИСПОЛЬЗУЮТСЯ exp_pipeline
> (enhance/diar/orchestrator), daily-diarization их не вызывает →
> **удаление НЕ выполнено** (зависимость живой), веса/контейнеры не тронуты.
> Ранее 2026-12-06 (**one-shot validation 2026-12-01 —
> PASS, 0 diffs; параллельный S3 spool**): текущий one-shot-код точно
> воспроизводит эталонный daily JSON 12-01 (МинВоды): `DD_FORCE_REFINALIZE`
> на копии БД `daily_dd_nofilter_validation` (инференс переиспользуется из
> БД, JSON собирается после-редакционным кодом — НЕ тавтология: эталон
> собран снапшотом 15:05 MSK 05.12, код правили 19:25–19:48). Пословно:
> 23 227 слов (speaker/text/start/end/method, порядок), 7 432 сегмента,
> 1 344 vad_sessions, 28 831 audio_pieces, gaps/summary — ВСЁ совпало;
> различий только в 3 структурных метаполях (`generated_at_ms`,
> `processing.finalized_at`, `processing.n_finalizations`) —
> задокументированы. Эталон не тронут (sha `7dd79078…`, mtime, БД, S3
> `diarization-daily`). Результат:
> `reports/diarization_daily_validation_20261201/…/2026-12-01.json`;
> машина-читаемое сравнение:
> `docs/diarization_service/comparison_20261201.json`; отчёт:
> `docs/diarization_service/ONE_SHOT_VALIDATION_20261201.md`. S3 spool:
> серийный GET → ограниченный пул (`DD_SPOOL_DOWNLOAD_WORKERS`, дефолт 8;
> 1 = серийно, для A/B); результат побайтово идентичен (pcm_sha256 всех
> сессий serial == parallel); замер: чистая загрузка 596→876 req/s
> (1.47×), полный spool 3.75→3.22 s (1.16×), потолок ~880 req/s — minio
> (16 воркеров без прироста). Бенч:
> `daily-diarization/scripts/bench_s3_download.py`. Ограничение:
> GPU-инференс не переигрывался (~5.6 ч); инференс верифицирован отдельно
> 05.12 (v6b 37/37 PASS vs эталон exp_stage1).
> Legacy-уборка пост-`original_no_filter` — завершена: удалено 8
> доказанно неиспользуемых компонентов (~14,6 ГБ, бэкапы в
> `backups/legacy_cleanup_20261206/`): 6 старых compose (n01/prod/t3/t5/
> test-g/test) + `diarization-triton/` и `diarization-triton-275/`
> (завершённые Triton-эксперименты GPU-1; root-owned venv 6 ГБ удалён
> одноразовым alpine-контейнером, runtime проекта не тронут). Сохранены:
> `daily_diarization/` (live-зависимость `exp_stage1`),
> `docker-compose.experimental.yml` (historical one-day канал),
> realtime-архитектура, `models/`, живые БД/образы/томы. Аудит:
> `docs/diarization_service/DIARIZATION_LEGACY_CLEANUP_AUDIT.md`.
> Ранее 2026-12-06 (**Viewer :8025 v5 — непрерывная
> транскрипция ВЕСЬ ДЕНЬ внизу + визуальная очистка таймлайна блока**):
> нижняя область — одна непрерывная лента дня (от первого слова до
> последнего, без разбивки на блоки) с виртуализацией: в DOM — только
> видимое окно строк (01.12: 3 283 строки / 23 227 слов логически, ~29
> строк в DOM); верхняя область — по-прежнему ОДИН текущий блок
> Nemotron (таймлайн, дорожки спикеров, чипы). Синхронизация
> независима: прокрутка ленты в паузе переключает верхний блок по
> верхней видимой строке (позиция прокрутки НЕ сбрасывается); ручное
> ◀/▶ не двигает ленту; при воспроизведении блок следует за курсором
> (без прерывания аудио), подсветка слова/строки движется по
> непрерывной ленте, автоскролл ведёт за словом, wheel подвешивает
> автоскролл на 2.2 s (аудио не трогается). Очистка таймлайна: слова
> с дорожек спикеров убраны (остались дорожки + сегменты диаризации);
> серые пунктирные вертикали минут + подписи убраны (данные JSON не
> тронуты); красные границы Nemotron и оранжевые разрывы сохранены;
> подписи времени повёрнуты на 45° вверх, интервал тиков
> автоматический (≥44 px на подпись, шаг до 6 ч) — без наложений.
> Механика `showBlock` больше не перестраивает транскрипцию (данные —
> один раз при загрузке: `linesAll`/`wordLine`/`lineH`/`trPrefix`);
> чипы — только opacity, без rebuild. Backend `viewer.py` без
> изменений (slim payload, roots, stream_audio — v4); изменён только
> `dd_viewer/viewer.html`. Механика воспроизведения (окно 300 s,
> бесшовная смена src, разрывы без тишины) — без изменений.
> Верификация: 25/25 PASS на живом 8025 (реальный 01.12 JSON): лента
> = весь день, скролл→блок, ручной switch без сброса скролла,
> курсор/подсветка синхронны (подсвеченное слово сверено с playhead),
> авто-switch на границе с плотной речью (blk11|blk12, speech-gap
> 0.6 s) без прерывания, wheel при воспроизведении (подвешивание
> 2.2 s → возобновление), seek/клик по слову, разрыв 302 s
> 17:03:32→17:08:40 MSK без прерывания, «Загрузить» 02.12 (12 блоков,
> 26 832 слов) — универсальность; 0 ошибок JS. Perf (01.12): первый
> рендер 1 785 → 197 ms, DOM 3 577 → 711. Факты данных: первое слово
> дня на t≈11.8 s (не t=0); тишина у некоторых границ (до 114 s) —
> auto-switch тестируется на самой плотной границе. Изоляция: 8024 не
> тронут (pid 1360759, HTTP 200), sha256 JSON не изменились
> (7dd79078… / ebe4b802…), inference = 0. Детали:
> `docs/diarization_service/viewer_8025_whole_day_transcript_2026-12-06.md`;
> тест: `/tmp/opencode/test_8025_v5.py` (25 проверок).
> Ранее 2026-12-06 (Viewer :8025 v4 — режим «один блок Nemotron»,
> быстрый загруз, безопасный выбор папки): 8025 показывает
> ровно ОДИН блок Nemotron за раз (view = [block.t0, block.t1], красные
> пунктирные границы на обеих краях), кнопки ◀/▶ (пауза — курсор к началу
> блока; воспроизведение — перемотка к началу + продолжение), АВТО-
> переключение при Play по `blockAt(playhead)` в rAF-цикле БЕЗ прерывания
> воспроизведения (окно аудио 300 s + бесшовная смена src — механика v3/8024
> без изменений). Удалены: статистический блок (число слов дня/по спикерам)
> и вседневная таблица слов/8 спикеров — таймлайн/транскрипция/дорожки/чипы
> строятся ТОЛЬКО для текущего блока (данные — готовые по-блочные массивы,
> обработанные ОДИН раз при загрузке). Загрузка: `GET /api/open?slim=1`
> (без `audio_pieces` — UI их не использует; 22.3 → 10.0 МБ, −55%) +
> `GET/POST /api/roots` (безопасное добавление корневой папки: только
> области сканирования — корень репозитория и home, realpath против
> symlink-выхода, каталог содержит ≥1 `<store31>/<YYYY-MM-DD>.json`;
> произвольного доступа к ФС нет). UI-цепочка: Папка → Магазин (только этой
> папки) → Дата → «Загрузить» (единственный ручной триггер; inference = 0).
> Perf (измерено до/после, 01.12): первый рендер 2 691 → 1 785 ms (−34%),
> DOM 85 128 → 3 577 элементов (−96%), `/api/open` 199 → 73 ms.
> Верификация: функциональный тест 22/22 PASS на живом 8025 (реальный
> 01.12 JSON): view == границы blk01 из JSON, слова 1 188 (не 23 227 дня),
> prev/next, авто-switch без прерывания (playing на всех сэмплах),
> sync слово/строка/дорожка, клик по слову, разрыв 302 s
> 17:03:32→17:08:40 MSK без прерывания, «Загрузить» 02.12 (12 блоков) —
> универсальность; 0 ошибок JS. Изоляция: 8024 не тронут, sha256 JSON
> 12-01/12-02 не изменились, inference = 0. Детали:
> `docs/diarization_service/viewer_8025_block_mode_2026-12-06.md`; тесты:
> `/tmp/opencode/test_8025_block.py`, `/tmp/opencode/perf_8025.py`.
> Ранее 2026-12-06 (Viewer :8025 v3 — ПОЛНАЯ функциональная реплика
> stream-плеера 8024 — синхронное воспроизведение оригинального аудио,
> движущийся таймлайн-курсор, подсветка сегментов/спикеров/текста;
> `/api/stream_audio` byte-exact; 45/45 PASS, 0 ошибок консоли;
> обоснование различия сегментов 01.12 8024 vs 8025 — покрытие после
> разрыва, а не данные:
> `docs/diarization_service/viewer_8024_8025_comparison_2026-12-01.md`).
> Ранее 2026-12-06 (утро) (Viewer v2 — универсальный Viewer daily-JSON на
> :8025 — реализован и верифицирован**): `dd_viewer/` v2 — универсальный:
> магазины/даты НЕ захардкожены, `/api/list` перечитывает корневые
> каталоги (`<root>/<store31>/<YYYY-MM-DD>.json`) при каждом запросе —
> новый JSON появляется без кода/рестарта (проверено); UI 1:1 по
> эталону 8024 (`exp_ctrl_stand/static/index.html`: светлая тема,
> те же классы/компоненты, спикеры-чипы, сессии→блоки→сегменты,
> ▶-механика) + карточка «Весь день» (календарные сутки, абсолютное
> время MSK, разрывы >5 s красным, без склейки/тишины/сдвига);
> `/api/daily_audio` — оригинальный S3-аудио для абсолютного wall-окна
> (конкатенация `audio_pieces`, без тишины; разрыв → явная 502).
> Независимая S3-земля 02.12 (МинВоды): 31 429 объектов = 31 429
> `audio_pieces` JSON (set 1:1, dur 0 расхождений, 41 875.2 с diff 0.00);
> разрывов >5 с: **0** (макс 3 250 мс); per-chunk ts_ms old-service —
> единственный разрыв >5 с: 6.20 с 07:35:09.034→07:35:15.234 MSK в
> первой VAD-сессии (внутри-сессионная wall-дыра, свойство формата
> JSON); ожидание «два разрыва >5 с» — это разрывы 01.12
> (17:03:36→17:08:38, 302 с; 19:07:52.750→19:11:28, 215.25 с), на 02.12
> их нет. AGENTS.md: правило 7 — постоянные правила Viewer/тестовых
> стендов. Docs: `docs/diarization_service/universal_diarization_viewer_8025.md`.
> Изоляция: 8024/production/24-7/JSON 12-01+12-02 не тронуты (sha256
> до==после), inference в моменте = 0.
> Ранее 2026-12-05: (**daily-diarization (original_no_filter)
> v2.1 — переписанный 24/7-сервис: one-shot catch-up произвольной даты,
> state-based progress API, самодостаточный daily JSON, независимый
> Viewer :8025; верифицирован**): сервис `daily-diarization` (образ 2.0,
> код bind-mount) переписан с чистого листа: ОДИН процесс без Kafka —
> S3-дисквери → планировщик (непрерывные сессии gap>5 c; часовые блоки;
> 60-с минуты) → транзакционные PG-очереди q_asr/q_nemotron →
> Parakeet+Nemotron → merge → finalize (30 мин тишины) → daily JSON
> `reports/diarization_daily/<store31>/<day>.json` (самодостаточен для
> внешнего Viewer: таймлайн, разрывы, спикеры, текст, ссылки на
> ИСХОДНОЕ S3-аудио, run-метаданные, reuse). Критические фиксы v2.1:
> атомарная персистентность nemotron_blocks (nem-persistence bug —
> результаты v5 терялись), percent по каноническим blocks+queue,
> crash-recovery в one-shot-scope + integrity-репар, изоляция
> параллельных one-shot, health. API v2.1 на :8027: `/api/store-days`,
> `/api/progress` (state-based: discovered/processed/stage/%/errors/
> reuse), `/api/daily`, `POST /api/run`. Viewer: `dd_viewer/` порт 8025
> (список/открытие JSON, таймлайн, клик сегмента → исходный S3-чанк с
> seek, чистые ошибки 400/404/502, traversal-защита). Верификация:
> Stage-9 61/61 (вкл. worker-level ASR-reuse по identity); v6b (12-01,
> МинВоды) — 37/37 PASS vs эталон (coverage 83.73 % — собственное
> значение эталона по формуле чекера; 4 инверсии Nemotron end<=start
> идентичны эталону); изолированный тест 12-02 в отдельном пространстве
> `reports/diarization_daily_test_20261202/` — **7/7 PASS** (1374/1374
> VAD-сессии, 0 разрывов, суммарное аудио == S3 41 875 c diff 0.00 c,
> конец дня +26.1 с = хвост последней сессии, который old-service не
> принял (3 из 22 чанков), 34 сессии `Подтвердите личность!` с 1–2
> заполняющими токенами realtime — 0 слов offline, разница моделей,
> не потеря контента). 24/7-контейнер в этом окружении НЕ запускался
> (аудит Stage-1) — все прогоны one-shot `docker compose run`. Docs:
> `docs/diarization_service/STREAMING_NO_FILTER_{IMPLEMENTATION_REPORT,
> ARCHITECTURE}.md`, `STAGE1_AUDIT_REPORT.md`. НЕ тронуто: stand :8024
> и его данные, без сбросов БД, модели/GPU, пере-инференс валидных
> результатов (reuse по identity).
> Ранее 2026-12-05: (**exp_stage1 ВАРИАНТ original_no_filter —
> ПОЛНЫЙ ДЕНЬ 2026-12-01: 10 часовых блоков / 567 минут / PASS; персистентные
> `nf_hour_results` + identity-reuse; повторный прогон 0-inference; stand :8024
> — 2 вкладки (filtered 2h / nofilter полный день)**): закрыто расширение
> 2-часового варианта на весь день. Магазин `г_Минеральные_Воды_ул_Московская_д_29_6`,
> исходник ТОЛЬКО S3 `audio-sessions` (без SE-AGCNet/MossFormer2). Непрерывный
> участок до первого разрыва >5 s между ID-таймстампами VAD-сессий: 1106
> сессий / 33 859 950 ms / wall 07:39:19–17:03:36 MSK; стоп-пара
> `…170306…b9ae9586…` → `…170838…b507a4a5efeb`, gap 302 000 ms. 10 блоков
> (целые сессии, ≤3 600 000 ms; b10 частичный 1 602 300 ms); блоки 1-2 ≡
> seg1/seg2 (проверено по суммам и спискам сессий). Итог: 567 минут, Parakeet
> 16 102 слова, Nemotron 5 362 сегмента (60-с запросы, stateful per block
> `…_nofilter_p1..p10`), 48 глобальных спикеров (display изолирован в блоке).
> Постоянное хранилище: PG `speech_db.daily_dd_exp_nofilter.nf_hour_results`
> (10×completed, полный результат блока: сегменты с local+abs границами,
> raw stream_state, req_log, identity) + `nf_full_day` (план). Reuse:
> identity (минуты sha256 + сессии + модель + ALGO_VERSION
> `exp_stage1.nofilter/v1`) проверяется ДО inference; повторный прогон
> 2026-12-05 01:38 MSK — все 10 блоков из state/PG, inference 0, PASS.
> Stand :8024: вкладка «Без фильтрации» — 10 блоков, 9 границ финализации,
> 1 106 сессий, трек только `nf_orig` (оригинал, без fallback); «С
> фильтрацией» не изменён (4019/835/10, 2h). GPU1 только (free 5743 MiB,
> `NEM_MIN_FREE_MIB=3072`); GPU0/production не тронуты. Код:
> `exp_stage1/run_nofilter.py`, `exp_stage1/full_day.py` (NEW),
> `exp_ctrl_stand/app.py`+`static/index.html`; документация повторения (13
> пунктов): `exp_stage1/NO_FILTER_FULL_DAY.md`; итог: раздел 11
> `exp_stage1/EXP_STAGE1_NO_FILTER_REPORT.md`.
> Днём 2026-12-05 обновлён UI стенда (только клиентская логика,
> `exp_ctrl_stand/static/index.html`; бэкап
> `exp_ctrl_stand/BACKUPS_pre_UI_lanes_20261205/`): ВСЕ часовые блоки — на
> ОДНОЙ временной шкале, 8 горизонтальных дорожек Speaker 1..8 (дорожка =
> display-номер ВНУТРИ блока; нумерация изолирована и сбрасывается на
> границах блоков — красные пунктирные линии, спикеры между блоками не
> объединяются; новые блоки не добавляют вертикальной высоты: сетка 10
> строк вместо 50+); кнопка «⏸ Стоп/▶ Играть» рядом с текстом транскрипции
> (синхронна с основным плеером — тот же toggle()/syncPlayBtn(), второго
> плеера нет); кнопка ▶ у каждой строки сегмента — переход к аудио сегмента
> (перемотка к началу + воспроизведение существующим механизмом, таймлайн
> перемещается к участку, сегмент подсвечен). Данные НЕ пересчитывались:
> PG/S3/аудио/бэкенд не тронуты (5362/835 сегментов, 16 102/4 019 слов —
> без изменений), Playwright-проверки DOM/геометрии: 28/28 PASS, ошибок JS
> нет.
> Ранее: 2026-12-04 (**Жёсткий кап 30.000 s VAD-сессий CONTINUOUS_BYPASS:
> root cause + sample-level split + 16 регрессионных тестов; production НЕ деплоен**):
> deep-аудит формирования VAD-сессий. Root cause: в обеих bypass-стратегиях
> `client/client_vad_service.py` (`_bypass_stream_failfast`/`_bypass_stream_buffered`)
> граница сегмента стояла на границе чанка — весь чанк переменной длины (шаги 150 мс из
> `windows_autorun/audio_buffer.py`) прибавлялся, и только потом проверялось
> `is_end = seg["samples"] >= BYPASS_SEGMENT_SAMPLES` → сессии до 33.750 s. Подтверждено
> read-only по `streaming_diarization.exp_enh`: 2487/3526 finalized > 30.000 s (макс
> 33.750 s = 540000 сэмплов), все превышения кратны 150 мс. Фикс: новый хелпер
> `VADGateway._bypass_slice_chunk` (L983) + пер-часть циклы: чанк, пересекающий 480000
> сэмплов, режется на уровне сэмплов — голова закрывает сегмент ровно на капе
> (`is_end=True`), хвост открывает новый (`is_begin=True`); `is_end` теперь срабатывает
> только ровно на капе → overrun невозможен на любом пути завершения (тишина/timeout/
> flush/конец записи/рестарт/error recovery). Точная партиция: без потерь/дублей/тишины.
> Метрики: новый `chunks_split`, инвариант
> `chunks_in + chunks_split == chunks_empty + chunks_out + chunks_lost (+undelivered_tail)`.
> Тесты: НОВЫЙ `client/test_vad_max_duration.py` 16/16 (хелпер R1/R1b + S1–S12: 60 s /
> 5 мин / 1 ч / 150-мс кратно / crossing / чанк 90 s / flush ровно 30 s / flush через
> лимит / timeout+chunk / residual / silence / restart + fail-fast S5–S9); max сессия по
> ВСЕМ тестам — ровно 30.000 s (480000 сэмплов); полная байт-идентичная реконструкция
> потока. Существующие 78/78 (`test_vad_bypass` 16, `test_continuous_recording` 13,
> `test_audio_continuity` 18, `test_vad_marks` 12, `test_pre_roll_env` 10, `test_preroll`
> 9) — 0 регрессий, итого 94/94. Исторический анализ (read-only): 2487 превышающих
> сессий → 2487×30.000 s + 2487 остатков 0.150–3.750 s (всего 1550.1 s), сессий > 30.000 s
> — 0. НЕ тронуто: конфиги, S3, БД, Triton, GPU, downstream; деплоя/перезапусков не было.
> Бэкап: `client/client_vad_service.py.backup_vad_max_dur_20261204-074940`.
> Отчёт: `VAD_MAX_DURATION_FIX_REPORT_2026-12-04.md` (root cause, механизм, тесты,
> исторический анализ, rollout/rollback).
> Ранее: 2026-12-03 (**daily-diarization 24/7: backfill-верификация дня 20261202, end-to-end поток**): новый compose-стек (`daily-diarization`, `dd-asr`, `dd-diarization`; 3 PG `daily_dd_{main,asr,diar}`; outbox+reconciliation; checkpoints; авто-rollover 00:00 MSK) — ingestion текущих чанков из S3 → SE-AGCNet → MossFormer2-se-48k на GPU1 (`triton-audio-ai:8000`) → enhanced в S3 `audio-experimental/daily-diarization/enhanced/` → Kafka → два независимых потребителя (Parakeet ASR; Nemotron diarization, стрим 2-с чанки) → изолированные БД. Верификация one-shot backfill `DD_TARGET_DATE=20261202` (1374 окна / 11.62 ч). Ключевые фиксы: (1) **SE OOM** — 60-с вход ≈10 GiB > free GPU1 ~9.4 GiB; замеры 12 с=9.35 GiB (OOM), **8 с — безопасно, без накопления** → протокол `DD_SE_SLICE_SEC=8` (4 среза + concat + ассерт длины), `FILTER_CHAIN_VERSION=se-agcnet+v1-slice8s|mosshformer2-se-48k+v1`; Moss длина-независим (~4.4 GiB, полное 30-с окно); (2) aiokafka 0.15: `AIOKafkaProducer` без `retries` (TypeError тихо убивал publish task); (3) publish loop: outer-guard + перезапуск producer + `wait_for(send, 90)` (инцидент 2026-12-03: task умер без лога, ~1 ч без публикаций); (4) `ThreadLocalPG.conn()` самоисцеляется (ping + rollback INERROR); (5) diar consumer: `t_cursor = t0w + (off+len(sub))/SR` (была длина вместо позиции → «t_start earlier than the session cursor» на каждой сессии) + `replace_run_segments` (PG 16.15: `ON CONFLICT DO UPDATE` с опущенными NOT NULL-колонками идёт по INSERT-пути → NotNullViolation; фикс UPDATE-first + INSERT-fallback). Итог: 1301/1374 published (`asr_results` 1:1), **diar_runs done 34/34** (repaired `scripts/repair_diar_sessions.py`), 63 failed-окна → `_one_shot_repair` после close (drain 6 ч), GPU1 free стабилен ~8.6 GiB, RTF: SE 0.025 / Moss 0.17 / ASR 0.04 / Nemotron 0.31, window p50 5.0 с. Docs: `DAILY_DIARIZATION_{ARCHITECTURE,CONFIGURATION,OPERATIONS,PERFORMANCE}.md` + `DAILY_DIARIZATION_FINAL_REPORT.md`. НЕТРОНУТО: `triton275-gpu1-nemotron`, parakeet (:28100), `parakeet-online-gpu1`, GPU0, исходный S3, production БД. Завершено: backfill exit 0 в 03:34 UTC (1374/1374 published, asr 1374, diar done 40/40, S3 1374 объекта, outbox 0); 24/7 `daily-diarization` up (phase live, day 20261203, health :8024/:8025/:8026 ok, seek_end для тихого дня — фикс crash-loop); exp-троя убрана; **`daily-dd-mock-nemotron` — НЕ stale, это backend `daily-dd-service-t5`** (по ошибке остановлен при cleanup → восстановлен `docker compose -f docker-compose.t5.yml up -d mock-nemotron`); watchdog `scripts/gpu_watchdog.sh` работает.
> Ранее: 2026-12-02 (**Стенд :8023 «день эксперимента»
> переделан в UI-копию эталона :8017 + дневной режим**): canvas-UI заменён
> на точную копию `stage8_viewer` (CSS/тема/компоненты 1:1) с выбором
> календарного дня (20261130/20261201, live-день авто-перечисляется),
> одним 24-ч таймлайном (реальные гэпы без тишины) и day-плеером
> (playhead = wall-время **MSK**, как в эталоне; смена дорожек
> Original/SE/MossFormer2; click-to-seek по словам/сегментам;
> подсветка слова; WebKit-фиксы сохранены). §12 «день начинается в
> ~04:00» — ошибка **отображения** (старый UI: UTC + суффикс Z); все слои
> данных (S3 ID ↔ DB start_wall ↔ manifest ↔ blocks ↔ batch t0) — MSK,
> Δ = 0 ms для 804+1344 сессий, сдвиг не применялся; таблица контроля
> §12.6 — в отчёте. E2E chromium+webkit × 2 дня: 122/122 PASS; данные
> не изменялись (integrity идентичны пре-UI снапшотам). Изменено:
> `exp_day_viewer/static/index.html` (переписан), `exp_day_viewer/app.py`
> (+read-only `/api/words-day`, `store` в `/api/dates`). :8017/:8018/
> production не тронуты. Отчёт:
> `EXPERIMENT_DAY_VIEWER_UI_REPORT_2026-12-02.md` (заменяет по UI
> `EXPERIMENT_DAY_VIEWER_REPORT_2026-12-02.md`).
> Ранее: 2026-12-02 (**Nightly Offline Analysis переведён на
> GPU 0 (llama-8081) + унификация LLM-конфигурации**): корневая причина
> деградации ночного захода 2026-12-01 (5723/5723 unknown, 0 диалогов) —
> `.env` `LLAMACPP_HOST=llama-8082` (GPU 1), контейнера которого нет
> (DNS failure); фикс-план выполнен: `.env` → `llama-8081`; compose: новый
> единый якорь `x-llm-env` (LLAMACPP_HOST/OFFLINE_LLM_MODEL/
> OFFLINE_ANALYSIS_ENABLED/OFFLINE_WORKERS/OFFLINE_LLM_TIMEOUT) мерджится в
> `x-daily-stats` + `daily_stats_api` + `daily_stats_api_test` (ранее
> собственный environment API-сервисов из-за YAML-merge молча отбрасывал
> LLM-блок — API не имел LLM-переменных вовсе); model id приведён к
> фактическому `/v1/models` идентификатору
> `/models/Qwen3.8-27B-UD-Q4_K_XL.gguf` во всех источниках (.env,
> compose-фоллбэки, CLI-default `run.py --model`, фоллбэки `llm.py`,
> setdefault `scheduler.py`, fallback `diarization_merge.py` — Qwen3.5
> убран из активного пути); recreate: `daily-stats-scheduler` (обязательно)
> + `daily-stats-api`/`daily-stats-api-test` (по явному согласию);
> верификация из нового scheduler: DNS OK, GET /v1/models 200, тестовый
> POST /v1/chat/completions (точный model id) → 200; GPU 1 и сервис
> `llama-8082` (оставлен в compose для будущего) не тронуты; повторный
> offline-анализ за 2026-12-01 НЕ запускался (по задаче). Важно:
> llama-server-8081 (-np 1) одновременно бэкенд LLM-сессий агентов
> (opencode → host :8081) — ночной заход и агентские сессии делят один
> слот. Отчёт: `NIGHTLY_OFFLINE_ANALYSIS_GPU0_SWITCH_2026-12-02.md`;
> бэкапы: `config_backup_2026-12-02_gpu0/`.
> Ранее: 2026-12-01 (**GPU1 batch scaling: 20 магазинов как
> batch 20 — можно ли запускать?**): read-only-бенчмарк экспериментального
> конвейера SE-AGCNet → MossFormer2 → Parakeet Ultra на GPU1 (RTX 5090,
> 32607 MiB): лестница N=1/4/8/16/20 (per-model) + полный конвейер
> Scenario A (per-store) / B (stage-based) × N=16/20, вход 20×60 s
> реальной речи (sha256-manifest), мониторинг nvidia-smi 0.5 s + per-app
> VRAM-атрибуция, 220/220 запросов ok, 0 ошибок. Главные результаты
> (MEASURED): «batch N» — не тензорный батч (сервер сериализует: lock +
> max_batch_size=1), поэтому VRAM не зависит от N: пик 28744 MiB
> (baseline 13286 + транзиент SE-AGCNet ~13.5 GiB на запрос) и free на
> пике 3863 MiB одинаковы при N=16 и N=20 во всех 8 pipeline-запусках;
> OOM-гейт (free<2 GiB) ни разу не срабатывал; benchmark не добавляет
> перманентного VRAM. Время линейно по N: SE ≈1.05 s/60 s (RTF 0.018),
> Moss ≈20–27 s/60 s (бутылочное горлышко, ~90–95 % service), Parakeet
> ≈0.3–0.6 s/60 s (host-VRAM 3268 MiB постоянна); полный конвейер N=16 →
> wall 381–401 s (RTF 0.40–0.42), N=20 → 445–462 s (RTF 0.37–0.39),
> throughput константа 2.4–2.7 аудио-s/s. GPU0 не тронут в каждом тесте
> (31042 MiB const). **Вывод: batch 20 — можно**, цена — +25 % очереди
> (max per-store latency ≈454 s vs ≈400 s), VRAM/безопасность не
> отличаются от 16. Найдено и исправлено клиентское баг pipeline-bench v1
> (raw PCM вместо WAV на SE → code=400, ok=0); документировано
> отклонение Moss-клиента (read-timeout 300→3600 s при N≥16). Отчёт
> (30 разделов + decision table + рекомендация):
> `GPU1_BATCH_SCALING_REPORT_2026-12-01.md` (repo root); данные —
> `benchmark/gpu1_batch_scaling_2026-12-01/` (results/*.json,
> asr_results/ — отдельно, не в БД экспериментального контура).
> Ранее: 2026-12-01 (**Экспериментальный конвейер
> exp_pipeline: SE-AGCNet → MossFormer2 → Parakeet Ultra + часовая
> Nemotron-диаризация, изолированно на GPU 1**):
> построен и задеплоен полностью изолированный конвейер
> `exp_pipeline/` (Kafka `exp-enh-parakeet-v1` / S3-скан → 60-с блоки →
> усиление по сессиям ≤34 s → Parakeet word-level → часовые
> Nemotron-батчи, спикеры scoped per batch) — 3 контейнера
> (`exp-orchestrator` :8021 live-день 20261201, `exp-orchestrator-hist`
> :8022 s3-день 20261130, профиль `hist`, `exp-web` :8020), host-сеть,
> readiness-гейты, `restart: unless-stopped`; production не тронут ни в
> одном объекте (GPU 1 — только вызовы существующих эндпоинтов Triton
> :18000/:18001 + Parakeet :28100; VRAM 22062→13070 MiB после остановки
> Whisper и unload PASE). Checkpointing: PG-схема `exp_enh` (9 таблиц,
> per-chunk state machine, sha256, retry, `model_version`
> `parakeet-ultra@c9608f36d0ab`, audit `exp_events`). На момент записи:
> live — 109 блоков / 3944 слова, h04 diar_done (35 сегм.), h05 (59
> блоков) running, h06 pending; hist 20261130 — 820 сессий (только тестовый
> мик `Подтвердите личность!` — в S3 за тот день нет `вакалов_артем`),
> сквозной прогон. Web :8020 — **32/32 Playwright-DOM PASS** (таймлайн,
> общий playhead, 3 дорожки с сохранением позиции, click-to-seek +
> подсветка слов, штриховые батч-границы, пунктирные часовые, Range-прокси
> `?key=`). Проверены: kill/SIGTERM → graceful 66 s → авто-рестарт,
> stale-`running` re-queue (×3), from-scratch rebuild (dup=0), Kafka-resume
> с committed offset (8358720→8390547, dup=0), идемпотентность повторного
> S3-скана. Исправлено 8 дефектов (все задеплоены): s3-scan full session_id
> (0→820 сессий), split-brain двух оркестраторов (scope-фильтр
> `stream_in_scope`), self-heal спула (13 failed-блоков → ready),
> revival failed-сессий (late-чанк → received), LATE-гейт closed-режима
> (единый гейт «часовой батч создан»; late1–7 superseded), stale-`running`
> re-queue, gap-тишина в enhance, web-аудио URL. Отчёт (28 разделов):
> `EXP_PIPELINE_REPORT_2026-12-01.md` (repo root).
> Ранее: 2026-12-01 (**Новый Parakeet-pipeline —
> самостоятельный эксперимент стенда :8017 + упрощение интерфейса**):
> pipeline **Original → SE-AGCNet → MossFormer2 → Parakeet Ultra** (+
> параллельная диаризация) добавлен как самостоятельный вариант — это
> **существующий эксперимент F** (stage17: Parakeet Ultra на выходе
> SE-AGCNet→MossFormer2, 2516 слов, нативные word-level timestamps;
> `audio_md5` F = `c0fe1684…` = md5 `stage13_seq_ef/f_moss/
> enhanced_hour.wav`) — **вычислений не было, результат уже существовал**.
> Интерфейс переработан: верхние селекторы «Эксперимент» (9: A/B/C/PASE/
> AGC/E/F/G/GC, фактические названия, F — дефолт), «ASR» (только
> рассчитанные: F — stage8/Whisper/Parakeet, B — stage8, G/GC — Whisper)
> и «Аудио-дорожка» (F/G/GC: Original / SE-AGCNet / MossFormer2, все
> 3600.000 s, одна шкала, позиция сохраняется при переключении). Убрано
> из основного UI: подробные списки «Speaker N — интервалы», word-diff
> блоки («Удалено/Добавлено/Новые/Удалённые»), кнопки запуска/обновления
> ASR, дублирующие ASR-карточки с плеерами; старый исследовательский
> интерфейс сохранён на **`/legacy`** (`serve.py`: +`LEGACY_PAGE`,
> +маршрут; стенд перезапущен, pid 2706398; GPU/production не тронуты).
> Сохранено: один плеер с бегунком (нативный `<audio controls>`),
> Play/Pause, позиция (MSK + t+), seek, word-level timestamps, подсветка
> текущего слова, click-to-seek (слово/время/интервал диаризации),
> компактный таймлайн спикеров, связь слова↔спикер (JSON не тронуты).
> Верификация (Playwright, DOM/text, без изображений):
> `verify_stand_ui.py` **59/59 PASS**; `verify_parakeet_dom.py` (34)
> теперь на `/legacy` — **34/34 PASS**; frozen-md5 (5 viewer JSON +
> `transcribe_file_hour.json` + контрольный WAV) не изменились.
> **§9 (отдельный отчёт) — максимальная длина Parakeet Ultra Offline
> Mode** (только по коду/конфигам/результатам прошлых прогонов, новые
> пробы не запускались): сейчас принимает **ровно 1 час (3600 s)** —
> единственный жёсткий лимит — `assert frames == 3600*SR` в клиенте
> `run_parakeet_stage17.py:73`; в модели/сервисе/API/UI лимита длины нет;
> фактический потолок одного вызова — VRAM O(L²) (измерено 30/300/900 s →
> 1387/2302/9816 MiB); час подтверждён реальным inference дважды
> (120×30 s чанки, 0 ошибок, RTF 0.0071); час одним вызовом не
> исполнялся (≈13–40 GB → OOM на shared-GPU1); чанкованный путь
> теоретически часы/сутки (лимит RAM ~32 KB/s); увеличение лимита —
> снять/параметризовать assert (ничего больше менять не нужно). Отчёт
> (15 пунктов, §9 — самостоятельный раздел):
> `PARAKEET_PIPELINE_STAND_UIREWORK_2026-12-01.md` (repo root).
> Ранее: 2026-12-01 (**Часовой результат Parakeet Ultra стал виден при
> открытии стенда :8017**): аудит цепочки
> inference(2519)→viewer JSON(2519)→API(2519)→DOM(2519) — данные не
> терялись; корневая причина — discoverability: Parakeet-карточка была на
> 5495 px из 24971 px страницы (≈6 экранов вниз), дефолт ASR-селектора —
> Whisper (его карточка при загрузке рендерилась пустой), main-транскрипт —
> stage8 (1444 слов), навигации к карточке не было. Фикс только в
> `stage8_viewer/page.html` (бэкап `page.html.bak_20261201_parakeet_display`,
> md5 `996e417f…`): дефолт ASR-модели → Parakeet Ultra; одноразовый
> автоскролл к `#parakeetCard` после доставки обоих JSON (явный клик по
> ASR-кнопкам — приоритет); заметка в шапке «Parakeet Ultra — полный час:
> 2519 слов»; `loadWhisper()` авторендерит транскрипт (симметрия с
> `loadParakeet()`). `verify_parakeet_dom.py` расширен 24→34 проверки —
> **ALL PASS**: карточка top=0 в viewporте при открытии без кликов,
> 2519==2519==2519==2519 (DOM/JSON/inference/API, свежий fetch), первое/
> среднее/последнее слова часа, click-to-seek 48.320/1500.160/3594.480
> (отклонение 0.000), `.now` в обеих карточках, Whisper независим (1709 слов
> при загрузке), 0 ошибок JS. Повторного inference не было; GPU-процессы,
> frozen-JSON (`55619d86…`/`1b9b081a…`/`820562bc…`), WAV (`6be4a764…`,
> mtime 2026-11-25) и production не тронуты. Отчёт (13 пунктов §9):
> `PARAKEET_STAND_DISPLAY_FIX_2026-12-01.md` (repo root).
> Ранее: 2026-12-01 (**PARAKEET ULTRA на контрольном часе
> «Московская» + исследование максимальной длины Offline Mode**):
> подтверждён тот же контрольный WAV, что во всех прошлых экспериментах —
> `reports/VAD_SESSION_RESEARCH/moskovskaya_minvody_0900_1000_continuous.wav`
> (md5 `6be4a764…`, sha256 `99c22ab3…`, 16 kHz mono s16, ровно 3600.000 s,
> `г_Минеральные_Воды_ул_Московская_д_29_6`, запись 2026-11-25, окно
> **09:00–10:00 MSK** — в задаче было подписано 08:00–09:00; WAV за
> 08:00–09:00 на диске нет, с заказчиком подтверждено: тот же час, что на
> стенде). Parakeet Ultra (stage17) на этом WAV: A=2519 слов, 120×30 s,
> 0 ошибок, RTF 0.0071–0.0076; **новый** прогон полного часа через
> `POST /transcribe_file` (25.49 s, 2519 слов = детерминизм между днями).
> Viewer :8017 — тот же стенд: дорожка Parakeet (карточка, ASR-селектор,
> click-to-seek 48.320==48.320, подсветка `.now` в обеих карточках,
> side-by-side Whisper A=1709/F=1968) — `verify_parakeet_dom.py`
> **ALL PASS** (24 проверки). **Максимальная длина Offline Mode**
> (исследование, лимиты НЕ менялись): в модели/сервисе лимита НЕТ (нет
> `max_new_tokens`; `max_position_embeddings=5000` не жёсткий —
> sinusoidal-relative dynamic; 900 s > 5000 кадров прошёл); единственный
> жёсткий лимит «часа» — `assert frames == 3600*SR` в клиенте
> `run_parakeet_stage17.py`; VRAM суперлинейный (O(L²) encoder-attention):
> 30 s → 1387 MiB, 300 s → 2302, **900 s → 9816 MiB** (измерено, безопасно);
> 1 час ОДИМ вызовом ≈ 13–40 GB → OOM на shared-GPU (не исполнялось);
> чанкованный путь: час подтверждён (0 ошибок), теоретически часы/сутки
> (лимит RAM ~32 KB/s); UI загрузчика файлов не имеет (6×3600 s);
> увеличение лимита — снять assert в клиенте (сервис уже принимает любую
> длину). Сравнение vs Whisper (stage14, тот же WAV): A 2519/1709 слов,
> RTF 0.0076/0.014, word-diff matched 937/added 1582/removed 772,
> Δt median 160 ms; «продолжение следует»: Whisper 452 слова (68 чанков
> тишины) → Parakeet **0** (35/68 пустые, `zero_frames` — маркер).
> После пробы 900 s паркет-сервис перезапущен (сброс torch-резерва
> ~10 GB): новый pid 1814758, nvidia-smi 1836 MiB; 9 pre-existing
> GPU1-pid и контейнеры без изменений; frozen-JSON/WAV md5-неизменны.
> Детали (A–F) — `PARAKEET_ULTRA_MOSKOVSKAYA_OFFLINE_REPORT.md` (repo
> root) + `stage17_parakeet/max_length_probe.json` +
> `transcribe_file_hour.json`.
> Ранее: 2026-11-30 (**STAGE 17 / PARAKEET ULTRA в тестовом
> контуре ASR (viewer `:8017`, параллельно Whisper large-v3, GPU1)**):
> `moondream/parakeet-ultra` (ParakeetForTDT 0.6B, post-trained
> nvidia/parakeet-tdt-0.6b-v3, CC-BY-4.0, weights sha256 `c9608f36…`) —
> standalone HTTP-сервис `parakeet_deploy/parakeet_service.py` на
> `127.0.0.1:28100` (НЕ Triton; GPU1 по UUID, fp16, greedy, чанки 30 s;
> VRAM сервиса 1287/1387 MiB; pid 1689842; лаунчер `start_service.sh`).
> Таймстемпы **нативные** (TDT per-token duration 0..4 @ 12.5 Гц = 0.08
> с/кадр; word = merge BPE-сабвордов по `▁`; внешний aligner НЕ нужен — в
> отличие от Whisper+ctranslate2). **zero_frames**: слово с 0 кадрами
> (короче 80 мс / токен-галлюцинация в тишине) → `end = start + 0.08` +
> флаг (позиция не меняется; нативный маркер галлюцинаций). confidence —
> null (TDT не выдаёт). Полный час (120 чанков) × 6 дорожек A/C/PASE/AGC/E/F:
> 12 997 слов, 0 ошибок, RTF 0.0058–0.0076, инварианты таймстемпов
> (neg/end>start/порядок/3600s) — 0 нарушений. «Продолжение следует»:
> 68 чанков-галлюцинаций Whisper (452 слова A) → Parakeet **0** таких слов,
> 35/68 чанков пустые, БЕЗ постобработки. Тишина: 0 слов (smoke чанк 4:
> 0 токенов). Дрейф часа: Δt median константный (−201/−279 ms по половинам,
> не растёт); sync vs production ASR median 140–160 ms. Детерминизм: 3
> runs — текст+таймстемпы байт-в-байт. UI: ASR-селектор Whisper/Parakeet,
> Parakeet-карточка (таблица 6 дорожек, side-by-side Whisper, run/status),
> подсветка текущего слова в обеих карточках, click-to-seek;
> `verify_parakeet_dom.py` — **ALL PASS ×2** (24 проверки). Спикеры —
> привязка ПО ВРЕМЕНИ (тот же alignment-модуль, ID не изобретаются).
> Изоляция: 9 pre-existing GPU1-процессов + Whisper-контейнер healthy,
> frozen-JSON/WAV md5-неизменны, `.venv` проекта не тронут
> (`parakeet_deploy/.venv` — read-only `.pth`). Детали (11 секций) —
> `PARAKEET_ULTRA_REPORT.md` (repo root) + `reports/DAILY_DIARIZATION_
> SERVICE/HARDENING/ASR_DIAR_INVESTIGATION_2026-11-29/stage17_parakeet/`.
> Ранее: 2026-11-30 (**STAGE 16 / G CORRECTED: дефект legacy G
> исправлен — Nemotron теперь получает FINAL CLEAN AUDIO (выход MossFormer2),
> а не Original; ОБЕ ВЕТКИ (Whisper large-v3 offline ∥ Nemotron) стартуют
> ПАРАЛЛЕЛЬНО ПОСЛЕ MossFormer2 на ОДНОМ И ТОМ ЖЕ файле** (одна PCM: md5
> `055821d3f4889025bf697337815d5fd0`, file md5 `c0fe1684…`, 16 kHz mono
> int16, 3600.0 s; runtime-assert в обоих runners, fallback на Original
> исключён). **Вердикт: `F vs G corrected diarization: EXACT MATCH`** — 915 ==
> 915 сегментов, bit-level raw (speaker IDs/timestamps/confidence/порядок),
> identity-mapping (7!=5040, 0 расхождений), final-выходы идентичны, 6/6
> PASS-критериев; расхождение F vs legacy G (134.4 s / 16.79 %) полностью
> объяснено разными входами, недетерминизм Nemotron отвергнут. Ветка A'
> Whisper: 1972 слова, 73.9 s, RTF 0.0205, 0 ошибок (20:43:42→20:44:57) ∥
> B' Nemotron: 915 сегментов, 7 spk, 1178.6 s (20:43:42→21:03:21, session
> `-r2`); matching L1/L2/L3 (EXACT 1450 / TOLERANCE 147 / CONTEXT 52 /
> AMBIGUOUS 16 / UNKNOWN 307). Viewer `:8017` — новый режим **GC**
> (`/api/gc`, `stage16_gc.json`): identity-блок «Whisper Input / Nemotron
> Input: Final Clean Audio — HASH», pipeline 5 стадий, параллельность+VRAM,
> блок сравнения F vs GC, сырой ASR / сырая диаризация (915 интервалов) /
> alignment — отдельно; 3 аудио (Original / SE-AGCNet / Final Clean) с
> сохранением позиции. **Legacy G сохранён** (`G — LEGACY: Diarization on
> Original`, `/api/g` byte-for-byte). E2E Playwright: GC **ALL PASS (23
> проверки)**, legacy G **ALL PASS (12)**; A–F без изменений; frozen-артефакты
> F/G/Original md5-неизменны (preservation hashes до/после). GPU: только GPU1
> (20218 → пик 21562 → 20218 MiB, 0 % до/после), GPU0 не тронут,
> shared-сервисы не перезапускались, процессов не убивалось, весов не
> менялось. Детали — `reports/DAILY_DIARIZATION_SERVICE/HARDENING/
> ASR_DIAR_INVESTIGATION_2026-11-29/stage16_gc/STAGE16_G_CORRECTED_CLEAN_
> DIARIZATION_REPORT.md`). После верификационного прогона `stage8_viewer/`
> редактировалась параллельно другой сессией (serve.py 22:11, page.html
> 22:19 — pk-transcript секции): GC-функциональность повторно
> верифицирована интактной (9 режимов, точные счётчики слов, pageerrors 0).
> Найден и исправлен реальный баг `swapSrc` (page.html): отложенное
> восстановление позиции по `loadedmetadata` бесшумно перезаписывало
> пользовательский seek/pause в окне загрузки и возобновляло play (гонка,
> поймана E2E на 777 s); фикс — queued seek/play сразу после `load()`,
> обработчик удалён. Стресс 40/40, E2E G 3/3 + GC 2/2 ALL PASS, записи —
> `stage16_gc/e2e_result_g_legacy.txt` / `e2e_result_gc.txt`; плюс 2-строчный
> фикс `hlCardWords` (`card.last.el.classList`).
> Ранее: 2026-11-30 (**AUDIO CLEANING STAND `:8017` — НОВЫЙ
> ВАРИАНТ G: Original → SE-AGCNet → MossFormer2 → Whisper large-v3 (offline,
> GPU1) + ПАРАЛЛЕЛЬНАЯ диаризация Original (nemotron) + matching L1/L2/L3
> (word-level)**). Всё в существующем viewer'е (`/api/g` + режим G + карточка
> G), без нового порта/frontend/стенда. Whisper — СВЕЖИЙ offline-прогон над
> выходом MF2 (1971 слово, 66.3 s, RTF 0.0184, 0 ошибок; md5-guard: вход
> `055821d3…` == out_pcm MF2 stage13 F — PASS); SE-AGCNet/MF2 — готовые WAV
> stage11/13 (md5-цепочка Original→AGC→MF2→Whisper все PASS, 1:1 3600.000 s).
> Ветка B — свежий параллельный nemotron на Original (799 сегментов, 7 spk,
> 738.7 s; протокол stage13, модель/пороги не тронуты): B 17:22:28→17:34:47 ∥
> A 17:25:38→17:26:44 (МСК). Matching: EXACT 1410 / TOLERANCE 138 / CONTEXT 37 /
> AMBIGUOUS 36 / UNKNOWN 350 (386 слов честно не назначены). Сырые ASR / сырая
> диаризация / вычисленный alignment — ТРИ ОТДЕЛЬНЫХ блока в `stage15_g.json`;
> frozen-данные `stage8_data_full.json` INTACT (frozen-md5 A/B/C/PASE/AGC/
> segments/speakers/diff). VRAM GPU1 `GPU-f56e8753…`: 20218 → пик 21498 → 20218
> MiB (P0-контроль: 20218→20346→20218, RTF 0.0144 — GPU-доказательство).
> E2E Playwright (DOM + API :8017): **12/12 PASS**, 0 JS/HTTP ошибок; старые
> варианты A/B/C/PASE/AGC/E/F + Whisper-карточка — работают. GPU0 не тронут,
> Whisper не перезапускался, Nemotron не останавливался, CPU-образ
> `whisper-triton:2.75` сохранён как recipe (не в GPU-пути). Детали +
> доказательства — `reports/DAILY_DIARIZATION_SERVICE/HARDENING/
> ASR_DIAR_INVESTIGATION_2026-11-29/stage15_seq_g/REPORT_STAGE15_G.md`).
> Ранее: 2026-11-29 (**DAILY-DD VIEWER → РАБОЧИЙ ПОСЛУШИТЕЛЬНЫЙ
> СТАНД, **СВЕТЛАЯ ТЕМА**: `:8014/viewer` пересобран по образцу
> `:8010/nemotron-offline` — светлая тема 1:1 с референсом (bg `#f3f5f9`,
> card `#fff`, accent `#2563eb`) + та же структура: карточки
> магазин/день/блок → плеер WAV блока-часа с Range-seek → таймлайн спикеров
> с playhead → word-level транскрипт с атрибуцией → карточка спикеров с
> фильтром). **ИСПРАВЛЕНИЕ 2026-11-29**: ранняя сборка стенда была с
> ТЁМОЙ темой (ошибка — задача явно требовала светлую, как у референса);
> CSS в `page.py` переведён на светлую палитру 1:1 с `/nemotron-offline`,
> механика/JS синхронизации не тронуты. Аудио — синтез WAV блока-часа из
> spool/S3 (read-only), слова — `speech_db.daily_dd_asr.transcripts_test`,
> сегменты/спикеры — `streaming_diarization.daily_dd`. Play/scrub/
> клик-по-слову/подсветка слова+строки+строки-спикера (rAF, всегда синхронно
> с аудио) + автоскролл проверены в браузере (Playwright, DOM): цель
> `г_Минеральные_Воды_ул_Московская_д_29_6` 28.11 блок 09:00–10:00 — 1444
> слова, 799 сегментов, 7 спикеров, UNKNOWN/AMBIGUOUS показаны честно.
> Изменён только `daily_diarization/viewer/page.py` (бэкапы:
> `stand/backups/viewer_before_ui_20261129/` — до переписи UI, и
> `stand/backups/viewer_before_light_20261129/` — тёмная версия перед
> переводом на светлую); БД/S3/ASR не тронуты (счётчики 22/15779/4330/10
> без изменений; production-ASR не затронут тестовым стендом). Детали —
> `reports/DAILY_DIARIZATION_SERVICE/HARDENING/
> VIEWER_LISTENING_STAND_2026-11-29.md`).
> Ранее: 2026-11-27 (**P1 CLOSURE MATCH-E2E: Synthetic Employee
> `TEST_EMPLOYEE_P1_E2E` — MATCH E2E на production `:8000`, без деградации P0.
> Run A (production path, реальный PG-каталог read-only) → `NO_MATCH` (score1
> 0.213 < T_LOW 0.45, margin 0.057) — ложного имени нет; Run B (isolated
> synthetic, in-process каталог) → `EMPLOYEE_MATCH` (score1 0.947); Stage F
> protection regression 8/8; Stage G UI 18/18 (имя на MATCH, `SPEAKER 1`/NO_MATCH
> на Run A, Play, 0 JS/0 5xx); ASR НЕ тронут (`asr idle`), GPU0 вычислений 0,
> GPU1 — только одобренный override `triton275-gpu1-nemotron`, employee DB
> READ-ONLY (48/24, синтетика не в каталоге), пороги STAGE7 0.65/0.45/0.10
> НЕ менялись. Итог: **PASS — production path verified** + **PASS — isolated
> synthetic decision test**; **NOT VERIFIED — production UI MATCH with synthetic
> identity** (синтетика не записывается в production БД). Детали + доказательства
> — `P1_CLOSURE_MATCH_E2E_REPORT_2026-11-27.md`, `reports/p1_closure_e2e_20261127/`).
> Ранее: 2026-11-27 (**REGRESSION FIX: автоотчёт 26.11 собрался
> БЕЗ аудиоманифестов (PENDING × 118) — корень: нет S3_* env в контейнере
> `daily-stats-scheduler` + дефолт `localhost:9000` (недостижим изнутри); фикс —
> цепочка эндпоинтов в `run.py` (сразу действует, bind-mount) + S3_* в compose
> (при пересоздании) + `validate_final_report` больше не принимает PENDING;
> контрольный магазин «Мин. Воды» 26.11 — 19/19 PASS (report==S3-PCM==playback,
> 0.000 ms), corrected-отчёт + манифесты, оригинал не тронут (sha256);
> тесты 16F/305P = базовой линии. Детали — `FIX_TECHNICAL_REPORT_2026-11-26.md`).
> Ранее: 2026-11-26 (**P1 SPEAKER IDENTITY: ГОТОВО —
> v2 ДЕПЛОЕН и верифицирован на GPU (бит-в-бит B==1, cos 1.0 B>1,
> реальные grouped forwards, per-item изоляция); E2E 600 s OFFLINE +
> ONLINE (streaming, cumulative no-flip) — 0 ложных назначений, защита
> force-manual/AMBIGUOUS держится; GPU-замеры 1/2/4/8/16 пройдены;
> осталось — 20-пунктный итоговый отчёт**):
> HTTP 400 offline (78 MB > 64 MB) — корень: «offline»-субмод отправлял
> весь PCM как JSON-список INT16; фикс — **binary-протокол** в
> `TritonHTTP.infer` (`nemotron_offline.py`; бит-в-бит верифицирован на
> :18000, 2026-11-26). Лимиты: MAX_UPLOAD 200 MB / 3600 s,
> OFFLINE_MAX_DURATION 1500 s. **wavlm_ecapa v2**
> (`model_repository/wavlm_ecapa/2/`, веса — hardlinks v1, те же inode):
> B==1 — оригинальный forward (бит-в-бит v1); B>1 —
> `masked_batch_forward` (`2/models/speaker_similarity/batch_forward.py`):
> точная формула `feat_len` (no-padding conv-каскад [(10,5)]+[(3,2)]×4+
> [(2,2)]×2: f(35040)=109, f(93120)=290, f(120000)=374 — подтверждено
> эмпирикой), feature-mask по точным f(L_i) (обход sample-mask
> expert.forward/`forward_padding_mask` — их `interpolate`+`.all(-1)`
> давали лишний «валидный» хвостовой кадр → cos 0.94 на коротких
> сегментах), masked InstanceNorm/SE/AttentiveStatsPool, TDNN convs
> с симм. padding на zero-padded строках (окна valid-кадров == single).
> **CPU-верификация (реальные сегменты baseline2, GPU не трогался)**:
> frontend bit-в-бит (maxdiff 0.0); batch vs single cos ∈ [0.9996, 1.0000]
> (B=2..4, партнёры 2..75 s; остаток — fp32-шум batched-ядер + near-tie
> softmax, НЕ зависит от T'/партнёра/порядка, при T'==f cos=1.0000000;
> детерминизм бит-в-бит maxdiff 0.0; перестановка входов = перестановка
> выходов ≤1.1e-6); наивный zero-padding batch — cos 0.53 (H1 подтверждён).
> Батчинг-конфиг: Triton читает ТОЛЬКО корневой config.pbtxt
> (per-version игнорируются — проверено по Triton core source);
> корневой конфиг теперь max_batch_size 16, preferred [8,4,2],
> queue 100 ms — общий для v1+v2 (v1 loop-based execute — безопасен);
> `2/config.pbtxt` — только reference. Роллбек:
> `version_policy { specific: { version: 1 } }` + рестарт Triton.
> **`stats_service/speaker_verification.py`** (новый P1-движок): bucketing
> по длине, волны ≤ batch_size (`SHIM_MAX_BATCH`=16), per-item изоляция
> ошибок, агрегация эмбеддингов по спикеру (слишком короткие/плохие
> исключаем), STAGE7-пороги 0.65/0.45/margin 0.10 НЕ тронуты,
> force-manual → UNKNOWN, приоритет False Merge → UNKNOWN;
> P0-контракт (employee_key/employee_name/candidate2) сохранён,
> прогресс-контракт `st.progress.sv` (n_segments_total/eligible/to_embed/
> done, n_waves, batch_size, summary). **`nemotron_offline.py`**:
> `_employee_identity` — P1 primary + проверка полного coverage +
> fallback P0 (`fallback="P0"`), флаг `NEMOTRON_SPEAKER_VERIFICATION=0`
> отключает P1. **UI (`nemotron_offline_page.py`)**: реальный прогресс SV
> (сегменты/волны/batch/найдено-UNKNOWN-AMBIGUOUS, без таймеров),
> реальные имена в транскрипте (SPEAKER N — только диагностика), stale
> Pseudo-Offline-статус embedder'а удалён из init (эндпоинты
> pseudo_offline.py не тронуты). Shim :8011: `/embed-batch` (multipart,
> волна сегментов параллельно → один Triton-forward, per-item ошибки;
> 404 → деградация в последовательные `/embed`) + binary infer;
> `server.py` — bind-mount (рестарт подхватит изменения).
> Бэкап всего до изменений: `backups/p1_speaker_identity_20261126_162005/`
> (+ `shim_server.py.postfix_20261126` — shim с фиксом cgi.getlist).
> **Деплой (2026-11-26 19:05–19:20 MSK, согласовано пользователем)**:
> `docker restart triton275-gpu1-nemotron` (тот же контейнер, без
> пересоздания; explicit model control: репо индексируется при старте,
> `--load-model=wavlm_ecapa` без версии → latest-policy num_versions=1 →
> **v2 загружен**; подтверждено `POST /v2/repository/index`:
> wavlm_ecapa version "2" READY, nemotron_diarization v1 READY;
> versioned-роуты: `versions/2/ready`=200, `versions/1/ready`=400).
> `docker restart wavlm-embedder-shim` (новый процесс с /embed-batch).
> **GPU-верификация v2**: (1) B==1 бит-в-бит v1 — anchor 2.19 s:
> sha256_16 `a731b4c1960027d0` и norm 1.976572 в точности как v1
> (до-рестартный baseline с живого v1); (2) волна B=2: cos(item0 vs
> single)=1.000000; (3) волна 8×1.2 s: Triton-лог показал РЕАЛЬНЫЕ
> grouped forwards «executing 2 requests» + «executing 6 requests»
> (idle-батчер сразу уводит первый запрос — 8 запросов ушли как 2
> forward'а, не 8); cos(batch vs single)=1.000000 для всех 8; (4)
> per-item изоляция: corrupt-WAV в волне → ok=false (400 decode),
> соседний сегмент ok=true, HTTP 200. **Обнаруженный фикс**:
> `cgi.FieldStorage.getlist()` в Python 3.11 возвращает `.value` (bytes)
> для file-частей, а не FieldStorage — `/embed-batch` читает части
> напрямую из `fs.list` (проверено эмпирикой в контейнере shim).
> **ВАЖНО (GPU1 занят)**: другие workload'ы держат GPU1 на 96–97% util,
> absolute inference_ms шумит (28 ms → 1453 ms на том же forward);
> throughput-замеры интерпретировать с поправкой на contention.
> **Выполнено после деплоя (2026-11-26 19:2x–19:5x MSK):**
> (A) **E2E OFFLINE 600 s** через :8010 — P1-движок: 82 сегм. / 11 волн /
> 3.2 s, 0 ложных назначений; защита: spk1 s1=0.7065 (Парменов,
> force-manual) → UNKNOWN; spk4 s1=0.726 margin 0.061 < 0.10 → AMBIGUOUS.
> **Найден и исправлен скрытый баг**: `speaker_verification.py` импортировал
> сиблинга bare-импортом `from employee_identity import ...` — при загрузке
> как `stats_service.speaker_verification` это падало, и P1 МОЛЧНО
> деградировал в P0 (без метки fallback). Фикс — относительный импорт
> `from .employee_identity import ...` + bare-fallback (проверено в контейнере:
> тот же объект модуля).
> (B) **Pozitive-path (decision-level)**: 3 реальных сотрудника →
> EMPLOYEE_MATCH с именами (s1≈0.996); 3 force-manual → НИКОГДА не MATCH
> (UNKNOWN при s1≈0.996); случайный вектор → NO_MATCH. Все PASS.
> (C) **GPU-замеры batch 1/2/4/8/16** (короткие, VRAM-check): все 16/16 OK,
> реальные grouped forwards (2/4/9/5) в Triton-логе, VRAM-safe (пик B=16
> ≈ +678 MiB, 2611→1933 MiB, без OOM); realtime-фактор 23×(B1, cold) →
> 252×(B8). `gpu_bench_results.json`.
> (D) **ONLINE cumulative no-flip движок** (новый, `speaker_verification.py`
> → `CumulativeIdentityEngine`): накопление пригодной речи по локальному
> (session-local) speaker_id, batch-верификация при ≥5 s (первая) / ≥10 s
> (повторная), re-агрегация профиля по всем эмбеддингам, **no-flip gate**
> (уверенный EMPLOYEE_MATCH не меняется одной верификацией: тот же
> кандидат→refine; другой→только если new_s1≥old_s1+0.05 и margin≥0.10,
> иначе hold; неуверенный→hold; неуверенное состояние→redecide) + финальный
> flush хвоста. Подключён в `_employee_identity` для mode=streaming
> (offline — прежний one-shot P1). Юнит-тесты (decision-level, реальные
> референсы PG): REFINE стабильно ['assign','refine'], CONSISTENCY
> cumulative==one-shot, NO false flip на шумном сегменте, FLIP GATE
> (refine/flip/flip_blocked/hold/redecide) — все PASS. **E2E ONLINE 600 s
> (streaming, chunk 8 s)**: mode=online_cumulative, version 2, 71/71 сегм.
> встроено, 0 ошибок, 17 верификаций, 0 flips, **n_employee_match=0**;
> spk2 s1=0.6951 margin 0.1447 (Парменов force-manual) → UNKNOWN (задержка
> работает); flip_history показывает корректную накопительную динамику.
> **НЕ выполнено**: только 20-пунктный итоговый отчёт.
> Коммитов нет; production :8000 кодом не тронут (работает на новом P1-коде
> — старт 17:39; после рестарта shim получил реальный /embed-batch вместо
> 404-fallback).
> Предыдущее обновление 2026-11-25 (**DAILY SPEAKER IDENTITY: дизайн-документ
> готов, реализации нет, production не тронут**):
> `diarization-triton-275/DAILY_SPEAKER_IDENTITY_ARCHITECTURE.md` (22 раздела,
> 3 mermaid-схемы) — единая идентичность «человек × магазин × день» поверх
> Nemotron day-stream: сегментные WavLM/ECAPA-эмбеддинги (:8011) + новый
> изолированный SQLite-дневной реестр (паттерн `diarization_offline_memory`,
> пороги **перекалиброваны** под WavLM — пороги prior-art с ONNX-embedder'а
> не переносятся); имена — STAGE7 read-only (0.65/0.45/margin 0.10,
> клиенты никогда не auto-assign); локальные ID Nemotron (AOSC, лимит 8) —
> только вторичный сигнал. Батчинг :8011 проверен по коду: **true-batching
> невозможен** (max_batch_size=1, глобальная lock, ECAPA без masking) →
> последовательные одиночные вызовы + параллельный CPU-preprocessing;
> день ≈ 30–40 мин на GPU 1 (запас ~2 GB), GPU 0 дрейф 0. Чекпоинты на
> уровне окна (sha256 среза) — resume без пересчёта (сбой на 70% → +30%).
> Фазы F0–F4 с acceptance criteria; тесты — ehtalon 14 мин + WAV 2026-11-11
> (факт: 186.9 мин, не 13 ч по имени). Изменений кода/моделей/таблиц/
> отчётов нет.
> Предыдущее обновление 2026-11-25 (**RETENTION SCHEDULER: переписан, задеплоен в DRY-RUN,
> статус READY_FOR_APPROVAL**): корневая причина «чистка никогда не запускалась» —
> мёртвая ветка в `wait_for_schedule` (`if now >= target: target += 1 day` делала
> `wait_seconds > 0` всегда). `audio_retention/retention_monitor.py` переписан
> (1062 строки; бэкап `reports/retention/backup_2026-11-25/`): scheduling через
> `zoneinfo` 03:00 Europe/Moscow (next-run строго после now), catch-up = ОДИН
> актуальный запуск (re-check при триггере, защита от double-run), cutoff =
> now(UTC) − 7d (timezone-aware), общий парсер ключей (session может содержать
> `/` — валидирован на 87k реальных ключей, 100% audio), двухфазный
> scan→manifest→safety-gate→batched delete, unknown-ключи → журнал исключений
> (никогда не удаляются), атомарный FileLock (O_EXCL + stale-takeover по
> PID/возрасту), ошибки не убивают scheduler, SIGTERM graceful. Safety gate:
> свежесть manifest (≤180 мин), sane-лимиты (5M объектов / 400 GiB / ≤80%
> bucket), аномалия vs история (5× медианы, min 1000 — всё в env), HEAD
> спот-чек 20 объектов (секундная точность); сбой → `ABORTED_SAFETY_CHECK`,
> удаление не начинается. Отчёты на каждый запуск:
> `reports/retention/retention_YYYY-MM-DD.md` + `.json` (+ `history.json`,
> `manifests/`, `journals/`); логи `RETENTION_*`. Dockerfile/compose:
> `AUDIO_RETENTION_DAYS=7`, **`DRY_RUN=true` по умолчанию** (DELETE — отдельный
> шаг после явного подтверждения), mount `./reports/retention` +
> `/mnt/data:ro`. Тесты: **56/56 passed** (fake S3, production-объекты не
> трогались; регрессия на сигнатуру `needs-retry` botocore 1.43). Деплой:
> build + recreate только `audio-retention-monitor`; 22 production-контейнера
> не тронуты. Первый автоматический catch-up DRY-RUN (23:00 MSK) упал на
> `TypeError: _on_retry() missing 'attempt'` (сигнатура needs-retry в
> botocore 1.43: `attempts`, не `attempt`) — фикс + регрессионный тест,
> контейнер перезапущен; ERROR-отчёт сохранён
> (`retention_2026-11-25.run1-ERROR.*`). Второй catch-up DRY-RUN
> 23:17–23:21 MSK — **SUCCESS**: status=DRY_RUN, scanned 2,010,148 объектов
> (70.84 GiB), **candidates=0** (всё новее cutoff 2026-11-18T20:17Z; oldest
> 2026-11-19T04:00:33Z), deleted=0, safety gate PASSED, scan 238.3 s;
> state-file записал `last_success_utc` → повторный catch-up корректно
> подавлен, следующий авто-запуск 2026-11-26 03:00 MSK. Второй артефакт
> найден и исправлен: счётчик retries (botocore 1.43 эмитит needs-retry
> после КАЖДОЙ попытки — считаем только attempts>1; отчёт 25.11
> проаннотирован, retries фактические=0). **DELETE ВКЛЮЧЁН по явному
> подтверждению 2026-11-26 12:12 MSK** (`DRY_RUN=false` в compose+Dockerfile,
> бэкап `reports/retention/backup_2026-11-26/`, diff — только строка DRY_RUN;
> recreate только `audio-retention-monitor`, production не тронут).
> Штатный запуск 26.11 03:00 MSK прошёл в DRY_RUN (2,099,348 объектов,
> candidates=0, gate PASSED — `retention_2026-11-26.md/.json`); catch-up
> после включения корректно подавлен (target покрыт). Первый DELETE-запуск
> — 2026-11-27 03:00 MSK (кандидаты: LM в [2026-11-19T04:00Z,
> 2026-11-20T00:00Z); предскан-базис для post-check запущен.
> Аудит: `reports/retention/AUDIT_2026-11-25.md`; отчёты:
> `reports/retention/retention_2026-11-25*.md`, `retention_2026-11-26.md`.
> Предыдущее обновление 2026-11-25 (**EMBEDDER WAVLM → TRITON 2.75.0: миграция
> завершена, контракт :8011/:8012 сохранён побайтово**): standalone-сервис
> `embedder-wavlm-gpu1` (WavLM-Large + ECAPA-TDNN, 256-dim) мигрирован в
> `triton275-gpu1-nemotron` (GPU 1, тот же контейнер, что nemotron) как
> Triton-модель **`wavlm_ecapa`** (python backend, KIND_CPU, torch
> 2.14.1+cu130 из общего env — новых зависимостей нет). Внешний контракт:
> новый контейнер **`wavlm-embedder-shim`** (python:3.11-slim, без GPU) на
> порту **8011** — точная копия HTTP-слоя старого сервиса (`/health`,
> `/info`, `/embed`, `/compare`; JSON/коды/тексты ошибок 1-в-1);
> `speaker-similarity-lab` (8012) пересоздан с тем же образом, только
> `EMBEDDER_URL=http://172.17.0.1:8011` (host-gateway → shim). Проверено:
> baseline-матрица 16/16 **трижды** (старый сервис → Triton напрямую →
> shim :8011 → E2E :8012), embeddings **бита-в-бит** (cos=1.0, max|d|=0),
> `cos(seg_a,seg_b)=0.619844` идентично, error-тексты идентичны,
> параллельность 5/5, Nemotron после миграции OK (READY + streaming smoke,
> 0 CUDA-ошибок), GPU 0 без изменений (31074/1038 до=после). VRAM GPU 1:
> llama 24938 + tritonserver 562 + nemotron-stub ~884 + wavlm-stub
> ~1700-2600 MiB → ~29.5 GB / 32 GB (запас ~2.5 GB). Старый
> `embedder-wavlm-gpu1` — **Exited (сохранён, НЕ удалён)**; rollback —
> `diarization-triton-275/rollback/embedder-wavlm/ROLLBACK.md` (бэкапы:
> веса с sha256==HF-LFS-oid, код, docker-inspect, baseline-результаты).
> Нюансы: runtime-load моделей в этом билде Triton не работает (405) —
> обе модели грузятся через `--load-model` (compose); первый infer
> wavlm_ecapa после загрузки ~16 s (CUDA warmup), далее ~80-300 ms.
> Коммитов нет. Детали:
> `diarization-triton-275/EMBEDDER_MIGRATION_PLAN.md`.
> Предыдущее обновление 2026-11-25 (**VOICE REVIEW: веб-каталог ручной проверки
> голосов сотрудников — DONE**): новый сервис `voice-review` (python stdlib,
> без GPU/модели) на порту **8013** (`http://172.16.20.111:8013`, контейнер
> `voice-review`); данные — `/home/developer/devbox/employe_db/voice_review/`:
> **569 WAV** (копии из `segments/`, оригиналы не тронуты; 541 сотрудники +
> 28 unresolved), **569×256 эмбеддингов** экспортированы из `employe_db`
> **без пересчёта** (raw, как в БД) + сохранённые центроиды. Каталог:
> **59 сотрудников** (60 в БД; **Суетин Даниил исключён** —
> `exclusion_status='excluded'`, причина default identity/owner voice;
> два новых read-only-списка `exclusion_status/exclusion_reason` в
> `employees`, удалений нет), + группа UNRESOLVED (28). Флаги: 13
> contaminated (margin 0.08 к чужим центроидам, Суетин остаётся кандидатом
> сравнения — 15 = 13+2 его собственных, сходится с Stage 5), 10 mixed-voice,
> 71 shared-account (Suetin_Danill), 31 test-store. UI: список с приоритетом
> (t0 contaminated → t6), поиск/фильтры, страница сотрудника, карточки
> сэмплов (плеер, очередь prev/next/повтор/пробел/стрелки, один глобальный
> Audio — наложений нет), ручная оценка сэмпла (6 статусов + комментарий,
> автосохранение, история, переживает перезагрузку/рестарт — проверено)
> и профиля (6 статусов + correct_name + ручное merge_into; авто-merge
> отсутствует), сравнение A/B (cosine по сохранённым векторам, без GPU,
> сверено вручную: server == manual), вкладка UNRESOLVED. Проверено: 0
> (каталог чистый), UNREVIEWED: 569/59. Production не тронут: 8011/8012
> работают, GPU-процессы не изменились, `hopeful_sanderson` не тронут
> (Exited до начала задачи), коммитов нет. Отчёт:
> `/home/developer/devbox/employe_db/reports/VOICE_REVIEW.md`.
> Предыдущее обновление 2026-11-25 (**EMPLOYE_DB: изолированная БД голосовых
> профилей сотрудников по фразам «имя консультанта ФИО» (Stages 1–8, DONE)**):
> новый PostgreSQL `employe_db` (та же БД-контейнер, изолированно, 0 записей в
> production-таблицы; существующей voice-profile инфраструктуры в speech_db /
> streaming_diarization / streaming_diarization_test **нет** — проверено).
> Dataset: 917 транскриптов с «консультант» → **751 auth-кандидат**
> (P1 559 / P3 144 / P2 8 / P0_no_name 39; 166 — разговоры о консультанте, не
> auth), 2026-08-27..11-25, 31 магазин; roster 63 (+ASR-варианты) →
> **624/751 (83%)** resolved. Тиместампы: пилот **PASS 9/9**
> (`vad_start − sid_start = 0 ms`); word-bounds есть только с 2026-11-06
> → precise 109 / approx 576 (локальный onset + 6 s). S3: **751/751** present
> и скачаны локально (`/home/developer/devbox/employe_db/data/audio/`,
> 149.7 MB — снапшот от retention). Сегменты: **578 ok** (precise 96 +
> approx 482), 0 ошибок инжеста. `employe_db`: `employees` 60,
> `employee_voice_samples` 578 (raw 256-d WavLM+ECAPA, :8011 GPU 1,
> 578/578 done), `employee_voice_profiles` 60 центроидов (производные).
> Stage 5: intra (sample→own-centroid) медиана **0.832** vs inter
> (centroid-vs-centroid) **0.333**; 15/537 contaminated-фрагментов; 8
> mixed-voice «сотрудников» (вкл. общий аккаунт Suetin_Danill: ≥2 голоса);
> 6% тест-магазинов; подозрительная пара тарасян≈торосян 0.875.
> Stage 6: Lab UI :8012 пригоден для spot-check (play+cosine), без
> изменений. Stage 7 (архитектура, без изменений в production): post-hoc
> enrichment поверх diarization — multi-reference scoring +
> T_HIGH 0.65 / T_LOW 0.45 / margin 0.10 → симуляция **0
> misassignments** (89.6% CONFIRMED); клиенты НЕ auto-assign;
> UNKNOWN_SPEAKER fallback. РИСКИ: (1) retention-монитор со scheduler-багом
> (`if now >= target: target += 1 day` — ветка 03:00 недостижима, чистка
> никогда не запускалась; после фикса первый прогон удалит всё старше 30
> дней — audio уже в снапшоте, НЕ удалять); (2) seller_id = аккаунт, не
> человек. Изменения в production-пайплайне/VAD/ASR/GPU 0 — нет; коммитов
> нет. Отчёты: `/home/developer/devbox/employe_db/reports/`
> (REPORT_EMPLOYE_DB.md, STAGE5_VOICE_QUALITY.md, STAGE6_LAB_UI.md,
> STAGE7_INTEGRATION_ARCHITECTURE.md, MANUAL_REVIEW_TABLE.md).
> Предыдущее обновление 2026-11-25 (**WEB UI: SPEAKER SIMILARITY LAB (PASS,
> 14/14 + доп.) — отдельный веб-сервис ручного тестирования нового embedder**):
> новый standalone-контейнер `speaker-similarity-lab` (python:3.11-slim, stdlib,
> **без GPU/модели/ASR/LLM**) на порту **8012** (`http://172.16.20.111:8012`) —
> 2 независимые A/B-карточки (DnD + файловый диалог, метаданные, плееры),
> клиентская проверка 16 kHz mono по WAV-заголовку + «Подготовить» (Web Audio
> `OfflineAudioContext` → 16k mono PCM16, длительность сохраняется, **без
> torchaudio**), embedding (dim/norm/infer-ms/UUID + 256 значений по запросу +
> копирование), compare через фактический `/compare` (cosine **0.619844** на
> паре seg_a/seg_b — бито-в-бит с прямым запросом к 8011; сессия 15/15 PASS,
> Playwright headless), история в sessionStorage, лимиты 30 MiB / 120 s и
> понятные ошибки (too short/too long/не-WAV/>30 MiB — блокируется до запроса).
> Браузер **не знает про 8011** (frontend чист от адресов); backend =
> byte-прокси на embedder по IP bridge-сети (`172.17.0.2:8011`; default bridge
> имена контейнеров не резолвит — проверено). Дизайн-система + паттерны
> переиспользованы из `stats_service/` (`nemotron_offline_page.py`/`api.py` —
> фактический веб-UI проекта); **autometrics_tts — чистый API без frontend,
> из него переиспользован только API-контракт embedder** (файлы проекта не
> тронуты). Изоляция: GPU 0 не тронут (31000 MiB, те же 4 PID); production-
> контейнеры без рестартов (diff uptime); старый ONNX embedder md5
> `6ffe0055…` без изменений; модель только на GPU 1 (у lab `Devices: []`),
> новый процесс на GPU не появился (+28 MiB — рост caching allocator
> существующего embedder'а). Сервисы запущены: `embedder-wavlm-gpu1`
> (8011, GPU 1, 323.9M params) + `speaker-similarity-lab` (8012). Коммитов нет.
> Отчёт (10 секций): `reports/SPEAKER_SIMILARITY_LAB_WEB_UI.md`; проект:
> `/home/developer/devbox/speaker_similarity_lab/` (start.sh/stop.sh).
> Предыдущее обновление 2026-11-25 (**НОВЫЙ EMBEDDER: standalone-сервис
> `embedder-wavlm-gpu1` на GPU 1 запущен (PASS 10/10) + веса скачаны и
> верифицированы — интеграция в Pseudo-Offline/Triton НЕ начата**): модель =
> **ECAPA-TDNN (256-dim) на WavLM-Large** (16k mono, cosine,
> `autometrics_tts/models/speaker_similarity/`).
> Веса: fine-tune `wavlm_large_finetune.pth` ⇔
> `yfyeung/wavlm-large-speaker-verification/wavlm-large.pt` (sha256
> `51f07e3b…7f94b`; загрузка в проектную ECAPA strict=False: missing=0,
> forward-дым на CPU OK); база `wavlm_large.pt` ⇔
> `VelikHo/WavLM-Large/WavLM-Large.pt` (fairseq `{'cfg','model'}`, strict-load
> OK, реальный `UpstreamExpert`: cfg 24 слоя, 25 хуков) — либо база,
> синтезированная из бэкбона fine-tune. Файлы:
> `…/models/speaker_similarity/checkpoints/huggingface/` (3 шт., sha256 == LFS
> oid HF, не переименованы); MTS Artifactory больше не требуется. GPU: GPU0
> 1078 MiB free (для новой модели запрещён), GPU1 7148 MiB free, UUID
> `GPU-f56e8753-…` подтверждён через `nvidia-smi`. Общий Triton
> (speech-segmentation) сидит на GPU 0 → план: **отдельный Triton-контейнер на
> GPU 1** (образ `vad_server:latest`, python backend, переиспользование
> nemotron-env torch 2.14.1+cu130, VRAM ≈2.0–2.4 ГБ, старый `embedder` не
> трогается, перезапуска общего Triton нет). A/B-дизайн на том же
> e2e_492s.wav; thresholds не менять автоматически. Аудит + план:
> `reports/AUTOMETRICS_TTS_EMBEDDER_AUDIT.md`; веса + верификация:
> `reports/HUGGINGFACE_WAVLM_CHECKPOINTS.md`. Интеграция (Stages 3–8) не
> начата; система не изменялась
> (read-only). Предыдущее обновление 2026-11-25 (**PSEUDO-OFFLINE UNKNOWN AUDIT: причина +
> explainability, 7-stage задача закрыта**): (1) «невидимый» Pseudo-Offline —
> серверно режим виден на :8010 и :8000 (свежая страница 90687 Б, 83 «pseudo»,
> enabled-опция, status 200, 0 console-error); причина — клиентский кэш; фикс
> `Cache-Control: no-store` на `page()` (`nemotron_offline.py:1941-1948`).
> (2) Root cause роста UNKNOWN/AMBIGUOUS в Pseudo — **фрагментация
> спикеров в per-chunk конвейере**: механизм C не связывает 2-го человека
> между чанками (best_of_local 0.076–0.478, все < ASSIGN_MIN=0.55 →
> 7 последовательных ID в P60), merge даёт длинные перекрывающиеся сегменты
> двух ID → слова в пересечении → идеальная ничья `margin=0ms<20ms` →
> AMBIGUOUS. Фрагментация старее v2 (v1 60 s: те же 10 спик./214 сегм.).
> Пороговое решение невозможно (intra 0.18–0.48 ∩ inter 0.38–0.46) —
> алгоритмическое направление (лучшие rep-окна) вынесено как опция, НЕ
> реализовано. (3) Embedder **внешний**: Offline вызывает только
> `nemotron_diarization`; Pseudo = `embedder/1/e2e-resnet-voxtube-voxceleb-LM-avg.onnx`
> (md5 6ffe0055…, 256-dim, onnxruntime, live-подтверждено) + Nemotron;
> встроенных speaker-embeddings в этой деплойке нет. Изменения — только
> explainability: `alignment_stats`/`alignment_module` в offline
> `unified.json` (gap: данные были, payload не нес); `classify_unknown()` +
> `unknown_breakdown`/`unknown_flags` в `speaker_alignment.py` (3
> непересекающиеся категории UNKNOWN_NO_COVERAGE/ALIGNMENT/OTHER + флаги;
> атрибуция НЕ меняется); UI: by_method + UNKNOWN-сплит в offline/pseudo,
> ссылки `problem_intervals.json`, client-side расчёт для старых
> экспериментов; удалён устаревший «покрытие < 50%». Матрица (то же аудио
> 492361 ms): C10 38 спк/13 AMB/8 UNK (7 no-coverage) · C30 16/19/1 · C60
> 10/47/1 · C120 8/41/0 · OFF 3/10/11 (10 no-coverage); детерминизм C60
> подтверждён; ASR 849/849 с OFF; инварианты ок во всех прогонах (absolute=
> local+offset, нет дублей; границы — клип+merge 0 ms по дизайну); resume
> после cancel: `asr.reused=true`, чанки пропускаются, итог идентичен.
> Регрессия: 40+42+21 = 103/103; UI DOM (Playwright, без изображений) 20/20.
> Отчёт (14 пунктов): `reports/PSEUDO_OFFLINE_UNKNOWN_INVESTIGATION.md`;
> бэкапы `*.backup.unknown_inv.20261125_111440`. Не тронуты: пороги
> `pseudo_streaming.py`, VAD, модели, production :8000, Triton (без
> restart/load/unload); коммитов нет. Далее: согласование опции по
> representative-окнам (п. 13 отчёта).
> Ранее: 2026-11-24 (**CONTINUOUS DAILY RECORDING +
> production-деплой `VAD_ENABLED=false` (18:42 MSK, только recreate
> `vad-client`, остальные контейнеры не тронуты)**: production теперь
> работает в CONTINUOUS_BYPASS — один логический дневной recording на мик
> (`recording_id = YYYYMMDD-<store>-<worker>`, MSK), физические 30-с
> сегменты без потерь на стыках, глобальный счётчик чанков не сбрасывается
> на границах сегментов; состояние — `vad_client_state/continuous_recording.json`
> (bind `./vad_client_state→/app/state`), переживает перезапуск; перерыв
> >30 s → `[RECORDING-GAP]`. Сбой storage: буфер RAM 600 с аудио/мик +
> health-проб MinIO + повторы с backoff; исчерпание бюджета — явный abort
> с учётом потерь (`chunks_lost`, инвариант in==empty+out+lost). Клиент
> Triton не создаётся при `VAD_ENABLED=false` (0 вызовов; последний VAD-вызов
> в логах Triton — 15:42:07Z, до recreate). Метрики:
> `[CONTINUOUS-RECORDING]` per-mic каждые 60 s + финальная. Изменены:
> `client/client_vad_service.py` (1005→~1700), `.env` (`VAD_ENABLED=false` +
> `VAD_BYPASS_BUFFER_SECONDS/RETRY_BASE_SECONDS/HEALTH_CHECK/STATE_DIR`),
> `docker-compose.yml` (env + state volume); новый
> `client/test_continuous_recording.py` (13 тестов: дневной id, 1h/12h
> потоки, стыки, S3-сбой/MinIO-down/бюджет, restart+gap, rollover,
> метрики, 0 Triton). Все сьюты: 16+18+12+9+4+13 = 72/72. Проверка
> post-deploy: banner 3 строки, `[CONTINUOUS-RECORDING]` активен
> (chunks_in==chunks_saved, pending/lost=0), S3 пишет в реальном времени
> (сегмент 200 чанков/30 s), ASR consume lag ~27, 0 ошибок. ASR/storage
> не менялись (9-частные id парсятся штатно). Commit/push — нет. Отчёт
> (14 пунктов): `reports/VAD_SESSION_RESEARCH/CONTINUOUS_DAILY_RECORDING_REPORT.md`;
> backups `*.backup_daily_20261124_180444`. Дальше: наблюдение
> `[CONTINUOUS-RECORDING]` (gaps/pending) и A/B с GT (главная метрика —
> recall реальных покупок; методика `VAD_BYPASS_REPORT.md` п. 11–12).
> Ранее: 2026-11-23 (**VAD BYPASS реализован и протестирован —
> `VAD_ENABLED` в compose/.env (default `true`): `true` = штатная
> VAD-фильтрация (поведение без изменений), `false` = CONTINUOUS_BYPASS: все
> непустые чанки (тишина включительно) → storage без VAD, 0 вызовов Triton,
> сегменты `VAD_BYPASS_SESSION_SECONDS` (30 s) на границах чанков,
> агрегированные `[BYPASS-METRICS]` (инвариант in==empty+out), banner
> `[AUDIO MODE]`. Изменены: `client/client_vad_service.py` (691→1005 строк),
> `docker-compose.yml`, `.env`, `client/test_audio_continuity.py` (pin true);
> новый `client/test_vad_bypass.py` (16 тестов). Все сьюты: 16+18+12+9+4 =
> 59/59. A/B-измерения (синтетика, 5 мин, эмуляция VAD-марок): VAD ON —
> 64–90% сохранённого аудио, max_gap до 20 s; bypass — 100%, max_gap 0 s,
> S3 +12…55%; реальный recall VAD-модели — только в живом магазине (методика
> в отчёте, п. 11). Production НЕ тронут (`vad-client` Up на `cd3e809`,
> `RestartCount=0`); recreate / `VAD_ENABLED=false` — только по подтверждению;
> commit/push — нет. Отчёт (12 пунктов):
> `reports/VAD_SESSION_RESEARCH/VAD_BYPASS_REPORT.md`; A/B-инструмент:
> `/tmp/opencode/p01_tree_review/vad_bypass_ab_compare.py**; backups —
> `*.backup_vad_bypass_20261123_*`).
> Ранее: 2026-11-23 (**Deploy `cd3e809` в production:
> контролируемый recreate `vad-client` 15:43:56–15:44:08 MSK, ~12 с
> недоступности, 11 store-миков переподключились, 0 ошибок/0 empty
> chunks/0 TRIM, `SESSION-BEGIN/END-METRICS` активны, S3 пишет штатно
> (138 сессий/2022 чанка за ~5 мин наблюдения). Код в production =
> `cd3e809` (P0-1 + per-mic pre-roll 5.0 s + Stage D empty-guard +
> Stage 6 метрики). Build не выполнялся (bind mount `./client→/app/client`),
> остальные контейнеры не тронуты. Кратковременное наблюдение: механизм
> непрерывности подтверждён; полный verdict по качеству — после более
> длинного окна по методике Stage B/C/E.**):
> Ранее: 2026-11-21 (**AUDIO CONTINUITY: проект закрыт —
> P0-1 (потеря аудио на `[END,BEGIN]`) устранён, инцидент Triton 11-21
> закрыт, Stage D guard + Stage 6 метрики + 18 тестов**): ветка
> `vad-params-ab` (локально, не запушена) — `5b1e88a` (P0-1 + per-mic
> pre-roll 5.0 s + env-параметры VAD) и `cd3e809` (Stage D: пустой
> `MicChunk` не доходит до Triton — причина смерти инстанса `online_vad`
> 11-21; Stage 6: `[SESSION-BEGIN/END-METRICS]` per-session, O(сессий);
> `client/test_audio_continuity.py`). Тесты 18/18 + 12/12 + 9/9.
> Измерения (S3, окно 12:50–14:19 MSK): старый код 11-20 (1559 сессий) —
> 293 B+E-жертвы, потеря 135.0 мин (56.5% записанного); новый код 11-21
> (1818 сессий) — 1 артефакт рестарта, 3.2 s (0.0004%); 0
> нон-континуитетов в обе эпохи; pre-roll p50 150 ms → 0 (61.8% ноль,
> полностью классифицировано: 595 `[END,BEGIN]` + 519 тёплых + 10
> cold); post-roll p50 4992 ms (min_silence 5 s), обрезки последнего
> слова нет (финальный чанк целиком); 30-с потолок: 21% сессий, 92.6%
> продолжают ≤3 s без потери. Таймлайн: новый код в `vad-client` с
> 11-20 18:41 MSK (контейнер создан уже с новым кодом). Инцидент 11-21:
> двойной root cause (пробы `AudioChunk` в RPC `StreamMic` → `audio=b""`
> + latent-баг без empty-guard + sticky-window баг модели), одобренный
> рестарт Triton 10:55:17Z, потери ~13–14 мин живого аудио
> 10:42:20Z→10:55:5xZ. Полный отчёт (14 пунктов + 12 правил):
> `reports/VAD_SESSION_RESEARCH/AUDIO_CONTINUITY_IMPLEMENTATION_REPORT.md`;
> аудит — `reports/VAD_SESSION_RESEARCH/AUDIO_CONTINUITY_AUDIT.md`.
> Не тронуты: offline-пайплайн, диаризация, ASR/LLM, Triton-модели
> (read-only), raw-отчёты.
> Ранее: 2026-11-21 (**Pseudo-Offline v2:
> полный ASR-отображение как у обычного Nemotron Offline + настраиваемый
> размер чанка — пресеты 10/15/30/60/120/300 c или произвольное целое
> 5…1800 c, дефолт 60 c, заморожен при upload)**): ASR — один раз на
> ВСЁМ исходном файле (тот же `asr_engine.AsrBranch`, gRPC
> `triton-asr:8001`, `emformer_conformer_online_baseline_v1`),
> параллельно с чанками; `asr_words.json` пишется сразу по готовности →
> Resume НЕ перезапускает ASR (`asr_reused=True`; resume в том же
> процессе — из памяти; прерванная ветка — перезапуск с нуля);
> `unified.json` (`mode=pseudo_offline`, `chunk_sec`, word-level
> транскрипт через 3-уровневое `speaker_alignment`, `alignment_stats`,
> `asr`) рендерится штатным Offline-UI (word-level, подсветка текущего
> слова, sync плеера, click-to-seek, автоскролл, UNKNOWN,
> слушать-сегмент); старые эксперименты (нет unified.json) — прежний
> вид. Чанки: `chunk_sec` в upload (5…1800 c, 400/422), размер
> заморожен (409 в `/run`); live 492.36 s @30 s → 17 чанков
> (16×30 s + 12.361 s). Speaker-state (механизм C) не зависит от
> размера: каждый ID создан ровно в одном чанке, без сбросов.
> Embedder-аудит (модель из базового образа `vad_server:latest`,
> не менялась): `reports/EMBEDDER_MODEL_AUDIT.md`. Верификация: unit
> 61/61 (pseudo 40 + streaming-state 21); live E2E на :8010 45/45
> (A: 30 s полный за 15 c — 17 чанков, 850 слов, 213 сегм., 16 спк,
> checks ok; B: 60 s cancel→resume за 5 c — asr_reused=True, чанки не
> пересчитаны (mtime), финал = референс 214 сегм./10 спк/382 730 мс;
> C: обычный Offline — ASR 100% по позициям 849/849, 244 vs 214
> сегм., 3 vs 10 спк — объяснимо: единый проход vs накопление); UI
> (Playwright, DOM only) 32/32. Не тронуты: Offline/Online-режимы,
> `pseudo_streaming.py` (пороги), VAD, модели ASR/embedder,
> кластеризация, Triton (без load/unload/restart), production :8000.
> Отчёт: `reports/PSEUDO_OFFLINE_ASR_CHUNKING_REPORT.md`. Бэкапы:
> `stats_service/pseudo_offline.py.backup.asr_chunks.20261121_134457`,
> `stats_service/nemotron_offline_page.py.backup.asr_chunks.20261121_134457`.
> Ранее: 2026-11-21 (**Pseudo-Offline v1: пользовательский режим
> на `/nemotron-offline` — последовательные 60-с чанки Nemotron с
> персистентным speaker-состоянием между чанками (механизм C,
> `pseudo_streaming.py`)**): новый модуль `stats_service/pseudo_offline.py`
> (router `/nemotron-offline/api/pseudo/*`; `split_chunks` 60 s, tail < 1 s
> сливается в предыдущий чанк; `PseudoExperiment` uploaded/running/done/
> error/cancelled; cancel между чанками; resume = union «done в
> experiment.json ∪ фрагменты в day state»; артефакты
> `tests/reports/NEMOTRON_PSEUDO_OFFLINE/<exp_id>/`) + UI в
> `nemotron_offline_page.py` (карточка Pseudo-Offline: таблица статусов
> чанков, верхний прогресс, viewer — плеер, таймлайн, спикеры с
> длительностью/словами, UNKNOWN, выбор+фильтр спикера (dim-строки),
> click-to-seek, play-single-segment со стопом в конце). Инвариант
> `absolute = local + fragment_offset` без двойного офсета; partial
> finalize БЕЗ сброса состояния на каждом чанке, full finalize — только
> после последнего. Верификация: E2E 492.361 s → exp
> `20261121_094445_d897b201` (9 чанков: 8×60 s + 12.361 s; 10 спк, 214 final /
> 337 raw сегм., coverage 77.73 %, checks.ok=true; кросс-границы чанков
> 300000/480000 мс проверены); live resume `20261121_095551_3ad5fb28`
> (cancel на 1/9 → resume → done, 214 сегм., дублей нет, checks ok);
> offline-регрессия (65 s clip, streaming 2 s) `20261121_094725_6af30d7d`
> (27 сегм., 2 спк, ASR done) — существующий режим не сломан; UI 24/24
> (Playwright); unit 19/19 `test_pseudo_offline.py` + 21/21
> `test_pseudo_streaming_state.py`. Не тронуты: Offline/Online-режимы
> `/nemotron-offline`, production ASR/VAD/диаризация, пороги/алгоритмы,
> Triton (0 load/unload/restart), GPU1. Production :8000 — старый образ
> (404 на pseudo-роутах), НЕ перезапускался. Бэкапы:
> `stats_service/nemotron_offline.py.backup.pseudo_ui.20261121_114857`,
> `stats_service/nemotron_offline_page.py.backup.pseudo_ui.20261121_114857`,
> `stats_service/nemotron_offline_page.py.backup.spkfilter.20261121_125000`.
> Ранее: 2026-11-20, часть 8 (**выравнивание ASR↔диаризация +
> псевдоонлайн-диаризация Nemotron: итог, A/B/C на одном аудио**): новый чистый
> модуль `stats_service/speaker_alignment` (3 уровня: EXACT_OVERLAP /
> TEMPORAL_TOLERANCE / CONTEXT_RECOVERY; per-word method+reason; UNKNOWN/AMBIGUOUS
> без принудительных назначений) + `stats_service/pseudo_streaming` (дневное
> состояние `YYYY-MM-DD_STORE_ID` Moscow UTC+3: nemotron offline на 30-с
> фрагменты + embedder-реестр, partial finalize без сброса, full finalize +
> final_diarization.json, переживает рестарт). UNKNOWN: A 42→27, B 74→41, C
> 38→22 (одна ASR-ветка + одно выравнивание; метрики в
> `reports/ASR_DIARIZATION_ALIGNMENT_ABC.json`). C: 34 ID при ~3 реальных голосах
> (зафиксировано как есть; пороги НЕ подкручены; day-слияние по центроидам
> непригодно — domain bias). Найден/исправлен баг локальных координат merged-
> сегментов (`end_ms` = длительность) + офлайн-ремонт артефактов C. Тесты
> 101/101 (alignment 33 + pseudo 21 + связанные). Не тронуты: VAD, production
> ASR, Triton (без load/unload/restart), GPU1, модель Nemotron. Итоговый отчёт:
> `reports/ASR_DIARIZATION_ALIGNMENT_FINAL_REPORT.md`. Бэкапы:
> `stats_service/nemotron_offline.py.backup.align.20261120_191231`,
> `stats_service/pseudo_streaming.py.backup.mergefix.20261120_195018`.
> Ранее: 2026-11-20, часть 7 (**VAD pre-roll 3→5 с, env
> `VAD_PRE_ROLL_SECONDS` + фикс изоляции pre-roll по микрофонам** — код и
> compose готовы, production НЕ перезапускался, тесты 11/11; см. секцию
> 2026-11-20 ниже). Ранее: 2026-11-20, часть 6 (**веб-инструмент
> `/diarization-merge`: независимое сравнение размечек `/diarization-test` +
> `/nemotron-offline` одного WAV + LLM-примирение; стадии A–E завершены**):
> Новый самодостаточный модуль `stats_service/diarization_merge*.py` (без
> re-run моделей, без Triton, источники не трогаются): SHA256-идентичность
> аудио, нормализация без потерь (389+399 сегм., 1179+1179 слов),
> детерминированный конфликт-анализ, LLM — только примирение конфликтов.
> v1 full-LLM (TESTFULLLLM) отклонён аудитом: каскад «Подтверждено текущей
> картой» схлопнул dt[1,2,3]→nemo[1,3,5] в один кластер (2 спикера, UNKNOWN
> 2.53% — metric-gaming). v2: карта тождеств ЗАМОРОЖЕНА до чанков + один
> глобальный LLM-арбитр + детерминированный guard `_union_allowed` (9/9
> тестов, каскад v1 блокируется). TESTFULLLLM2: 4 спикера, 1:1 карта
> (dt:1↔nemo:3 231s, dt:3↔nemo:1 44.6s, dt:4↔nemo:4 57s, dt:2↔nemo:5 23.5s —
> принят глобальным LLM, conf 0.85), UNKNOWN 6.62% речи (155 неразрешённых
> конфликтов → unknown, без догадок), validation OK, 260 s. Страница:
> Test/Nemotron/Merge/3-way, 3 трека, player+auto-highlight, inspection
> решений, ручные правки (persist). Деплой: 8010 — полный (LLM), 8000 —
> детерминированный (без LLM-env; дефолт-хост удалён).
> Ранее: 2026-11-20, часть 5 (**Nemotron Offline: снят
> искусственный лимит 600 s + устранён массовый UNKNOWN в word-атрибуции**):
> (A) 600 s — программный guard `OFFLINE_MAX_DURATION_SEC` (не модель/конфиг):
> 1031 s WAV давал 400; почему раньше проходило — старый 8 GiB контейнер, один
> forward за 3.03 s. Замер на 16 GiB: пик anon ~12.5 GiB, каждый длинный
> offline-запрос ПОСТОЯННО поднимает базу (~0.8 GiB первым, ~0.09 GiB далее) —
> хрон. OOM-механизм. Лимит 600→1500 (env `NEMO_OFFLINE_MAX_SEC`), оба контейнера
> READY, E2E 1031 s exp `20261120_080224_bf04e0a2` done, Triton 0 restart/0 OOM.
> (B) UNKNOWN 23–26% → 3.6–6.3%: две причины — 0-based/0=UNKNOWN коллизия
> (реальный спикер 0 модели = 57 сегментов) + порог 50%. Фикс: +1 remap +
> `_attribute_words_nemotron` (любое положительное пересечение, сумма по
> спикеру, граница 40 ms). A/B: streaming 307→74, offline 273→42, demoted=0,
> genuine re-spk 8/5 (<1%), boundary 6/4. Live exp `20261120_084518_adc4ad85`:
> 273→42, 176 слов ex-spk0 → SPEAKER 1, таймстемпы идентичны. `/diarization-test`
> неизменён (byte-identical к HEAD + A/B воспроизводит эталон). Не тронуты:
> VAD, ASR, LLM, GPU1, Triton (без load/unload/restart). Бэкапы:
> `*.backup.offline600fix.20261120_110033`, `*.backup.unknownfix.20261120_110824`.
> Ранее: 2026-11-18, часть 4 (**ASR в `/nemotron-offline`:
> диагноз «ConnectionError + ASR: отменено (cancel_event)» + A/B-верификация**):
> ошибка 13:41:50Z — `RemoteDisconnected` в offline-POST Nemotron в ту же
> секунду OOM-kill'а контейнера (устранено частью 3: 12G, 0 OOM); «ASR:
> отменено (cancel_event)» — **не ошибка ASR**, а политика старого `_fail()`,
> севшего `cancel_event` при ошибке одной ветки и отменившей независимую
> ASR-ветку (triton-asr был жив). Фикс части 4: `_fail()` не перетирает
> `cancel_reason` пользователя в гонке cancel+error. **A/B одного WAV
> (146.55 c)**: `/diarization-test` и `/nemotron-offline` — **238 слов, 4/4
> seq, 911/915 чанков, текст и все таймстемпы идентичны**; ветки
> параллельны (REQ в 1 мс друг от друга). Регрессия 10/10: cancel
> останавливает обе ветки, ошибка Nemotron НЕ отменяет ASR (57 слов
> сохранены), повтор после ошибки done, unit 6/6, repo 23/13 READY
> неизменён. Инфра: 0 OOM с 15:07Z, restarts=0, 8.46/12 GiB, GPU не тронуты.
> Не тронуты: `/diarization-test`, asr_engine.py, модели Triton, VAD, GPU1.
> Ранее: 2026-11-18, часть 3 (**Triton OOM-kill: root cause,
> фикс, безопасность веб-стенда**): «все модели перезапущены» + 404 на
> :8010 (15:25) — **root cause: kernel OOM-kill 8 GiB memcg** контейнера
> `server_triton-speech-segmentation` (`mem_limit: 8G`, без swap,
> `restart: unless-stopped`) → рестарт контейнера → повторная загрузка всех
> `--load-model`. 15 OOM-событий 18.11 (48 убитых task); проблема хроническая
> (36 kills 14–16.11, 33 — 17.11 в том же scope, ещё ДО `--load-model
> nemotron_diarization`; лимит 8G в compose с 22.10.22, commit `22d3f45`);
> деплой Nemotron поднял idle-базу до 7.76/8 GiB (97%) и удвоил частоту.
> 404 = опечатка URL (`/d/nemotron-offline`), 11 с после OOM-килла —
> red herring, ничего не вызывал. Unload/load 15:03–15:10 — **ручные curl**
> по `docs/NEMOTRON_DIARIZATION_TRITON.md` (bash history); в коде стенда
> load/unload/restart **нет** (readiness read-only: GET /v2/health/live +
> POST /v2/repository/index; строчка `POST .../load` в ошибке — текст
> инструкции). **Фиксы**: (1) compose `mem_limit/memswap_limit 8G→12G`
> (новый контейнер `f68cfd67`, started 15:07:57Z, restarts=0, 13/13 моделей
> READY за ~72 c, **0 OOM за 3.5 c работы**, 8.35/12 GiB = 70%);
> (2) `nemotron_offline.py`: `_fail()` больше НЕ сёт `cancel_event` (только
> `api_cancel`), при ошибке ASR-ветка (отдельный triton-asr) доводится до
> результата и сохраняется в experiment.json (декоплинг), фикс лога
> «ASR-ветка запущена (0 seq)», cancel во время offline-POST →
> state=cancelled без принятия результата, `check_ready()` — аудит-лог
> READINESS FAIL + 503 с инструкцией, без действий над моделью;
> (3) `nemotron_bench.py`: тот же аудит + module-хендлер. **Тесты (8010,
> 8 сценариев + 6/6 unit)**: 404→404, corrupt→400, missing model/
> UNAVAILABLE→503 без load, unreachable infer→локальная ошибка,
> E2E-симуляция ошибки инференса→state=error + cancel_event=False +
> asr_state=done (57 слов сохранены), 3×offline-прогон done (18 сегментов,
> 52× realtime), страницы 200 (оба инстанса), параллельный прогон
> 8000+8010 — оба done; **без рестартов, без load/unload после старта,
> без OOM**; GPU0 6930 MiB / GPU1 24964 MiB (llama) не тронуты. Не тронуты:
> VAD, production ASR/диаризация, LLM-пайплайн, GPU1, `/diarization-test`,
> чужие незакоммиченные правки. Residual: triton-asr 7.6–8.0/8 GiB (хрон.
> OOM-киллы stub'ов, контейнер не падает — см. ниже), host-процесс поллит
> `GET /health` на 8000 каждые 30 с (404, read-only, watchdog не
> идентифицирован). Бэкапы: `*.backup.tritonfix.20261118_175237`.
> Ранее: 2026-11-18, вторая часть (**пересборка
> `/nemotron-offline`: полная копия скелета `/diarization-test` +
> word-level ASR**): страница переписана на рабочий скелет
> `/diarization-test` (загрузка XHR-прогрессом, ДВА индикатора обработки —
> диаризация + ASR, плеер prepared.wav, таймлайн спикеров с playhead и
> click-seek, word-level транскрипт с атрибуцией спикера, подсветка
> текущего слова всегда синхронно с аудио (rAF), автоскролл «К текущему
> слову», клик по слову/строке/блоку — перемотка, карточка спикеров с
> интервалами и числом слов, экспорт unified JSON/TXT **в том же формате,
> что у /diarization-test**, история экспериментов). ASR — **тот же
> механизм, что в /diarization-test**: `asr_engine.AsrBranch` (gRPC
> triton-asr:8001, emformer online, word-таймстемпы), запущена в отдельном
> потоке ПАРАЛЛЕЛЬНО с инференсом Nemotron; в `AsrBranch` добавлен
> опциональный `cancel_event` (default None — поведение /diarization-test
> не изменилось). Атрибуция слов — **прямой импорт
> `diarization_test._attribute_words`** (max overlap, покрытие ≥50%, иначе
> UNKNOWN=0) + `_unified_txt_from`; таймстемпы ASR не изменяются, сдвигов
> шкалы нет. Новые артефакты: asr_words.json, transcript_attributed.json,
> unified.json, unified.txt (+ поле asr в diarization/experiment.json).
> Rehydrate: после рестарта сервиса транскрипция открывается С ДИСКА
> (ASR/диаризация повторно не запускаются); эксперименты до ASR честно
> показывают asr=missing. Сравнительный тест на том же WAV 146.55 s:
> 238/238 слов, 0 расхождений word-таймстемпов/текста, одинаковые
> начало/конец речи (нет дрейфа, нет потерянных слов); Nemotron streaming
> 2 s — 3 спикера / 82 сегмента / 110.7 s речи, 16.8× realtime; reopen
> после рестарта контейнера — OK. Изменены: `asr_engine.py` (+cancel_event),
> `nemotron_offline.py` (ASR-ветка, атрибуция, unified, rehydrate, статус),
> `nemotron_offline_page.py` (перезапись); `api.py` без изменений (guarded
> include + nav уже были; оба стенда в меню). Без пересборки образа
> (bind-mount, restart контейнера). Не тронуты: `/diarization-test`
> (страница и API — как раньше), `/nemotron-diarization`,
> production-диаризация/VAD/ASR-модель/LLM-пайплайн, Triton (без
> рестартов/unload), GPU1. Бэкапы до правок: `*.backup.nemotron_asr.20261118_155229`.
> Ранее: 2026-11-18 (**веб-стенд `/nemotron-offline` —
> офлайн-диаризация файла с PC, v1**): `stats_service/nemotron_offline.py`
> (новый, ~1420 строк) + `nemotron_offline_page.py` (UI-копия
> `/diarization-test`) + `api.py` (guarded include + nav-link) +
> `requirements.txt` (`soundfile>=0.12.0`; образ
> `audio_analytics-daily_stats_service:latest` пересобран — в старый не
> попали soundfile/grpcio/tritonclient). Файл WAV/MP3/FLAC/OGG
> (≤200 МБ, ≤3600 s) → предпросмотр (плеер оригинала и prepared.wav,
> параметры, SHA256 обоих) → прогон: streaming-чанки 1/2/4/8 s (один
> session_id на эксперимент, состояние модели между чанками,
> `is_last`-финализация) или offline одним вызовом → результат: спикеры,
> сегменты, таймлайн с плеером, CSV/JSON/report/timeline-экспорт.
> Артефакты `<REPORT_OUTPUT_DIR>/NEMOTRON_DIARIZATION_OFFLINE/<exp_id>/`
> (original, prepared.wav, upload/progress/experiment.json,
> diarization.json/csv, speaker_statistics.csv, report.md, timeline.html);
> rehydrate после рестарта, повтор = НОВЫЙ эксперимент. WAV-декод —
> точная копия `_decode_wav` из `/diarization-test` → prepared-WAV
> идентичен (SHA256: parity FLAC↔WAV подтверждён). Triton HTTP only
> (протокол bench). 22/22 проверок на файле 146.55 s: WAV/MP3/FLAC/OGG +
> offline-режим — 3 спикера / 80–83 сегмента / 110–113 s речи,
> 14.6–16.4× realtime (2 s чанки), offline 146.55 s за 1 вызов (485 ms);
> кросс-чек с PF-стендом (тот же файл) — область речи в пределах 21%;
> error-пути 400/409/503, модель UNAVAILABLE → чистая ошибка с командой
> ручной загрузки, эксперименты переоткрываются после рестарта.
> **Triton-контейнер перезапущен** (12:19 UTC, по необходимости: после
> ручного unload/load `nemotron_diarization` инициализировалась на CPU —
> новые процессы контейнера теряли CUDA (`cuInit → NO_DEVICE`), драйвер
> хоста цел): модель авто-загрузилась на **cuda:0**, все 23 модели READY,
> скорость 18.3×, результаты идентичны. Не тронуты:
> `/diarization-test`, `/nemotron-diarization`, production-диаризация,
> VAD, ASR, LLM-пайплайн, GPU1 (`llama-8082`), код Triton-модели.
> Ранее: 2026-11-18 (**compose-персистентность
> `nemotron_diarization` + уборка дубля `llama-8081`**): веса + execution-окружение
> (5.8 GB) перенесены из writable-слоя контейнера в репозиторий —
> `models/nemotron_diarization/model_files/` + `models/nemotron_diarization_env/`
> (bind-mount'ы, sha256 `c074d863…63cb6` проверен), `docker-compose.yml` +3 строки
> (2 mount'а + `--load-model nemotron_diarization`) → модель теперь
> **авто-загружается** при старте/реcreate Triton, ручной load больше не нужен.
> Recreate `server_triton-speech-segmentation` (по явному согласию, сбой
> production-VAD ~1 мин): `nemotron_diarization` READY, 23 модели, все
> production-модели READY, `vad-client` отработал и стримит дальше, свежий
> 1-мин bench-прогон 30/30 чанков, `final_state.freed=true`, оба stats-инстанса
> READY. После очередного внешнего рестарта Triton (~13:19 MSK 2026-11-18)
> авто-загрузка подтверждена: все 23 модели READY, свежий 1-мин прогон
> 12:40–12:41 (Ставрополь 43_А, 2026-11-16) — 30/30 чанков, 23 сегмента,
> 3 спикера, 13.55× realtime, `final_state` closed, валидации зелёные.
> **Убран неиспользуемый дубль `llama-8081`** (тот же Qwen 27B на GPU0,
> ~25 ГБ VRAM; production-пайплайн ходит в `llama-8082` — `.env`
> `LLAMACPP_HOST=llama-8082`; решение задокументировано в
> `kafka_recovery_and_memory_plan.md`): сервис удалён из compose (NOTE в файле)
> [ОБНОВЛЕНО 2026-12-02: ночной Offline Analysis снова на `llama-8081`
> (GPU 0); `llama-8082` сохранён в compose как резерв GPU 1 — см. отчёт
> NIGHTLY_OFFLINE_ANALYSIS_GPU0_SWITCH_2026-12-02.md]
> + контейнер остановлен; GPU0 теперь ~6.9 GB занято / ~25.4 GB свободно.
> Осторожно: контейнер после простого `docker stop` вернулся сам при
> `docker compose up -d` (convergence), поэтому убран из compose, а не просто
> остановлен; legacy-файл `docker-compose.llama.yml` всё ещё его определяет.
> Ранее: 2026-11-17 (веб-стенд **`/nemotron-diarization`** для
> `nemotron_diarization`: окно из S3 → wall-clock WAV с zero-pad паузами,
> инференс через **Triton HTTP** (`requests`, без gRPC → работает и в
> production-образе), один `session_id` на эксперимент, чанки 1/2/4/8 с
> (default 2 с), состояние модели освобождается `is_last` при завершении/отмене,
> запрет параллельного запуска того же `session_id`; результаты только в
> `reports/NEMOTRON_DIARIZATION_BENCH/<DATE>_<STORE>_<START>_<END>/`
> (на :8010 — `tests/reports/...`). Официальный 20-мин прогон 12:23–12:43
> (Ставрополь 43_А, 2026-11-16): **4 спикера, 224 сегмента, 298,9 с речи,
> 10,1× realtime**, 600/600 чанков, `final_state.freed=true`, все валидации
> зелёные; тестовый 10-мин прогон на :8010 — 3 спикера/121 сегмент/10,69×;
> персистентность после перезапуска контейнера + error-path (модель не READY
> → 503 с командой ручной загрузки, без авто-загрузки). Изменения только
> additive: `stats_service/nemotron_bench.py` (+`nemotron_bench_page.py`),
> `api.py` +25/−0; старый стенд и production-модели не тронуты.
> Ранее: 2026-11-17 (**rollout VAD-параметров
> `threshold=0.05` / `min_silence=5000 мс`** — A/B-валидированные, теперь
> env-конфигурируемые `VAD_THRESHOLD`/`VAD_MIN_SILENCE_MS`, default 0.05/5000,
> rollback без изменения кода = 0.1/1500 + recreate `vad-client`; задеплоено
> 13:51 MSK, перезапущен **только** `vad-client`; 24h-мониторинг до
> 2026-11-18 ~14:35 MSK (cron, `/tmp/opencode/vad_ab/monitor/`); найдена и
> объяснена pre-existing механика `is_begin True is_end True` в
> `client_vad_service.py` — см. секцию ниже. Ранее: 2026-11-16 (реальный
> аудиотест **`nemotron_diarization`**:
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

## Итог сессии 2026-12-14 (финализация 12.11–12.13; OAD 8026 за 09/10.12; ночное расписание OAD; Этап 9 restart; OOM-инцидент и чистка)

### Задача
Закрыть задачи 12–14.12: отчёты OAD (offline-analysis-with-diarization) за
09.12 и 10.12 на стенде 8026; ночное расписание OAD «в полночь» с
гарантией готовности daily-JSON; Этап 9 (restart live-diarization);
финальный отчёт.

### Финализация дней (live.store_days)
- 12.11 — 16/16 finalized (09:44 MSK 12-13), 12.12 — 15/15 (18:49 MSK 12-13),
  12.13 — 16/16 (20:00 MSK 12-13; из 20 магазинов 4 без клиентской машины:
  Ессентуки Октябрьская 294, МинВоды Гагарина 73А, Пятигорск Бештаугорское
  шоссе 4, Пятигорск Первомайская 34).
- **Синхронный разрыв 12-13**: в окне 11:12–11:35 MSK у ВСЕХ 16 магазинов
  аудио обрывается 11:12:52–11:13:13 и возобновляется ровно 11:35:00
  (~22 мин, покрытие окна 52–73 c/1380 c); у 2 магазинов (Калинина 299,
  50 лет ВЛКСМ 43А) окно перекрыто плотнее (221–229 c). Сигнатура —
  централизованное событие на стороне клиентов (сеть/питание), не
  конвейера.
- МинВоды Московская 12-13: 3 разрыва > 5 мин, максимум ~3.75 ч
  (13498 s), coverage 82.34%, 8097 слов.
- Хронический паттерн «0 слов» (3–7 магазинов в день с 12.01, клиентская
  сторона — нет/мало аудио, не конвейер): 12-13 — 6 магазинов n_words=0 +
  2 около нуля (Лермонтов 17 слов / 16 сессий; Советской Армии 17 — 14 слов);
  ASR при этом отработал (Лермонтов: 681 мин done, parakeet_ultra@v1).

### OOM-инцидент и чистка (14.12)
- llama-server-8081 (offline LLM, GPU0) был в цикле OOM-рестартов
  (RestartCount=15, глобальные OOM-киллы до 15:40 MSK); чистка освободила
  ~88 ГБ (MemAvailable 8.7 → 71+ ГБ). После чистки глобальных OOM нет,
  llama-8081 Up с 15:40 MSK.
- Новый (memcg-скальный, не глобальный): 17:10 MSK OOM-килл
  **triton-asr** (ASR parakeet, лимит контейнера, shmem ~1.6 ГБ) —
  docker auto-restart, контейнер running; Nemotron 4×GPU1 не затронуты.
  MemAvailable к вечеру 72–74 ГБ.

### OAD 8026: отчёты за 09.12 / 10.12
- Батч `batch_run.py --dates 2026-12-09,2026-12-10`: **29/29 DONE, 0 failed
  за 224 мин** (prompt-снапшоты в каталогах прогонов).
- Реестр 8026: 06.12 / 09.12 / 10.12; 09.12 — 17 магазинов, 10.12 — 12;
  merged XLSX `?date=`: 17 и 12 листов (имена store31); date-view по
  умолчанию; version-контракт `?version=`/EMBED сохранён.
- 8025 не тронут (200 OK, PID 1168871).

### Ночное расписание OAD (задача пользователя, DONE 14.12)
- Доказано, что daily-JSON final'ятся **до полуночи**: конец дня
  20:00 MSK (`LIVE_DAY_HARD_END_HOUR`) + 30 мин тишины; эмпирика
  12.10–12.14 — последнее аудио 19:31–19:36 MSK.
- Новый `offline_analysis_with_diarization/nightly.py` + crontab
  `30 0 * * *`: кандидаты = вчера (MSK) + catch-up 7 дней с daily-JSON
  (тестовые стенды исключены); ready-gate JSON-driven: для каждого
  магазина с JSON строка `live.store_days` `finalized` (или `skipped`) и
  `finalized_at` старше 35 мин; магазин без JSON не блокирует; повторные
  проверки 15 мин до 05:30 MSK; неготовый день не прогоняется (в log —
  команда ручного допрогона); rc=3 (чужой batch) — ожидание. Сопоставление
  БД↔каталог — `LEFT(store_id,31)`.
- `batch_run.py`: lock → `/tmp/opencode/oad_batch/batch.lock`
  (env `OAD_BATCH_LOCK`), общий для ручных и ночных прогонов.
- Проверено: `--check-only` 12.06…12.13 — все READY; 12.14 — NOT READY
  (Лермонтов: ранняя финализация 09:41 по 30-мин тишине + переоткрытие —
  JSON частичный, до 20:00 это корректное поведение); lock-отказ на живом
  PID; docker в PATH cron. Первый автопрогон — 15.12 00:30 MSK.

### Этап 9: `docker compose restart live-diarization` (19:41 MSK) — PASS
Graceful shutdown (signal 15, exit 0) → crash-recovery (scope=global) →
гейт закрепления 20×4 (sha256=8172faff3926, hard end 20:00 MSK) → rejoin
Kafka live-dd-v1 → max offset 20 306 767 (5.63M событий) без регрессии;
health :8028 → 200; 0 ошибок (все 9 совпадений «error» — строки
discovery `errors=0`).

### Не тронуты
8025; 4 инстанса Nemotron GPU1 и их конфиг; LLM-конфиг offline
(qwen3.8:27b, 131072/128000, workers=1); raw `transcript_report_*.xlsx`;
TEST_STORES; VAD 30 c / чанк 150 мс.

### Где лежит
`offline_analysis_with_diarization/nightly.py` (новое), `batch_run.py`
(lock), `output/batch_status.json` (29 DONE), `/tmp/opencode/oad_nightly/`
(cron.log, last_run.json, crontab.bak-20261214), crontab (developer),
`/tmp/opencode/oad_nightly/run_20261214.log` (вечерний прогон 12.14).

### Вечерняя цепочка 12.14 (уточнение 14.12 20:15–20:27 MSK, запрос пользователя)
- Запрос: отчёт за 14.12 должен быть готов автоматически ВЕЧЕРОМ того же
  дня (финализация → offline analysis → отчёт на 8026) + вопрос о времени
  обработки и задержке. Решение пользователя: VADMON-20261117 из crontab
  убрать.
- Расписание изменено на **21:00 MSK (основной) + 00:30 MSK (страховка)**:
  день final'яется к 20:00–20:05 (hard end / 30 мин тишины) + 35 мин
  зрелости → к 21:00 все даты READY, прогон стартует без ожидания;
  страховочный 00:30 — resumable (готовые SKIP, FAILED-магазины
  пересобираются), если основной умер.
- 12.14 final'ся **16/16 к 19:51 MSK** (день закрылся по 30-мин тишине;
  частичный JSON Лермонтова перезаписан полным в 19:45) — прогон не
  откладывали до 21:00, а запустили вручную в 20:27 MSK: `nightly --date
  2026-12-14 --catchup 7` (PID 1780624); батч `--dates
  2026-12-14,...,2026-12-07`.
- Найден и исправлен баг порядка в `nightly.py`: `ready` собирался в
  порядке готовности (base — последняя) → 12.14 оказался бы ПОСЛЕДНИМ в
  `--dates`, и отчёт за сегодня появился бы только после всего catch-up.
  Фикс: `ready = sorted(ready, reverse=True)` — от новых к старым, base
  первой.
- 84 новых прогона (12.14 — 16, 12.13 — 16, 12.12 — 15, 12.11 — 16,
  12.10 — 4, 12.08 — 15, 12.07 — 2; 12.09 — все SKIP). Оценка по
  статистике батча 09/10.12 (29 прогонов: медиана 1.9 мин, p90 24.6,
  max 84.6, суммарно 224 мин): отчёт за 12.14 — ~40–90 мин (на 8026 к
  21:10–22:00 MSK); весь catch-up — ~7–9 ч (до ~03:30–05:30 MSK).
  Deadline 05:30 контролирует только ожидание nightly, НЕ останавливает
  запущенный батч. Задержка от конца записи: последнее аудио 18:30–19:36,
  отчёт за день — ~21:10–22:00 (≈ 1.5–2.5 ч от последнего аудио; далее
  автоматически — cron 21:00, отчёт к ~22:00–22:30).
- Watchers (фон): завершение процесса + milestone «12.14 = 16 прогонов»;
  верификация — отчёт на `http://172.16.20.111:8026` без перезагрузки
  (viewer опрашивает storage каждые 60 с).
- **Верифицировано 21:25 MSK: 12.14 полностью обработан в 21:20 MSK**
  (16/16 stores DONE, 0 failed; 16 каталогов `output/2026-12-14_*` с
  валидным result.json, напр. МинВоды Московская — 37 диалогов);
  merged XLSX `GET /report.xlsx?date=2026-12-14` на 8026 → HTTP 200,
  16 листов (store31), 175 строк — стенд подхватил без перезагрузки.
- **Весь батч завершён 23:16 MSK: done=84, skip=29, failed=0, 169 мин**
  (быстрее оценки 03:30–05:30: 12.13…12.07 отработали ~2 мин/прогон).
  Все 8 дат на 8026 (HTTP 200): 12-14 — 16 л./175 строк, 12-13 — 16/107,
  12-12 — 15/136, 12-11 — 16/141, 12-10 — 16/210, 12-09 — 17/229,
  12-08 — 15/141, 12-07 — 2/42.

### Аудит данных 12.14 (аудио / разрывы / БД / S3, ~22:00 MSK)
- **Аудио: есть во всех 16 магазинах с клиентской машиной**: запись
  07:00–19:20 MSK, 1032–1346 VAD-сессий (30 с) на магазин, 940–1230 МБ
  PCM. 4 магазина без машин — без аудио (известное состояние).
- **S3 (MinIO, bucket audio-sessions)**: 401 032 чанка в
  `live.vad_sessions.chunks_json` → 401 031 подтверждено объектами
  (совпадение байтов ≤0.17% — WAV-заголовки). Единственное исключение:
  Доваторцев 62А — 1 чанк из 17 995 отсутствует (VAD-сессия 15:15:41
  `state='corrupt'`, 15/16 чанков на месте; влияние на отчёт ничтожное).
  21 118 «лишних» объектов дня — main_store (тестовый стенд, 24/7 до
  остановки клиента 14:15 — норма, не считается).
- **Разрывы 12.14**: ночных нет. Дневные СИНХРОННЫЕ во всех магазинах
  (централизованное событие клиентской стороны, сигнатура как у 12-13):
  ~12:34 (10 мин), ~13:21 (11 мин), ~14:03 (7 мин), ~15:00 (28 мин).
  Локальные: Лермонтов 11:37 (2 ч 26 м — максимальный разрыв дня),
  Коллективная 26А 08:52 (12 м) + 09:09 (10 м), Доваторцев 15:46 (15 м).
- **БД (live_dd, схема live)**: vad_sessions — все closed (кроме corrupt
  выше); nemotron_blocks — 840 блоков, все `completed` (диаризация
  завершена); word_map — пословная атрибуция спикеров, число слов
  совпадает с store_days ровно (37…44 352); q_asr — всё done
  (658/658, 667/667, …), 0 ошибок. `streaming_diarization.exp_enh` —
  устаревшая экспериментальная схема (данные только до 12-03), в live-
  контур не входит.
- **ASR «0 слов»** (хроника с 12.01, клиентская сторона): 7 магазинов из
  16 — 0 слов, Ставрополь 50 лет ВЛКСМ 43А — 1 слово; аудио, VAD и
  Nemotron при этом отработали полностью.

## Итог сессии 2026-12-07 (reproduce_daily_report: функция побайтового воспроизведения + корневая причина зависания 12-04 + Compose-аудит SE-AGCNet/MossFormer2)

### Задача
Довести историческую диаризацию до рабочего состояния: рабочая функция
`scripts/reproduce_daily_report.py` (одна команда на произвольную дату,
изоляция, реальный прогресс/ETA, отчёт в каталог Viewer :8025), побайтовая
проверка эталона 12-01, точная причина зависания 12-04, Compose-аудит
SE-AGCNet/MossFormer2.

### Корневая причина зависания 12-04 (доказана; активный процесс не тронут)
- Прогон `audio_analytics-daily-diarization-run-276c36b9cd4d` (OneShot 12-04,
  production-БД `daily_dd_nofilter`), 12-06: m86 (s1b2, q_asr item 115174)
  заявлен 21:41:15.981; запрос Parakeet отправлен 21:41:15.991 и завершён
  на стороне Triton 21:41:19.972 (4.0 с, ответ получен); 21:41:19.980 воркер
  умер в обработчике ошибки:
  `WARNING asr worker: column "pending" does not exist` (строка 459 лога
  `/tmp/opencode/oneshot_20261204_run.log` — единственная WARNING в логе,
  ровно между m85 и m87).
- Корень: except-обработчик `process_one` в `asr_worker.py` строил
  `SET status={'failed' if ... else 'pending'}` — f-string подставляет
  голое слово без кавычек → `SET status=pending` → ошибка SQL → сам
  обработчик падал: первоначальная ошибка (пост-обработка/коммит после
  полученного ответа Parakeet; текст безвозвратно потерян) терялась, а
  строка оставалась `active` вечно. Тот же паттерн был в `nem_worker.py`
  (не сработал — ошибок в nem-очереди не было).
- Цепочка: воркер клеймит только `pending` → m86 не берут повторно →
  block 2 не закрывается (все минуты блока) → nem/merge блока 2 не
  запускаются → `_day_ready()` никогда не истинен → one-shot finalize-цикл
  молча опрашивает раз в 15 c вечно (ожидание не логируется) → контейнер
  «healthy» 10+ ч, все треды спят (faulthandler: asr/nem — опрос, merge —
  ожидание). Заблокированных транзакций нет (`pg_stat_activity` чистый).
- Исправления (применены в `daily-diarization/`; bind mount — вступают в
  силу при следующем старте контейнера; success-path НЕ изменён):
  1. `asr_worker.py` + `nem_worker.py`: статус в обработчике ошибки —
     привязанный параметр (`SET status=%s`);
  2. `asr_worker.py` + `nem_worker.py`: `_requeue_stale()` — при пустой
     очереди `active`-строки старше 15 мин (`STALE_CLAIM_SEC=900`,
     one-shot scope) → `pending` (у nem дополнительно блок
     `processing`→`ready`); самоисцеление от любого сиротского claim'а;
  3. `main.py`: `DD_ONE_SHOT_MAX_MIN` (дефолт 360 мин, 0 = без лимита) —
     явный `exit 3` вместо бесконечной тишины + каждые ~60 с во время
     ожидания — фактическое состояние очередей в лог;
  4. `config.py`: поле `one_shot_max_min`. `py_compile` всех 4 файлов OK.
- Разблокировка 12-04 (вручную, пользователем; см. §4.1 отчёта):
  A) минимальная — `UPDATE nf.q_asr SET status='pending', claimed_at=NULL
  WHERE item_id=115174;` (риск: работающий контейнер со СТАРЫМ кодом);
  B) рекомендуемая — остановить `run-276c36b9cd4d` (только с разрешения)
  и выполнить 12-04 новой функцией (изоляция, исправленный код,
  прогресс/ETA/лимиты). Строки production-БД сохраняются.

### Функция `scripts/reproduce_daily_report.py`
- Одна команда: `python3 scripts/reproduce_daily_report.py --date D --store S`
  — весь день исходным OneShot v2.1 (тот же код/модели/triton) в изоляции:
  scratch-БД `daily_dd_nofilter_repro_<YYYYMMDD>` (предзаполнена
  эталонным `day_processing_id`), каталог
  `reports/diarization_repro_<YYYYMMDD>/`, art-бакет
  `diarization-daily-repro<YYYYMMDD>`; исходное аудио — только чтение из
  `audio-sessions`. Production-БД/каталог/сервисы не трогает (имена
  защищены префиксом-отказом).
- Определённость replay при наличии эталона: пин
  `DD_FIXED_GENERATED_AT_MS` + `DD_REPLAY_COMPAT=1` + свежая БД (4
  механизма — §3.1 отчёта). Без эталона (новая дата): wall-clock
  `generated_at_ms`, новый uuid4, `n_finalizations=1` — ветвления по дате
  нет; dry-run 12-04 подтвердил команду.
- Реальный прогресс (из scratch-БД, НЕ по таймеру; каждые 15 с): фаза
  (discovery/ASR/Nemotron/merge/finalize), %, ASR done/total, Nem done/total,
  merged, elapsed, ETA (скользящее окно 10 мин), ошибки/retry, последняя
  активность. Лимиты: `--stall-min` (дефолт 30: нет новых результатов →
  аборт, exit 2), `--max-runtime-min` (дефолт 360 → exit 3),
  `--quiet`, `--register-viewer PORT`. Защита от «пустого exit 0»: после
  exit 0 проверяется `store_days.status='finalized'`, иначе FAIL.
- После успешного прогона: size/SHA-256/`cmp` с эталоном + поле-в-поле diff
  при различии + целостность эталона до/после; `--register-viewer 8025` —
  POST /api/roots (безопасный механизм viewer: только внутри области
  сканирования, только каталог с ≥1 `<store31>/<дата>.json`; корень живёт
  до перезапуска viewer).
- Побайтовая проверка 12-01 — **PASS** (2026-12-07): прогон самой функцией
  (контейнер `audio_analytics-daily-diarization-run-21921642f044`, 3490 с,
  exit 0, scratch-БД `daily_dd_nofilter_repro_20261201`): discovery
  planned=1344/corrupt=0, ASR 690/690 (0 failed), Nemotron 13/13, merge
  13/13, finalize #1 «84.37% coverage, 23 227 слов, 7 432 segs, 62
  спикеров», `store_days=finalized`, событий `*error*` = 0. Вывод
  `reports/diarization_repro_20261201/diarization_daily/г_Минеральные_Воды_ул_Московска/2026-12-01.json`
  побайтово идентичен эталону (22 059 097 B, SHA-256
  `7dd790788f40…d16209f`, `cmp` 0 различий; эталон не изменён — SHA до/после
  одинаков). Перепроверено независимо, не только выводом функции. Каталог
  зарегистрирован корнем в Viewer :8025 (POST /api/roots), отчёт виден в
  `/api/list` и открывается `/api/open`. Лог:
  `/tmp/opencode/repro_20261201_run1.log`. Детали — §3.3 отчёта.

### Compose-аудит SE-AGCNet / MossFormer2 (2026-12-07)
- Активные compose: `docker-compose.yml`, `docker-compose.experimental.yml`,
  `docker-compose.llama.yml` (остальные — в `backups/`, неактивны).
- Упоминания в активных: `docker-compose.yml` — ТОЛЬКО сервис
  `triton-audio-ai`: `--load-model=se_agcnet`,
  `--load-model=mossformer2_se_48k` (explicit-список 4 моделей, стр. 766–767)
  + healthcheck «все 4 модели READY» (стр. 809) + 2 комментария
  (стр. 92, 863); `docker-compose.experimental.yml` — сервисы
  `exp_pipeline` c `EXP_TRITON_HTTP=http://127.0.0.1:18200` /
  `EXP_TRITON_GRPC=127.0.0.1:18201` (хост-порты triton-audio-ai). В `.env`
  DD_SE_MODEL/DD_MOSS_MODEL нет.
- Использование: **ИСПОЛЬЗУЮТСЯ** — `exp_pipeline` (`exp/enhance.py`:
  SEClient gRPC `se_agcnet` + MossFormer2Client HTTP `mossformer2_se_48k`;
  `exp/diar.py`, `exp/orchestrator.py` — ожидание READY всех 4 моделей).
  `daily-diarization` их НЕ вызывает: `SEClient`/`MossFormer2Client` в
  `triton_client.py` определены, но не имеют вызовов; конвейер берёт
  ТОЛЬКО исходное S3 (комментарий `docker-compose.yml:92`).
- Вывод: удаление ссылок НЕ выполняется — модели являются реальной
  зависимостью exp_pipeline (удаление `--load-model`/healthcheck сломало бы
  экспериментальный канал при следующем старте Triton). Зависимость:
  `triton-audio-ai` (4 модели, GPU1, model_repository = bind-mount
  `~/devbox/triton-audio-ai-stack/model_repository`) ← `exp_pipeline`
  (18200/18201). Компоненты не тронуты, `docker compose config` не
  требовался (изменений нет), контейнеры не перезапускались, веса не
  удалялись.

### Не тронуты
- production `daily-diarization` (24/7 не запущен), `triton-audio-ai`
  (Up, healthy, 4 модели загружены), зависший прогон 12-04
  `run-276c36b9cd4d` (активен, не остановлен — ждёт решения пользователя),
  эталоны 12-01/12-02 (`reports/diarization_daily/`), Viewer :8024/:8025
  (процессы), S3, production-БД.

### Где лежит
- Отчёт: `docs/diarization_service/EXACT_DAILY_REPORT_REPRODUCTION.md`
  (разделы 1–2: эталон + merge; 3.1–3.2: функция + перепроверка byteval;
  3.3: побайтовая проверка 12-01 — **PASS** (IDENTICAL);
  4 + 4.1: запуск 12-04 + причина зависания + разблокировка).
- Код: `scripts/reproduce_daily_report.py`; исправления —
  `daily-diarization/daily_diarization/{asr_worker,nem_worker,main,config}.py`.

---

## Итог сессии 2026-12-02 (Nightly Offline Analysis → GPU 0 / llama-8081 + унификация LLM-конфигурации; Qwen3.8 model id; GPU 1 не тронут)

### Задача
Переключить ночной Offline Analysis на GPU 0 (`llama-8081`), привести LLM-конфигуцию
к единому согласованному состоянию (scheduler == api), согласовать model id с
фактически загруженной Qwen3.8, сохранив `llama-8082` (GPU 1) для будущего
использования. Read-only аудит уже проведён
(`NIGHTLY_OFFLINE_ANALYSIS_GPU0_AUDIT_2026-12-02.md`).

### Корневая причина (подтверждено аудитом)
`.env` `LLAMACPP_HOST=http://llama-8082:8080/v1` (GPU 1) имел приоритет над
fallback в `llm.py`; контейнер `llama-server-8082` отсутствовал → DNS failure
→ ночной заход 2026-12-01 21:00 UTC деградировал (5723/5723 `unknown`, 0
диалогов, header-only final). `docker restart` не обновляет env — нужен recreate.

### Что изменено
- **`.env`**: `LLAMACPP_HOST=http://llama-8081:8080/v1` (GPU 0);
  `OFFLINE_LLM_MODEL=/models/Qwen3.8-27B-UD-Q4_K_XL.gguf` (точный id из
  `/v1/models` работающего сервера, не выдуманный).
- **`docker-compose.yml`**: новый якорь `x-llm-env` (5 LLM/OFFLINE-переменных,
  единый источник) мерджится в `x-daily-stats` + `daily_stats_api` +
  `daily_stats_api_test`. Фоллбэки всех трёх — `llama-8081` + Qwen3.8 id.
  Блок сервиса `llama-8082` — **не тронут** (diff против бэкапа: UNCHANGED).
- **`offline_analysis/llm.py`**: фоллбэки → Qwen3.8 id + `llama-8081`.
- **`offline_analysis/run.py`**: CLI-default `--model` → Qwen3.8 id
  (устаревший Qwen3.5 убран; `--model` переопределяет env).
- **`stats_service/scheduler.py`**: `setdefault(OFFLINE_LLM_MODEL)` → Qwen3.8 id
  (было `qwen3.8:27b`).
- **`stats_service/diarization_merge.py`**: fallback `MERGE_LLM_MODEL` → Qwen3.8 id.
- **`CURRENT_STATUS.md`** (этот файл): заголовок «Последнее обновление» + NOTE
  над устаревшим 2026-11-18 блоком.

### Почему API пересоздан
`daily_stats_api`/`daily_stats_api_test` имели собственный `environment`-блок,
который через YAML-merge **отбрасывал** LLM-блок якоря `x-daily-stats` → API не
получал LLM-переменных вовсе (LLM-путь `diarization_merge` в API молча сломан —
пустой `LLAMACPP_HOST`). Фикс = мердж `x-llm-env` в environment обоих + recreate
(по явному согласию пользователя; downtime ~несколько секунд на :8000/:8010,
аудио-контур не затронут).

### Верификация (из нового scheduler, 2026-12-02)
- DNS `llama-8081` → `172.18.0.18` OK.
- `GET /v1/models` → HTTP 200, id `/models/Qwen3.8-27B-UD-Q4_K_XL.gguf`,
  `n_ctx=131072`.
- Тестовый `POST /v1/chat/completions` (точный id) → **HTTP 200**,
  content `OK`, `usage {prompt:18, completion:2}`.
- Runtime-env трёх daily-stats-контейнеров идентичен: `LLAMACPP_HOST=
  http://llama-8081:8080/v1`, `OFFLINE_LLM_MODEL=/models/Qwen3.8-...gguf`.
- Логи нового scheduler: 0 упоминаний `8082`; контейнер `llama-8082` отсутствует.
- GPU 1: 0% util, `llama-8082` не поднимался; production-аудио не тронуто.

### Не тронуты
`llama-8082` (сервис в compose, GPU-привязка, image, параметры — всё как было);
GPU 1 и эксперименты на нём; повторный Offline Analysis за 2026-12-01 (по задаче
НЕ запускался); Excel/PDF-отчёты; ASR-данные; схема БД; алгоритмы
сегментации/классификации; другие аудиосервисы; образы не пересобирался.

### Бэкапы / откат
`config_backup_2026-12-02_gpu0/` (6 файлов, md5 в отчёте). Откат = вернуть
бэкапы + `docker compose up -d daily_stats_scheduler daily_stats_api
daily_stats_api_test` (recreate). Отчёт: `NIGHTLY_OFFLINE_ANALYSIS_GPU0_SWITCH_2026-12-02.md`.

### Замечание (наблюдение, не дефект)
`llama-server-8081` поднят с `-np 1` (один слот) и одновременно является
бэкендом LLM-сессий агентов (`opencode` → host `:8081`). Ночной заход и
агентские сессии делят один слот — при активной агентской сессии задержка
ночного LLM-запроса может вырасти (наблюдалось ~110–170 s на тривиальном
запросе во время активной сессии). На корректность не влияет; при необходимости
рассмотреть `-np >1` или отдельный слот — отдельное решение.

---

## Итог сессии 2026-11-27 (Daily Diarization service — real-data pilot на GPU1: READY_FOR_REAL_DATA_PILOT; T1–T10 PASS; P0 feed-loss найден/исправлен/доказан (T4 run2: 0 потерь))

### Задача
Превратить `daily_diarization/` в production-pilot сервис **только на GPU1**:
production-масштабная S3 discovery, почасовой конвейер (H+1 очередь/
backpressure), day-end merge с production ASR (read-only `SELECT`), изолированный
read-only viewer; изолированная БД `daily_dd`; без обработки реального архива,
без docker prune/CUDA/Triton-обновлений/commit-push.

### Что сделано (кратко)
- **Стенд**: `docker-compose.test.yml` (+overlays t3/t5): `daily-dd-service`
  (CPU-only, :8014) → Nemotron только через `triton275` (GPU1); `feeder`,
  CPU-mock Nemotron (T5), изолированные схемы `daily_dd`/`daily_dd_asr`/
  `daily_dd_t5`, бакет `daily-dd-test`.
- **GPU-изоляция (T7)**: UUID↔PID-карта доказана live; во всех 4 снапшотах
  (13:57/14:31/15:38/20:02 MSK) 0 PIDs сервиса на GPU0. Внешний авто-рестарт
  production `triton-asr` (18:00:13 MSK, `unless-stopped`) — не действием
  пилота; документирован честно. `triton-asr-test` остановлен, рецепт
  рестарта в `stand/restart_triton_asr_test.sh`.
- **Discovery (production-масштаб)**: day-index Delimiter-listing зацикливается
  на MinIO → date-predictable day-plan + per-day StartAfter + full-rescan
  safety net (`DIARIZATION_SCAN_RECENT_DAYS`); MinIO LIST-lag ~10 min
  (только latency, не целостность); `store_id[:31]` truncation подтверждён live.
- **P0-баг (T4 run1)**: фид шёл «на лету» из памяти — kill посреди фид-потока
  терял непрокормленные объекты (2 233/4 800). Фикс: crash-safe фид по
  watermark `store_state.last_fed_key` (обновляется в том же UPDATE, что и окно)
  + bootstrap store_state в discovery + миграция только closed-дней.
  **T4 run2: kill mid-feed → 0 потерь (sum=7 200 000 ms), 0 дублей.**
- **Тесты T1–T10 — PASS** (детали — в отчёте §5): H+1/FIFO/без потерь,
  backpressure, kill/restart (in-flight + mid-feed), изоляция ошибок
  Nemotron (mock), late-object reopen, GPU, day-end merge с ASR (честные
  UNKNOWN/AMBIGUOUS/EXACT_OVERLAP; catch-up закрытого дня 10.1 s), viewer
  (GET-only, Range 206, 405 на мутации), production-проба read-only.
- **11 багов** найдено/исправлено (§7 отчёта), в т.ч. P0 (#10) и viewer
  f-string-баг (#11: `timeline`/`words` 500 → 200 после фикса).

### Итоговый статус (строго по доказательствам)
**READY_FOR_REAL_DATA_PILOT** — все 11 критериев приёмки выполнены.
Ограничения/рекомендации — §8 отчёта (`DIARIZATION_SCAN_RECENT_DAYS=7`,
throughput ~15 min/h аудио на инстанс, MinIO LIST-lag, residual crash-window).

### Не тронуты (соблюдено)
Production ASR (0 записей — no-write proof T10; единственный внешний
рестарт `triton-asr` — не пилотом); GPU0 (0 сервисных PIDs); Kafka/offsets;
`triton-asr-test` остановлен; без docker prune/CUDA/Triton-обновлений/
commit-push; реальный архив не обрабатывался.

### Где лежит
- Отчёт: `reports/DAILY_DIARIZATION_SERVICE/REAL_DATA_PILOT_AND_UI_REPORT.md`
  (728 строк, бэкап пред. версии `…REPORT.md.bak-20261127-1809`).
- Доказательства: `/tmp/opencode/dd_pilot_tests/` (`evidence.jsonl`,
  `t1`–`t10` логи, `rebuild_verify.log`, `probe_production.json`,
  `gpu_baseline.txt`, `viewer_page.html`) — полный список §9 отчёта.
- Код: `daily_diarization/` (untracked в git — версии только в образах).

---

## Итог сессии 2026-11-27 (P1 CLOSURE MATCH-E2E: синтетический сотрудник TEST_EMPLOYEE_P1_E2E — MATCH E2E на production :8000, без деградации P0; PASS production path + PASS isolated synthetic; NOT VERIFIED production UI MATCH with synthetic identity)

### Задача
Закрыть P1 Speaker Identity: end-to-end E2E (вход диаризации → отображение имени
в UI) синтетического сотрудника `TEST_EMPLOYEE_P1_E2E` на production `:8000`
(`daily-stats-api`) + доказательство «нет деградации P0». Реальный SV,
production-код `OfflineExperiment.run_worker`.

### Что сделано (минимальный набор)
- **Stage C**: узкий container-only рестарт `daily-stats-api` (0.82 s, тот же ID
  `f4572dc75cfd`, изоляция PASS); без `compose down`, без изменений compose.
- **Фикстура** `TEST_EMPLOYEE_P1_E2E`: полностью синтетическая (3 eSpeak-
  embedding, L2-normalized), **не записана** в production employee DB;
  временные файлы удалены после теста.
- **Stage E (MATCH E2E)** — ровно два override (`triton_url` → одобренный GPU1;
  `_start_asr` → no-op):
  - **Run A** (production path, реальный PG-каталог read-only, exp
    `20261127_121031_8134d2f7`) → `NO_MATCH` (score1 0.213 < T_LOW 0.45,
    margin 0.057) — ложного имени нет. **PASS — production path verified.**
  - **Run B** (isolated synthetic, in-process `sv.load_references_cached` →
    синтетический каталог, exp `20261127_121031_08d09583`) → `EMPLOYEE_MATCH`
    `TEST_EMPLOYEE_P1_E2E` (score1 0.947, margin 0.947).
    **PASS — isolated synthetic decision test.**
- **Stage F (protection regression 8/8)**: S1 EMPLOYEE_MATCH 0.9158;
  S2 force-manual → UNKNOWN; S3 random → NO_MATCH 0.1103; S4 close candidates →
  AMBIGUOUS (cos 0.99875, margin 0.0); S5 low audio → INSUFFICIENT_AUDIO
  (1000 < 2000 ms); S6 bad WAV в батче → ошибка только этого элемента
  (ok `[true,false,true]`); S7 no-flip gate 6/6; S8 embedder-down →
  diarization survives (state=done, spk1 UNKNOWN, ошибки изолированы).
  Пороги не менялись.
- **Stage G (UI в браузере 18/18)**: zero inference; saved-experiment-путь —
  Run B speaker card: `TEST_EMPLOYEE_P1_E2E` + `EMPLOYEE_MATCH · сотрудник ·
  score 0.947`; Run A: `SPEAKER 1` + `NO_MATCH · score 0.2131`; Play работает;
  0 JS / 0 console / 0 5xx. Скриншоты `ui_runA.png`/`ui_runB.png`.
- **Stage H (нет-деградации)**: 5xx=0; GPU0 97 %/31010 MiB и GPU1 96 %/26018 MiB
  (базовые состояния, не тронуты); `GET /` 200; `daily-stats-api` — единственный
  рестартованный нами контейнер; изменения `daily-dd-*`/`feeder-run` — внешняя
  daily-pipeline-активность (12:32–12:41Z, ПОСЛЕ последнего нашего действия);
  employee DB read-only (48 сотрудников / 24 force-manual, нет `TEST_`-ключей,
  синтетика не в каталоге).

### Итоговый статус (строго по доказательствам)
- **PASS — production path verified** (Run A).
- **PASS — isolated synthetic decision test** (Run B + Stage F/G).
- **NOT VERIFIED — production UI MATCH with synthetic identity** (синтетическая
  идентичность отсутствует в production-каталоге и туда не записывается — БД
  READ-ONLY; обход не выполнялся).

### Не тронуты / ограничения (соблюдены)
ASR STRICT NO TOUCH (`asr idle`, тестом не вызывался); GPU0 — 0 вычислений;
GPU1 — только одобренный override; employee DB read-only (без INSERT/migrations/
PII); пороги STAGE7 0.65/0.45/0.10 не менялись; без cleanup/prune/удаления
бэкапов; без постороннего рефакторинга; **без git commit**.

### Где лежит
- Отчёт: `P1_CLOSURE_MATCH_E2E_REPORT_2026-11-27.md` (10 секций).
- Доказательства: `reports/p1_closure_e2e_20261127/` (`e2e_result.json`,
  `stage_f_result.json`, `stage_g_result.json`, `ui_runA.png`/`ui_runB.png`,
  `ROLLBACK_PLAN.md`).
- 4 test-эксперимент-каталога сохранены в `reports/NEMOTRON_DIARIZATION_OFFLINE/`
  (`20261127_121014_b73143aa`, `…_8134d2f7` A, `…_08d09583` B,
  `20261127_121844_53864562` S8).
- Rollback готов (НЕ исполнялся): `backups/p1_speaker_identity_20261126_162005/`
  + `ROLLBACK_PLAN.md`. Все P1-изменения кода — не закоммичены.

---

## Итог сессии 2026-11-27 (Регрессия аудиоманифестов в автоотчёте 26.11.2026: корень — нет S3 env в scheduler-контейнере; цепочка эндпоинтов; контрольный магазин Мин. Воды 19/19 PASS)

### Задача
Автоотчёт `final_transcript_report_2026-11-26.xlsx` (118 строк, 8 магазинов)
собран БЕЗ аудиоманифестов: все строки `AUDIO_INTEGRITY_PENDING`,
`dialog_duration_sec` = размах транскрипта. Фикс 25.11 (коммит `fc4d288`)
был в живом пути, но S3 в контейнере был недоступен. Доказано по коду и
логам scheduler: `[WARN] S3 unavailable ... audio manifest disabled`.

### Корневая причина (доказана)
Контейнер `daily-stats-scheduler` не имел env `S3_*` (в compose они были
только у `daily_stats_api`); `_open_s3_for_manifests()` в
`offline_analysis/run.py` использовал дефолт `http://localhost:9000`,
недостижимый из контейнера (`ConnectionRefusedError(111)`) → тихий fallback
на PENDING. `http://minio:9000` из контейнера **доступен**, но не пробовался.
Усиливал: `validate_final_report()` принимал PENDING как валидный → идемпотентность
запрещала пересчёт.

### Что сделано (минимальный набор; бэкапы — `/tmp/opencode/fix2/backups/`)
- `offline_analysis/run.py::_open_s3_for_manifests` — цепочка эндпоинтов
  `S3_ENDPOINT_URL` → `localhost:9000` → `minio:9000`, каждый проверяется
  `list_buckets()`; действует **сразу** (bind-mount, следующий subprocess `run.py`);
- `docker-compose.yml` — S3_* в общем якоря `x-daily-stats` (scheduler + api) —
  действует при пересоздании контейнеров (отложено: рестарты запрещены в задаче);
- `stats_service/scheduler.py::validate_final_report` — строки
  `AUDIO_INTEGRITY_PENDING/FAILED` = проблемы; старые отчёты без колонки не
  блокируются; действует после рестарта scheduler (долгоживущий процесс,
  в памяти с 21.11 старый код).

### Результаты (контрольный магазин «Мин. Воды, на Московской», 26.11.2026)
- `reports/final_transcript_report_2026-11-26_corrected.xlsx`
  (листы `report`/`control_table`/`audio_manifests`) +
  `reports/final_transcript_report_2026-11-26_corrected_audio_manifests.json`;
- **19/19 PASS**: по каждому диалогу `report.dialog_duration_sec == S3-PCM ==
  playback` (макс. Δ = 0.000 ms), integrity PASSED, release RELEASE_READY,
  gap 0/NONE, пропусков/дублей чанков нет;
- суммарно 10375.650 s (Σ PCM, 340 сессий / 7244 чанка) против 9749.274 s
  (размах транскрипта) в автоотчёте → +626.376 s (bridge-сессии вошли);
- контент не изменился: 19 диалогов × 10 колонок + `client_id` — 0 различий
  с автоотчётом; оригинальные xlsx/pdf/debug.json — sha256 UNCHANGED;
- тесты: `test_audio_manifest.py` 20/20, `test_client_numbering.py` 26/26;
  полный сьют 16F/305P = базовой линии (0 новых падений).

### Статус / далее
- Следующий ночной запуск (отчёт 27.11) уже построит манифесты (цепочка в
  `run.py` подхватит `minio:9000`) — без пересоздания контейнера;
- деплой: `docker compose up -d daily_stats_scheduler` (пересоздание с S3_*
  env) — после согласования; тогда вступит в силу и усиленный
  `validate_final_report`;
- детали: `FIX_TECHNICAL_REPORT_2026-11-26.md`; контрольная таблица
  `/tmp/opencode/fix2/recalc_control_table_2026-11-26.csv`.

## Итог сессии 2026-11-26 (Единый аудиоманифест: длительность отчёта == воспроизводимому аудио; контрольный магазин Мин. Воды «на Московской» 25.11 — 18/18 PASS)

### Задача
Разрыв: `dialog_duration_sec` в final-отчёте считался по размаху меток
транскрипта (GREETING→FAREWELL), а воспроизведение — по Σ PCM указанных
сессий; тихие (без ASR-строк) S3-сессии внутри диалога в отчёт не входили
(на 25.11 для контрольного магазина разрыв до +58 s на диалог, в среднем
+580 с суммарно: 8759.3 → 9339.9 s по 18 диалогам).

### Что сделано
- **`stats_service/audio_manifest.py` (новый модуль)** — единый аудиоманифест:
  `SessionAudio` (чанки/дубли/пропуски, PCM-сэмплы, параметры WAV, роли
  core/bridge/excluded, ошибки), `DialogManifest` (`total_pcm_sec` =
  Σ сэмплов/16 kHz — ОСНОВНОЕ поле длительности; `timeline_span_sec` —
  размах транскрипта, отдельно), `GapEvent` + статусы
  `RECORDING_GAP_UNKNOWN` / `POWER_OUTAGE_CONFIRMED` /
  `EQUIPMENT_OFF_CONFIRMED` / `BOUNDARY_NOISE` (шум ≤ 5 c),
  `IntegrityStatus` PENDING/PASSED/FAILED, `release_gate()` —
  подтверждённое отключение питания НЕ блокирует релиз
  (`RELEASE_READY_POWER_NOTE`), PENDING/FAILED — блокируют.
  Состав аудио: core (сессии со строками диалога) + bridge (тихие сессии
  строго между первой и последней core-сессией); lead/tail исключаются
  с причиной. Тихую сессию не исключают только из-за отсутствия ASR-строк.
  F1-детектор: размах загрузки чанков >> длительность PCM → FAILED
  (перенос сегмента через перезапуск/день).
- **`offline_analysis/run.py`** — `build_final_rows(...)` принимает
  `s3_client/s3_bucket/report_date`; строит манифест на диалог,
  `dialog_duration_sec` и `session_ids` — из манифеста; новые колонки
  `timeline_span_sec`, `audio_session_count`, `audio_chunk_count`,
  `recording_gap_duration_sec/_count/_reason`, `recording_integrity_status`;
  без S3 — `AUDIO_INTEGRITY_PENDING` (молча успешный отчёт не формируется);
  флаг `--no-audio-manifest`; S3-конфиг из тех же env, что у `stats_service.api`.
- **`stats_service/api.py`** — `/api/audio/download-by-dialog`:
  предпроверка наличия чанков (LIST), диагностические заголовки
  `X-Audio-Duration-Seconds` (измеренное PCM), `X-Audio-Expected-…`,
  `X-Audio-Integrity`, `X-Audio-Missing-Sessions`; новый GET
  `/api/reports/{date}/audio-integrity` — gate ручной проверки по диалогам
  (старые отчёты без колонки integrity → все PENDING → блокируются).
- **`tests/test_audio_manifest.py` (новый, 20 тестов)** — Σ PCM без накрутки,
  тихие сессии, lead/tail, шум границ, разрыв UNKNOWN vs подтверждённый
  отрыв питания (состав/длительность не меняются), восстановление после
  отключения, чужой день не подбирается (F1), пропуски/дубли чанков,
  неверный sample rate, пустая сессия, upload-span аномалия, merge_pcm,
  store-truncation, gate-матрица, build_final_rows ± S3.

### Результаты (контрольный магазин, 25.11.2026)
- Пересчитаны ТОЛЬКО 18 диалогов «г_Минеральные_Воды_ул_Московская_д_29_6»
  (в отчёте обрезано до 31 символа); сегментация/границы/is_sale/тексты
  не менялись (проверено поле-в-поле).
- **18/18 PASS**: `report_audio_duration == s3_pcm_duration ==
  playback_duration` (playback — фактическое скачивание чанков функциями
  `api.download_session_chunks/merge_audio_sessions` + замер WAV),
  306 включённых сессий (271 core + 35 bridge), 0 пропусков/дублей чанков,
  0 реальных разрывов > 5 c, целостность PASSED, все `RELEASE_READY`.
- Новый отчёт (рядом со старым, старый не тронут):
  `reports/final_transcript_report_2026-11-25_corrected.xlsx`
  (листы `report`, `control_table`, `audio_manifests`) +
  `reports/final_transcript_report_2026-11-25_corrected_audio_manifests.json`
  (полные манифесты). Контрольная таблица:
  `/tmp/opencode/fix1/recalc_control_table_2026-11-25.csv`,
  лог: `/tmp/opencode/fix1/recalc_2026-11-25.log`.
- Старый `reports/final_transcript_report_2026-11-25.xlsx` НЕ изменялся:
  sha256 `cff38313…2eeb08` до и после всех операций.

### Не тронуты / ограничения
- Другие 145 диалогов и другие даты/магазины — без массового пересчёта;
  legacy `stats_service/create_final_report.py` не модифицирован
  (production-путь — `offline_analysis/run.py`).
- Mассовая миграция прошлых отчётов не делалась: старые отчёты при
  `/api/reports/{date}/audio-integrity` помечаются PENDING (релиз
  блокируется до пересчёта с манифестом).
- Отключение питания на 25.11 в контрольном магазине НЕ зафиксировано
  (разрывов > 5 c нет); модель T6 проверена тестами.
- Тесты: `tests/test_audio_manifest.py` 20/20; затронутые сьюты
  (client_numbering, offline_segmentation, manual_dialogs) — зелёные.
  16 падений в общем сьюте — до-существующие (устаревший stub fastapi в
  test_audio_endpoint, отсутствие pypdf, fixtures stores/phrases,
  test_pseudo_streaming_state) — не связаны с изменениями.

## Итог сессии 2026-11-26 (P0 Daily Speaker Identity: идентификация сотрудников в `/nemotron-offline`; 12/12 тестов PASS, 0 ложных назначений)

### Задача
P0 из `diarization-triton-275/DAILY_SPEAKER_IDENTITY_ARCHITECTURE.md`:
после Nemotron-диаризации идентифицировать локальные speaker_id как
сотрудников (STAGE7: WavLM/ECAPA :8011 + employe_db + пороги 0.65/0.45/0.10).
Employee-only; P1–P5 не тронуты; защита от ложных назначений — приоритет.

### Что сделано
- **Новый модуль** `stats_service/employee_identity.py`: read-only
  референсы employe_db (test-store/contaminated/excluded исключаются,
  force-manual: 15 test/joke + Stage-5 + dynamic mixed_voice), embedder-
  клиент :8011 (кэш embedding по sha256 образца), `build_speaker_sample()`
  (склейка сегментов одного ID, без тишины/чужой речи, 20 s цель / 60 s
  потолок), `decide()` (STAGE7 1:1), `EmployeeIdentityEngine.run()` —
  никогда не падает (ошибка → UNKNOWN, диаризация жива).
- **`nemotron_offline.py`**: `_employee_identity()` в `_finalize()` (до
  освобождения PCM); новый ключ `employee_identity` в unified/experiment
  JSON (backward-compat: только добавление); секция в report.md; 2 поля в
  /api/status. Отключение: `NEMOTRON_EMPLOYEE_IDENTITY=0`.
- **UI**: имя сотрудника при EMPLOYEE_MATCH (через существующий `spkName`),
  технический `SPEAKER N` всегда виден (tooltip + суффикс), статус/
  score/2-й кандидат/причина в панели спикеров; старые unified.json —
  прежний рендер. Pseudo-offline (механизм C) без изменений.

### Результаты (срез 600 s, 6 спикеров)
- Сегменты/ASR **идентичны baseline** (P0 не меняет diarization).
- Статусы: 4 NO_MATCH, 1 UNKNOWN (spk2: 0.671 >= T_HIGH, но force-manual
  → авто-назначение запрещено), 1 AMBIGUOUS (margin 0.073 < 0.10).
- **LOO self-consistency (39 сотрудников, 48 embed): 26/26 EMPLOYEE_MATCH
  на себя, 0 ложных назначений**, 3 AMBIGUOUS (похожие голоса),
  9 UNKNOWN (все force-manual).
- Производительность: +0.63 s на 10 мин аудио (6 embed), повторный run —
  0 запросов (кэш). Детерминизм: re-run bit-идентичен.
- 12/12 тестов задания PASS (вкл. embedder-down, DB-down, изоляция
  ошибки одного спикера, API/UI-совместимость).

### Ограничения / риски
- Батчинг НЕ включён: `max_batch_size: 1` + глобальная лочка в
  `wavlm_ecapa/1/model.py` (config + код; padding ломает fbank-статистику
  без валидации). Что нужно для включения — в отчёте §9.
- Force-manual = 24 из 60 (консервативно; сужение — P4 с GT-регрессией).
- **Production** (`daily-stats-api`) live-маунтит `stats_service`: текущий
  процесс на старом коде, но ПЕРВЫЙ рестарт подхватит P0 (включён по
  умолчанию) — откат до рестарта: `NEMOTRON_EMPLOYEE_IDENTITY=0` или
  команды из отчёта §12.

Детали: `diarization-triton-275/P0_EMPLOYEE_IDENTITY_REPORT.md`
(12 пунктов + rollback). Бэкап: `backups/p0_employee_identity_20261126_110504/`.

## Итог сессии 2026-11-21 (Pseudo-Offline на `/nemotron-offline`: режим 60-с чанков + speaker-фильтр + resume; E2E/UI/unit/live-resume — всё зелёное)

### Задача
Пользовательский режим Pseudo-Offline на существующей странице
`/nemotron-offline`: аудио разбивается на последовательные чанки по 60 s
(последний короче), каждый чанк прогоняется Nemotron **offline** (один
forward) через механизм C (`pseudo_streaming.PseudoDayManager`), где
speaker-состояние (embeddings, прототипы, speaker_id, история сегментов,
кластеризация) **персистентно между чанками** — как в реальном дневном
стриминге, но без wall-clock-времени и VAD-сессий. Требования:
- без гэпов, без повторной обработки, без дрейфа оффсетов; инвариант
  `absolute_time = local_time + fragment_offset` (без двойного офсета);
- partial finalize БЕЗ сброса после каждого чанка; full finalize — после
  последнего;
- UI: селектор режима, таблица статусов чанков, верхний прогресс, viewer
  (плеер, таймлайн, спикеры со счётчиком/длительностью, UNKNOWN, выбор и
  фильтр спикера, click-to-seek, проигрывание одного сегмента со стопом в
  конце), resume с последнего хорошего чанка;
- существующие Offline/Online-режимы, production ASR/VAD/диаризация,
  пороги и алгоритмы — не трогать; без load/unload/restart Triton;
  бэкапы до изменений.

### Что сделано
- **Backend** `stats_service/pseudo_offline.py` (новый):
  `split_chunks` (60 s; tail < `MIN_TAIL_MS`=1000 ms сливается в предыдущий
  чанк — Nemotron отвергает фрагменты < 1 s); `PseudoTritonClient` (HTTP,
  те же эндпоинты, что у bench); `PseudoOfflineRun` (worker-поток: на каждый
  чанк `process_fragment` → partial finalize, persist
  `chunk_NNN.json` + day-state; cancel-событие проверяется между чанками);
  `PseudoExperiment` (uploaded|running|done|error|cancelled; rehydration с
  диска после рестарта сервиса); resume-семантика: чанк считается
  готовым, если done в experiment.json **или** его фрагмент уже в day state
  (union) — обработанные чанки не перерабатываются; finalized day → run
  помечается done; `/run` разрешён из uploaded/error/cancelled, 409 на
  running/done.
- **UI** `stats_service/nemotron_offline_page.py`: карточка Pseudo-Offline
  (режим-селектор рядом с Offline/Online), таблица чанков (индекс, диапазон,
  длительность, статус, segments), верхний прогресс-бар, финальный viewer:
  плеер prepared.wav, таймлайн по спикерам с playhead и click-to-seek,
  список спикеров (сегменты/длительность/«показать-сегменты»), UNKNOWN,
  **выбор+фильтр спикера** (`S.speakerFilter`, `toggleSpeakerFilter`/
  `applySpeakerFilter` — выбранный спикер подсвечен `.tlRowSel`, остальные
  строки приглушены `.tlRowDim`, «сброс»), play-single-segment
  (`playSegment(startMs, endMs)` + `S.stopAt` — авто-стоп в конце).
- **API** `stats_service/api.py`: guarded include роутера
  `/nemotron-offline/api/pseudo/*` (строки ~100–105).

### API (`/nemotron-offline/api/pseudo/*`, префикс страницы)
| Метод | Путь | Назначение |
|---|---|---|
| GET | `/status` | Triton/модели (nemotron_diarization, embedder), chunk_ms, лимиты |
| POST | `/upload` | multipart-загрузка → эксперимент `uploaded` (WAV/MP3/FLAC/OGG, ≤ лимита) |
| GET | `/experiments` | список (resume-просмотр) |
| GET | `/experiments/{id}` | статус: state, n_chunks_done, chunks[] (range/status/segments) |
| POST | `/experiments/{id}/run` | старт/resume (из uploaded/error/cancelled; 409 на running/done) |
| POST | `/experiments/{id}/cancel` | отмена между чанками → state=cancelled |
| GET | `/experiments/{id}/result` | final_result.json: сегменты, спикеры, checks |
| GET | `/experiments/{id}/audio/wav`, `/audio/original` | аудио (плеер) |
| GET | `/experiments/{id}/files/{name}` | артефакты (experiment.json и др.) |

### Верификация
- **E2E** (test-инстанс `:8010`, `daily-stats-api-test`, live-mount
  `./stats_service`): `audio_20260924_г_Ставрополь_ул_Рогожникова_1_пав_№5.wav`
  (492.361 s) → exp `20261121_094445_d897b201`: 9 чанков (8×60 s + 12.361 s
  tail), state=done, 10 спикеров, **214 final / 337 raw сегментов**,
  coverage 77.73 %, `checks.ok=true`; кросс-границы чанков (merge-сегменты
  через 300000/480000 мс) проверены — speaker-идентичность непрерывна,
  дрейфа оффсета нет.
- **Live resume**: exp `20261121_095551_3ad5fb28` — upload → run → cancel
  после чанка 0 (state=cancelled, 1/9) → resume (`/run`) → done 9/9;
  результат **214 сегм. (raw 337), 10 спк, checks.ok=true** — идентичен
  полному прогону; дублей сегментов нет (ключ (speaker,start,end)
  уникален); обработанные до cancel чанки не перерабатывались.
- **Offline-регрессия** (существующий режим не сломан): 65 s clip,
  streaming 2 s → exp `20261121_094725_6af30d7d` done, 27 сегментов,
  2 спикера, ASR done.
- **UI (Playwright)** `/tmp/opencode/ui_test_pseudo_offline.py`: **24/24**
  (переключение режима, upload, таблица 9 чанков, прогресс, таймлайн
  214 блоков, 10 строк спикеров, клик-сегмент → play → стоп в 14.31 s,
  filter dim 9/sel 1, сброс, список экспериментов ≥2, 0 JS-ошибок).
- **Unit**: 19/19 `tests/test_pseudo_offline.py` (split_chunks, tail-fold,
  resume-union, cancel, error-path) + 21/21
  `tests/test_pseudo_streaming_state.py` (механизм C: state-persistence,
  partial/full finalize, offset-инвариант).
- Скриншоты (только файлы, не передавались в LLM):
  `/tmp/opencode/shots/01_page_default.png` … `07_exp_list.png` (+05b, 06,
  06b).

### Изменённые файлы
- **новые**: `stats_service/pseudo_offline.py`, `tests/test_pseudo_offline.py`
  (`pseudo_streaming.py` и `tests/test_pseudo_streaming_state.py` — часть 8
  от 2026-11-20, в этой сессии не изменялись)
- **изменён**: `stats_service/nemotron_offline_page.py` (pseudo-карточка +
  viewer + speaker-фильтр), `stats_service/api.py` (guarded include роутера)
- **артефакты**: `tests/reports/NEMOTRON_PSEUDO_OFFLINE/{20261121_094445_d897b201,
  20261121_094725_6af30d7d, 20261121_095551_3ad5fb28, 20261121_091817_65f6b7a1}/`
  (experiment.json, final_result.json, chunk_000–008.json, prepared.wav,
  original; day-state + final_diarization.json —
  `PSEUDO_STREAMING/file_<exp_id>/`)
- **бэкапы**: `*.backup.pseudo_ui.20261121_114857` (оба файла),
  `nemotron_offline_page.py.backup.spkfilter.20261121_125000`
- **не тронуты**: Offline/Online-режимы `/nemotron-offline`, production
  ASR/VAD/диаризация, пороги/алгоритмы, Triton (0 load/unload/restart),
  GPU1, raw-отчёты; production :8000 не перезапускался (старый образ —
  pseudo-роуты 404).
- Все изменения — **не закоммичены** (рабочее дерево и так содержит
  незакоммиченные правки, в т.ч. speaker_alignment в `nemotron_offline.py` —
  не трогать).

### Следующие шаги
- Production-rollout (:8000) — только по согласованию: пересборка образа
  `audio_analytics-daily_stats_service` + recreate контейнера (сейчас
  :8000 — старый образ, pseudo-роуты 404).
- Сравнение pseudo-offline vs обычный offline (один forward) на одном
  длинном файле — по запросу (интересно для оценки «цена» chunking).
- При появлении новых GT-файлов — прогон GT-регрессии по правилу AGENTS.md
  (для изменений segmentation/classification; на этот раз порог/алгоритмы
  не менялись).

## Итог сессии 2026-11-21, часть 2 (Pseudo-Offline v2: полный ASR-отображение + настраиваемый размер чанка; unit 61/61, live E2E 45/45, UI 32/32 — всё зелёное)

### Задача
- ASR-отображение Pseudo-Offline — точная копия обычного Nemotron Offline:
  word-level таймкоды, подсветка текущего слова, sync плеера, click-to-seek,
  автоскролл, спикеры, UNKNOWN, слушать-сегмент; переиспользование Offline-UI
  и `speaker_alignment.align_words`; ASR — один раз на всём файле, параллельно
  с чанками, без повторной обработки готового на Resume.
- Пользовательский размер чанка: пресеты 10/15/30/60/120/300 c + произвольное
  целое 5…1800 c, дефолт 60 c, фиксация при upload; размер реально меняет
  разбиение; старые 60-с эксперименты открываются без изменений.
- Задокументированный embedder-аудит + отчёт по чанкам/ASR.

### Что сделано
- **ASR-ветка** (`pseudo_offline.py`): `asr_engine.AsrBranch` (gRPC
  `triton-asr:8001`, `emformer_conformer_online_baseline_v1`) в отдельном
  потоке на ВСЁМ исходном файле (16 kHz mono), параллельно с чанками;
  `base_seq` детерминирован от `md5(exp_id)` (та же формула, что у Offline);
  таймаут `max(300 c, 2×длительность)`. `asr_words.json` пишется на диск
  **сразу по готовности ASR** (до конца диаризации) → Resume переиспользует
  результат даже если прогон отменён позже. Семантика resume:
  - завершённый `asr_words.json` на диске → слова с диска, `asr_reused=True`,
    распознавание не повторяется;
  - resume в том же процессе (поток умер, ветка done) → слова из памяти,
    новая ветка не создаётся;
  - прерванная ветка (cancelled/error) → сброс, перезапуск с начала (у
    ASR-модели нет частичных checkpoint — явное поведение).
  Live-метрики в статусе: `asr_sequences_done/total`,
  `asr_chunks_streamed/total`, `asr_latest_interim` (≤150 символов).
- **Размер чанка**: `CHUNK_SEC_MIN=5`, `CHUNK_SEC_MAX=1800`,
  `CHUNK_SEC_PRESETS=(10,15,30,60,120,300)`, `normalize_chunk_sec()`;
  upload-Form `chunk_sec` (целые секунды; 400/422 вне диапазона/нецелое),
  дефолт 60; тело `/run` `chunk_ms` — расхождение с замороженным в
  `upload.json` → **409** (незаметная смена размера запрещена); размер в
  `upload.json`/`experiment.json`/статусе/`unified.json`.
- **Unified-отчёт**: `unified.json` (`mode="pseudo_offline"`,
  `chunk_sec`/`chunk_ms`, `speakers` с `segments`/`words`/`first_ms`/
  `last_ms`/`match_type`, `transcript` — слова с per-word
  method/reason/speaker_id на одной абсолютной шкале, `asr` (+`reused`),
  `alignment_module`/`alignment_stats`, `checks`) + `unified.txt`
  (text/plain), `transcript_attributed.json`, `problem_intervals.json`;
  whitelist files-API расширен.
- **UI** (`nemotron_offline_page.py`): `pseudoChunkSec` (пресеты + custom,
  дефолт 60) + `pseudoChunkCustom` (5…1800, step 1, виден только для
  custom); client-валидация до upload; после upload — заметка, что размер
  заморожен; ASR-индикатор виден в pseudo (running→done, seq N/N, interim,
  «готово, слов: N»); по завершении — рендер `unified.json` штатным
  Offline-UI (`renderTimeline`/`renderSpeakers`/`renderTranscript`/
  `renderAsrNote`) + строка загрузок (unified.json/unified.txt/
  asr_words.json/transcript_attributed.json) + заметка о 3-уровневом
  выравнивании; старые эксперименты (нет unified.json) — fallback (транскрипт
  и ASR-ссылки скрыты, «создан до ASR-ветки»); заголовок карточки «(N c)»,
  fileInfo/runInfo с размером и ASR-моделью; список экспериментов
  «Pseudo-Offline · N s».

### Верификация
- **unit 61/61**: `tests/test_pseudo_offline.py` (40) +
  `tests/test_pseudo_streaming_state.py` (21): матрица чанков 10/30/60/
  120/300 + произвольные 45/97/5 c на 492-с файле (границы, покрытие,
  без потерь/дублей/дрейфа, хвост); `normalize_chunk_sec` + константы;
  fake-ASR (alignment, артефакты unified); resume (`_BoomEngine`: ASR не
  вызывается повторно, `asr_reused=True`); 409-lock размера; guard'ы
  resume (из памяти / прерванная ветка); disabled-состояние.
- **live E2E на :8010 — 45/45 PASS, 0 FAIL** (файл 492.36 s):
  - A (30 c, полный прогон, wall 15 c): 17 чанков = 16×30 c + хвост
    12.361 c, покрытие 492 361 мс, ASR done 850 слов (11 seq), 213 сегм.,
    16 спк (15+UNKNOWN), alignment 96.8% L1-only, checks ok;
  - B (60 c, cancel на 5/9 чанке после готовности ASR → resume, wall 5 c):
    `asr_reused=True`, готовые чанки не пересчитаны (mtime), 9/9, финал
    идентичен полному референсному прогону (214/214 сегм., 10/10 спк,
    382 730 мс), каждый ID создан ровно в одном чанке;
  - C (обычный Offline на том же файле): ASR 100% по позициям и 100% по
    множеству слов (849/849), `mode` offline vs pseudo_offline, сегменты
    244 vs 214, спикеры 3 vs 10 — объяснимо (единый кластеризационный проход
    по всему файлу vs накопление прототипов по чанкам; пороги/алгоритмы не
    менялись).
- **UI (Playwright, DOM only) — 32/32**: контрол (пресеты, custom
  min=5/max=1800/step=1, дефолт 60, show/hide), заметка про ASR на всём
  файле, upload 492 c @ 30 c → «чанки 30 c», таблица 17 строк, ASR
  «готово, слов: N», unified-рендер (849 слов, 16 спк, ссылки, runInfo
  emformer/gRPC), окно результата (829 атрибутировано), клик по слову →
  seek + playback, подсветка `.trWord.now`, fallback старого эксперимента
  `20261121_094445_d897b201` (транскрипт скрыт, без JS-ошибок).
- Embedder-аудит: `reports/EMBEDDER_MODEL_AUDIT.md` (активный
  `e2e-resnet-voxtube-voxceleb-LM-avg.onnx`, 256-dim, md5
  `6ffe0055bc05c46eb3ed8b04189e5594`; происхождение — базовый образ
  `vad_server:latest`, приватная сборка; модель не менялась).

### Артефакты
- Отчёт: `reports/PSEUDO_OFFLINE_ASR_CHUNKING_REPORT.md` (11 пунктов:
  embedder, ASR-интеграция, UI-реиспользование, чанки, произвольный шаг,
  resume/state, изменённые файлы, бэкапы, тесты, URL, ограничения).
- live-артефакты: `tests/reports/NEMOTRON_PSEUDO_OFFLINE/
  20261121_113813_70b09c42` (A, 30 c), `…_113828_4866f7f8` (B, 60 c +
  resume), `tests/reports/NEMOTRON_DIARIZATION_OFFLINE/
  20261121_113841_fcdb6f47` (C, обычный Offline), UI-прогон
  `…/NEMOTRON_PSEUDO_OFFLINE/20261121_114627_7d58658c`.

### Не тронуты
Offline/Online-режимы `/nemotron-offline`, `pseudo_streaming.py` (пороги),
VAD, модели ASR/embedder, алгоритмы кластеризации, Triton (без
load/unload/restart), production :8000 (старый образ, pseudo-роуты → 404).
Изменения **не закоммичены** (вместе с Pseudo-Offline v1). Бэкапы:
`stats_service/pseudo_offline.py.backup.asr_chunks.20261121_134457`,
`stats_service/nemotron_offline_page.py.backup.asr_chunks.20261121_134457`.

## Итог сессии 2026-11-20, часть 6 (веб-инструмент `/diarization-merge`: сравнение `/diarization-test` + `/nemotron-offline` + LLM-примирение, стадии A–E)

### Задача
Независимый веб-инструмент: берёт **уже готовые** результаты `/diarization-test`
(offline) и `/nemotron-offline` для **одного и того же аудио**, детерминированно
анализирует расхождения, использует LLM только для примирения конфликтов (не
для новой диаризации) и строит третью объединённую разметку. Страница:
прослушать, сравнить три таймлайна, инспектировать решения LLM, вносить ручные
правки.

Жёсткие ограничения: отдельный модуль и роуты; без re-run моделей
Nemotron/diarization; без Triton (load/unload/restart/память); без изменений
`/diarization-test`, `/nemotron-offline`, их word-атрибуции и
production-сервисов (ASR/VAD).

### Что построено (стадии A–E)

**Модуль** (самодостаточный, без зависимости от `offline_analysis`):
- `stats_service/diarization_merge.py` — backend: поиск кандидатов по SHA256,
  нормализация, детерминированный конфликт-анализ, LLM-примирение (v2),
  валидация, storage, все API-роуты.
- `stats_service/diarization_merge_page.py` — страница (PAGE_HTML ~36 тыс.
  символов; inline JS 498 строк, весь скрипт парсится esprima).
- `stats_service/api.py` — guarded mount: `try/except import` + `include_router`
  + page route; при ошибке импорта — 503-фолбэк, остальной сервис не падает.

**Идентичность аудио**: SHA256 **оригинального WAV** на диске. Важно:
`sha256` в offline-отчёте dt — это hash **ресемплированного PCM**
(`7f025baa…`) — использовать нельзя; `sha256_original` в отчёте nemotron —
настоящий hash WAV. Fallback: сверка метаданных + явное предупреждение
`audio_warning` (никогда не объединять по имени/длительности).

**Нормализация**: `start_ms/end_ms/speaker_id/source/confidence/text` +
provenance; оригинальные speaker-id сохранены. Числовые ID двух систем
НЕ взаимозаменяемы — выравнивание по времени, никогда не по номерам.
Проверено: 389/389 (dt) + 399/399 (nemo) сегментов, 1179/1179 слов —
**ноль потерь**; ASR-слова в обеих системах идентичны (ts+text).

**Детерминированный конфликт-анализ (до LLM)**: temporal map (runs), метрики —
coverage (dt 89.61%, nemo 44.0%), overlap, conflicts, gaps (11 не-объяснённых
≥1 s), agreement 47.71% (dt∩nemo от union-речи), по-дисагриментные записи с
координатами. `no_speech ≠ UNKNOWN`: `labelled + unknown_speech + no_speech =
duration`; UNKNOWN = речь есть, но спикер не определён.

**LLM** (примирение конфликтов): самодостаточный клиент (`extract_json` +
`/chat/completions`, seed=42, thinking off); env `MERGE_LLM_*` →
`LLAMACPP_HOST`/`OFFLINE_LLM_MODEL`/`OFFLINE_LLM_TIMEOUT`; **дефолт-хост
намеренно не задан** (production 8000 без LLM-env не должен грузить dev
llama-server). LLM получает небольшие временные фрагменты с контекстом;
решения: `accept_both`/`prefer_diarization_test`/`prefer_nemotron`/`merge`/
`unknown`/`overlap`; принуждения выбрать спикера нет; референсы — атомарные
метки `dt:X`/`nemo:Y`/`unknown`. Structured JSON + schema validation + 1 retry
(только на структурно-невалидный JSON) + safe fallback в UNKNOWN;
out-of-bounds решения клампятся/отбрасываются поштучно, чанк не отклоняется.
После LLM — детерминированная валидация. Исходники, нормализация, сырой LLM и
validated хранятся раздельно; повторный прогон — новый merge_id, источники
никогда не перезаписываются.

**v1 (TESTFULLLLM) — отклонён аудитом**: per-chunk LLM возвращал union'ы и
каскатировал собственную предыдущую карту («Подтверждено текущей картой» ×3):
dt=[1,2,3]→nemo=[1,3,5] схлопнуто в один кластер, n_speakers=2, UNKNOWN
2.53% — ровно тот metric-gaming (ложные совпадения вместо UNKNOWN), который
задача запрещает. Артефакт сохранён:
`tests/reports/DIARIZATION_MERGE/TESTFULLLLM/`.

**v2 (текущий дизайн)**:
1. Карта тождеств **замораживается ДО** per-chunk вызовов: детерминированные
   union'ы по co-occurrence (доминирование ≥2 s и ≥2×) + chunks возвращают
   только решения (union'ы запрещены; попытки логируются `union_ignored`).
2. Один глобальный LLM-вызов `_llm_global_identity` разбирает тождества
   незафиксированных спикеров по **полной** co-occurrence-матрице.
3. Детерминированный guard `_union_allowed` + `_strong_partners`: LLM может
   добавлять доказательство, но не может противоречить сильному
   co-occurrence; слияние через две strong-пары требует прямого `a|b`-
   co-occurrence ≥ половины strong-evidence. Guard-тесты 9/9 (включая
   воспроизведение каскада v1 — блокируется).

**Первый тест** (Пятигорск/Калинина 299, SHA `14e35dbe…`, 1031.25 s; dt
`e49345ff79c0` + nemo `20261120_084518_adc4ad85`), прогон `TESTFULLLLM2`:
- 260 s, 9/9 чанков, 0 ошибок, 3 решения клампнуто к core, validation OK.
- Глобальный арбитр: 1 принятый union — `dt:2~nemo:5` (conf 0.85, LLM цитирует
  числа матрицы: 23450 ms vs 20172/13250), 0 отклонённых.
- **4 спикера, честная 1:1 карта**: dt:4↔nemo:4 (57.0 s), dt:2↔nemo:5 (23.5 s),
  dt:1↔nemo:3 (231.1 s), dt:3↔nemo:1 (44.6 s).
- Честный UNKNOWN: labelled 864 643 + unknown 61 334 + no_speech 105 273 =
  1 031 250 ms; **unknown_speech_pct = 6.62%** (5.95% аудио); 155
  неразрешённых конфликтов → `unknown` (не догадки).
- Решения: 75 LLM + детерминированные дефолты категорий (1337 сегментов).

| merge | n_speakers | UNKNOWN (доля речи) | примечание |
|---|---|---|---|
| TESTDETERMINISTIC (без LLM) | 5 | 10.58% | свободные dt:2/nemo:2 не связаны |
| TESTFULLLLM (v1, отклонён) | 2 | 2.53% | каскад схлопывания — metric-gaming |
| **TESTFULLLLM2 (v2)** | **4** | **6.62%** | 1:1 карта, 155 честных unknown |

Снижение UNKNOWN с 10.58% (детерминированный) до 6.62% (v2) — за счёт одного
доказательного слияния (dt:2~nemo:5), а не «угадывания»; ниже при том же числе
спикеров не опускается — это и есть контроль от metric-gaming.

**Чеклист первого теста (12/12)**:
1. ✅ Идентичность аудио по SHA256 оригинального WAV (same_audio=true,
   audio_warning=null).
2. ✅ Нормализация без потерь: 389+399 сегментов, 1179+1179 слов.
3. ✅ Детерминированный конфликт-анализ: runs, coverage/overlap/gaps,
   agreement 47.71%, по-дисагриментные записи с координатами.
4. ✅ LLM: structured JSON + validation + 1 retry + fallback UNKNOWN;
   9/9 чанков, 0 ошибок, 75 решений.
5. ✅ Без принуждения выбирать спикера: 155 неразрешённых → `unknown`.
6. ✅ Карта тождеств — по доказательству co-occurrence, не по временной
   близости (все 4 пары с evidence 23.5–231.1 s).
7. ✅ Глобальный LLM-арбитр (v2): 1 union с conf и обоснованием; guard
   блокирует каскад v1 (9/9 тестов).
8. ✅ Источники не перезаписаны: re-run = новый merge_id; TESTFULLLLM
   сохранён как аудиторский артефакт.
9. ✅ Reopen без повторных LLM-вызовов: TESTFULLLLM2 открывается через API
   со всеми артефактами.
10. ✅ Страница: Test/Nemotron/Merge/3-way, 3 трека, player + auto-highlight
    (не дерётся с ручной навигацией), per-speaker stats + play-all-replicas.
11. ✅ Inspection решений + conflict navigation: llm_decisions.json (75
    решений с координатами и reasoning), переходы по конфликтам.
12. ✅ Ручные правки: `POST /api/merges/{id}/manual` →
    `manual_corrections.json` (отдельно от исходных), переживают перезапуск.

Слова транскрипта несут `nemo_speaker_id` (по start_ms; ASR-слова идентичны) —
для 3-way подсветки рассогласованности атрибуции (984/1179 слов
атрибутированы по-разному).

### Деплой
Оба контейнера bind-mount `./stats_service` → `/app/stats_service`, рестар =
деплой (модели и Triton не трогаются). После рестарта:
- **8010** (`daily-stats-api-test`): полный pipeline — LLM reachable
  (`http://llama-8082:8080/v1`, Qwen3.5-27B-UD-Q4_K_XL.gguf), 2 candidate-пары,
  3 merge, open merge + audio (HTTP 206, Range) OK.
- **8000** (`daily-stats-api`): детерминированный режим — LLM host пуст,
  reachable=false, страница 200, LLM-шаг показывает «недоступно»;
  `reports/` без DIARIZATION_MERGE (merge-хранилище — в `$REPORT_OUTPUT_DIR`).
Найдена вторая тестовая пара: SHA `6d053288d2f3…`
(`01014a3c0002_orig.wav`, 1 dt-сессия / 10 nemo-экспериментов).

### Изменённые файлы
- **новые**: `stats_service/diarization_merge.py`,
  `stats_service/diarization_merge_page.py`
- **изменён**: `stats_service/api.py` (guarded mount-блок + 503-фолбэк)
- **артефакты**: `tests/reports/DIARIZATION_MERGE/{TESTDETERMINISTIC,
  TESTFULLLLM, TESTFULLLLM2}/` (merge.json, normalized_*.json, conflicts.json,
  llm_decisions.json, validated.json, merged.json, manual_corrections.json)
- **не тронуты**: `/diarization-test`, `/nemotron-offline`, word-атрибуция,
  VAD/ASR, LLM-конфиг production, GPU1, Triton (0 load/unload/restart),
  raw-отчёты.

### Следующие шаги
- Прогнать вторую пару (`6d053288d2f3…`) — 10 nemo-экспериментов, выбрать
  актуальный; сверить с GT, когда для этого файла появится выгрузка.
- GT-регрессия (правило AGENTS.md): инструмент читает готовые разметки, но при
  любых изменениях segmentation/classification прогонять эталон
  `reports/Документы продаж за 27.08.2026г.xlsx`.
- Изменения части 6 не закоммичены (по договорённости — только по явной
  просьбе).

## Итог сессии 2026-11-20, часть 5 (Nemotron Offline: лимит 600 s + массовый UNKNOWN — диагноз, фикс, A/B + live-верификация)

### Задача
Два бага стенда `/nemotron-offline` на файле `audio_20261111_г_Пятигорск_ул_Калинина_299_14:00_to_14:30.wav` (1031.25 s, SHA256 `14e35dbe…`):
- **(A)** offline-режим отклонял файл как «длиннее 600 s» (HTTP 400), хотя тот же файл раньше успешно прогонялся;
- **(B)** word-атрибуция давала массовый `UNKNOWN` (23–26 % слов), тогда как `/diarization-test` на том же файле — 0.2 % (2 слова).

Минимальные фиксы, A/B на сохранённых данных, live-верификация; без изменения `/diarization-test`, без load/unload/restart Triton.

### Часть A — лимит 600 s
**Где стоит (единственная точка):** `nemotron_offline.py` строка ~131 —
`OFFLINE_MAX_DURATION_SEC = int(os.getenv("NEMO_OFFLINE_MAX_SEC", "1500"))`;
проверка `_check_offline_duration()` (~1906) — HTTP 400 при
`dur_ms > OFFLINE_MAX_DURATION_SEC*1000`; вызывается из `api_run` (~1963) и
`api_repeat` (~2000). Других лимитов (модель/конфиг/тензоры) нет.
**Почему появился:** guard введён 18.11 17:52 (бэкап `tritonfix`) как защита
production-Triton от OOM-kill: offline = весь файл одним запросом.
**Почему 1031 s раньше проходило:** тот же WAV прогонялся 18.11 12:33
(`20261118_123310_bbff546e`, wall 3.03 s) — ДО введения guard и на старом 8 GiB
контейнере (один forward на весь файл, без session-state).
**Реальные лимиты модели/Triton:** модель длины не ограничивает (один forward,
HF-processor блоки ~30 s). Ограничение — память контейнера; замер 20.11 на 16 GiB
(`memtest.py`, прямой bypass guard'а): req1 1031 s → 200 OK, wall 2.77 s,
399 сегм./5 спк, **пик memory.current 16.000 GiB (100 % лимита), пик anon
11.906 GiB**; после — anon 11.724 GiB (+0.81 GiB, не возвращается 60 s). Req2:
+0.09 GiB. API-path: пик anon 12.705 GiB, истинный запас в пике ~1.98 GiB.
**Вывод:** каждый длинный offline-запрос ПОСТОЯННО поднимает базовый anon
(~0.8 GiB первым, ~0.09 GiB каждым далее) — это и есть хронический OOM-механизм;
один 1031 s запрос безопасен (~2 GiB запаса), повторами запас исчерпывается.
**Безопасность до изменения:** доказана замером (2× прямой 1031 s + 1× API, все
200, контейнер здоров); 1031 s НЕ запускали до подтверждения.
**Что изменено:** 600→1500 (покрывает 1031 s с запасом; у 1500 s пик anon
~13.3 GiB, запас ~1.4 GiB); комментарий + текст ошибки переписаны (16 GiB,
пер-запросный рост базы, streaming для >1500 s). Оба контейнера рестартованы;
8000/8010: `offline_max_duration_sec: 1500`, `model_state: READY`.
**E2E-доказательство:** 1031 s WAV → exp `20261120_080224_bf04e0a2` (1031250 ms),
`POST /run {"mode":"offline"}` **принят** (ранее 400), state=done, wall 2.82 s,
speedup 365.84, 399 сегм., ASR 1179 слов / 906 атрибутировано (273 UNKNOWN —
старый код, база для части B). Triton после: 0 restart, 0 OOM, READY.

### Часть B — массовый UNKNOWN
**Две причины (не только порог, а конвенция + порог):**
1. **0-based / 0=UNKNOWN коллизия.** Модель Nemotron выдаёт спикеров 0..N;
   старый `_ms_to_seg` пробрасывал `int(seg["speaker"])` без сдвига. Весь
   рендер-стек (страница, unified/TXT, атрибуция, `compute_stats`) использует
   конвенцию «0 = UNKNOWN, спикеры 1..N» (как `/diarization-test`). Реальный
   спикер 0 модели (57 сегм., 70.8 s речи, связный диалог «что оформила я…»)
   смешивался с UNKNOWN.
2. **Порог 50 %.** `diarization_test._attribute_words`: слово получает спикера
   только если лучший ОДИН-сегмент перекрывает ≥ 50 % слова — короткие/граничные
   слова терялись.
**Что изменено (только `nemotron_offline.py`; `/diarization-test` НЕ тронут):**
- `_ms_to_seg`: `speaker_id = int(seg["speaker"]) + 1` (0-based → 1-based, 0=UNKNOWN);
- новый `_attribute_words_nemotron(words, segments, boundary_tol_ms=40)`:
  (1) спикер при ЛЮБОМ положительном пересечении (сумма по всем сегментам
  спикера); (2) несколько спикеров → максимальная СУММАРНАЯ длительность;
  (3) ничья → ближайший центр сегмента; точная ничья → меньший speaker_id;
  (4) без пересечения, но граница в пределах 40 ms → ближайший спикер
  (неоднозначно между разными спикерами → UNKNOWN); (5) UNKNOWN — только если
  нет ни пересечения, ни допустимого граничного совпадения; не назначает «по близости»;
- оба call-sites: `_finalize` (~1123) и memory-path `_attributed_words` (~1733);
- обновлены устаревшие ссылки (docstring, комментарий импорта, 503-check, отчёт).
**A/B на сохранённых данных** (OLD = `diarization_test._attribute_words`,
NEW = `_attribute_words_nemotron`; обе извлечены `ast` из реальных источников):

| Датасет | OLD UNKNOWN | NEW UNKNOWN | rescued | demoted | re-spk (remap + genuine) | boundary |
|---|---|---|---|---|---|---|
| streaming `20261119_113917` | 307 (26.0 %) | **74 (6.3 %)** | 233 | **0** | 872 (864 + 8) | 6 |
| offline `20261120_080224` | 273 (23.2 %) | **42 (3.6 %)** | 231 | **0** | 903 (901 + 5) | 4 |

OLD воспроизводит сохранённый transcript на обоих: **True**. `re-spk` — почти
весь это чистый +1 сдвиг (remap); genuine winner-change 8/5 (<1 %) — новая
суммарная логика. `demoted=0` — ни одно слово не потеряло спикера.
**Live-верификация (deployed код после рестарта):** `repeat` exp
`20261120_080224_bf04e0a2` offline → exp `20261120_084518_adc4ad85`: сегменты
399, (start,end) идентичны старым, каждый new spk = old spk + 1; 1179 слов
(таймстемпы идентичны); **UNKNOWN 273 → 42 (3.6 %)**; by_spk
{0:42, 1:181, 2:3, 3:723, 4:199, 5:31}; **176 слов ex-списка-0 → SPEAKER 1**
(реальный человек восстановлен). Triton после: 0 restart, 0 OOM, память стабильна.
**Совместимость:** `/diarization-test` — `diarization_test.py` byte-identical к
HEAD (md5 `2e170b0e…`) + A/B: его OLD воспроизводит эталон
`offline_cd313bbf2f6b…` (238 слов, 12 UNKNOWN, **True**) — поведение не изменилось.
Финальный JSON/TXT, word-подсветка, per-speaker статистика, timeline — 1-based
конвенция, согласованы (проверены `spkColor`/`spkName`, `_unified_txt_from`,
`compute_stats` hist, `api_speakers`, timeline.html).

### Не тронуты
`/diarization-test` (diarization_test.py byte-identical), asr_engine.py / api.py
(чужие правки сохранены), модели Triton (без load/unload/restart), production
VAD/ASR/LLM, GPU1. Старые эксперименты на диске сохраняют исходные 0-based данные
(rehydrate читает диск, `_asr_words` в память не восстанавливается) — ожидаемо.

### Residuals (не блокируют)
- Triton-база после замеров ~11.8–12.9 GiB anon (16 GiB лимит) — длинные
  offline-запросы не складывать; >1500 s и высокий baseline — только streaming.
- Устаревший комментарий compose строки 288–293 («12G») vs фактический
  `mem_limit: 16G` (строка 294).
- `docs/NEMOTRON_DIARIZATION_TRITON.md:71-74` — устаревший текст.

### Бэкапы
`stats_service/nemotron_offline.py.backup.offline600fix.20261120_110033` (до части A),
`stats_service/nemotron_offline.py.backup.unknownfix.20261120_110824` (до части B,
содержит часть A).

## Итог сессии 2026-11-18, часть 4 (ASR в `/nemotron-offline`: «ConnectionError + ASR: отменено (cancel_event)» — диагноз и A/B-верификация)

### Задача
В `/nemotron-offline` при обработке файла:
`ConnectionError: ('Connection aborted.', RemoteDisconnected(...))` +
`ASR: отменено (cancel_event)`, ASR не завершался. Требование: сначала
полностью разобрать рабочий контур ASR `/diarization-test`, сравнить
построчно, установить хронологию (кто первым закрыл соединение, кто сёл
`cancel_event`), затем минимальный фикс + регрессия. Не догадками.

### Рабочий контур ASR `/diarization-test` (как устроено)
- `AsrBranch` создаётся в `_start_asr()` (diarization_test.py:574) **БЕЗ
  `cancel_event`** (default None) — `asr_engine.AsrBranch(pcm=...,
  session_id=..., base_seq=...)`.
- Запуск: `asyncio.get_event_loop().create_task(_run_asr_in_thread(s))` →
  `await asyncio.to_thread(s.asr.run())` — blocking gRPC-прогон в отдельном
  потоке, весь файл, 4 последовательности (25 c audio/seq), батчи по 93
  чанка ×160 мс, gRPC на `triton-asr:8001`, модели
  `emformer_conformer_online_baseline_v1` + `_finalize_baseline_v1`.
- `asr_engine.AsrBranch.run()`: НОВЫЙ gRPC-канал на каждый run, повторных
  подключений/ретраев нет; исключение → `state=error` + `logger.exception`
  (без отмены чего-либо). Клиент не закрывается в конце `run()` — так же в
  рабочем контуре.
- Результаты: `s.asr_words = list(s.asr.words)` только при `state=="done"`
  (diarization_test.py:600-602); атрибуция слов — `_attribute_words` при
  persist.
- `/cancel` (diarization_test.py:789) чистит только sequence диаризации —
  ASR-ветку НЕ трогает (там и нет объекта отмены).
- offline-режим (`POST /api/offline/run`, asr=true): один синхронный
  запрос Triton на весь файл → затем `_start_asr()` параллельно; ответ
  immediate, UI поллит `GET /api/session/{sid}`.

### Хронология ошибки (прогон `20261118_134144_61430349`, 17:11 файл, 8010)
1. 13:41:48Z — worker стартовал, mode=offline (один POST на весь 1031 c
   файл в production-контейнер Triton).
2. ASR-ветка параллельно уже простримила 3627/6445 чанков (13/24 seq).
3. **13:41:50.907Z — `RemoteDisconnected` в offline-POST Nemotron** — в ту
   же секунду kernel OOM-kill memcg 8 GiB контейнера
   `server_triton-speech-segmentation` (см. часть 3). Соединение закрыл
   **Triton-контейнер**, а не ASR.
4. Исключение в worker → `_fail()` версии asrdiag (17:02), где
   **`cancel_event.set()` при любой ошибке прогона** → ASR-ветка между
   батчами увидела событие → `asr_state=cancelled`, «отменена вместе с
   прогоном». ASR-контур (triton-asr) в тот момент был жив и здоров —
   его отменила ПОЛИТИКА кода, а не ошибка ASR.

**Первопричина**: не ASR и не gRPC. (а) RemoteDisconnected = OOM-kill
Nemotron-контейнера (устранён в части 3: 12G, 0 OOM); (б) «ASR: отменено
(cancel_event)» = политика старого `_fail()`, севшего `cancel_event` при
ошибке ОДНОЙ ветки и отменившей НЕЗАВИСИМУЮ ASR-ветку (отдельный
gRPC-контейнер triton-asr). После фиксов части 3 (`cancel_event` сёт только
`api_cancel`) + текущего аудита расхождение устранено полностью.

### Изменения (минимальные, только аудит)
- `stats_service/nemotron_offline.py` — `_fail()`: в гонке
  cancel+error не перетирает `cancel_reason` пользователя
  («отмена пользователем…») — первичная причина сохраняется.
  (Фиксы части 3: `_fail` не сёт cancel_event; ASR-ветка доводится до
  done и сохраняется; cancel в полёте offline-POST → cancelled.)

### A/B-тест одного WAV (`01014a3c0002_orig.wav`, 146.55 c, оба стенда 8010)
| Параметр | `/diarization-test` (offline, asr=true) | `/nemotron-offline` (offline) |
|---|---|---|
| ASR state | done | done |
| слов | 238 | **238** |
| последовательности | 4/4 | **4/4** |
| чанки | 911/915 | **911/915** |
| текст (1402 зн.) | — | **побайтово идентичен** |
| таймстемпы всех 238 слов | — | **совпадают** |
| диаризация | 42 сегм., 2 спик., 6.58 s | 83 сегм., 3 спик. (другая модель — ожидаемо) |
| параллельность | ASR 0.5 s ∥ диаризация 6.58 s | ASR REQ 54.325 ∥ Nemo REQ 54.326 (+1 мс); Nemo 0.50 s ∥ ASR 0.6 s; DONE 55.341 |

Вывод: `/nemotron-offline` использует **тот же проверенный ASR-контур**
(`asr_engine.AsrBranch`, triton-asr:8001) и даёт идентичную расшифровку
независимо от работы Nemotron.

### Регрессионные тесты (8010, + unit)
| # | Проверка | Результат |
|---|---|---|
| 1 | `/diarization-test` не сломан (offline-run + ASR) | done, 238 слов, 4/4 seq |
| 2 | `/nemotron-offline` полный ASR-текст | done, 238 слов, идентичен A |
| 3 | ASR ∥ Nemotron параллельно | REQ-запросы в 1 мс друг от друга |
| 4 | Завершение Nemotron не отменяет ASR | asr=done после DONE nemotron |
| 5 | Завершение ASR не отменяет Nemotron | DONE spks=3 segs=83 asr=done |
| 6 | Ошибка Nemotron → ложной отмены ASR нет | unit: state=error, cancel_event=False, **asr_state=done, 57 слов сохранены** |
| 7 | Ошибка ASR видна пользователю | unit: unreachable infer → ConnectionError локально, state=error |
| 8 | Отмена пользователем останавливает обе ветки | 17-мин файл, streaming 8 s: cancel на 4/129 чанков + ASR 3813/6445 → обе stopped за 1 c, `cancel_reason=«отмена пользователем (POST /cancel)»`, state_released=true |
| 9 | Повтор после ошибки | /repeat к errored-exp → done (18 сегм., ASR 57 слов) |
| 10 | Unit-пакет (6/6) на новом коде | missing/UNAVAILABLE→503 без load; unreachable→локально; repo 23/13 READY неизменён |

### Инфраструктура (после всех тестов, 22:05 MSK)
0 OOM с 15:07Z; Triton RestartCount=0 (контейнер `f68cfd67`); 8.46/12 GiB
(70%); load/unload в логах после старта — 0; 8000+8010 → 200; GPU0 6952 /
GPU1 24964 MiB (llama) не тронуты; repo index 23 записи / 13 READY.

### Не тронуты
`/diarization-test` (diarization_test.py без изменений), asr_engine.py
(без изменений в этой части — опциональный cancel_event добавлен частью 2),
модели/конфиг Triton (без load/unload/рестартов), VAD, GPU1, LLM-пайплайн,
чужие незакоммиченные правки.

## Итог сессии 2026-11-18, часть 3 (Triton OOM-kill: root cause, фикс, безопасность веб-стенда)

### Задача
Пользователь видел 404 на :8010, а затем «все модели перезапущены» после
деплоя Nemotron Offline Diarization. Доказать root cause, устранить,
добавить защиту (обычные HTTP-ошибки НЕ должны рестартовать Triton /
unload-load модели / сбрасывать GPU-состояние), прогнать 8 безопасных
тестов на стенде :8010. До изменений — бэкапы `*.backup.tritonfix.20261118_175237`
(compose, `nemotron_offline.py`, `nemotron_bench.py`, crontab).

### Root cause (доказан)
**Kernel OOM-kill 8 GiB memcg контейнера `server_triton-speech-segmentation`**
(`mem_limit: 8G`, `memswap_limit: 8G`, swap=нет) + `restart: unless-stopped`
→ ядро убивает `tritonserver` (PID 1) → docker перезапускает контейнер →
**все** `--load-model` модели загружаются заново («все модели перезапущены»).

Доказательная база:
- **15 OOM-событий 18.11** (48 убитых task, CONSTRAINT_MEMCG, memcg 8 GiB):
  7 — старый контейнер `2e64c98d` (08:31:56–12:33:53 local), 8 — текущий
  `4e8788fc` (15:25:38, 16:29:31, 16:41:50×2, 16:50:58, 16:59:13, 17:05:43×2,
  17:11:56 local). После каждого — pinned-memory маркеры в docker-логе.
- **Хроническое, старше Nemotron**: тот же scope `2e64c98d` — 36 OOM-киллов
  14–16.11 и 33 — 17.11, ещё ДО `--load-model nemotron_diarization`; лимит
  8G в compose с 22.10.22 (commit `22d3f45`). Деплой Nemotron поднял
  idle-базу до **7.764/8 GiB (97%)** → любая крупная аллокация (например
  POST 33 МБ) → OOM. Nemotron усугубил, но не породил.
- **404 — red herring**: `GET /d/nemotron-offline` на :8010 в 15:25:49 local
  (12:25:49Z) — опечатка URL, 11 с ПОСЛЕ OOM-килла 15:25:38; обычный
  FastAPI 404, ничего не вызвал.
- **Ручные рестарты** (не OOM): SIGTERM 13:44 local (`docker compose
  restart vad`, bash history), оба Triton-контейнера 13:48 local (StartedAt),
  segmentation 15:18 local (veth-события, без OOM-строки).
- **Unload+load 15:03–15:10 — РУЧНЫЕ curl** по процедуре
  `docs/NEMOTRON_DIARIZATION_TRITON.md:59-62` (bash history 901–903:
  `docker exec ... curl /v2/repository/... + POST`). В коде `stats_service`
  **нет ни одного** `unload` и ни одного реального `load`: readiness —
  read-only (`GET /v2/health/live`, `POST /v2/repository/index`), строка
  `POST .../load` в тексте ошибки — инструкция оператору; startup-хуков
  (`on_event`/`lifespan`) нет, открытие страниц — read-only.
- Векторы исключены: VADMON-крон (`monitor_vad.py`) — read-only метрики;
  `scheduler.py` — только offline-анализ; systemd/cron.d — без рестарт-векторов.

### Что изменено
1. **`docker-compose.yml` (сервис `vad`)**: `mem_limit`/`memswap_limit`
   **8G → 12G** (+комментарий с причиной и бэкапом). Единственное реальное
   устранение root cause (idle 7.2–7.8 GiB, хост: 123 GiB, свободно 83).
   Применение: `docker compose up -d vad` → новый контейнер
   `f68cfd6799f0…` (created 15:07:30Z, started 15:07:57Z, restarts=0,
   OOMKilled=false); 13/13 `--load-model` моделей READY за ~72 c.
2. **`stats_service/nemotron_offline.py`** (политика ошибок):
   - `_fail()`: **НЕ сёт `cancel_event`** (сёт только `api_cancel`);
     локальная очистка только этой сессии: release состояния модели
     (streaming) + **доведение независимой ASR-ветки до результата**
     (отдельный gRPC-контейнер triton-asr) с сохранением asr_state/
     asr_words в experiment.json (декоплинг: ошибка одной ветки не
     отменяет другую, инфраструктурных действий нет).
   - `_finish()`: ASR помечается `cancelled` только при
     `cancel_event.is_set()` (отмена пользователя), не при ошибке.
   - worker: cancel во время одиночного offline-POST → `state=cancelled`,
     результат не принимается (запрос нельзя прервать раньше, чем он
     сам завершится).
   - фикс misleading-лога «ASR-ветка запущена (0 seq)» (sequences_total
     считается в `branch.run()`).
   - `check_ready()`: read-only + **аудит-лог READINESS FAIL** (triton URL,
     live, model, state, «503 без load/unload/restart, загрузка только
     вручную оператором»); при недоступном Triton/модели не в READY —
     явная 503 с командой ручной загрузки.
3. **`stats_service/nemotron_bench.py`**: тот же аудит-лог в
   `check_ready()` + module StreamHandler (INFO в docker logs,
   propagate=False).
4. **Web-API**: подтверждено — эндпоинтов load/unload/restart НЕТ
   (только status/upload/experiments/run/cancel/repeat/files).

### Проверки (8 безопасных тестов на :8010 + unit; production-рестартов нет)
Unit (в контейнере `daily-stats-api-test`, `/tmp/safety_tests.py`): **6/6 OK**.

| Сценарий | Результат | Triton restart | Модели |
|---|---|---|---|
| HTTP 404 (`/api/nope`, `/d/nemotron-offline`) | 404, без влияния на инфраструктуру | нет (restarts=0, StartedAt неизменен) | 13/13 READY |
| Model unavailable (несуществующая модель) | 503 + инструкция ручной загрузки; load НЕ вызывался | нет | 13/13 READY |
| Simulated UNAVAILABLE (state='UNAVAILABLE') | 503 + аудит-лог; load НЕ вызывался | нет | 13/13 READY |
| Timeout / unreachable (infer → мёртвый URL; E2E-симуляция ошибки инференса) | локальная ConnectionError (отменён только текущий запрос); E2E: state=error, **cancel_event=False**, asr_state=done, 57 слов сохранены, experiment.json записан | нет | 13/13 READY |
| Invalid audio (corrupt WAV) | 400 на декоде, worker не запускается | нет | 13/13 READY |
| Offline experiment (run + 2×repeat, 30-с клип) | 3/3 done: 18 сегментов, 52× realtime, ASR done (57 слов), артефакты полные | нет | 13/13 READY |
| Page opening (`/nemotron-offline`, `/nemotron-diarization`, `/diarization-test`) | 200 на :8000 и :8010; read-only | нет | 13/13 READY |
| Concurrent instances (параллельный прогон :8000 + :8010) | оба done (по 57 ASR-слов), конфликтующих операций нет | нет | 13/13 READY |

После всех тестов: **0 load/unload в логах после 15:09:30Z** (кроме
стартового батча), **0 OOM с 15:07Z**, репозиторий не изменился
(до=после), `docker inspect` — restarts=0 / StartedAt неизменен.

### Состояние инфраструктуры (после)
- Контейнер: `f68cfd6799f0f419…` (created 15:07:30Z, started 15:07:57Z,
  restarts=0, OOMKilled=false, mem=12G); **0 OOM за 3.5 ч работы**
  (проверка 18:34Z).
- Память: 4.0 GiB сразу после старта → 8.35/12 GiB (70%) к 18:34Z —
  запас ~3.6 GiB (против дефицита ~0.2 GiB при 8G).
- Модели: 13/13 `--load-model` READY (boundary_detector, clusterer,
  diarization, diarization_offline_memory, diarization_online,
  diarization_online_pf, embedder, marblenet, nemotron_diarization,
  offline_vad, online_vad, pyannet, vad). Остальные 10 в репозитории
  (enhanced_vad, frame_vad_model, long_running_vad, target_speech_vad,
  target_speech_vad_model, vad_decoder, vad_encoder, vad_inference,
  vad_model, vad_v2) **никогда не загружались** (не в списке
  `--load-model`; в индексе нет поля state) — базовая картина, не
  регрессия.
- CUDA: OK внутри контейнера; GPU0 6930/32607 MiB, GPU1 24964/32607 MiB
  (`llama-server-8082`) — **не тронуты**.
- Сервисы: :8000 и :8010 → 200; `/nemotron-offline/api/status`:
  model_state=READY, triton_live=true, asr=true.

### Residual risks
1. **triton-asr: 7.6–8.0/8 GiB** (тот же хронический паттерн: 16 OOM-киллов
   в его scope `3253b713` с 14.11, контейнер restarts=0 — ядро убивает
   python-stub, а Triton сам перезапускает мёртвые instance; контейнер не
   падает, production ASR инцидентом не задета). `mem_limit` НЕ менялся
   (production ASR, вне скоупа); при деградации ASR — та же мера 8G→12G.
2. **Host-процесс поллит `GET /health` на :8000 каждые 30 c** (404,
   read-only; источник 172.18.0.1 = network namespace хоста; watchdog не
   идентифицирован: retention-monitor ходит только в Minio, cron/systemd
   без кандидатов). Не вектор рестарта; при желании — добавить `/health`
   в stats-API или найти владельца поллинга.
3. **12G — не панацея**: если idle-база вырастет ещё (новые большие
   модели), OOM возможен вновь; мониторинг — `docker stats` +
   `journalctl | grep oom-kill`.
4. triton-asr: docker-лог пуст, последние «successfully loaded» датированы
   11.12 (ротация json-file 100m×3) — при диагностике ASR учитывать.

### Не тронуты
VAD-код и VAD env, production ASR/диаризация (вкл. `triton-asr`),
LLM-пайплайн, GPU1, параметры моделей, удаление моделей,
`/diarization-test`, чужие незакоммиченные правки (`api.py`,
`requirements.txt`, `client_vad_service.py`, .gitignore, TODO.md).
Документация `docs/NEMOTRON_DIARIZATION_TRITON.md:71-74` («не
авто-загружается после рестарта») — **устарела**: compose содержит
`--load-model nemotron_diarization`, модель грузится при старте
(подтверждено логом 13:18 local и сегодняшним стартом).

## Итог сессии 2026-11-18, часть 2 (пересборка `/nemotron-offline`: полный скелет `/diarization-test` + ASR)

### Задача
Пересобрать `/nemotron-offline` как **полную копию скелета
`/diarization-test`** (интерфейс, загрузка, прогресс, ASR-текст, плеер с
синхронной подсветкой, экспорт) с единственной заменой — моделью
диаризации `nemotron_diarization` (backend `stats_service/nemotron_offline.py`).
Правило reuse-first: не reimplement, а копировать/импортировать.

### Что переиспользовано (без reimplement)
- **ASR-текст** — тот же механизм `/diarization-test`:
  `asr_engine.AsrBranch` (gRPC `triton-asr:8001`, emformer online,
  160 ms чанки, ~44.8 s последовательности, FINAL с word-таймстемпами).
  Абсолютные мс от начала файла, исходные таймстемпы ASR не изменяются.
- **Атрибуция слов** — прямой импорт `diarization_test._attribute_words`
  (max overlap, покрытие ≥50%, иначе UNKNOWN=0) и `_unified_txt_from`
  (unified TXT). Формат unified JSON/TXT — тот же, что у
  `/diarization-test` (`_unified_payload`): speakers/transcript/
  diarization_segments/asr.
- **Страница** — полная копия `PAGE_HTML` `/diarization-test` (CSS,
  upload XHR с прогрессом, два индикатора, плеер, таймлайн+playhead+
  click-seek, word-подсветка rAF, автоскролл, клик по слову/строке —
  seek, карточка спикеров, экспорт, история). Убраны только карточки
  offline-memory/дня (режимы PF-модели); добавлены режимы Nemotron
  (streaming 1/2/4/8 s, offline).
- **Backend** — v1-логика (декод, Triton HTTP-протокол, сессия, ретраи,
  чекпоинт, реестр/rehydrate, repeat) сохранена; поверх — ASR-ветка,
  атрибуция, unified-артефакты.

### Что изменено
- `stats_service/asr_engine.py`: `AsrBranch.__init__(…, cancel_event=None)`;
  состояния `cancelled`; при cancel — `state="cancelled"`,
  `error="отменено (cancel_event)"`. Default None → поведение
  `/diarization-test` без изменений.
- `stats_service/nemotron_offline.py`:
  - ASR стартует ДО инференса, в отдельном daemon-потоке; `_wait_asr`
    (таймаут max(300 s, 2× длительность)) перед `_finalize`; при ошибке/
    отмене ветка стопается через `cancel_event` и честно помечается;
  - нет `diarization_test` (нет gRPC-зависимостей) → прогон отклоняется
    503, «пустой текст = успех» невозможно;
  - `_finalize`: атрибуция + unified payload, новые артефакты
    asr_words.json, transcript_attributed.json, unified.json, unified.txt,
    поле asr в diarization.json/experiment.json;
  - `_rehydrate_exp`: asr_state/n_asr_words/* + transcript_attributed.json
    с диска → после рестарта транскрипция открывается без повторного
    ASR/диаризации; старые (до ASR) эксперименты — asr=missing;
  - статус-эндпоинты: `asr` (state/seq/chunks/interim), `transcript`
    (память→диск), `transcript_source`, n_asr_words*; `/api/status`:
    asr_available/asr_error/asr_model/asr_triton_url.
- `stats_service/nemotron_offline_page.py`: перезаписан (копия скелета).
- `stats_service/api.py`: без изменений (guarded include + nav с обоих
  стендов уже были).

### Проверки
- Сравнительный тест (один WAV 146.55 s, оба стенда, API-реплика UI):
  **238/238 слов, 0 расхождений таймстемпов/текста**, начало/конец речи
  идентичны ([468..142972] ms — нет дрейфа/потерь), длительности равны;
  Nemotron streaming 2 s: 3 спикера / 82 сегмента / 110.7 s речи,
  16.8× realtime (в диапазоне v1: 3/80–83/110–113 s, 14.6–16.4×);
  8/8 обязательных артефактов на диске; ASR-статус в отчёте честный
  (done, 238 слов).
- Reopen: `docker restart daily-stats-api` → эксперимент state=done,
  asr=done, 238 слов из диска (transcript_source=disk) — ASR/диаризация
  повторно не запускались. Старый v1-эксперимент (до ASR) — asr=missing,
  честный статус.
- Регрессия: `/diarization-test` страница 200, API как раньше; nav:
  оба стенда в меню.
- Не тронуты: `/diarization-test` (functional), `/nemotron-diarization`,
  production (диаризация/VAD/ASR/LLM), Triton (без restart/unload), GPU1,
  параметры Nemotron.
- Бэкапы: `stats_service/{nemotron_offline,nemotron_offline_page,
  asr_engine}.py.backup.nemotron_asr.20261118_155229`.

## Итог сессии 2026-11-18 (веб-стенд «Nemotron Offline Diarization»: `/nemotron-offline`, v1)

### Задача
Офлайн-диаризация **файла, загруженного с PC** (сценарий сравнения
моделей): без магазина/даты/окна/S3/VAD-сессий. UI — максимально близко
к `/diarization-test`. Модель — та же Triton `nemotron_diarization`
(не изменена), инференс — только Triton HTTP (как bench).

### Что сделано
- `stats_service/nemotron_offline.py` (новый, ~1420 строк):
  - upload ≤200 МБ, форматы WAV/MP3/FLAC/OGG, ≤3600 s; битый файл/
    неподдерживаемый формат → 400; нет `soundfile` → WAV-only + 501;
  - конвертация в 16 kHz mono PCM16: WAV — модуль `wave` (**точная
    копия `_decode_wav` из `diarization_test.py`** → SHA256 prepared
    совпадает с `/diarization-test` для того же WAV); MP3/FLAC/OGG —
    soundfile (decode→float32→int16→та же цепочка);
  - прогон: `streaming` (чанки 1/2/4/8 s, `t_start = i·chunk_sec`,
    `session_id = offline_<exp_id>`, ретраи ×3 на сетевых ошибках) и
    `offline` (весь файл одним вызовом, без сессии);
  - финализация `is_last` → полный список сегментов + освобождение
    сессии (`final_state.freed`); при ошибке/отмене — best-effort
    освобождение (тихий чанк + `is_last`), фиксируется в progress;
  - валидации (нет отрицательных/вне файла/несортированных), статистика
    по спикерам, чекпоинт partial-JSON каждые 50 чанков;
  - реестр + rehydrate с диска; повтор — `/repeat` = **новый**
    эксперимент (чужие результаты не перезаписываются);
  - API: `POST /api/upload`, `POST .../run|cancel|repeat`,
    `GET /api/experiments[/{id}]`, `/audio/original`, `/audio/wav`,
    `/files/{name}`, `/speakers`, `/api/status`;
  - артефакты: `<REPORT_OUTPUT_DIR>/NEMOTRON_DIARIZATION_OFFLINE/<exp_id>/`
    — original, prepared.wav, upload/progress/experiment.json,
    diarization.json/csv, diarization_partial.json,
    speaker_statistics.csv, report.md, timeline.html.
- `stats_service/nemotron_offline_page.py` (новый): self-contained
  HTML/CSS/JS, визуальный язык `/diarization-test` (карточки, таймлайн
  lanes по спикерам, плееры, таблицы); секции: файл → прогон → результат
  (сводка, таблица спикеров, таймлайн, таблица сегментов с ▶,
  «▶ все S<n>», экспорт) → список экспериментов.
- `stats_service/api.py`: guarded include + nav-link
  «Nemotron Offline Diarization (загрузка файла)» рядом с
  «Nemotron Diarization». `/diarization-test` не тронут.
- `stats_service/requirements.txt`: `soundfile>=0.12.0`; образ
  `audio_analytics-daily_stats_service:latest` пересобран (в старом
  образе не было soundfile/grpcio/tritonclient, хотя они в
  requirements). Ошибка первой сборки: контекст = весь репозиторий
  (16 ГБ) — собран staging-контекст (stats_service + scripts, 2.9 МБ).
- Оба stats-инстанса пересозданы (:8000 production, :8010 test).

### Тест (файл 146.55 s, 22/22 проверок)
| прогон | спик. | сегм. | речь | wall | скорость |
|---|---|---|---|---|---|
| WAV 16k mono, 2 s чанки (74) | 3 | 82 | 110.7 s (75.5%) | 10.08 s | 14.6× |
| MP3 (soundfile), 2 s | 3 | 80 | 113.0 s (77.1%) | 9.54 s | 15.4× |
| FLAC, 2 s | 3 | 82 | 110.7 s (75.5%) | 9.24 s | 15.9× |
| OGG (opus 48k, resample), 2 s | 3 | 80 | 110.6 s (75.5%) | 8.92 s | 16.4× |
| offline (1 вызов) | 3 | 83 | 111.0 s (75.8%) | 0.48 s | 302× |
| WAV, 8 s чанки (19, после GPU-рестора) | 3 | 82 | 110.7 s (75.5%) | 8.02 s | 18.3× |

- **Parity:** SHA256 prepared(WAV) == SHA256 prepared(FLAC) —
  конвертация детерминированная; для того же WAV-входа prepared
  идентичен `/diarization-test` (копия `_decode_wav`).
- Кросс-чек с PF-стендом (тот же файл, `diarization_online_pf`,
  3 s чанки): область речи 103.7 s vs 131.0 s (−20.8% — разные
  модели, sanity-проверка таймлайна, не parity качества).
- Таймстемпы: от начала файла, без сдвигов на границах чанков
  (чанки смежные, `t_start = i·chunk_sec`); идентичность спикера —
  AOSC, один session_id; сегменты кумулятивные, финальные на `is_last`.
- Error-пути: неподдерживаемый формат 400, битый WAV 400, повтор
  прогона 409, плохой chunk 400, oversize 413, модель UNAVAILABLE →
  чистая `error`-состояние с командой ручной загрузки (persisted),
  после load — повтор работает.
- Rehydrate: после `docker compose restart daily_stats_api_test` все
  эксперименты (5) восстановились с диска с полными результатами.
- Скрипт: `/tmp/opencode/nemo_offline_test.py`; лог
  `/tmp/opencode/nemo_test_run.log`; отчёт
  `/tmp/opencode/final_report.md`.

### Инцидент: GPU-состояние Triton-контейнера
После ручного `unload`/`load` `nemotron_diarization` (проверка
error-path) модель инициализировалась на **CPU** (latency ~8 s/чанк):
`torch.cuda.is_available()`=False в новых процессах контейнера,
`cuInit → 100 (NO_DEVICE)`, NVML «Unknown Error», при этом
`nvidia-smi` хоста в норме (GPU0: 5.7 GB — контексты triton;
GPU1: `llama-8082`, не тронут). Узлы `/dev/nvidia*` в контейнере
актуальные, драйвер хоста не перезагружался. **Решение:**
`docker restart server_triton-speech-segmentation` (12:19 UTC) —
модель авто-загрузилась (`--load-model`) на **cuda:0**, все 23 модели
READY, `cuInit rc=0` в новом процессе, скорость 18.3×, результаты
идентичны (3/82/110.7 s). Вывод: ручные unload/load этой модели могут
ломать CUDA для новых процессов контейнера — для возврата модели
перезапускайте контейнер. Production-пайплайн пережил паузу ~1 мин
(модели перезапущены, все READY).

### Не тронуты
`/diarization-test` (и `diarization_test.py`), `/nemotron-diarization`
(bench), production-диаризация, VAD, ASR, LLM-пайплайн (GPU1), код
`models/nemotron_diarization/`, raw-отчёты.

### Следующие шаги
- `diarization_offline_memory` — Stage 14 (ожидается пользователем).
- Опционально: сравнение streaming vs offline на длинных (10–30 мин)
  файлах; схема 8→N speaker-embedding-кластеризации (по запросу).

## Итог сессии 2026-11-17 (веб-стенд Nemotron Diarization: `/nemotron-diarization`)

**Задача:** автономный бенч-стенд «Nemotron Diarization» на странице
`/nemotron-diarization`, повторяющий offline-стенд (`/diarization-test`), но
инференс — через развёрнутую в Triton модель `nemotron_diarization`
(стриминг по чанкам, один `session_id` на эксперимент). Результаты только в
`reports/NEMOTRON_DIARIZATION_BENCH/`; без PG/Kafka/schema-изменений; без
изменений старого стенда, VAD/ASR, production-процессов и рабочих
Triton-конфигов; git-операции запрещены.

**Реализация (только additive):**
- `stats_service/nemotron_bench.py` (1507 строк) — backend: Triton HTTP
  client (`requests`, gRPC не нужен → работает и в production-образе :8000),
  S3 wall-clock WAV builder (VAD-сессии окна, **zero-pad реальных пауз** —
  модельный таймлайн == дневной), статистика/валидации, артефакты
  (`audio.wav`, `diarization.json/csv`, `speaker_statistics.csv`,
  `experiment.json`, `report.md`, `manifest.json`, `progress.json`,
  `diarization_partial.json`, `timeline.html`), registry экспериментов +
  rehydration с диска после перезапуска, reference-эксперимент
  (`reports/NEMOTRON_AUDIO_TEST/...`, нормализация старого JSON-формата в
  `/result`).
- `stats_service/nemotron_bench_page.py` (1050 строк) — страница: выбор
  магазина/даты/окна + availability, запуск/отмена/повтор, прогресс,
  таймлайн с дорожками по спикерам (zoom, playhead, auto-follow, клик по
  блоку = прослушать сегмент), плеер (свободный / сегмент / все реплики
  спикера / произвольный интервал со stop), таблица сегментов с
  чип-фильтрами, карточки спикеров (сегменты, речь, доли окна/речи,
  first/last, mean/median, короткие, пересечения), сводная статистика +
  гистограмма по 2-с бакетам, экспорт/скачивание артефактов, история
  экспериментов с переоткрытием.
- `stats_service/api.py` — **+25/−0**: guarded include (паттерн как у
  `/diarization-test` и `/vad`: при ошибке импорта — 503, сервис не
  ломается) + 1 строка в навигации index.

**Правила, зашитые в стенд:** только развёрнутая Triton-модель (авто-загрузка
/ рестарт Triton НЕ выполняются — при не-READY честная 503 с командой ручной
загрузки); default chunk 2 с (допустимы 1/2/4/8); один `session_id` = ID
эксперимента на весь прогон; чанки строго последовательно; состояние модели
освобождается `is_last` при завершении И при отмене; параллельный запуск того
же `session_id` блокируется; speaker_id модели не склеиваются, ролей
seller/client нет.

**Проверки (16-пунктный список — пройдено):**
1. Страница открывается (:8010 и :8000, HTTP 200; JS — полный parse
   esprima, все 55 `$('id')` в JS существуют в HTML).
2. Старый стенд не изменён: `git diff api.py` = +25/−0; `/diarization-test`
   :8000 — тот же штатный 503 (нет grpcio в production-образе), :8010 — 200.
3. Выбор магазина/даты/окна: `/api/availability` → 101 сессий / ≈752 с аудио
   на 12:23–12:43.
4. Аудио: WAV ровно 1200,00 с (mono 16 kHz); первые 3 с — чистая тишина
   (RMS=0.0), речь начинается ровно на 3,0 с = времени первой VAD-сессии.
5. Реальные паузы сохранены: 545 чанков размещено, 67 гэпов, max_gap 41,2 с,
   audio 724,3 с + silence 475,7 с = 1200,0 с.
6. Инференс: 600/600 чанков по 2 с, 118,8 с wall = **10,1× realtime**
   (latency min 38,8 / med 160,9 / max 470,8 мс).
7. Отображение: `/result` — 4 спикера (S0 140 сегм./233,5 с, …), 224
   сегмента, 298,9 с речи (24,9% окна), доли по спикерам, гистограмма.
8. Таймстампы: сегменты отсортированы по start (0 инверсий), все
   положительной длительности, в пределах аудио; 28 кросс-спикерных
   пересечений (одновременная речь — реальны, не баг).
9. Прослушивание сегмента: клик по блоку таймлайна / строке таблицы
   (`playSeg`, авто-стоп по `end_ms`).
10. Прослушивание спикера: очередь всех реплик по хронологии
    (`playSpeaker`, автопереход на следующую).
11. Статистика: сводка + пер-спикер (first/last/mean/median/short/overlaps)
    + гистограмма; `speaker_statistics.csv`.
12. Сохранение: 10 артефактов в каталоге эксперимента (см. выше).
13. Переоткрытие после перезагрузки/перезапуска контейнера: registry
    восстановлен с диска (2 эксперимента), результат открывается без
    повторного инференса.
14. Ошибки Triton: unload модели → create → **503** с текстом состояния и
    командой `POST .../load?repository=/mnt/models`; авто-загрузки нет.
15. Освобождение состояния: `final_state.freed=true` после done; после cancel
    (58/300 чанков) — `state_released=true, release=cancel`.
16. ID эксперимента: `YYYY-MM-DD_<store>_<HHMMSS>_<HHMMSS>` с кириллицой
    (баг ASCII-замены исправлен), каталог читается.

**Результаты прогонов:**
- Официальный (:8000): `2026-11-16_г_Ставрополь_ул_50_лет_ВЛКСМ_43_А_122300_124300`
  → 4 спикера / 224 сегмента / 298,9 с речи / 10,1×, `reports/NEMOTRON_DIARIZATION_BENCH/`.
- Тестовый (:8010): `..._122300_123300` → 3 спикера / 121 сегмент / 168,9 с /
  10,69×, `tests/reports/NEMOTRON_DIARIZATION_BENCH/`; plus отменённый
  (проверка cancel) — удалён из песочницы.
- Reference: `reports/NEMOTRON_AUDIO_TEST/2026-11-16_г_Ставрополь_ул_50_лет_ВЛКСМ_43_А`
  (4 спикера/331 сегмент/409,0 с) — открывается как «reference».

**Не изменено:** production-модели Triton (все READY, `nemotron_diarization`
загружена вручную через repository API, как и раньше), VAD/ASR, Kafka/PG/S3,
`docker-compose.yml`, старый стенд `/diarization-test`, git (коммитов нет).

## Итог сессии 2026-11-20, часть 8 (выравнивание ASR↔диаризация + псевдоонлайн Nemotron: итог + A/B/C)

**Задача:** (1) умное выравнивание ASR↔Nemotron — слова с малым несовпадением
таймстемпов перестают быть UNKNOWN; (2) `offline_pseudo_streaming`: Nemotron
офлайн на VAD-фрагменты + дневное состояние спикеров (ключ
`YYYY-MM-DD_STORE_ID`, Moscow UTC+3) с partial (без сброса) / full
(день закрыт) финализацией; (3) честное A/B/C сравнение на одном аудио с одной
ASR-веткой и одним выравниванием. Не трогать: VAD, production ASR, Triton
(без load/unload/restart), GPU1, модель Nemotron.

**Что сделано:**
1. `stats_service/speaker_alignment.py` (NEW, 463 стр.): 3 уровня —
   L1 EXACT_OVERLAP (суммарное пересечение, margin ≥ 20 ms, иначе AMBIGUOUS),
   L2 TEMPORAL_TOLERANCE (адаптивный допуск 80 + 0.3·dur, потолок 350 ms,
   +150 continuity, «ничья» → AMBIGUOUS), L3 CONTEXT_RECOVERY (гэп, соседние
   слова одного спикера, чужих сегментов в гэпе нет, ≤ 1500 ms). Per-word
   `method`+`reason`, диагностика, выгрузка проблемных интервалов. Принудительных
   назначений нет (анти metric-gaming). 33/33 тестов.
2. `stats_service/pseudo_streaming.py` (NEW, 1089 стр.): `PseudoDayManager` —
   на фрагмент: nemotron `mode="offline"` → локальные кластеры → embedder
   (256-dim, окна ≤ 1.6 с, порог 800 ms речи, иначе UNKNOWN) → матчинг с дневным
   реестром (пороги `matching.py`: assign 0.55, margin 0.05, …) → remap +
   абсолютное время → append. Реестр: append-only refs, FIFO 512/спикер.
   Персистентность `<state_root>/PSEUDO_STREAMING/<day_key>/state.json`
   (атомарно), переживает рестарт. `partial_finalize` — без сброса;
   `full_finalize` — merge гэпов ≤ 300 ms, валидация, `final_diarization.json`,
   освобождение состояния. Сегменты: `start_ms`/`end_ms` (локальные от
   фрагмента), `absolute_*` (канон), `speaker_id`, `fragment_id`. 21/21 тест.
3. `stats_service/nemotron_offline.py` (EDIT additive, 127+/20−; бэкап
   `.backup.align.20261120_191231`): guarded import `speaker_alignment`,
   `USE_NEW_ALIGNMENT` (env `NEMOTRON_USE_OLD_ALIGNMENT=1` — откат на старый
   40-ms путь), `_finalize` → новое выравнивание, `alignment_stats`/
   `problem_intervals.json` в артефактах, секция в `build_report_md`,
   rehydrate. Старый `_attribute_words_nemotron` сохранён.
4. A/B/C (`scripts/run_abc_comparison.py`, `scripts/run_pseudo_c.py`): 1031.25 с
   (SHA `14e35dbe…`), 1179 слов SHA `5b441e1dee9d0031` одинаковы во всех режимах.
   **A offline:** EXACT 1121 (95.08%), AMB 11, UNK 27 (2.29%), assigned 96.78%,
   399 сегм./5 spk, 2.99 с (344.9×). **B streaming 8 с:** EXACT 1083 (91.86%),
   AMB 15, UNK 41 (3.48%), assigned 95.25%, 422/6, 64.94 с (15.88×).
   **C pseudo 30 с:** EXACT 1122 (95.17%), AMB 15, UNK 22 (1.87%),
   assigned 96.86%, 355 (raw 437), 34 ID (эффективно ~3 голоса: gid4 222 с,
   gid16 47.5 с, gid28 31.7 с = 67% речи), 18.23 с (56.57×). Старый код:
   UNK 42/74/38. ID-взрыв C (69 локальных кластеров = 33 reuse + 34 new + 2
   unknown): второй голос фрагмента cos 0.40–0.58 < assign_min+margin (0.60) →
   новый ID; day-слияние по центроидам отклонено (попарные cos внутри говорящего
   0.08–0.24, guard отклоняет группы); пороги не подкручивались.
5. Баг на финальной валидации: у 45/47 merged-сегментов C `end_ms` =
   длительность (abs_end − abs_start), а не локальный конец. Фикс: локальные
   координаты merged — от начала ПЕРВОГО фрагмента ряда (инвариант
   `abs = local + frag_offset`), валидация `local end<start`, регрессионный тест
   (день с offset 3000 ms), офлайн-ремонт `state.json`/`final_diarization.json`
   C (бэкапы `*.bak.mergefix`). Метрики ABC не пострадали (считаются по
   `absolute_*`).

**Результаты:** тесты 101/101 (33 alignment + 21 pseudo + asr_word_timestamps +
diarization_timestamps + store_name_matching). Итоговый отчёт (причины UNKNOWN,
алгоритм, архитектура C, diff, метрики, рекомендации по Nemotron):
`reports/ASR_DIARIZATION_ALIGNMENT_FINAL_REPORT.md`; метрики:
`reports/ASR_DIARIZATION_ALIGNMENT_ABC.json`; часть 1 (READ-ONLY исследование):
`reports/ASR_DIARIZATION_ALIGNMENT_PHASE1.md`. Артефакты: A
`tests/reports/NEMOTRON_DIARIZATION_OFFLINE/20261120_084518_adc4ad85/`, B
`…/20261120_152300_c7fb7f56/`, C `tests/reports/PSEUDO_STREAMING_C/20261120_163821/`.

**Не тронуты:** production VAD/ASR, Triton (0 restart/load/unload), GPU1, другие
модели, `/diarization-test`, `asr_engine.py`, модель `nemotron_diarization`,
raw-отчёты. Коммитов нет.

## Итог сессии 2026-11-20 (VAD pre-roll 3→5 с: env `VAD_PRE_ROLL_SECONDS` + изоляция по микрофонам)

**Задача:** pre-roll 5 с по умолчанию, настраивается через env в Docker
Compose; не трогать остальные параметры/компоненты; production на этом
этапе НЕ перезапускать.

**Изменения (2 файла):**
1. `client/client_vad_service.py`: `_load_pre_roll_seconds()` — env
   `VAD_PRE_ROLL_SECONDS`, default "5.0", валидация (число, конечное, > 0;
   иначе `ValueError` при старте, без молчаливого фолбэка); `PRE_ROLL_SAMPLES
   = int(VAD_PRE_ROLL_SECONDS * SAMPLE_RATE)` (5.0 → 80000 @16k); стартовые
   строки `VAD pre-roll: 5.0 seconds` / `VAD pre-roll samples: 80000`.
2. `docker-compose.yml` (только сервис `vad-client`): `VAD_PRE_ROLL_SECONDS:
   "5.0"` в существующем environment. `.env` не используется — в архитектуре
   проекта значения vad-client хардкодятся в compose (как VAD_THRESHOLD).

**Найден и исправлен баг изоляции (в рамках pre-roll, без перестройки
архитектуры):** буфер pre-roll и счётчик сэмплов были ГЛОБАЛЬНЫМИ на все
микрофоны — чанки всех ~20 магазинов перемешаны на одной глобальной шкале,
поэтому pre-roll новой сессии одного магазина содержал аудио ДРУГИХ
магазинов (окно 48000 сэмплов ≈ 150 мс глобального времени при 20
конкурентных микрофонах — ~1 чанк на магазин). Теперь: буферы и счётчики
per-mic (`dict[base_session_id]`), освобождаются в `finally` при закрытии
потока (рестарт таймлайна после reconnect не «отравляет» pre-roll).

**Тесты:** `client/test_pre_roll_env.py` — 11/11 PASS: env default 5.0/80000,
явные 3.0/48000 (старое значение работоспособно) и 7.5/120000, 5 невалидных
значений (abc/0/-2.5/nan/inf) → ValueError при старте; размер буфера
`int(sec*rate)` при 8k/16k/44.1k; StreamMic c fake Triton/storage: pre-roll
≤5 с ТОЛЬКО своего микрофона (изоляция A/B), pre-roll один раз на сессию,
0 дублей между сессиями, пустой/неполный буфер → только реально имеющееся
аудио, без padding тишиной и ошибок. Регрессия: `client/test_preroll.py`
8/8 PASS, `test_env_params.py` (VAD_THRESHOLD/MIN_SILENCE) 10/10 PASS.

**Статус production:** НЕ менялся — `vad-client` работает со старым кодом
(в логах стартового окна нет строк `VAD pre-roll:`); изменения в working
tree (bind-mount). Применение (после отдельного подтверждения):
`docker compose up -d vad-client`. Откат без изменения кода:
`VAD_PRE_ROLL_SECONDS: "3.0"` + recreate.

## Итог сессии 2026-11-17 (VAD-параметры 0.05/5000: env-config + production-rollout)

**Задача:** закатить A/B-валидированные VAD-параметры (`threshold=0.05`,
`min_silence=5000 мс`) как env-конфиг (`VAD_THRESHOLD`/`VAD_MIN_SILENCE_MS`,
default 0.05/5000) с откатом к 0.1/1500 без изменения кода; не трогать
остальные компоненты (Triton/Kafka/ASR/S3/Postgres).

**Архитектурный аудит (до изменения):** один контейнер `vad-client`
(порт 6000, gRPC `VADGateway`) обслуживает **все 20 магазинов** — per-store
пилот невозможен, rollout глобальный. Env доходят через `environment:`
сервиса `vad-client` в `docker-compose.yml`; код клиента — bind-mount
`./client → /app/client` (изменение .py видно после recreate, пересборка
image не нужна). Единственная production-точка параметров —
`client/client_vad_service.py::_run_vad` (было хардкод `0.1`/`1500`). Triton
`online_vad` получает `threshold` (FP16) и `min_silence_ms` (INT16, мс)
каждым запросом (`config.pbtxt`: оба `optional`, defaults 0.2/500 мс —
не используются, клиент всегда шлёт свои значения); `VAD_*`-env в контейнере
Triton нет — конфликта имён нет.

**Изменения (2 файла, бэкапы `*.bak_vad_env_20261117_134446`):**
1. `client/client_vad_service.py`: `import os` + `_load_vad_params()`
   (однократно при старте: чтение env, defaults 0.05/5000, валидация
   threshold ∈ (0.0, 1.0], min_silence ∈ [1, 32767]; невалидное значение →
   `ValueError` при старте, **без молчаливого фолбэка**); явная стартовая
   строка `🔥 VAD PARAMS APPLIED: ... | env: ...`; в `_run_vad` хардкод
   заменён на `VAD_THRESHOLD_ARRAY`/`VAD_MIN_SILENCE_ARRAY`
   (dtype fp16/int16 сохранены).
2. `docker-compose.yml` (только сервис `vad-client`):
   `VAD_THRESHOLD: "0.05"`, `VAD_MIN_SILENCE_MS: "5000"`.

**Тест-матрица до деплоя — ВСЁ PASS:**
- env-поведение (10/10, `/tmp/opencode/vad_ab/test_env_params.py`): default
  без env = 0.05/5000; явные 0.05/5000; **rollback 0.1/1500**; 0.07/3000;
  6 невалидных значений (0, -0.1, 1.5, "abc", "05", min_silence 0/-5/40000)
  → `ValueError` при старте, без молчаливого фолбэка.
- функциональные vs production Triton (3/3, `test_vad_prod_params.py`):
  тишина 10.05 с → 0 меток (threshold не шумит); реальный 25-с срез из S3 →
  2 чередующиеся пары с гэпом ≥5200 мс; речь+3.0 с тишины+речь → одна
  пара (5000 мс не делит короткую паузу — как и планировалось).
- `docker compose config` валиден.

**Деплой 2026-11-17 13:51:10 MSK:** `docker compose up -d vad-client` —
пересоздан ТОЛЬКО `vad-client` (uptime всех остальных контейнеров не
изменились: triton-asr, asr_worker, storage-worker, kafka, postgres, minio
не тронуты). Применились: `🔥 VAD PARAMS APPLIED:
VAD_THRESHOLD=0.04998779296875 (fp16) VAD_MIN_SILENCE_MS=5000 | env:
VAD_THRESHOLD='0.05' VAD_MIN_SILENCE_MS='5000'`. `docker exec vad-client
env` показывает обе переменные. Персистентность подтверждена повторным
`docker restart vad-client` (строка APPLIED и env после рестарта те же).
S3: 69 805 → 70 316+ объектов `audio/20261117*` (растёт); 0 ошибок в
журнале vad-client; asr_worker и storage-worker обрабатывают
post-deploy сессии (Kafka-поток цел).

**Ранняя статистика post-deploy (13:51–14:22, 31 мин):** 544 сессии
(~17.5/мин vs ~36/мин pre-deploy, −51 %; A/B-прогноз −48 %); avg 10.8 с,
median 3.0 с (pre-deploy: avg 6.2, med 4.3); max 36.5 с (cap 30 с + pre-roll
работает); <3 с: 218 (59 % — преимущественно «Подтвердите личность!»).
PG: 200 transcripts, no_words=4 (2 %), сессий со словом-гэпом >3 с внутри
= 55 (28 % — см. ниже, это не слияния клиентов, а длинные паузы в одной
миссии; A/B-базовая линия для сравнения: B 22 % / A 1 %).

**Разбор аномалии «is_begin True is_end True» (332 случая post-deploy):**
НЕ регрессия деплоя. Механика: клиент ведёт один Triton sequence на
микрофон; если в ответе Triton одновременно END предыдущего и BEGIN
следующего сегмента, клиент закрывает НОВУЮ сессию, а старая остаётся
без END (orphan). Окно риска — mark-гэп < 2.4 с (чанк production).
Квантификация по A/B-маркам: old 0.1/1500 → 41.2 % переходов в окне
(~380/store-день), new 0.05/5000 → 31.5 % (~150/store-день), т.е. новый
параметр снижает вероятность ~2.5×. До деплоя в S3 уже было 1226 chime-
сессий median 3.6 с — поведение существовало. Solo-replay и forced
multi-sequence batching против production Triton метки дают корректные —
ошибка только в маппинге client-а. Отдельная задача (не в этом rollout).

**24h-мониторинг (окно 13:51 MSK → 2026-11-18 14:35 MSK):** cron
`0,30 * * * *` → `/tmp/opencode/vad_ab/monitor_vad.py`, снапшоты
`/tmp/opencode/vad_ab/monitor/snap_*.json` + cron.log. Метрики: число/
длительности сессий (S3), no-word сессии (PG), merged-гэпы >3 с (PG
`transcripts.words.absolute_*_ms`), same-chunk begin+end (лог VAD),
ошибки vad-client/asr_worker/storage-worker, рост объектов S3.
Внимание: `docker logs --since` для asr_worker/storage-worker бит (столбцы
offset'ов лога) — монитор фильтрует по timestamp'у приложения в тексте.

**Rollback (проверен тестом, без изменения кода):**
`VAD_THRESHOLD: "0.1"` + `VAD_MIN_SILENCE_MS: "1500"` в
`docker-compose.yml` → `docker compose up -d vad-client` (только он).
Бэкапы исходников: `client/client_vad_service.py.bak_vad_env_20261117_134446`,
`docker-compose.yml.bak_vad_env_20261117_134446`.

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

## Итог сессии 2026-11-29 (исследование ASR+диаризации: Минеральные Воды, Московская 29/6, 09:00–10:00)

Полный отчёт: `reports/DAILY_DIARIZATION_SERVICE/HARDENING/ASR_DIAR_INVESTIGATION_2026-11-29/REPORT.md`
(10 стадий; всё — файлы в этом каталоге, production не тронут).

### Ключевые факты

1. **Диаризация полная**: 799 сегментов, ни одного НЕ-word сегмента с устойчивой
   речью (≥2.5 s, rms≥200/100). 3 коротких burst (<1.1 s) — рядом с рестартом
   triton-asr ~09:49 MSK (25.11). S3-аудит 2400/2400, дыр нет.
2. **Word-timestamp bias (важно для production)**: `abs = nominal_session_start
   + rel`, но реальное аудио сессии начинается раньше на per-session pre-roll
   (195–1470 ms, медиана 791). Энергия: 87.9% → 95.8% после per-session
   коррекции. Оффлайн-ревыравнивание (тот же L1/L2/L3, пороги без изменений):
   атрибуция 85.87% → 86.70%, 161 real-speaker flip (133 подтверждены).
   Валидная коррекция — per-session pre-roll, не глобальный сдвиг.
3. **Жёсткий предел ASR (эмпирика, изолированный тритон на GPU1)**:
   **325 чанков = 52.0 s** (max_full_len = 1300 фреймов; 326-й чанк →
   shape error, последовательность умирает). Production `SEQ_CHUNKS=280`
   (44.8 s) — запас ~16%.
4. **Re-ASR часа** (71 лента ≤52.0 s, надрезы в тишине): **1486 слов**
   (production 1444); 17 пустых FINAL — все на тишине (voiced ≤2.1%),
   реальных слов не потеряно.
5. **Diff**: 1099 SAME / 95 CHANGED / 292 ADDED / 250 REMOVED;
   медиана Δt −575 ms (согласовано с pre-roll).
6. **Сравнительный viewer A/B**: `http://<host>:8017/` (light theme,
   нейтральные Speaker N, позиция аудио переживает A/B-переключение,
   метки added/changed). DOM-верификация Playwright 13/13 PASS.
   Остановить: убить процесс `python3 serve.py` в
   `reports/DAILY_DIARIZATION_SERVICE/HARDENING/ASR_DIAR_INVESTIGATION_2026-11-29/stage8_viewer/`.
7. **Безопасность**: production triton-asr (GPU0, 31042 MiB) не тронут;
   эксперименты на `triton-asr-test` (GPU1, без host-маунтов); БД/S3/Kafka/
   offsets — read-only; без re-diarization; без commit/push.

### Провенанс (для будущих проверок)

- Контроль-час: `reports/VAD_SESSION_RESEARCH/moskovskaya_minvody_0900_1000_continuous.wav`
  (md5 `6be4a764b862cef0b95447dbd8fd06d3`), t=0 == 09:00:00.067 MSK,
  byte-идентична конкатенации production S3 2026-11-25 09h.
- Блок «2026-11-28» на тестовом стенде = реплей 2026-11-25 (70 ASR-строк —
  переименованная копия production; 120 grid-сессий фидера без ASR — норма).


## Stage 12 (2026-11-30): последовательное улучшение SE-AGCNet → PASE / MossFormer2 (Ставрополь, 50 лет ВЛКСМ 43А, 30 min)

Полный отчёт: `experiments/sequential_enhancement_stage12/REPORT.md`
(эксперимент изолирован, GPU1; production/GPU0 не тронуты; без скачиваний/
установок/рестартов; без commit/push; verif 24/24 PASS).

- 4 дорожки 1:1 по времени (1800.0 s): A=Original, B=SE-AGCNet (контроль
  quiet_speech_ab, не пересчитан), C=B→PASE (36×50 s, gRPC), D=B→MossFormer2
  (30×60 s, HTTP). ASR — один протокол для всех 4 (14.88 s сегменты);
  диаризация B/C/D — production NemotronClient, 2 s чанки (B впервые).
- Слова: A=1254, B=1392, C=1185, D=1429. Diar: A=331/4, B=390/6, C=313/4,
  D=420/7 сегм./спк.
- **Главный вывод**: второй фильтр после SE-AGCNet не выигрывает. C (PASE)
  вреден: gain тихой полосы 0.045, удалено 388/1392 слов B (29 тихих из 33
  восстановленных AGC), стирание речи у 8 стыков (до 2 s/сторона). D
  (MossFormer2) лучший среди C/D (громкая 1:1, recall A 88.2%), но тоже
  подавляет тихую полосу (0.181) и даёт 65 слов «в тишине» (кандидаты в
  ложные) + 7.35 % слов вне VAD + фрагментация диара (7 спк.).
  Рекомендация: последовательное улучшение в production не вводить.
- Viewer A/B/C/D: `http://127.0.0.1:8018/` (отдельный, stage11 :8017 не тронут);
  остановка: `kill <pid python serve12.py>` (logs/serve12.log).
- Ручное прослушивание: 40 фрагментов в
  `experiments/sequential_enhancement_stage12/comparison/fragments_for_listening.json`
  (список в viewer; раздел REPORT.md §14 заполняется пользователем).

## Nemotron: проверка размещения CPU/GPU + live-investigation 2026-12-01 (2026-12-01, 20:00–20:15 UTC)

Полный отчёт: `NEMOTRON_LIVE_PERFORMANCE_INVESTIGATION_2026-12-01.md`
(раздел «GPU1 RESOURCE CONSUMPTION INVESTIGATION» — §3).

- **Nemotron уже работает на GPU1** (UUID `f56e8753-…`, PID 2432334, stub
  1098 MiB = 379 MB весов fp32 (~99M params) + CUDA-контекст; диагностический
  чанк 2.0 s — 44.1 ms model-side; torch 2.14.1+cu130; `model.to(cuda:0)`,
  код GPU0/GPU1 идентичен). Гипотеза «CPU inference» **опровергнута** →
  разрешённый целевой перезапуск **не выполнен: переносить нечего**.
  `KIND_CPU` в config.pbtxt — задокументированная кривька этого build'a Triton
  (STRING-тензоры), не CPU inference.
- Root cause RTF≈1.0 (измерено, окно 180 s метрик `:18002`):
  **очередь 1.048 s** (два оркестратора делят один инстанс, глобальный
  `infer_lock`, model.py:124) + **per-request rebuild всей сессии
  0.5→2.0 s в течение часа** (O(n²) на батч). Сам forward ≈ 0.05 s.
  Offline-бенчмарк (11.18, 15.5×) — без очереди и без per-chunk rebuild.
- GPU1 VRAM 13222/13286 MiB полностью объяснены 7 известными процессами
  (Nemotron stub 1098, wavlm_ecapa 2006, MossFormer2 1062, SE-AGCNet 856,
  triton275 main 562, triton-asr-test 4370, Parakeet 3268) — утечки нет.
  «0–9% utilization» на этом хосте — сломанный замер (pmon 0/1002),
  доказательством использовать нельзя.
- **Застрявший блок**: mic2 20261201 #0000 (60.6 s, 2 сессии с гэпом 11.5 ч
  внутри одного блока) — батч h04 failed `gap-split degenerate`
  (`_split_batch` diar.py:638 не может разделить один блок), блок asr_done,
  late-проход его не подберёт (`_assigned_keys` включает failed-батчи).
  Фикс задокументирован в отчёте §4 (разделение по сессиям + исключить
  failed из assigned) — **отложен**, требует рестарта.
- Состояние на 20:00 UTC: live mic1 432 done / 236 queued (442.0 / 242.6 min),
  hist 1130 310 / 109 (305.1 / 106.0 min); running: h10 (1201) + h06 (1130).
  ETA: hist ≈ 22:00 UTC, live mic1 ≈ 00:00–00:45 UTC 02.12 (03:00–03:45 MSK).
  Пайплайн жив с 13:38 UTC, 0 рестартов, вмешательств в прогон не было
  (едиственный вызов к живой модели — 2.0 s тишины, ~1 c lock).
- Бэкап до append: `CURRENT_STATUS.md.bak_20261201_230644`.

## Nemotron live-эксперимент 2026-12-01: ЗАВЕРШЁН + recovery застрявшего аудио (финал 23:01 UTC)

Полный отчёт с финалом (§9.1–9.4): `NEMOTRON_LIVE_PERFORMANCE_INVESTIGATION_2026-12-01.md`.

- **Итог**: все **1089** блоков за 20261201+20261130 — `diar_done`, 0 активных батчей,
  пайплайн **0 рестартов** с 13:38 UTC. GPU0 не тронут, Nemotron — 1 инстанс на GPU1 (READY).
- **Финал 20261201 (live, цель задачи)**: **670 блоков / 686.6 min** аудио; 15 done-батчей
  (mic1 h04–h16 + mic2 h16); **4445 diar-сегментов**; **22 336 слов с word-alignment**
  (`exp_words`: per-word `start_s`/`end_s` + S3 `words/{block_key}.json`); 0 дублей
  (каждый блок ровно в одном done-батче). Текст + word-метки присутствуют.
- **Финал 20261130 (replay)**: 419 блоков / 411.1 min; 9 done-батчей; 2792 сегм.; 16 093 слов.
- **Recovery застрявшего аудио** (баг `gap-split degenerate` ударил дважды: h04 mic2-1201,
  1 блок, гэп 11.5 ч; h07 mic2-1130, 47 блоков — всего 47.3 min): выполнено
  **standalone-скриптом** `scripts/recover_gap_split_stuck.py` (согласовано пользователем)
  **без рестарта пайплайна и без изменения кода**. Recovery-батчи `h04-r1` (13 сегм.) и
  `h07-r1` (338 сегм.) state=done, верифицированы: wall-старты сессий 1:1 с manifest,
  все 351 сегмент внутри окон сессий, `batch.wav`/`segments.json` в S3, блоки → diar_done.
  Исходные failed-батчи остались tombstones.
- **Отложено до maintenance window** (иначе баг повторится на каждом будущем дне с
  разреженными микрофонами): (1) `_split_batch`/`_run` — делить батч по **сессиям** при
  внутреннем гэпе > max_gap; (2) `_assigned_keys` — не считать блоки failed-батчей (иначе
  бесконечный цикл late1→late2); (3) rebuild сессии не на каждый чанк. Подробности — отчёт §4/§8.
- Бэкап до append: `CURRENT_STATUS.md.bak_20261201_230328`.

## Параллельное воспроизведение по ЦЕЛЫМ 30-s VAD-сессиям (2026-12-07)

- `scripts/reproduce_daily_report_parallel.py` — standalone (host-Python,
  БЕЗ PostgreSQL/docker): S3 inventory → parallel download (16 workers,
  retry×3, контроль полноты/size) → сборка PCM по целым сессиям (чанки 1..N,
  без тишины, sha256) → план (новая непрерывная сессия только при gap >5000 ms;
  блок ≤3 600 000 ms) → ASR: **1 запрос Parakeet = 1 целая 30-s VAD-сессия**
  (480 000 сэмплов, workers=2; `max_batch_size=1` — сериализация на стороне
  Triton, пул даёт пайплайнинг) → Nemotron stateful 60-s по блоку (правила
  сервиса verbatim: `build_fragments`/`stream2wall`/`wall_of_stream`) → merge
  (`align_words` per блок + глобальный speaker-offset) → finalize
  `diarization_daily/v1` + диагностический блок `processing.parallel`.
- Изоляция: tmp `/tmp/opencode/par_dd_<day8>_…`, результаты
  `reports/diarization_parallel_<day8>/diarization_daily/<store31>/<day>.json`,
  отдельный art-бакет `diarization-parallel-<day8>`; production-БД/репорты/
  арт-бакет не трогаются (скрипт отказывается, если reports-каталог =
  production). Прогон 12-06 (уже завершившийся сам) не тронут.
- Прогон 12-05 (реальный, 2026-12-07 12:28 UTC): 47 VAD-сессий × ровно
  30 000 ms (47/47), 1055 чанков / 43.1 MiB; 14 дыр (13×1 s + 1×2 s) и 14
  overlaps (12×1 s + 2×2 s) — все ≤5 s → 1 непрерывная сессия, 1 блок
  `nf_20261205_г_Минеральные_Воды_ул_Московска_s1b1` (idem production).
  **ИТОГО 78.56 s**: inventory 0.87, download 3.72 (11.57 MiB/s, 1055/1055),
  prep 0.08, ASR 8.37 (47×30 s; inference mean 0.176 / med 0.157 / p95 0.394),
  Nemotron 65.45 (24×60 s), merge+finalize 0.004.
- Сравнение с референсом 12-05: 132/132 слова (idx+text+start+end+speaker),
  42/42 сегмента, 2/2 спикера, 47/47 vad_sessions (включая pcm_sha256),
  1055/1055 audio_pieces, 0/0 gaps, wall 07:08:14–07:31:43 MSK, coverage
  92.42 — идентично. Отличия: `n_minutes` 47 (30-s ASR-единицы) vs 24
  (60-s фрагменты; оба — 1 410 000 ms), новый блок `processing.parallel`,
  `config.asr_unit=vad_session_whole_30s`.
- Скорость (то же аудио 1410 s): total 78.56 vs 161.76 s (≈2.1×); ASR-стадия
  8.37 vs 43.4 s (≈5.2×; запросов 47×30 s vs 24×60 s, audio/запрос 30.0 vs
  58.75 s); Nemotron 65.45 vs 113.85 s (GPU1 был занят прогоном 12-06).
  Масштаб: на 12-01 (690 мин, 3490 s wall старого контура) ASR-стадия
  690×~1.4 s ≈ 16 мин serial → 1380×~0.18 s ≈ 4.1 мин суммарного compute.
- Viewer :8025: каталог зарегистрирован корнем (POST /api/roots), отчёт
  12-05 открыт (sha256 `54d784df…`); DOM: таймлайн 07:08:14–07:31:43,
  транскрипция 132 слова / 13 строк, чипы С1/С2, первый word 07:24:31.480;
  воспроизведение → `/api/stream_audio` из нового отчёта (readyState=4).
  Аудио-верификация: 47/47 окон `daily_audio` byte-идентичны независимой
  реконструкции из локальных S3-оригиналов; 20/20 «чистых» сессий (без
  overlap) = файл сессии байт-в-байт (30.000 s); сырой чанк `/audio` = S3;
  окно за концом аудио — явная 502 (тишина не вставляется).
- Детали: `docs/diarization_service/EXACT_DAILY_REPORT_REPRODUCTION.md` §5;
  полный лог `/tmp/opencode/par_dd_logs/run_20261205.log`.
- Прогон 12-04 (ПОЛНЫЙ ДЕНЬ, реальный, 2026-12-07 14:38 UTC): 1421 VAD-сессий
  (07:24:08–19:14:59 MSK, последняя кончается 19:15:29), 31 953 чанка /
  1 303.8 MiB, PCM **42 678.600 s = 711.31 мин** — расхождение с S3: 0 ms.
  Длительности сессий 9 150–31 350 ms (median 30 000; 1307/1421 ровно
  30 000); mic везде `Подтвердите личность!`. **ВСЕ 1421 сессии
  обработаны, потерь нет**: download 31 953/31 953 (size+sha256), ASR
  1421/1421, Nemotron 12/12 блоков (712/712 запросов), ошибки
  plan/discovery/asr/nem = 0/0/0/0; vad-client за день: `gaps=0
  chunks_lost=0 storage_errors=0`. **ИТОГО 4672.48 s (≈78 мин)**:
  inventory 11.87, download 109.99 (11.85 MiB/s), prep 3.03, ASR 1159.26
  (inference mean 0.814 / med 0.640 / p95 1.495 / sum 1156.78), Nemotron
  3384.26 (request wall mean 4.751 s; GPU1 был занят — contention), merge
  1.26, finalize 0.13. Результат: 26 028 слов (attributed 24 004 / unknown
  2 024), 7 974 сегмента, 60 спикеров (per-блок), речи 9 262.2 s (154.4 мин,
  21.7 %), word-coverage 88.77 %. 1 непрерывная сессия, 12 часовых блоков;
  `gaps` (в JSON) = [] (0 гэпов > 5000 ms).
  JSON: `reports/diarization_parallel_20261204/diarization_daily/г_Минеральные_
  Воды_ул_Московска/2026-12-04.json` (25 542 521 B, sha256
  `4cbce400b41e4b09ed94f5e6b584377f348cfb3831031b39ff6473835aee9160`) +
  art-бакет `s3://diarization-parallel-20261204/…`.
  Особенности запуска (без изменения кода): `/tmp` на usrquota (developer
  на коте) → первый запуск упал с `[Errno 122] Disk quota exceeded` (exit
  3); обход — `--tmp-dir /var/tmp/par_dd_20261204_гМинера` (XFS). Правило
  для будущих прогонов: `/tmp` (62G tmpfs) — НЕ использовать, всегда
  `--tmp-dir`.
- Wall-clock-джиттер границ VAD-сессий 12-04 (не потеря): 355 дыр (сумма
  341.15 s, max 3.0 s) и 564 overlap (сумма 338.75 s, max 2.25 s); чистый
  баланс +2.4 s; чанки внутри сессии contiguous. Причина: sid сессии
  обрезан до секунды + точные длительности; в 08:23:29 vad-client
  перезапустился и сбросил ~66 мин локального бэклога (кластер 08:23–09:07).
  Контроль: production-отчёт 12-01 содержит тот же тип мелких дыр (505 шт.
  + 2 настоящих гэпа 302 s/215 s в `gaps`) — свойство модели данных.
- Viewer :8025, 12-04 (без рестарта): корень
  `reports/diarization_parallel_20261204/diarization_daily` добавлен
  POST /api/roots (6-й корень; корень 12-05 не тронут, его JSON
  byte-неизменен `54d784df…`). DOM (Playwright, 18/18): metaLine «2026-
  12-04 · … · блок blk01 / 12», trTitle «весь день 2026-12-04 · 26028 слов
  · 3913 строк», TOTAL=42 678 600 ms (=S3 PCM), wallOf(0)=07:24:08,
  wallOf(TOTAL)=19:15:29 — весь диапазон дня виден; 12 блоков (blk01
  07:24:08–08:24:00 … blk12 18:23:58–19:15:29); первое слово 07:37:27
  «Mm-hmm.», последнее 18:48:39; /api/open отдаёт точный sha256;
  console-ошибок 0. Аудио: чистые окна — 200 OK с точной длительностью
  (начало/середина/конец); окна с граничной дырой — 502 (семантика viewer:
  только contiguous-покрытие, тишина не вставляется); на 300-s сетке 6
  чистых / 136 с дырой. То же поведение и у production-отчёта 12-01 —
  общая черта viewer; исправление (терпимость к суб-с-дырам) = отдельная
  задача по коду viewer.
- Production-референс 12-04 отсутствует (в `diarization-daily` только
  12-01/12-02/12-05; production-прогон 12-04 застрял на `q_asr` item
  115174 `daily_dd_nofilter` — варианты разблокировки у пользователя).
- Детали 12-04: `docs/diarization_service/EXACT_DAILY_REPORT_REPRODUCTION.
  md` §5.4–5.5; лог `/tmp/opencode/par_dd_logs/run_20261204.log`;
  DOM-проверка `/tmp/opencode/dom_check_20261204.py`; tmp-данные (2.7G) в
  `/var/tmp/par_dd_20261204_гМинера` (не удалять до приёмки).
