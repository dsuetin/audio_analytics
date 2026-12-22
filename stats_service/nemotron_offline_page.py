"""Страница /nemotron-offline (HTML/CSS/JS, self-contained).

Полная копия рабочего скелета /diarization-test (stats_service/
diarization_test.py, PAGE_HTML): та же палитра/карточки, загрузка файла
с progress bar (XHR, процент, статус, ошибка), два индикатора обработки
(диаризация + ASR, как в оригинале), плеер prepared.wav, таймлайн
спикеров с playhead и кликом по блоку, word-level транскрипт с
атрибуцией спикера, подсветка текущего слова при воспроизведении
(rAF, всегда синхронно с аудио), авто-скролл «К текущему слову»
(отключается ручным скроллом), клик по слову/строке/интервалу —
перемотка, карточка «Спикеры» с интервалами, экспорт (unified
JSON/TXT — тот же формат, что у /diarization-test, + артефакты
эксперимента), история экспериментов (открытие сохранённых результатов
после перезапуска сервиса — без повторного ASR/диаризации).

Отличия от оригинала (по задаче):
  * диаризация — Nemotron 3 (Triton `nemotron_diarization`, HTTP,
    режимы streaming 1/2/4/8 s и offline) вместо PF online/offline-memory;
  * нет карточек offline-memory/день/кластеры (это режимы PF-модели);
  * ASR-ветка — тот же механизм (asr_engine), запускается параллельно
    с инференсом на сервере;
  * плеер — prepared.wav (mono 16 kHz PCM16, вход модели и ASR):
    одна точка отсчёта для сегментов, слов и аудио — без дрейфа;
  * режим Pseudo-Offline (select #topMode): загрузка в /api/pseudo/upload,
    прогон /api/pseudo/experiments/<id>/run (чанки 60 c, персистентное
    состояние спикеров — механизм C), прогресс по чанкам (карточка 2b),
    итоговый viewer — тот же плеер/таймлайн/карточка спикеров, данные —
    final_result.json (абсолютные таймкоды оригинала); клик по блоку —
    воспроизведение одного сегмента (стоп на конце); ASR не запускается.
    Логика Pseudo-Offline — stats_service/pseudo_offline.py; offline/
    streaming-пути не изменяются.
Логика offline/streaming — nemotron_offline.py.
"""

PAGE_HTML = """<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<link rel="icon" href="data:,">
<title>Nemotron Offline Diarization + ASR — тест</title>
<style>
  :root {
    --bg:#f3f5f9; --card:#fff; --text:#1f2937; --muted:#6b7280;
    --border:#e5e7eb; --accent:#2563eb; --accent-h:#1d4ed8;
    --ok:#16a34a; --err-bg:#fef2f2; --err-t:#b91c1c;
  }
  * { box-sizing:border-box; }
  body { margin:0; background:var(--bg); color:var(--text);
    font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,Arial,sans-serif;
    padding:20px; }
  .wrap { max-width:1080px; margin:0 auto; display:flex; flex-direction:column; gap:14px; }
  .card { background:var(--card); border:1px solid var(--border); border-radius:12px;
    padding:16px 18px; }
  h1 { font-size:20px; margin:0 0 4px; }
  h2 { font-size:13px; margin:0 0 12px; color:var(--muted);
    text-transform:uppercase; letter-spacing:.04em; }
  .muted { color:var(--muted); font-size:13px; }
  .row { display:flex; gap:10px; flex-wrap:wrap; align-items:center; }
  button { background:var(--accent); border:none; color:#fff; border-radius:8px;
    padding:9px 15px; font-size:14px; cursor:pointer; }
  button:hover:not(:disabled) { background:var(--accent-h); }
  button:disabled { opacity:.45; cursor:default; }
  button.sec { background:#6b7280; }
  button.danger { background:#dc2626; }
  button.ok { background:var(--ok); }
  select,input[type=number],input[type=file] {
    border:1px solid var(--border); border-radius:8px; padding:8px 10px;
    font-size:14px; background:#fff; }
  audio { width:100%; margin-top:10px; }
  .bar { height:10px; background:var(--border); border-radius:6px; overflow:hidden; }
  .bar>div { height:100%; background:var(--accent); width:0; transition:width .2s; }
  .bar.asr>div { background:#7c3aed; }
  .bar.sv>div { background:#0d9488; }
  table { width:100%; border-collapse:collapse; font-size:13px; }
  th,td { text-align:left; padding:4px 8px; border-bottom:1px solid var(--border); }
  th { color:var(--muted); font-weight:600; }
  .err { background:var(--err-bg); color:var(--err-t); border:1px solid #fecaca;
    border-radius:8px; padding:10px 14px; font-size:14px; display:none; }
  .okbox { background:#f0fdf4; color:var(--ok); border:1px solid #bbf7d0;
    border-radius:8px; padding:10px 14px; font-size:14px; display:none; }
  .kv { display:flex; flex-wrap:wrap; gap:8px 18px; font-size:14px; }
  .kv b { font-weight:600; }
  .hidden { display:none; }
  a.dl { color:var(--accent); text-decoration:none; font-size:14px; margin-right:14px; }
  a.dl:hover { text-decoration:underline; }
  /* ---- timeline (как в /diarization-test) ---- */
  #tlWrap { position:relative; }
  #tlGrid { position:relative; }
  .tlRow { display:flex; align-items:center; height:26px; margin:2px 0; }
  .tlLabel { width:84px; flex:0 0 84px; font-size:12px; color:var(--muted);
    padding-right:8px; text-align:right; overflow:hidden; text-overflow:ellipsis; }
  .tlTrack { position:relative; flex:1; height:18px; background:#f1f5f9;
    border-radius:4px; overflow:hidden; }
  .tlBlock { position:absolute; top:0; height:100%; border-radius:3px;
    opacity:.92; cursor:pointer; }
  .tlRow.active .tlLabel { color:var(--text); font-weight:700; }
  .tlRow.active .tlTrack { outline:2px solid var(--accent); outline-offset:1px; }
  #tlPlay { position:absolute; top:0; bottom:0; width:2px; background:#dc2626;
    pointer-events:none; z-index:5; }
  #tlRuler { position:relative; height:18px; margin-left:84px; margin-bottom:4px; }
  .tlTick { position:absolute; top:0; font-size:10px; color:var(--muted);
    transform:translateX(-50%); }
  /* ---- transcript (как в /diarization-test) ---- */
  #trList { max-height:420px; overflow:auto; border:1px solid var(--border);
    border-radius:8px; padding:6px 8px; background:#fafafa; }
  .trLine { padding:3px 8px; border-radius:6px; cursor:pointer; font-size:14px;
    line-height:1.5; margin:1px 0; }
  .trLine:hover { background:#eef2ff; }
  .trLine.active { background:#dbeafe; outline:1px solid var(--accent); }
  .trTime { color:var(--muted); font-size:12px; font-variant-numeric:tabular-nums; }
  .trSpk { font-weight:700; font-size:12px; padding:1px 7px; border-radius:8px;
    margin:0 6px; color:#fff; }
  .trWord { border-radius:3px; padding:0 1px; }
  .trWord:hover { background:#e0e7ff; }
  .trWord.now { background:#fde68a; outline:1px solid #f59e0b; }
  /* ---- speakers (как в /diarization-test) ---- */
  .spkRow { display:flex; align-items:center; gap:10px; padding:6px 4px;
    border-bottom:1px solid var(--border); font-size:13px; flex-wrap:wrap; }
  .swatch { width:16px; height:16px; border-radius:4px; flex:0 0 16px; }
  .spkInts { color:var(--muted); font-size:12px; }
  /* ---- фильтр по говорящему (выбор спикера) ---- */
  .spkRow { cursor:default; border-radius:6px; }
  .spkRow.sel { background:#eff6ff; outline:1px solid #93c5fd; }
  .spkRow .spkNameSel { cursor:pointer; }
  .btnSpkF { font-size:11px; font-weight:700; padding:1px 9px; border-radius:8px;
    border:1px solid #d1d5db; background:#f9fafb; color:#374151; cursor:pointer;
    white-space:nowrap; }
  .btnSpkF:hover { background:#e5e7eb; }
  .btnSpkF.on { background:#dbeafe; border-color:#93c5fd; color:#1e40af; }
  .tlRow.tlRowDim { opacity:.13; }
  .tlRow.tlRowSel .tlTrack { outline:2px solid var(--accent);
    outline-offset:1px; }
  /* ---- список экспериментов (как dayFileRow в /diarization-test) ---- */
  .dayFileRow { display:flex; align-items:center; gap:10px; padding:7px 8px;
    border:1px solid var(--border); border-radius:8px; margin:4px 0;
    font-size:13px; flex-wrap:wrap; }
  .dayFileRow.active { border-color:var(--accent); background:#eff6ff; }
  .dayFileRow .fid { font-weight:700; }
  .modeTag { font-size:11px; font-weight:700; padding:1px 8px; border-radius:8px;
    background:#e5e7eb; color:#374151; }
  .modeTag.streaming { background:#dbeafe; color:#1e40af; }
  .modeTag.offline { background:#fee2e2; color:#991b1b; }
  .modeTag.pseudo { background:#dcfce7; color:#166534; }
  .chSt { font-size:11px; font-weight:700; padding:1px 8px; border-radius:8px;
    white-space:nowrap; }
  .chSt.done { background:#dcfce7; color:#166534; }
  .chSt.processing { background:#dbeafe; color:#1e40af; }
  .chSt.error { background:#fee2e2; color:#991b1b; }
  .chSt.waiting { background:#f3f4f6; color:#6b7280; }
  .chSt.cancelled { background:#fef3c7; color:#92400e; }
  .clTag { font-size:11px; font-weight:700; padding:1px 8px; border-radius:8px; }
  .clTag.matched, .clTag.bridged { background:#dcfce7; color:#166534; }
  .clTag.new { background:#fee2e2; color:#991b1b; }
  .clTag.singleton, .clTag.weak { background:#f3f4f6; color:#6b7280; }
  .asrNote { background:#f8fafc; border:1px dashed var(--border); border-radius:8px;
    padding:8px 12px; font-size:13px; color:var(--muted); margin-bottom:8px; }
  .asrNote.bad { background:var(--err-bg); border-color:#fecaca; color:var(--err-t); }
</style>
</head>
<body>
<div class="wrap">
  <div class="card">
    <h1>Nemotron Offline Diarization + ASR</h1>
    <div class="muted">Офлайн-диаризация загруженного файла: <b>Nemotron 3
      Diarization</b> (Triton <code>nemotron_diarization</code>, HTTP; режимы
      <b>streaming</b> 1/2/4/8 s — память спикеров между чанками, один
      session_id, is_last освобождает сессию — и <b>offline</b> — весь файл
      одним вызовом) + word-level <b>ASR</b> (та же ветка, что в
      /diarization-test: gRPC triton-asr, word-таймстемпы). Слова
      атрибутируются к спикерам тем же правилом, что в /diarization-test
      (max overlap, покрытие ≥ 50%, иначе UNKNOWN). Таймлайн, транскрипт и
      плеер синхронизированы; плеер — prepared 16 kHz mono (вход модели и
      ASR). Без store/даты/окна/S3. Результаты сохраняются на диск и
      открываются после перезапуска сервиса. Второй режим —
      <b>Pseudo-Offline</b>: файл режется на чанки по 60 c (последний
      короче), каждый чанк идёт через механизм C (``nemotron_diarization``
      mode=offline + embedder) с персистентным состоянием спикеров между
      чанками (без сброса); после последнего — полная финализация
      (merge гэпов ≤ 300 мс, проверки). Таймкоды — единая шкала оригинала:
      absolute = local + offset чанка. ASR в этом режиме не запускается;
      вместо транскрипта — прогресс по чанкам и viewer с плеером/таймлайном.</div>
  </div>

  <div class="card">
    <h2>Статус стенда</h2>
    <div class="kv" id="standBody"><span class="muted">запрашиваю…</span></div>
    <div class="err" id="standErr" style="margin-top:10px"></div>
  </div>

  <div class="card">
    <h2>1. Аудио</h2>
    <div class="row">
      <input type="file" id="file" accept=".wav,.mp3,.flac,.ogg,audio/wav,audio/mpeg,audio/flac,audio/ogg" style="display:none">
      <button id="btnPick">Выбрать аудиофайл (WAV/MP3/FLAC/OGG)</button>
      <label class="muted">Режим обработки
        <select id="topMode">
          <option value="offline" selected>Offline (streaming 1/2/4/8 s или offline)</option>
          <option value="pseudo_offline">Pseudo-Offline (настраиваемые чанки, ASR на всём файле, состояние спикеров между чанками)</option>
        </select>
      </label>
      <span class="muted">После выбора файл загрузится автоматически.</span>
    </div>
    <div id="uplWrap" class="hidden" style="margin-top:12px">
      <div class="row" style="justify-content:space-between">
        <span class="muted" id="uplLabel">Загрузка…</span>
        <span class="muted" id="uplPct"></span>
      </div>
      <div class="bar" style="margin-top:6px"><div id="uplBar"></div></div>
    </div>
    <div id="fileInfo" class="kv hidden" style="margin-top:12px"></div>
    <div id="audioWrap" class="hidden">
      <audio id="player" controls preload="auto"></audio>
      <div class="row" style="margin-top:8px">
        <button class="sec" id="btnPlay">Play / Pause</button>
        <button class="sec" id="btnSeekStart">⏮ 0:00</button>
        <span class="muted" id="timeNow">00:00:00.000 / 00:00:00.000</span>
      </div>
      <div class="muted" style="margin-top:4px">Плеер: prepared 16 kHz mono
        (вход модели и ASR) — одна шкала времени для сегментов, слов и аудио.</div>
    </div>
  </div>

  <div class="card" id="settingsCard">
    <h2>2. Запуск обработки</h2>
    <div class="row">
      <span id="runModeWrap">
      <label class="muted">Режим
        <select id="runMode">
          <option value="streaming" selected>streaming (чанками, память спикеров)</option>
          <option value="offline">offline (весь файл одним вызовом)</option>
        </select>
      </label>
      </span>
      <span id="chunkWrap">
      <label class="muted">chunk, с
        <select id="chunkSec">
          <option value="1">1</option>
          <option value="2" selected>2</option>
          <option value="4">4</option>
          <option value="8">8</option>
        </select>
      </label>
      </span>
      <span id="pseudoChunkWrap" style="display:none">
      <label class="muted">Размер чанка, с
        <select id="pseudoChunkSec">
          <option value="10">10</option>
          <option value="15">15</option>
          <option value="30">30</option>
          <option value="60" selected>60</option>
          <option value="120">120</option>
          <option value="300">300</option>
          <option value="custom">другое…</option>
        </select>
      </label>
      <label class="muted" id="pseudoChunkCustomWrap" style="display:none">своё, с
        <input type="number" id="pseudoChunkCustom" min="5" max="1800" step="1"
               value="45" style="width:70px">
      </label>
      </span>
      <button id="btnStart">Начать обработку</button>
      <button class="danger" id="btnCancel" disabled>Отмена</button>
    </div>
    <div class="muted" id="asrAutoNote" style="margin-top:8px">ASR-ветка запускается
      автоматически и параллельно с диаризацией (отдельный индикатор ниже).</div>
    <div style="margin-top:14px">
      <div class="row" style="justify-content:space-between">
        <span class="muted" id="dialLabel">Диаризация: —</span>
        <span class="muted" id="dialPct"></span>
      </div>
      <div class="bar" style="margin-top:4px"><div id="dialBar"></div></div>
    </div>
    <div id="asrWrap2" style="margin-top:10px">
      <div class="row" style="justify-content:space-between">
        <span class="muted" id="asrLabel">ASR: —</span>
        <span class="muted" id="asrPct"></span>
      </div>
      <div class="bar asr" style="margin-top:4px"><div id="asrBar"></div></div>
    </div>
    <div id="svWrap2" style="margin-top:10px">
      <div class="row" style="justify-content:space-between">
        <span class="muted" id="svLabel">Speaker Verification (batch): —</span>
        <span class="muted" id="svPct"></span>
      </div>
      <div class="bar sv" style="margin-top:4px"><div id="svBar"></div></div>
    </div>
    <div class="err" id="errBox" style="margin-top:12px"></div>
    <div class="okbox" id="okBox" style="margin-top:12px"></div>
  </div>

  <div class="card hidden" id="pseudoCard">
    <h2 id="pseudoCardTitle">2b. Pseudo-Offline: прогресс по чанкам</h2>
    <div class="kv" id="pseudoStats"></div>
    <div class="bar" style="margin-top:10px"><div id="pseudoBar"></div></div>
    <div class="muted" id="pseudoBarLabel" style="margin-top:4px"></div>
    <table style="margin-top:10px">
      <thead>
        <tr><th>#</th><th>Интервал (оригинал)</th><th>Статус</th>
            <th>Время, с</th><th>Сегментов</th><th>Изв. спикеры</th>
            <th>UNKNOWN, мс</th></tr>
      </thead>
      <tbody id="pseudoChunkBody"></tbody>
    </table>
    <div class="err" id="pseudoErr" style="margin-top:10px"></div>
    <div class="muted" id="pseudoResumeNote" style="margin-top:8px"></div>
    <div class="row" style="margin-top:12px">
      <a class="dl" id="dlPseudoFinal" href="#">final_result.json (итог)</a>
      <a class="dl" id="dlPseudoDiar" href="#">final_diarization.json</a>
      <a class="dl" id="dlPseudoExp" href="#">experiment.json</a>
    </div>
    <div class="row" id="dlPseudoChunks" style="margin-top:8px"></div>
    <div class="row hidden" id="dlPseudoAsrRow" style="margin-top:8px">
      <a class="dl" id="dlPseudoAsr" href="#">unified.json</a>
      <a class="dl" id="dlPseudoAsrTxt" href="#">unified.txt</a>
      <a class="dl" id="dlPseudoAsrWords" href="#">asr_words.json</a>
      <a class="dl" id="dlPseudoAsrTranscript" href="#">transcript_attributed.json</a>
      <a class="dl" id="dlPseudoProblems" href="#">problem_intervals.json (AMBIGUOUS/UNKNOWN слова с причинами)</a>
    </div>
    <div class="muted hidden" id="pseudoAsrNote" style="margin-top:4px">ASR
      выполнена на всём исходном файле; слова атрибутированы к спикерам
      трёхуровневым выравниванием (L1 EXACT_OVERLAP / L2 TEMPORAL_TOLERANCE /
      L3 CONTEXT_RECOVERY; UNKNOWN — без принудительных назначений).</div>
    <div class="muted" style="margin-top:8px">chunk_NNN.json — сырые по-чанковые
      результаты (process_fragment + partial_finalize). Плеер/таймлайн ниже —
      из final_result.json: единый список сегментов с абсолютными таймкодами
      оригинала.</div>
  </div>

  <div class="card hidden" id="tlCard">
    <h2>3. Таймлайн спикеров <span class="muted" id="tlCaption"></span></h2>
    <div id="tlWrap">
      <div id="tlRuler"></div>
      <div id="tlGrid"></div>
    </div>
    <div class="muted" style="margin-top:8px">Клик по блоку — перемотка. Красная линия —
      текущая позиция воспроизведения. Строка подсвечивается, когда звучит этот спикер.</div>
  </div>

  <div class="card hidden" id="trCard">
    <h2>4. Транскрипт (word-level, атрибуция спикера) <span class="muted" id="trCaption"></span></h2>
    <div class="row" style="margin-bottom:8px">
      <button class="sec" id="btnTrFollow" title="Прокрутить к текущему слову и включить автоскролл">К текущему слову</button>
      <span class="muted" id="trFollowHint"></span>
    </div>
    <div id="trInterim" class="muted" style="margin-bottom:8px"></div>
    <div id="trList" tabindex="0"></div>
  </div>

  <div class="card hidden" id="spkCard">
    <h2>5. Спикеры</h2>
    <div class="row" id="spkFilterBar" style="display:none;margin-bottom:6px">
      <button id="spkFilterReset" class="sec">Все спикеры</button>
      <span class="muted" id="spkFilterLabel"></span>
    </div>
    <div class="muted" style="margin-bottom:6px">Клик по имени спикера или
      кнопке «показать» — выделить этого говорящего (остальные сегменты на
      таймлайне затемняются); повторный клик или «Все спикеры» — сброс.</div>
    <div id="spkList"></div>
  </div>

  <div class="card hidden" id="runInfoCard">
    <h2>6. Информация о прогоне</h2>
    <div class="kv" id="runInfoBody"></div>
  </div>

  <div class="card hidden" id="exportCard">
    <h2>7. Экспорт</h2>
    <div class="row">
      <a class="dl" id="dlUnifJson" href="#">unified JSON</a>
      <a class="dl" id="dlUnifTxt" href="#">unified TXT</a>
      <a class="dl" id="dlRawJson" href="#">diarization JSON (сегменты)</a>
      <a class="dl" id="dlAsrWords" href="#">ASR words JSON</a>
      <a class="dl" id="dlTranscript" href="#">transcript attributed JSON</a>
      <a class="dl" id="dlProblems" href="#">problem_intervals JSON (AMBIGUOUS/UNKNOWN слова с причинами)</a>
    </div>
    <div class="row" style="margin-top:8px">
      <a class="dl" id="dlReport" href="#">report.md</a>
      <a class="dl" id="dlTimeline" href="#">timeline.html</a>
    </div>
    <div class="muted" style="margin-top:8px">unified JSON/TXT — тот же формат,
      что у /diarization-test (сегменты + транскрипт + спикеры + ASR). Ссылки
      работают после перезагрузки страницы (читают сохранённый на диск
      результат).</div>
  </div>

  <div class="card hidden" id="histCard">
    <h2>8. Эксперименты (персистентные)</h2>
    <div class="muted" style="margin-bottom:8px">Результаты сохраняются на диск:
      после перезапуска сервиса их можно открыть без повторного запуска
      ASR/диаризации. «Повтор» — новый эксперимент с тем же файлом (чужие
      результаты не перезаписываются).</div>
    <div id="expList"></div>
    <div style="margin-top:14px">
      <div class="muted" style="margin-bottom:6px;font-weight:600">
        Pseudo-Offline эксперименты (чанки 60 c, механизм C) — завершённые
        открываются без повторной обработки; незавершённые — с ошибкой и
        возможностью resume с последнего готового чанка</div>
      <div id="pseudoExpList"></div>
    </div>
  </div>
</div>
<script>
var S = { eid: null, pseudo: false, state: 'idle', unified: null, expMeta: null,
          duration_ms: 0, lastStatus: null, lastPseudo: null, loadedSig: null,
          // Pseudo-Offline: остановка воспроизведения на конце сегмента
          // («воспроизвести один сегмент»): null — обычный режим.
          stopAt: null,
          // фильтр по говорящему: null — все спикеры; иначе speaker_id
          // (остальные строки таймлайна затемняются).
          speakerFilter: null,
          // Плеер↔транскрипт: подсветка ВСЕГДА синхронна с аудио;
          // autoFollow = отдельный режим АВТОСКРОЛЛА (отключается ручным
          // скроллом, включается заново кнопкой «К текущему слову»/Play).
          autoFollow: true,
          _trProgScrollAt: 0,
          _syncU: null, _trActLineEl: -1, _trActWordEl: -1, _trNowEl: null,
          _tlActArr: null };
var loopToken = 0, uplToken = 0, uplXHR = null, rafId = null;
function $(id) { return document.getElementById(id); }

/* ---------- форматирование (как в /diarization-test) ---------- */
function fmt(ms) {
  var t = Math.max(0, Math.floor(ms / 1000));
  var m = Math.floor(t / 60), s = t - m * 60;
  return m + ':' + (s < 10 ? '0' : '') + s;
}
function fmtFull(ms) {
  ms = Math.max(0, Math.floor(ms));
  var h = Math.floor(ms / 3600000); ms -= h * 3600000;
  var m = Math.floor(ms / 60000); ms -= m * 60000;
  var s = Math.floor(ms / 1000), mm = ms - s * 1000;
  function p2(x) { return (x < 10 ? '0' : '') + x; }
  function p3(x) { return (x < 100 ? (x < 10 ? '00' : '0') : '') + x; }
  return p2(h) + ':' + p2(m) + ':' + p2(s) + '.' + p3(mm);
}
function fmtSize(b) {
  if (b >= 1048576) return (b / 1048576).toFixed(1) + ' МБ';
  if (b >= 1024) return Math.round(b / 1024) + ' КБ';
  return b + ' Б';
}
function setErr(msg) {
  $('errBox').textContent = msg || '';
  $('errBox').style.display = msg ? 'block' : 'none';
  if (msg) $('okBox').style.display = 'none';
}
function setOk(msg) {
  $('okBox').textContent = msg || '';
  $('okBox').style.display = msg ? 'block' : 'none';
  if (msg) $('errBox').style.display = 'none';
}

/* ---------- API (базовый путь /nemotron-offline) ---------- */
async function api(path, body) {
  var opt = { method: 'GET' };
  if (body) {
    opt.method = 'POST';
    if (body instanceof FormData) { opt.body = body; }
    else {
      opt.headers = { 'Content-Type': 'application/json' };
      opt.body = JSON.stringify(body);
    }
  }
  var url = '/nemotron-offline/api/' + path;
  var r;
  try {
    r = await fetch(url, opt);
  } catch (e) {
    // Сетевой обрыв (сервер недоступен/перезапускается/таймаут прокси).
    // Сервер мог УСПЕШНО выполнить запрос — вызывающий обязан проверить
    // результат по статусу/диску, а не показывать ошибку сразу.
    var ne = new Error('нет соединения с сервером');
    ne.network = true;
    throw ne;
  }
  var j = null;
  try { j = await r.json(); } catch (e) {}
  if (!r.ok) {
    var d = (j && (j.detail || j.message)) || ('HTTP ' + r.status);
    if (typeof d !== 'string') d = JSON.stringify(d);
    var he = new Error(d);
    he.status = r.status;
    throw he;
  }
  return j;
}
function base(eid) { return '/nemotron-offline/api/experiments/' + eid + '/'; }
function pbase(eid) { return '/nemotron-offline/api/pseudo/experiments/' + eid + '/'; }

/* ---------- цвета спикеров (как в /diarization-test) ---------- */
var PALETTE = ['#2563eb', '#16a34a', '#dc2626', '#9333ea', '#ea580c',
  '#0891b2', '#ca8a04', '#db2777', '#4d7c0f', '#7c3aed', '#0f766e',
  '#b45309', '#6d28d9', '#15803d', '#be123c', '#1d4ed8', '#a16207',
  '#1e40af', '#831843', '#3f6212', '#7e22ce', '#9f1239', '#0e7490',
  '#b91c1c', '#4338ca', '#a21caf', '#166534', '#c2410c', '#3730a3',
  '#86198f', '#065f46', '#713f12'];
var UNKNOWN_COLOR = '#9ca3af';
function spkColor(id) { return id === 0 ? UNKNOWN_COLOR : PALETTE[(id - 1) % PALETTE.length]; }
/* P0 (2026-11-26): идентификация сотрудников по голосу (post-hoc).
   Карта speaker_id -> записью из unified.json:employee_identity.speakers
   (status/employee_name/score1/margin/reason). Заполняется в
   renderTimeline(u) — для старых unified (без employee_identity) карта
   пустая и отображение остаётся прежним (SPEAKER N). */
var SPK_IDENT = {};
function setSpkIdentity(u) {
  var m = {};
  var sp = (u && u.employee_identity && u.employee_identity.speakers) || null;
  if (sp) { Object.keys(sp).forEach(function (k) { m[k] = sp[k]; }); }
  SPK_IDENT = m;
  return m;
}
function spkEsc(s) {
  return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) {
    return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c];
  });
}
function spkName(id) {
  if (id === 0) return 'UNKNOWN';
  var rec = SPK_IDENT[id];
  if (rec && rec.status === 'EMPLOYEE_MATCH' && rec.employee_name)
    return rec.employee_name;
  return 'SPEAKER ' + id;
}
function spkTitleName(id) {
  /* технический ID всегда доступен для диагностики (задание §6) */
  var rec = SPK_IDENT[id];
  var n = spkName(id);
  return (rec && rec.status === 'EMPLOYEE_MATCH')
    ? n + ' (SPEAKER ' + id + ')' : n;
}
function spkIdentHtml(rec) {
  /* строка статуса идентификации в панели спикеров */
  if (!rec) return '';
  var st = rec.status || '?';
  var s1 = (rec.score1 !== null && rec.score1 !== undefined) ? rec.score1 : '—';
  var mg = (rec.margin !== null && rec.margin !== undefined) ? rec.margin : '—';
  var c2 = rec.candidate2;
  var txt;
  if (st === 'EMPLOYEE_MATCH') {
    txt = 'сотрудник · score ' + s1 + ' · margin ' + mg +
      (c2 ? ' · 2-й: ' + spkEsc(c2.employee_name || c2.employee_key) +
            ' (' + c2.score + ')' : '');
  } else if (st === 'AMBIGUOUS') {
    txt = 'AMBIGUOUS · score ' + s1 + ' · margin ' + mg;
  } else if (st === 'NO_MATCH') {
    txt = 'NO_MATCH · score ' + s1;
  } else if (st === 'INSUFFICIENT_AUDIO') {
    txt = 'INSUFFICIENT_AUDIO';
  } else {
    txt = st + ' · score ' + s1;
  }
  var title = [ 'идентификация (P0, STAGE7): ' + st ];
  if (rec.employee_name) title.push('кандидат: ' + rec.employee_name);
  if (rec.reason) title.push(spkEsc(rec.reason));
  return '<span class="spkIdent" title="' + spkEsc(title.join(' · ')) +
    '"><b>' + spkEsc(st) + '</b> · ' + spkEsc(txt) + '</span>';
}
// UNKNOWN breakdown (diagnostics): первичные непересекающиеся категории
// + вторичные флаги. Классификация 1:1 с
// stats_service/speaker_alignment.classify_unknown (по per-word reason).
function computeUnkBk(words, cfg) {
  var limit = ((cfg && cfg.max_tol_ms) || 350) +
              ((cfg && cfg.continuity_bonus_ms) || 150);
  var out = {UNKNOWN_NO_COVERAGE: 0, UNKNOWN_ALIGNMENT: 0,
             UNKNOWN_OTHER: 0};
  var flags = {};
  (words || []).forEach(function (w) {
    if (w.method !== 'UNKNOWN') return;
    var r = w.reason || '';
    var cat;
    if (!r) {
      cat = 'UNKNOWN_OTHER';
    } else if (r.indexOf('no_segments') !== -1) {
      cat = 'UNKNOWN_NO_COVERAGE';
    } else {
      var m = r.match(/no_overlap_min_gap=(\d+)ms/);
      cat = (!m) ? 'UNKNOWN_OTHER'
        : (parseInt(m[1], 10) > limit ? 'UNKNOWN_NO_COVERAGE'
                                       : 'UNKNOWN_ALIGNMENT');
    }
    out[cat] = (out[cat] || 0) + 1;
    ['ctx_mismatch', 'other_spk_between', 'no_ctx_left',
     'no_ctx_right', 'ctx_gap'].forEach(function (f) {
      if (r.indexOf(f) !== -1) flags[f] = (flags[f] || 0) + 1;
    });
  });
  return {ub: out, uf: flags};
}
function unkBkFor(u) {
  var st = u.alignment_stats || null;
  if (st && st.unknown_breakdown) {
    return {ub: st.unknown_breakdown, uf: st.unknown_flags};
  }
  return computeUnkBk(u.transcript || [], st && st.config);
}
// by_method: из alignment_stats либо (старые эксперименты) по per-word
// method — та же грамматика, данные уже в unified.json.
function byMethodFor(u) {
  var st = u.alignment_stats || null;
  if (st && st.by_method) return st.by_method;
  var bm = null;
  (u.transcript || []).forEach(function (w) {
    if (!w.method) return;
    if (!bm) bm = {};
    bm[w.method] = (bm[w.method] || 0) + 1;
  });
  return bm;
}
function unkBreakdownTxt(ub, uf) {
  if (!ub) return '';
  var t = '[no-coverage ' + (ub.UNKNOWN_NO_COVERAGE || 0) +
    ' · alignment ' + (ub.UNKNOWN_ALIGNMENT || 0);
  if (ub.UNKNOWN_OTHER) t += ' · other ' + ub.UNKNOWN_OTHER;
  t += ']';
  if (uf && (uf.ctx_mismatch || uf.other_spk_between)) {
    t += ' (ctx_mismatch ' + (uf.ctx_mismatch || 0) +
      ' · other_spk ' + (uf.other_spk_between || 0) + ')';
  }
  return t;
}

/* ---------- кнопки ---------- */
function syncModeUI() {
  var p = $('topMode').value === 'pseudo_offline';
  $('runModeWrap').style.display = p ? 'none' : '';
  $('chunkWrap').style.display = p ? 'none' : '';
  $('pseudoChunkWrap').style.display = p ? '' : 'none';
  $('asrWrap2').style.display = '';
  $('asrAutoNote').innerHTML = p
    ? 'Pseudo-Offline: файл режется на последовательные чанки выбранным ' +
      'размером (пресеты 10/15/30/60/120/300 c или произвольное целое ' +
      'в [5, 1800] c; по умолчанию 60 c; размер фиксируется при загрузке ' +
      'и не меняется для уже созданного эксперимента); состояние спикеров ' +
      '(embeddings, прототипы, speaker_id, история сегментов) ' +
      'ПЕРСИСТИРУЕТСЯ между чанками — без сброса. ASR выполняется на ' +
      'ВСЁМ исходном файле параллельно с чанками (тот же движок, что у ' +
      'Offline; индикатор ASR ниже). После последнего чанка — полная ' +
      'финализация: merge гэпов ≤ 300 мс, проверка инварианта ' +
      'absolute = local + offset, дублей и покрытия.'
    : 'ASR-ветка запускается автоматически и параллельно с ' +
      'диаризацией (отдельный индикатор ниже).';
  $('btnStart').textContent = p
    ? 'Начать Pseudo-Offline' : 'Начать обработку';
}
function updateButtons() {
  $('btnPick').disabled = (S.state === 'uploading' || S.state === 'running');
  $('topMode').disabled = (S.state === 'uploading' || S.state === 'running');
  $('btnStart').disabled = S.state !== 'uploaded';
  $('btnCancel').disabled = S.state !== 'running';
  $('runMode').disabled = S.state === 'running';
  $('chunkSec').disabled = S.state === 'running' ||
    $('runMode').value === 'offline';
  $('pseudoChunkSec').disabled =
    (S.state === 'running' || S.state === 'uploading');
  $('pseudoChunkCustom').disabled = $('pseudoChunkSec').disabled;
  syncModeUI();
}
$('runMode').onchange = updateButtons;
$('topMode').onchange = function () {
  var wantPseudo = this.value === 'pseudo_offline';
  if (S.state === 'uploaded' && S.eid && S.pseudo !== wantPseudo) {
    // файл уже загружен для другого режима — нужна новая загрузка
    S.eid = null; S.pseudo = wantPseudo; S.state = 'idle';
    S.loadedSig = null; S.stopAt = null;
    $('fileInfo').classList.add('hidden');
    $('audioWrap').classList.add('hidden');
    resetRunUI();
    setOk('Режим: ' + (wantPseudo ? 'Pseudo-Offline' : 'Offline') +
      ' — выберите файл ещё раз (загрузка в новый режим).');
  } else {
    S.pseudo = wantPseudo;
  }
  updateButtons();
};
/* Размер чанка Pseudo-Offline: пресеты или произвольное целое [5, 1800] c.
   Действует ТОЛЬКО при загрузке (размер фиксируется в эксперименте). */
function syncPseudoChunkCustom() {
  $('pseudoChunkCustomWrap').style.display =
    $('pseudoChunkSec').value === 'custom' ? '' : 'none';
}
$('pseudoChunkSec').onchange = function () {
  syncPseudoChunkCustom();
  if (S.pseudo && S.state === 'uploaded' && S.eid) {
    setOk('Размер чанка для уже загруженного файла НЕ меняется (он ' +
      'зафиксирован в эксперименте): выберите файл заново в режиме ' +
      'Pseudo-Offline, чтобы применить новый размер.');
  }
};
function pseudoChunkSec() {
  var v = $('pseudoChunkSec').value;
  if (v === 'custom') {
    var c = parseInt($('pseudoChunkCustom').value, 10);
    return (c >= 5 && c <= 1800) ? c : null;
  }
  return parseInt(v, 10);
}

/* ---------- сброс UI при новом файле ---------- */
function resetRunUI() {
  ['tlCard', 'trCard', 'spkCard', 'exportCard', 'runInfoCard',
   'pseudoCard'].forEach(
    function (id) { $(id).classList.add('hidden'); });
  $('tlGrid').innerHTML = ''; $('tlRuler').innerHTML = '';
  var oldPh = $('tlPlay'); if (oldPh) oldPh.remove();
  $('trList').innerHTML = ''; $('trInterim').textContent = '';
  $('spkList').innerHTML = ''; $('runInfoBody').innerHTML = '';
  $('dialBar').style.width = '0%'; $('dialLabel').textContent = 'Диаризация: —';
  $('dialPct').textContent = '';
  $('asrBar').style.width = '0%'; $('asrLabel').textContent = 'ASR: —';
  $('asrPct').textContent = '';
  $('svBar').style.width = '0%';
  $('svLabel').textContent = 'Speaker Verification (batch): —';
  $('svPct').textContent = '';
  $('pseudoStats').innerHTML = '';
  $('pseudoBar').style.width = '0%';
  $('pseudoBarLabel').textContent = '';
  $('pseudoChunkBody').innerHTML = '';
  $('pseudoErr').style.display = 'none'; $('pseudoErr').textContent = '';
  $('pseudoResumeNote').textContent = '';
  $('dlPseudoChunks').innerHTML = '';
  S.speakerFilter = null;
  $('spkFilterBar').style.display = 'none';
  S.unified = null; S.expMeta = null; S.lastStatus = null;
  S.lastPseudo = null; S.stopAt = null;
  setSpkIdentity(null); // P0: сброс карты имен сотрудников
}

/* ---------- загрузка (авто по выбору файла, XHR с прогрессом) ---------- */
$('btnPick').onclick = function () { $('file').click(); };
$('file').onchange = function () {
  var f = this.files && this.files[0];
  if (!f) return;
  var sig = f.name + ':' + f.size;
  if (sig === S.loadedSig && S.eid && S.state === 'uploaded') {
    $('fileInfo').classList.remove('hidden');
    $('audioWrap').classList.remove('hidden');
    setOk('Файл «' + f.name + '» уже загружен (эксперимент ' + S.eid + ') — ' +
      'повторная загрузка не требуется.');
    updateButtons();
    return;
  }
  var isPseudo = $('topMode').value === 'pseudo_offline';
  var myUpl = ++uplToken;
  if (uplXHR) { uplXHR.abort(); uplXHR = null; }
  if (S.state === 'running') {
    loopToken++;
    if (S.eid) {
      api((S.pseudo ? 'pseudo/' : '') + 'experiments/' + S.eid + '/cancel',
          {}).catch(function () {});
    }
  }
  S.eid = null; S.state = 'uploading';
  setErr(''); setOk(''); resetRunUI();
  $('fileInfo').classList.add('hidden');
  $('audioWrap').classList.add('hidden');
  $('uplWrap').classList.remove('hidden');
  $('uplLabel').textContent = 'Загрузка: ' + f.name + ' (' + fmtSize(f.size) + ')…';
  $('uplPct').textContent = '0%';
  $('uplBar').style.width = '0%';
  updateButtons();
  var fd = new FormData();
  fd.append('file', f);
  if (isPseudo) {
    var pcs = pseudoChunkSec();
    if (pcs === null) {
      S.state = 'idle';
      $('uplWrap').classList.add('hidden');
      setErr('Размер чанка: нужно целое число секунд 5–1800 (пресеты ' +
        '10/15/30/60/120/300) — проверьте значение «своё».');
      updateButtons();
      return;
    }
    fd.append('chunk_sec', String(pcs));
  }
  uplXHR = new XMLHttpRequest();
  uplXHR.open('POST', isPseudo
    ? '/nemotron-offline/api/pseudo/upload'
    : '/nemotron-offline/api/upload');
  uplXHR.upload.addEventListener('progress', function (e) {
    if (myUpl !== uplToken || !e.lengthComputable) return;
    var p = Math.round(e.loaded / e.total * 100);
    $('uplPct').textContent = p + '%';
    $('uplBar').style.width = p + '%';
  });
  uplXHR.onload = function () {
    if (myUpl !== uplToken) return;
    var x = uplXHR; uplXHR = null;
    var j = null; try { j = JSON.parse(x.responseText); } catch (e) {}
    if (x.status !== 200) {
      S.state = 'idle';
      $('uplWrap').classList.add('hidden');
      setErr('Загрузка: ' + ((j && (j.detail || j.message)) || 'HTTP ' + x.status));
      updateButtons();
      return;
    }
    S.eid = j.id;
    S.pseudo = isPseudo;
    S.loadedSig = f.name + ':' + f.size;
    S.duration_ms = (j.upload && j.upload.duration_ms) || 0;
    S.state = 'uploaded';
    $('uplWrap').classList.add('hidden');
    $('fileInfo').classList.remove('hidden');
    var oi = (j.upload && j.upload.original_info) || {};
    if (isPseudo) {
      $('fileInfo').innerHTML =
        '<span>Режим: <b>Pseudo-Offline</b> (чанки ' +
          ((j.chunk_sec !== null && j.chunk_sec !== undefined)
            ? j.chunk_sec : ((j.chunk_ms || 60000) / 1000)) +
          ' c; ASR на всём файле; состояние спикеров между чанками)</span>' +
        '<span>Файл: <b>' + (j.filename || f.name) + '</b></span>' +
        '<span>Размер: <b>' + fmtSize(f.size) + '</b></span>' +
        '<span>Длительность: <b>' + fmtFull(S.duration_ms) + '</b></span>' +
        '<span>Чанков: <b>' + (j.n_chunks || 0) + '</b> × ' +
          (((j.chunk_ms || 60000) / 1000)) + ' с</span>' +
        '<span>Эксперимент: <b>' + S.eid + '</b></span>';
    } else {
      var nChunks = (function () {
        var c = parseFloat($('chunkSec').value) || 2;
        return S.duration_ms ? Math.ceil(S.duration_ms / (c * 1000)) : 0;
      })();
      $('fileInfo').innerHTML =
        '<span>Файл: <b>' + (j.filename || f.name) + '</b></span>' +
        '<span>Размер: <b>' + fmtSize(f.size) + '</b></span>' +
        '<span>Формат: <b>' + (j.format || '?').toUpperCase() + '</b></span>' +
        '<span>Длительность: <b>' + fmtFull(S.duration_ms) + '</b></span>' +
        (oi.sample_rate ? '<span>Частота: <b>' + oi.sample_rate + ' Hz</b></span>' : '') +
        (oi.channels ? '<span>Каналов: <b>' + oi.channels + '</b></span>' : '') +
        '<span>Эксперимент: <b>' + S.eid + '</b></span>' +
        (nChunks ? '<span>Чанков по ' + $('chunkSec').value + ' с: <b>' + nChunks + '</b></span>' : '');
    }
    var au = $('player');
    au.src = (isPseudo ? pbase(S.eid) : base(S.eid)) + 'audio/wav';
    au.load();
    $('audioWrap').classList.remove('hidden');
    $('timeNow').textContent = '00:00:00.000 / ' + fmtFull(S.duration_ms);
    updateButtons();
    renderExpList();
    renderPseudoExpList();
  };
  uplXHR.onerror = function () {
    if (myUpl !== uplToken) return;
    uplXHR = null; S.state = 'idle';
    $('uplWrap').classList.add('hidden');
    setErr('Загрузка не удалась (сеть). Попробуйте ещё раз.');
    updateButtons();
  };
  uplXHR.send(fd);
};

/* ---------- плеер (как в /diarization-test) ---------- */
$('btnPlay').onclick = function () {
  var au = $('player');
  if (au.paused) {
    // Запуск воспроизведения — явный запрос следовать за словом:
    // авто-скролл включается (подсветка всё равно всегда синхронна).
    S.stopAt = null; // ручной Play — обычное воспроизведение до конца
    au.play();
    S.autoFollow = true;
    trFollowHint();
  } else { au.pause(); }
};
$('btnSeekStart').onclick = function () {
  S.stopAt = null;
  $('player').currentTime = 0;
  syncPlayer(true);
};
$('player').addEventListener('play', function () { startRaf(); });
$('player').addEventListener('pause', function () { stopRaf(); syncPlayer(true); });
$('player').addEventListener('ended', function () { stopRaf(); syncPlayer(true); });
function startRaf() {
  if (rafId) return;
  (function tick() {
    syncPlayer(false);
    rafId = requestAnimationFrame(tick);
  })();
}
function stopRaf() {
  if (rafId) { cancelAnimationFrame(rafId); rafId = null; }
}
function curMs() {
  var au = $('player');
  return (au.duration && isFinite(au.duration))
    ? au.currentTime * 1000 : 0;
}
/* Верх строки относительно прокручиваемого содержимого контейнера
   (getBoundingClientRect — независимо от position-предков). */
function trLineTop(box, el) {
  return el.getBoundingClientRect().top - box.getBoundingClientRect().top
    + box.scrollTop;
}
function trScrollToActive() {
  var u = S.unified;
  if (!u || S._trActLineEl < 0) return;
  var box = $('trList');
  var el = document.querySelectorAll('#trList .trLine')[S._trActLineEl];
  if (!el) return;
  S._trProgScrollAt = Date.now();
  box.scrollTop = Math.max(0, trLineTop(box, el) - box.clientHeight / 2);
}
function trFollowHint() {
  $('trFollowHint').textContent = S.autoFollow
    ? 'Автоскролл включён — текст следует за воспроизведением'
    : 'Автоскролл выключен (ручной скролл). Подсветка слова продолжает ' +
      'синхронизироваться с аудио; «К текущему слову» — вернуть следование';
}
/* Синхронизация плеера и транскрипта. ДВА независимых механизма:
   A) ПОДСВЕТКА — активная строка и слово ВСЕГДА соответствуют реальному
      времени аудио (rAF), независимо от прокрутки;
   B) АВТОСКРОЛЛ — только если S.autoFollow: строка доводится в область
      видимости, если она вне её. Любой ручной скролл отключает B, не
      трогая A. DOM-записи — только при смене активной строки/слова. */
function syncPlayer(force) {
  var t = curMs();
  var au = $('player');
  // «воспроизвести один сегмент»: остановка на конце сегмента
  if (S.stopAt !== null && t >= S.stopAt) {
    S.stopAt = null;
    au.pause();
    return;
  }
  var dur = (au.duration && isFinite(au.duration)) ? au.duration * 1000 : S.duration_ms;
  $('timeNow').textContent = fmtFull(t) + ' / ' + fmtFull(dur);
  // playhead на таймлайне
  var ph = $('tlPlay');
  if (ph && S.unified && dur > 0) {
    var frac = Math.max(0, Math.min(1, t / dur));
    ph.style.left = 'calc(84px + (100% - 84px) * ' + frac + ')';
  }
  var u = S.unified;
  if (!u) return;
  // новый результат — сброс кэшей синхронизации
  if (S._syncU !== u) {
    S._syncU = u; S._trActLineEl = -1; S._trActWordEl = -1;
    S._trNowEl = null; S._tlActArr = null;
  }
  // активные строки таймлайна (только при смене состояния)
  var rows = document.querySelectorAll('#tlGrid .tlRow');
  var tlArr = [];
  for (var i = 0; i < rows.length; i++) {
    var id = +rows[i].getAttribute('data-spk');
    tlArr.push(!!u.diarization_segments.some(function (s) {
      return s.speaker_id === id && s.start_ms <= t && t < s.end_ms;
    }));
  }
  if (!S._tlActArr || S._tlActArr.length !== tlArr.length) {
    S._tlActArr = tlArr.map(function () { return false; });
  }
  for (var i2 = 0; i2 < rows.length; i2++) {
    if (S._tlActArr[i2] !== tlArr[i2]) {
      rows[i2].classList.toggle('active', tlArr[i2]);
      S._tlActArr[i2] = tlArr[i2];
    }
  }
  // активная строка и слово: реальные временные границы слов из ASR
  // (w.start_ms/w.end_ms) — без приблизительных расчётов по тексту
  var actLine = -1, actWord = -1;
  var tr = u.transcript;
  for (var w = 0; w < tr.length; w++) {
    if (tr[w].start_ms <= t && t < tr[w].end_ms) { actWord = w; actLine = tr[w]._line; break; }
  }
  if (actWord < 0) {
    // пауза/зазор между словами — последнее слово, уже начавшееся
    for (var v = tr.length - 1; v >= 0; v--) {
      if (tr[v].start_ms <= t) { actWord = v; actLine = tr[v]._line; break; }
    }
  }
  var lines = document.querySelectorAll('#trList .trLine');
  if (S._trActLineEl !== actLine) {
    if (S._trActLineEl >= 0 && lines[S._trActLineEl]) {
      lines[S._trActLineEl].classList.remove('active');
    }
    if (actLine >= 0 && lines[actLine]) lines[actLine].classList.add('active');
    S._trActLineEl = actLine;
  }
  if (S._trActWordEl !== actWord) {
    if (S._trNowEl) { S._trNowEl.classList.remove('now'); S._trNowEl = null; }
    if (actLine >= 0 && lines[actLine] && actWord >= 0) {
      var wEl = lines[actLine].querySelectorAll('.trWord')[
        actWord - (u._lineStart[actLine] || 0)];
      if (wEl) { wEl.classList.add('now'); S._trNowEl = wEl; }
    }
    S._trActWordEl = actWord;
  }
  // B) авто-скролл: только при включённом следовании и если активная
  // строка вне видимости. Ручная прокрутка не перебивается.
  if (S.autoFollow && actLine >= 0 && lines[actLine]) {
    var box = $('trList');
    var el = lines[actLine];
    var top = trLineTop(box, el), bot = top + el.offsetHeight;
    if (top < box.scrollTop || bot > box.scrollTop + box.clientHeight) {
      S._trProgScrollAt = Date.now();
      box.scrollTop = Math.max(0, top - box.clientHeight / 2);
    }
  }
}
/* Ручное управление приоритетнее автоскролла: wheel/touch/клавиши на
   списке, а также 'scroll', не вызванный программно, отключают
   автоследование. Подсветка при этом не прерывается. Обработчики
   вешаются один раз на контейнер (пересборка innerHTML их не сбрасывает). */
(function () {
  var box = $('trList');
  box.addEventListener('wheel', function () {
    S.autoFollow = false; trFollowHint();
  }, { passive: true });
  box.addEventListener('touchmove', function () {
    S.autoFollow = false; trFollowHint();
  }, { passive: true });
  box.addEventListener('keydown', function (e) {
    if (['ArrowUp', 'ArrowDown', 'PageUp', 'PageDown', 'Home', 'End', ' ']
        .indexOf(e.key) >= 0) {
      S.autoFollow = false; trFollowHint();
    }
  });
  box.addEventListener('scroll', function () {
    if (S._trProgScrollAt && Date.now() - S._trProgScrollAt < 250) return;
    S.autoFollow = false; trFollowHint();
  });
})();
/* Явный возврат к текущему слову + повторное включение автоскролла. */
$('btnTrFollow').onclick = function () {
  S.autoFollow = true;
  trScrollToActive();
  trFollowHint();
};
function seekTo(ms) {
  S.stopAt = null;
  var au = $('player');
  au.currentTime = ms / 1000;
  au.play().catch(function () {});
  syncPlayer(true);
}
/* Pseudo-Offline: воспроизвести ОДИН сегмент (стоп на его конце). */
function playSegment(startMs, endMs) {
  S.stopAt = endMs;
  var au = $('player');
  au.currentTime = startMs / 1000;
  au.play().catch(function () {});
  syncPlayer(true);
}

/* ---------- запуск обработки ---------- */
$('btnStart').onclick = async function () {
  if (S.state !== 'uploaded' || !S.eid) return;
  setErr(''); setOk('');
  if (S.pseudo) {
    S.state = 'running';
    updateButtons();
    $('pseudoCard').classList.remove('hidden');
    try {
      await api('pseudo/experiments/' + S.eid + '/run', {});
      await loopPseudo();
    } catch (e) {
      S.state = 'error';
      setErr(e.message);
      updateButtons();
      renderPseudoExpList();
    }
    return;
  }
  var mode = $('runMode').value;
  var chunk = parseFloat($('chunkSec').value) || 2;
  S.state = 'running';
  updateButtons();
  try {
    var body = { mode: mode };
    if (mode === 'streaming') { body.chunk_sec = chunk; }
    await api('experiments/' + S.eid + '/run', body);
    await loop();
  } catch (e) {
    S.state = 'error';
    setErr(e.message);
    updateButtons();
  }
};
$('btnCancel').onclick = async function () {
  if (!S.eid || S.state !== 'running') return;
  loopToken++; // остановить опрос — итог берём из статуса
  var prefix = S.pseudo ? 'pseudo/' : '';
  try { await api(prefix + 'experiments/' + S.eid + '/cancel', {}); } catch (e) {}
  var msg = 'Прогон отменён.';
  try {
    var st = await api(prefix + 'experiments/' + S.eid);
    S.lastStatus = st;
    if (st.error) { msg += ' ' + st.error; }
    if (st.asr && st.asr.error) { msg += ' ASR: ' + st.asr.error; }
    if (st.asr_error) { msg += ' ASR: ' + st.asr_error; }
  } catch (e) {}
  if (S.pseudo) {
    // Pseudo-Offline: можно продолжить с последнего готового чанка
    S.state = 'uploaded';
    setErr(msg + ' Продолжить с последнего готового чанка — кнопка ' +
      '«Начать Pseudo-Offline» (обработанные чанки не повторяются).');
    updateButtons();
    renderPseudoExpList();
  } else {
    S.state = 'idle';
    setErr(msg + ' Файл загружен; повтор — кнопкой «Повтор» в списке ниже ' +
      '(новый эксперимент).');
    updateButtons();
    renderExpList();
  }
};

async function loop() {
  var my = ++loopToken;
  while (my === loopToken) {
    var st = null;
    try { st = await api('experiments/' + S.eid); }
    catch (e) {
      if (e.network) {
        $('dialLabel').textContent = 'Диаризация: нет соединения с сервером, повторяю…';
      } else {
        S.state = 'error';
        setErr(e.message);
        break;
      }
    }
    if (st) {
      S.lastStatus = st;
      renderProgress(st);
      if (st.state === 'done' || st.state === 'error' || st.state === 'cancelled') {
        await finishRun(st);
        break;
      }
    }
    await new Promise(function (r) { setTimeout(r, 1000); });
  }
  if (my !== loopToken) return;
  updateButtons();
}

async function finishRun(st) {
  renderProgress(st);
  if (st.state === 'error') {
    S.state = 'error';
    var m = st.error || 'ошибка обработки';
    if (st.asr && st.asr.error) { m += ' ASR: ' + st.asr.error; }
    setErr(m);
    updateButtons();
    renderExpList();
    return;
  }
  if (st.state === 'cancelled') {
    S.state = 'idle';
    setErr('Прогон отменён (' + (st.error || 'cancel') + '). Повтор — кнопкой ' +
      '«Повтор» в списке ниже (новый эксперимент).');
    updateButtons();
    renderExpList();
    return;
  }
  // done: unified-отчёт с диска (тот же формат, что у /diarization-test)
  var u, meta;
  try {
    u = await api('experiments/' + S.eid + '/files/unified.json');
  } catch (e) {
    S.state = 'error';
    setErr('Прогон завершён, но unified-отчёт недоступен: ' + e.message);
    updateButtons();
    return;
  }
  try { meta = await api('experiments/' + S.eid + '/files/experiment.json'); }
  catch (e) { meta = null; }
  S.state = 'done';
  S.unified = u;
  S.expMeta = meta;
  renderUnified(u);
  var asrSt = u.asr || {};
  var attr = (u.asr_words_attributed !== undefined)
    ? (u.asr_words_attributed + '/' + u.asr_words_total + ' слов к спикеру') : '';
  // P1 (2026-11-26): итог Speaker Verification в строке «Готово»
  var ei = u.employee_identity || {};
  var identTxt = '';
  if (ei.speakers) {
    var sm = ei.summary || {};
    if (ei.error) {
      identTxt = '. Идентификация: ' + ei.error;
    } else {
      identTxt = '. Идентификация: ' + (sm.n_employee_match || 0) +
        ' сотрудник(а)';
      if (sm.n_ambiguous) {
        identTxt += ', ' + sm.n_ambiguous + ' AMBIGUOUS';
      }
      if (sm.n_unknown) {
        identTxt += ', ' + sm.n_unknown + ' UNKNOWN';
      }
      if (sm.n_no_match) {
        identTxt += ', ' + sm.n_no_match + ' NO_MATCH';
      }
      if (sm.n_insufficient_audio) {
        identTxt += ', ' + sm.n_insufficient_audio + ' INSUFFICIENT_AUDIO';
      }
      if (sm.n_segments_embedded !== undefined) {
        identTxt += ' (embeddings: ' + sm.n_segments_embedded +
          ' сегм., волн: ' + (sm.n_waves || 0) +
          ', batch_size: ' + (ei.batch_size || '?') + ')';
      }
      if (ei.fallback === 'P0') { identTxt += ' [fallback P0]'; }
    }
  }
  setOk('Готово: ' + u.diarization_segments.length + ' сегментов, ' +
    (u.speakers.length) + ' speaker(s), ' + u.transcript.length + ' word(s)' +
    (attr ? ' (' + attr + ')' : '') +
    '. ASR: ' + (asrSt.state || '?') + identTxt);
  updateButtons();
  renderExpList();
}

/* =========================================================================
   Pseudo-Offline: чанки 60 c + персистентное состояние спикеров (механизм C)
   API: /nemotron-offline/api/pseudo/* — отдельный бэкенд, offline/streaming
   не затрагиваются. Таймкоды — единая шкала оригинального аудио.
   ========================================================================= */
var CH_ST_RU = { waiting: 'ожидание', processing: 'обработка', done: 'готов',
                 error: 'ошибка', cancelled: 'отмена' };

function pseudoUnified(res, st) {
  /* result -> объект в форме unified, совместимый с renderTimeline/
     renderSpeakers/syncPlayer (transcript пуст — резервный вид для
     старых экспериментов, созданных до ASR-ветки). */
  return {
    duration_ms: res.audio_ms,
    mode: 'pseudo_offline',
    chunk_sec: res.chunk_ms / 1000,
    audio_file: (st && st.filename) || null,
    model_diarization: 'nemotron_diarization (mode=offline) + embedder',
    model_asr: null,
    speakers: (res.speakers || []).map(function (sp) {
      return { speaker_id: sp.speaker_id, name: sp.name,
               total_speech_ms: sp.total_speech_ms,
               segments: sp.n_segments, words: undefined };
    }),
    diarization_segments: (res.segments || []).map(function (s) {
      return { speaker_id: s.speaker_id, start_ms: s.start_ms,
               end_ms: s.end_ms };
    }),
    transcript: [],
    asr: { state: 'missing' }
  };
}

async function loopPseudo() {
  var my = ++loopToken;
  while (my === loopToken) {
    var st = null;
    try { st = await api('pseudo/experiments/' + S.eid); }
    catch (e) {
      if (e.network) {
        $('dialLabel').textContent =
          'Pseudo-Offline: нет соединения с сервером, повторяю…';
      } else {
        S.state = 'error';
        setErr(e.message);
        break;
      }
    }
    if (st) {
      S.lastPseudo = st;
      renderPseudoProgress(st);
      if (st.state === 'done') { await finishPseudoRun(st); break; }
      if (st.state === 'error') {
        S.state = 'error';
        setErr(st.error || 'ошибка обработки Pseudo-Offline');
        updateButtons(); renderPseudoExpList();
        break;
      }
      if (st.state === 'cancelled') {
        S.state = 'uploaded';
        setErr('Прогон отменён (' + (st.error || 'cancel') +
          '). Продолжить — «Начать Pseudo-Offline» (с последнего ' +
          'готового чанка).');
        updateButtons(); renderPseudoExpList();
        break;
      }
    }
    await new Promise(function (r) { setTimeout(r, 1000); });
  }
  if (my !== loopToken) return;
  updateButtons();
}

function renderPseudoProgress(st) {
  S.lastPseudo = st;
  $('pseudoCardTitle').textContent = '2b. Pseudo-Offline: прогресс по чанкам (' +
    ((st.chunk_ms || 60000) / 1000) + ' c)';
  var done = st.n_chunks_done || 0, tot = st.n_chunks || 0;
  var pct = (st.progress_pct !== null && st.progress_pct !== undefined)
    ? st.progress_pct
    : (tot ? Math.round(done / tot * 1000) / 10 : 0);
  $('pseudoStats').innerHTML =
    '<span>Длительность: <b>' + fmtFull(st.audio_ms || 0) + '</b></span>' +
    '<span>Чанков: <b>' + tot + '</b> × ' + ((st.chunk_ms || 60000) / 1000) + ' с</span>' +
    '<span>Обработано: <b>' + done + ' / ' + tot + '</b></span>' +
    '<span>Прогресс: <b>' + pct + '%</b></span>' +
    '<span>Спикеров: <b>' +
      ((st.n_speakers !== null && st.n_speakers !== undefined)
        ? st.n_speakers : '—') + '</b></span>' +
    '<span>Покрытие: <b>' +
      ((st.coverage_pct !== null && st.coverage_pct !== undefined)
        ? st.coverage_pct + '%' : '—') + '</b></span>';
  $('pseudoBar').style.width = pct + '%';
  var lbl = 'Чанков обработано ' + done + ' / ' + tot;
  if (st.state === 'running' && done < tot) {
    lbl += ' — НЕ завершено: осталось ' + (tot - done) +
      ' чанк(ов) (завершение не заявляется, пока есть необработанные)';
  } else if (st.state === 'done') {
    lbl += ' — все чанки обработаны, полная финализация выполнена';
  } else if (st.state === 'error') {
    lbl += ' — прервано (ошибка ниже)';
  }
  $('pseudoBarLabel').textContent = lbl;
  var rows = (st.chunks || []).map(function (c) {
    var range = fmt(c.offset_ms) + '–' + fmt(c.offset_ms + c.length_ms);
    return '<tr>' +
      '<td>' + (c.index + 1) + '</td>' +
      '<td>' + range + ' (' + (c.length_ms / 1000) + ' с)</td>' +
      '<td><span class="chSt ' + c.status + '">' +
        (CH_ST_RU[c.status] || c.status) + '</span>' +
        (c.error ? ' <span class="muted">' + String(c.error).slice(0, 80) + '</span>' : '') +
      '</td>' +
      '<td>' + ((c.took_s !== null && c.took_s !== undefined) ? c.took_s : '—') + '</td>' +
      '<td>' + ((c.n_segments !== null && c.n_segments !== undefined) ? c.n_segments : '—') + '</td>' +
      '<td>' + ((c.n_known_speakers !== null && c.n_known_speakers !== undefined) ? c.n_known_speakers : '—') + '</td>' +
      '<td>' + ((c.n_unknown_ms !== null && c.n_unknown_ms !== undefined) ? c.n_unknown_ms : '—') + '</td>' +
      '</tr>';
  }).join('');
  $('pseudoChunkBody').innerHTML = rows ||
    '<tr><td colspan="7" class="muted">—</td></tr>';
  var errMsg = '';
  if (st.state === 'error' && st.error) { errMsg = st.error; }
  else {
    for (var i = 0; i < (st.chunks || []).length; i++) {
      if (st.chunks[i].error) {
        errMsg = 'Чанк ' + (st.chunks[i].index + 1) + ': ' + st.chunks[i].error;
        break;
      }
    }
  }
  $('pseudoErr').textContent = errMsg;
  $('pseudoErr').style.display = errMsg ? 'block' : 'none';
  $('pseudoResumeNote').textContent =
    (st.state === 'error' || st.state === 'cancelled')
      ? 'Можно продолжить с последнего готового чанка — кнопка «Начать ' +
        'Pseudo-Offline»: обработанные чанки не повторяются, дублей ' +
        'сегментов нет.'
      : '';
  // верхний индикатор (карточка «Запуск обработки») — зеркало
  $('dialLabel').textContent = 'Pseudo-Offline: чанков ' + done + ' / ' + tot +
    (st.state === 'running' ? ' — обработка…' : ' — ' + st.state);
  $('dialBar').style.width = pct + '%';
  $('dialPct').textContent = pct + '%';
  /* ASR-индикатор: ветка на всём файле (тот же механизм, что у Offline) */
  var ast = st.asr_state || 'pending';
  var aMap = { pending: 'ожидание', running: 'распознавание…',
               done: 'готово', cancelled: 'отменена', error: 'ошибка',
               disabled: 'выключена' };
  var albl = 'ASR: ' + (aMap[ast] || ast);
  if (ast === 'done') {
    if (st.asr_reused) { albl += ' (результат из первого прогона, не повторено)'; }
    if (st.asr_words_total) { albl += ', слов: ' + st.asr_words_total; }
  } else if (ast === 'error') { albl += ' — ' + (st.asr_error || '?'); }
  $('asrLabel').textContent = albl;
  var aTot = (st.asr_sequences_total || 0), aDone = (st.asr_sequences_done || 0);
  if (ast === 'running' && aTot > 0) {
    $('asrPct').textContent = aDone + ' / ' + aTot + ' seq';
    $('asrBar').style.width = Math.round(aDone / aTot * 100) + '%';
  } else if (ast === 'running') {
    $('asrPct').textContent = (st.asr_chunks_streamed || 0) + ' / ' +
      (st.asr_chunks_total || '?') + ' chunks';
  } else if (ast === 'done') {
    $('asrPct').textContent = '100%';
    $('asrBar').style.width = '100%';
  }
}

async function finishPseudoRun(st) {
  renderPseudoProgress(st);
  var res;
  try { res = await api('pseudo/experiments/' + S.eid + '/result'); }
  catch (e) {
    S.state = 'error';
    setErr('Прогон завершён, но результат недоступен: ' + e.message);
    updateButtons(); renderPseudoExpList();
    return;
  }
  S.state = 'done';
  S.expMeta = res;
  renderPseudoRunInfo(res, st);
  // unified-отчёт с диска (тот же формат, что у обычного Offline) — полный
  // ASR-UI: word-level транскрипт, подсветка текущего слова, sync плеера,
  // клик-перемотка, UNKNOWN, автоскролл. Старые эксперименты (до ASR-ветки)
  // не имеют unified.json — прежний вид без транскрипта.
  var u = null;
  try {
    u = await api('pseudo/experiments/' + S.eid + '/files/unified.json');
  } catch (e) { u = null; }
  var b = pbase(S.eid);
  var asrTail = '';
  if (u && u.diarization_segments) {
    S.unified = u;
    renderTimeline(u);
    renderSpeakers(u);
    renderTranscript(u);
    renderAsrNote(u);
    asrTail = '. ASR: ' + ((u.asr || {}).state || '?') +
      ((u.asr || {}).reused ? ' (результат переиспользован)' : '') +
      ', слов: ' + (u.transcript || []).length +
      (u.asr_words_attributed !== undefined
        ? ', атрибутировано ' + u.asr_words_attributed : '');
    var bm = byMethodFor(u);
    if (bm) {
      asrTail += ' (L1 ' + (bm.EXACT_OVERLAP || 0) +
        ' · L2 ' + (bm.TEMPORAL_TOLERANCE || 0) +
        ' · L3 ' + (bm.CONTEXT_RECOVERY || 0) +
        '; без спикера: AMBIGUOUS ' + (bm.AMBIGUOUS || 0) +
        ' + UNKNOWN ' + (bm.UNKNOWN || 0);
      var ubk = unkBkFor(u);
      asrTail += unkBreakdownTxt(ubk.ub, ubk.uf) +
        ' — причины по словам: problem_intervals.json)';
    }
    $('dlPseudoAsr').href = b + 'files/unified.json';
    $('dlPseudoAsrTxt').href = b + 'files/unified.txt';
    $('dlPseudoAsrWords').href = b + 'files/asr_words.json';
    $('dlPseudoAsrTranscript').href = b + 'files/transcript_attributed.json';
    $('dlPseudoProblems').href = b + 'files/problem_intervals.json';
    $('dlPseudoAsrRow').classList.remove('hidden');
    $('pseudoAsrNote').classList.remove('hidden');
  } else {
    S.unified = pseudoUnified(res, st);
    renderTimeline(S.unified);
    renderSpeakers(S.unified);
    $('trCard').classList.add('hidden'); // старый эксперимент: ASR не было
    $('dlPseudoAsrRow').classList.add('hidden');
    $('pseudoAsrNote').classList.add('hidden');
  }
  $('dlPseudoFinal').href = b + 'files/final_result.json';
  $('dlPseudoDiar').href = b + 'files/final_diarization.json';
  $('dlPseudoExp').href = b + 'files/experiment.json';
  var nCh = st.n_chunks || 0, cl = [];
  for (var i = 0; i < nCh; i++) {
    var nm = 'chunk_' + ('00' + i).slice(-3) + '.json';
    cl.push('<a class="dl" href="' + b + 'files/' + nm + '">' + nm + '</a>');
  }
  $('dlPseudoChunks').innerHTML = cl.join('');
  var chk = res.checks || {};
  setOk('Pseudo-Offline: готово. Сегментов ' + res.n_segments_final +
    (res.n_segments_raw !== null && res.n_segments_raw !== undefined
      ? ' (до merge ' + res.n_segments_raw + ')' : '') +
    ', спикеров ' + res.n_speakers +
    (res.n_unknown_segments ? ', UNKNOWN-сегментов ' + res.n_unknown_segments : '') +
    ', покрытия ' + res.coverage_pct + '%. Проверки: ' +
    (chk.ok ? 'ok (инвариант absolute=local+offset, без дублей и гэпов)'
            : 'ЕСТЬ ПРОБЛЕМЫ: ' + (chk.problems || []).join('; ').slice(0, 300)) +
    asrTail);
  updateButtons();
  renderPseudoExpList();
  syncPlayer(true);
}

function renderPseudoRunInfo(res, st) {
  var chk = res.checks || {};
  $('runInfoBody').innerHTML =
    '<span>Режим: <b>Pseudo-Offline</b> — чанки ' +
      ((res.chunk_ms || 60000) / 1000) +
      ' c, персистентное состояние спикеров (механизм C, без сброса)</span>' +
    '<span>Модели: <b>nemotron_diarization</b> (Triton HTTP, mode=offline) + ' +
      '<b>embedder</b> (ONNX, 256-dim)</span>' +
    ((res.asr && res.asr.model)
      ? '<span>ASR: <b>' + res.asr.model + '</b> (gRPC ' +
          (res.asr.triton_url || '?') +
          (res.asr.reused ? ', результат переиспользован' : '') +
          ', слов: ' + ((res.asr_words_total !== undefined)
              ? res.asr_words_total : ((res.asr.words || 0))) + '</span>'
      : '<span>ASR: — (эксперимент создан до ASR-ветки)</span>') +
    '<span>Эксперимент: <b>' + ((st && st.id) || S.eid) + '</b></span>' +
    '<span>Файл: <b>' + ((st && st.filename) || '—') + '</b></span>' +
    '<span>Длительность: <b>' + fmtFull(res.audio_ms) + '</b></span>' +
    '<span>Чанков: <b>' + res.n_chunks + '</b> (обработано ' +
      res.n_chunks_done + ', merge-гэп ≤ ' + (res.merge_gap_ms || '—') + ' мс)</span>' +
    '<span>Сегментов (итог): <b>' + res.n_segments_final + '</b>' +
      ((res.n_segments_raw !== null && res.n_segments_raw !== undefined)
        ? ' (сырых ' + res.n_segments_raw + ')' : '') + '</span>' +
    '<span>Спикеров: <b>' + res.n_speakers + '</b>' +
      ((res.n_unknown_segments)
        ? ' (+ UNKNOWN-сегментов: ' + res.n_unknown_segments + ')' : '') + '</span>' +
    '<span>Речи: <b>' + fmtFull(res.total_speech_ms) + '</b> · покрытие ' +
      '<b>' + res.coverage_pct + '%</b></span>' +
    ((res.wall_sec !== null && res.wall_sec !== undefined)
      ? '<span>Время прогона: <b>' + res.wall_sec + ' с</b></span>' : '') +
    '<span>Проверки финализации: <b>' + (chk.ok ? 'ok' : 'ПРОБЛЕМЫ') + '</b></span>' +
    (chk.ok ? '' :
      '<span class="err" style="display:block;width:100%;margin-top:6px">' +
        (chk.problems || []).join('; ') + '</span>');
  $('runInfoCard').classList.remove('hidden');
}

/* ---------- список Pseudo-Offline экспериментов (resume/просмотр) ---------- */
async function renderPseudoExpList() {
  try {
    var j = await api('pseudo/experiments');
    var rows = (j.experiments || []).map(function (e) {
      var created = (e.created_at ? new Date(e.created_at).toLocaleString() : '—');
      var prog = (e.n_chunks !== null && e.n_chunks !== undefined && e.n_chunks)
        ? (e.n_chunks_done || 0) + '/' + e.n_chunks + ' чанков' : '—';
      var extra = e.state === 'done'
        ? (e.n_segments_final + ' сегм. · ' + (e.n_speakers || 0) + ' спик.' +
           (e.coverage_pct !== null && e.coverage_pct !== undefined
             ? ' · ' + e.coverage_pct + '%' : ''))
        : (e.error ? String(e.error).slice(0, 70) : prog);
      var tagCls = e.state === 'done' ? 'matched'
        : (e.state === 'error' || e.state === 'cancelled') ? 'new' : 'weak';
      var btn = e.state === 'done'
        ? '<button data-pop="' + e.id + '">Открыть</button>'
        : (e.state === 'running')
          ? '<span class="muted">выполняется…</span>'
          : '<button data-presume="' + e.id + '">Открыть / продолжить</button>';
      return '<div class="dayFileRow' +
          (S.eid === e.id && S.pseudo ? ' active' : '') + '">' +
        '<span class="fid">' + e.id + '</span>' +
        '<span class="muted">' + (e.filename || '—') + ' · ' + created + '</span>' +
        '<span class="modeTag pseudo">Pseudo-Offline' +
          (e.chunk_sec ? ' · ' + e.chunk_sec + ' s' : '') + '</span>' +
        '<span class="clTag ' + tagCls + '">' + e.state + ' · ' + prog + '</span>' +
        '<span class="muted">' + extra + '</span>' +
        btn + '</div>';
    }).join('');
    $('pseudoExpList').innerHTML = rows ||
      '<div class="muted">Pseudo-Offline экспериментов пока нет.</div>';
    $('pseudoExpList').querySelectorAll('[data-pop]').forEach(function (b) {
      b.onclick = function () { openPseudoExp(b.getAttribute('data-pop')); };
    });
    $('pseudoExpList').querySelectorAll('[data-presume]').forEach(function (b) {
      b.onclick = function () { openPseudoExp(b.getAttribute('data-presume')); };
    });
  } catch (e) { /* список некритичен — статус стенда покажет проблему */ }
}

/* Открыть Pseudo-Offline эксперимент: done -> результат; error/cancelled/
   uploaded -> ошибка (если есть) + resume с последнего готового чанка;
   running -> наблюдение. */
async function openPseudoExp(id) {
  setErr(''); setOk('');
  try {
    var st = await api('pseudo/experiments/' + id);
    S.eid = id; S.pseudo = true;
    S.duration_ms = st.audio_ms || (st.upload && st.upload.duration_ms) || 0;
    S.loadedSig = null;
    var au = $('player');
    au.src = pbase(id) + 'audio/wav';
    au.load();
    $('audioWrap').classList.remove('hidden');
    $('timeNow').textContent = '00:00:00.000 / ' + fmtFull(S.duration_ms);
    $('fileInfo').classList.remove('hidden');
    $('fileInfo').innerHTML =
      '<span>Режим: <b>Pseudo-Offline</b></span>' +
      '<span>Файл: <b>' + (st.filename || '?') + '</b></span>' +
      '<span>Длительность: <b>' + fmtFull(S.duration_ms) + '</b></span>' +
      '<span>Чанков: <b>' + (st.n_chunks || 0) + '</b> × ' +
        (((st.chunk_ms || 60000) / 1000)) + ' с</span>' +
      '<span>Эксперимент: <b>' + id + '</b> (' + st.state + ')</span>';
    resetRunUI();
    S.eid = id; S.pseudo = true; // resetRunUI не трогает S.eid/S.pseudo
    $('pseudoCard').classList.remove('hidden');
    renderPseudoProgress(st);
    if (st.state === 'done') {
      await finishPseudoRun(st);
      return;
    }
    if (st.state === 'running') {
      S.state = 'running';
      setOk('Эксперимент ' + id + ' выполняется — наблюдаем прогресс…');
      updateButtons();
      loopPseudo();
      renderPseudoExpList();
      return;
    }
    if (st.state === 'error' || st.state === 'cancelled') {
      S.state = 'uploaded';
      setErr('Эксперимент ' + id + ' в состоянии «' + st.state + '»' +
        (st.error ? ' — ' + st.error : '') + '. Продолжить с последнего ' +
        'готового чанка — «Начать Pseudo-Offline» (обработанные чанки ' +
        'не повторяются).');
    } else {
      S.state = 'uploaded';
      setOk('Эксперимент ' + id + ' (Pseudo-Offline) загружен, прогон не ' +
        'выполнялся — нажмите «Начать Pseudo-Offline».');
    }
    updateButtons();
    renderPseudoExpList();
  } catch (e) {
    setErr('Открыть Pseudo-Offline эксперимент: ' + e.message);
  }
}

/* ---------- прогресс (два индикатора: диаризация + ASR) ---------- */
function renderProgress(st) {
  S.lastStatus = st;
  var p = st.progress || {};
  var stage = p.stage || '—';
  var label = 'Диаризация: ' + stage;
  if (p.chunks_total) {
    label += ', чанков ' + (p.chunks_sent || 0) + ' / ' + p.chunks_total;
  }
  if (p.speed) { label += ', ' + p.speed + '× реального времени'; }
  if (p.n_segments !== undefined) { label += ', сегментов ' + p.n_segments; }
  if (p.latency_ms_mean) { label += ', латентность ср. ' + p.latency_ms_mean + ' мс'; }
  $('dialLabel').textContent = label;
  if (st.state === 'done') {
    $('dialBar').style.width = '100%';
  } else if (p.chunks_total) {
    $('dialBar').style.width =
      Math.min(100, (p.chunks_sent || 0) / p.chunks_total * 100) + '%';
  } else {
    $('dialBar').style.width = (stage === 'infer' ? 50 : 10) + '%';
  }
  $('dialPct').textContent = p.elapsed_s ? (p.elapsed_s + ' с') : '';
  var a = st.asr || {};
  if (a.state === 'done') {
    $('asrBar').style.width = '100%';
    $('asrLabel').textContent = 'ASR: готово, слов: ' +
      ((a.words !== undefined && a.words !== null) ? a.words : (st.n_asr_words || 0));
  } else if (a.state === 'error') {
    $('asrLabel').textContent = 'ASR: ошибка';
    $('asrPct').textContent = (a.error || '').slice(0, 80);
  } else if (a.state === 'cancelled') {
    $('asrLabel').textContent = 'ASR: остановлена вместе с прогоном';
  } else if (a.state === 'running') {
    var p2 = a.sequences_total ? a.sequences_done / a.sequences_total * 100 : 0;
    $('asrBar').style.width = p2 + '%';
    $('asrLabel').textContent = 'ASR: seq ' + a.sequences_done + ' / ' + a.sequences_total +
      ' (чанков ' + a.chunks_streamed + '/' + a.chunks_total + ')';
  } else {
    $('asrLabel').textContent = 'ASR: ожидание';
  }
  // interim-текст ASR (если транскрипт-карточка уже открыта)
  if (a.latest_interim && st.state === 'running' &&
      !$('trCard').classList.contains('hidden')) {
    $('trInterim').textContent = 'ASR (interim): …' + a.latest_interim;
  }
  // P1 (2026-11-26): Speaker Verification (batch) — реальный прогресс
  // backend'а (progress.json: sv-секция), не таймер.
  var sv = p.sv || {};
  if (st.state === 'done') {
    $('svBar').style.width = '100%';
    if (sv.n_segments_to_embed) {
      $('svLabel').textContent = 'Speaker Verification (batch): готово, ' +
        sv.n_segments_to_embed + ' сегм.' +
        (sv.n_waves_total ? ', волн ' + sv.n_waves_total : '') +
        (sv.batch_size ? ', batch_size ' + sv.batch_size : '');
    } else {
      $('svLabel').textContent = 'Speaker Verification (batch): —';
    }
    $('svPct').textContent = '';
  } else if (sv.n_segments_to_embed) {
    $('svBar').style.width = Math.min(100,
      (sv.n_segments_done || 0) / sv.n_segments_to_embed * 100) + '%';
    $('svLabel').textContent = 'Speaker Verification (batch): сегментов ' +
      (sv.n_segments_done || 0) + ' / ' + sv.n_segments_to_embed +
      ' (пригодно ' + (sv.n_segments_eligible !== undefined ?
        sv.n_segments_eligible : sv.n_segments_to_embed) + ' из ' +
      (sv.n_segments_total !== undefined ? sv.n_segments_total : '?') + ')' +
      (sv.n_waves_total ? ', волна ' + (sv.n_waves_done || 0) + '/' +
        sv.n_waves_total : '') +
      (sv.current_wave_size ? ', batch ' + sv.current_wave_size : '') +
      (sv.current_bucket ? ' [' + sv.current_bucket + ']' : '');
    $('svPct').textContent = sv.elapsed_sec ? (sv.elapsed_sec + ' с') : '';
  } else if (stage === 'sv' || stage === 'sv_start') {
    $('svBar').style.width = '5%';
    $('svLabel').textContent = 'Speaker Verification (batch): подготовка' +
      (sv.n_segments_total ? ' (сегментов ' + sv.n_segments_total +
        (sv.n_segments_eligible !== undefined ?
          ', пригодных ' + sv.n_segments_eligible : '') + ')' : '');
    $('svPct').textContent = '';
  }
}

/* ---------- таймлайн (как в /diarization-test) ---------- */
function renderTimeline(u) {
  setSpkIdentity(u);  // P0: карта имен сотрудников (для spkName)
  var dur = Math.max(1, u.duration_ms);
  // линейка
  var step = dur > 300000 ? 30000 : dur > 120000 ? 10000 : dur > 45000 ? 5000 : 2000;
  var ticks = '';
  for (var t = 0; t <= dur; t += step) {
    ticks += '<div class="tlTick" style="left:' + (t / dur * 100) + '%">' + fmt(t) + '</div>';
  }
  $('tlRuler').innerHTML = ticks;
  var rows = '';
  u.speakers.forEach(function (sp) {
    var id = sp.speaker_id;
    var blocks = u.diarization_segments
      .filter(function (s) { return s.speaker_id === id; })
      .map(function (s) {
        var l = s.start_ms / dur * 100, w = (s.end_ms - s.start_ms) / dur * 100;
        return '<div class="tlBlock" style="left:' + l + '%;width:' +
          Math.max(0.15, w) + '%;background:' + spkColor(id) +
          '" title="' + spkTitleName(id) + ' ' + fmtFull(s.start_ms) + '–' + fmtFull(s.end_ms) +
          (S.pseudo ? ' (клик — воспроизвести сегмент)' : '') +
          '" data-seek="' + s.start_ms + '" data-end="' + s.end_ms + '"></div>';
      }).join('');
    rows += '<div class="tlRow" data-spk="' + id + '">' +
      '<div class="tlLabel">' + spkName(id) + '</div>' +
      '<div class="tlTrack">' + blocks + '</div></div>';
  });
  $('tlGrid').innerHTML = rows;
  applySpeakerFilter();
  var oldPh = $('tlPlay'); if (oldPh) oldPh.remove();
  var ph = document.createElement('div');
  ph.id = 'tlPlay';
  $('tlWrap').appendChild(ph);
  $('tlCaption').textContent = '— ' + u.speakers.length + ' speaker(s), ' +
    u.diarization_segments.length + ' сегментов';
  $('tlCard').classList.remove('hidden');
  // клик по блоку — перемотка (Pseudo-Offline: воспроизвести один сегмент)
  $('tlGrid').querySelectorAll('.tlBlock').forEach(function (b) {
    b.addEventListener('click', function () {
      var s = +b.getAttribute('data-seek');
      var e = b.getAttribute('data-end');
      if (S.pseudo && e !== null && e !== '') { playSegment(s, +e); }
      else { seekTo(s); }
    });
  });
}

/* ---------- транскрипт (word-level, как в /diarization-test) ---------- */
function renderTranscript(u) {
  var tr = u.transcript;
  // группируем слова в строки: один спикер + зазор <= 600 мс
  var lines = [];
  tr.forEach(function (w, i) {
    var last = lines[lines.length - 1];
    if (last && last.speaker_id === w.speaker_id &&
        w.start_ms - last.end_ms <= 600) {
      last.end_ms = w.end_ms; last.words.push(i);
    } else {
      lines.push({ speaker_id: w.speaker_id, start_ms: w.start_ms,
                   end_ms: w.end_ms, words: [i] });
    }
    w._line = lines.length - 1;
  });
  u._lineStart = lines.map(function (ln) { return ln.words[0]; });
  var html = lines.map(function (ln, li) {
    var spk = ln.speaker_id;
    var words = ln.words.map(function (wi) {
      var w = tr[wi];
      return '<span class="trWord" data-seek="' + w.start_ms + '" ' +
        'title="' + fmtFull(w.start_ms) + '–' + fmtFull(w.end_ms) +
        ' (conf ' + w.confidence + ')">' +
        w.text.trim() + '</span>';
    }).join(' ');
    return '<div class="trLine" data-line="' + li + '">' +
      '<span class="trTime">[' + fmtFull(ln.start_ms) + ' – ' + fmtFull(ln.end_ms) + ']</span>' +
      '<span class="trSpk" style="background:' + spkColor(spk) +
      '" title="' + spkTitleName(spk) + '">' + spkName(spk) +
      '</span><span class="trWords">' + words + '</span></div>';
  }).join('');
  if (!tr.length) {
    html = '<div class="trLine muted">Слов нет — см. статус ASR выше.</div>';
  }
  $('trList').innerHTML = html;
  $('trCaption').textContent = '— ' + tr.length + ' слов, ' + lines.length + ' строк';
  // новый результат: прокрутка с нуля, следование за воспроизведением
  // включено (ручные намерения относятся к старому результату)
  $('trList').scrollTop = 0;
  S.autoFollow = true;
  trFollowHint();
  $('trCard').classList.remove('hidden');
  $('trList').querySelectorAll('.trWord').forEach(function (el) {
    el.addEventListener('click', function () { seekTo(+el.getAttribute('data-seek')); });
  });
  $('trList').querySelectorAll('.trLine').forEach(function (el) {
    el.addEventListener('click', function (e) {
      if (e.target.classList.contains('trWord')) return;
      var w = tr[u._lineStart[+el.getAttribute('data-line')]];
      if (w) seekTo(w.start_ms);
    });
  });
}

/* ---------- список спикеров (как в /diarization-test + слова) ---------- */
function renderSpeakers(u) {
  var html = u.speakers.map(function (sp) {
    var id = sp.speaker_id;
    var ints = u.diarization_segments
      .filter(function (s) { return s.speaker_id === id; })
      .map(function (s) {
        return '<span style="margin-right:6px;cursor:pointer" data-seek="' +
          s.start_ms + '" data-seekend="' + s.end_ms + '" title="клик — перемотка">' +
          fmtFull(s.start_ms) + '–' + fmtFull(s.end_ms) + '</span>';
      }).join('');
    var words = (sp.words === undefined) ? ''
      : '<span>слов: <b>' + sp.words + '</b></span>';
    /* P0: технический ID всегда виден (диагностика), имя — при
       EMPLOYEE_MATCH; статус/score/причина — в spkIdent. */
    var rec = SPK_IDENT[id];
    var idSuffix = (rec && rec.status === 'EMPLOYEE_MATCH')
      ? ' <span class="muted" style="font-weight:normal">· SPEAKER ' + id +
        '</span>' : '';
    var ident = spkIdentHtml(rec);
    var on = (S.speakerFilter === id);
    return '<div class="spkRow' + (on ? ' sel' : '') + '" data-spk="' + id + '">' +
      '<span class="swatch" style="background:' + spkColor(id) + '"></span>' +
      '<b class="spkNameSel" data-spkname="' + id +
        '" title="клик — выделить этого спикера">' + spkName(id) +
        idSuffix + '</b>' +
      '<button class="btnSpkF' + (on ? ' on' : '') + '" data-spkf="' + id + '">' +
        (on ? 'сброс' : 'показать') + '</button>' +
      (ident ? '<span>' + ident + '</span>' : '') +
      '<span>речь: <b>' + fmtFull(sp.total_speech_ms) + '</b> (' +
        sp.total_speech_ms + ' мс)</span>' +
      '<span>сегментов: <b>' + sp.segments + '</b></span>' + words +
      '<span class="spkInts">' + ints + '</span></div>';
  }).join('');
  $('spkList').innerHTML = html;
  $('spkCard').classList.remove('hidden');
  $('spkList').querySelectorAll('[data-seek]').forEach(function (el) {
    el.addEventListener('click', function (e) {
      e.stopPropagation();
      var s = +el.getAttribute('data-seek');
      var en = el.getAttribute('data-seekend');
      if (S.pseudo && en !== null && en !== '') { playSegment(s, +en); }
      else { seekTo(s); }
    });
  });
  $('spkList').querySelectorAll('[data-spkf]').forEach(function (el) {
    el.addEventListener('click', function (e) {
      e.stopPropagation();
      toggleSpeakerFilter(+el.getAttribute('data-spkf'));
    });
  });
  $('spkList').querySelectorAll('[data-spkname]').forEach(function (el) {
    el.addEventListener('click', function (e) {
      e.stopPropagation();
      toggleSpeakerFilter(+el.getAttribute('data-spkname'));
    });
  });
  applySpeakerFilter();
}

/* ---------- фильтр по говорящему: выбрать спикера -> остальные затемнены ---------- */
function toggleSpeakerFilter(id) {
  S.speakerFilter = (S.speakerFilter === id) ? null : id;
  applySpeakerFilter();
}
function applySpeakerFilter() {
  var f = S.speakerFilter;
  document.querySelectorAll('#tlGrid .tlRow').forEach(function (r) {
    var id = +r.getAttribute('data-spk');
    r.classList.toggle('tlRowDim', f !== null && id !== f);
    r.classList.toggle('tlRowSel', f !== null && id === f);
  });
  document.querySelectorAll('#spkList .spkRow').forEach(function (r) {
    var id = +r.getAttribute('data-spk');
    var on = (f !== null && id === f);
    r.classList.toggle('sel', on);
    var b = r.querySelector('.btnSpkF');
    if (b) { b.classList.toggle('on', on); b.textContent = on ? 'сброс' : 'показать'; }
  });
  var bar = $('spkFilterBar');
  if (bar) {
    bar.style.display = (f !== null) ? '' : 'none';
    if (f !== null) {
      $('spkFilterLabel').textContent =
        'выделен ' + spkName(f) + ' — его сегменты показаны, остальные ' +
        'спикеры затемнены; клик ещё раз или «Все спикеры» — сброс';
    }
  }
}
$('spkFilterReset').onclick = function () {
  S.speakerFilter = null;
  applySpeakerFilter();
};

/* ---------- явное отображение состояния ASR ---------- */
function renderAsrNote(u) {
  var box = $('trInterim');
  var a = (u && u.asr) || {};
  var n = (u.transcript || []).length;
  if (a.state === 'error') {
    box.innerHTML = '<div class="asrNote bad">ASR: ошибка — «' +
      (a.error || '—') + '». Текст не подменяется догадками.</div>';
    return;
  }
  if (a.state === 'cancelled') {
    box.innerHTML = '<div class="asrNote">ASR-ветка остановлена вместе с ' +
      'прогоном — транскрипция недоступна.</div>';
    return;
  }
  if (a.state === 'missing' || a.state === 'idle') {
    box.innerHTML = '<div class="asrNote">ASR не запускалась (эксперимент ' +
      'создан до добавления ASR-ветки или ветка не стартует) — сегменты ' +
      'показаны без атрибуции слов.</div>';
    return;
  }
  if (a.state === 'done' && n === 0) {
    box.innerHTML = '<div class="asrNote bad">ASR завершён, но слов не ' +
      'распознано (тишина или нераспознанные фрагменты) — текст не ' +
      'подменяется догадками.</div>';
    return;
  }
  box.innerHTML = '';
}

/* ---------- информация о прогоне ---------- */
function renderRunInfo(u) {
  var m = S.expMeta || {};
  var lat = m.latency_ms || {};
  var a = (u.asr) || {};
  // Атрибуция: если есть диагностика 3-уровневого выравнивания — показываем
  // breakdown по методам (почему конкретное слово не получило спикера:
  // AMBIGUOUS/UNKNOWN + per-word reason в problem_intervals.json).
  var attr = 'атрибуция не выполнялась';
  if (u.asr_words_attributed !== undefined) {
    attr = u.asr_words_attributed + ' из ' + u.asr_words_total +
      ' слов ASR привязаны к спикеру';
    var bm = byMethodFor(u);
    if (bm) {
      attr += ' (L1 exact ' + (bm.EXACT_OVERLAP || 0) +
        ' · L2 tolerance ' + (bm.TEMPORAL_TOLERANCE || 0) +
        ' · L3 context ' + (bm.CONTEXT_RECOVERY || 0) +
        '); без спикера: AMBIGUOUS ' + (bm.AMBIGUOUS || 0) +
        ' + UNKNOWN ' + (bm.UNKNOWN || 0);
      var ubk = unkBkFor(u);
      attr += unkBreakdownTxt(ubk.ub, ubk.uf) +
        ' — причины по словам: problem_intervals.json';
    } else {
      attr += '; остальные — UNKNOWN';
    }
  }
  var st = m.state || '—';
  $('runInfoBody').innerHTML =
    '<span>Модель диаризации: <b>' + (u.model_diarization || 'nemotron_diarization') +
      '</b> (Triton HTTP)</span>' +
    '<span>Модель ASR: <b>' + (u.model_asr || '—') + '</b></span>' +
    '<span>Эксперимент: <b>' + (m.exp_id || S.eid) + '</b></span>' +
    '<span>Режим: <b>' + (u.mode || m.mode || '—') + '</b>' +
      (u.chunk_sec ? ' (chunk ' + u.chunk_sec + ' s)' : '') + '</span>' +
    '<span>Файл: <b>' + (u.audio_file || '—') + '</b></span>' +
    '<span>Длительность: <b>' + fmtFull(u.duration_ms) + '</b></span>' +
    '<span>Сегментов: <b>' + u.diarization_segments.length + '</b></span>' +
    (m.inference_wall_sec !== undefined
      ? '<span>Время infer: <b>' + m.inference_wall_sec + ' с</b>' +
        (m.speedup_vs_realtime ? ' (' + m.speedup_vs_realtime + '× реального времени)' : '') +
        '</span>' : '') +
    (lat.mean !== undefined
      ? '<span>Латентность чанка (мс): min ' + lat.min + ' / ср. ' + lat.mean +
        ' / med ' + lat.median + ' / max ' + lat.max + '</span>' : '') +
    '<span>Состояние: <b>' + st + '</b> · ASR: <b>' + (a.state || '—') + '</b></span>' +
    '<span>' + attr + '</span>' +
    (m.sha256_original ? '<span>sha256 original: <b>' +
      String(m.sha256_original).slice(0, 16) + '…</b></span>' : '') +
    (m.sha256_prepared ? '<span>sha256 prepared: <b>' +
      String(m.sha256_prepared).slice(0, 16) + '…</b></span>' : '');
  $('runInfoCard').classList.remove('hidden');
}

/* ---------- сборка результата + экспорт ---------- */
function renderUnified(u) {
  renderTimeline(u);
  renderTranscript(u);
  renderSpeakers(u);
  renderAsrNote(u);
  renderRunInfo(u);
  var b = base(S.eid);
  $('dlUnifJson').href = b + 'files/unified.json';
  $('dlUnifTxt').href = b + 'files/unified.txt';
  $('dlRawJson').href = b + 'files/diarization.json';
  $('dlAsrWords').href = b + 'files/asr_words.json';
  $('dlTranscript').href = b + 'files/transcript_attributed.json';
  $('dlProblems').href = b + 'files/problem_intervals.json';
  $('dlReport').href = b + 'files/report.md';
  $('dlTimeline').href = b + 'files/timeline.html';
  $('exportCard').classList.remove('hidden');
  syncPlayer(true);
}

/* ---------- список экспериментов (персистентные, работают после
   перезапуска сервиса — без повторного ASR/диаризации) ---------- */
async function renderExpList() {
  try {
    var j = await api('experiments');
    var rows = (j.experiments || []).map(function (e) {
      var created = (e.created_at ? new Date(e.created_at).toLocaleString() : '—');
      var meta = (e.mode || '?') + (e.chunk_sec ? ' · ' + e.chunk_sec + ' s' : '');
      var nSeg = (e.result && e.result.segments) ? e.result.segments.length : null;
      var res = (nSeg !== null ? nSeg + ' сегм. · ' : '') +
        'ASR ' + (e.asr ? e.asr.state : '—') +
        ((e.n_asr_words !== null && e.n_asr_words !== undefined)
          ? ', слов ' + e.n_asr_words : '');
      var tagCls = e.state === 'done' ? 'matched'
        : (e.state === 'error' || e.state === 'cancelled') ? 'new' : 'weak';
      var btn = e.state === 'done'
        ? '<button data-open="' + e.id + '">Открыть</button>'
        : (e.state === 'uploaded'
          ? '<button data-rerun="' + e.id + '">Запустить</button>'
          : '<button class="sec" data-repeat="' + e.id + '">Повтор</button>');
      return '<div class="dayFileRow' + (S.eid === e.id ? ' active' : '') + '">' +
        '<span class="fid">' + e.id + '</span>' +
        '<span class="muted">' + (e.filename || '—') + ' · ' + created + '</span>' +
        '<span class="modeTag ' + (e.mode || '') + '">' + meta + '</span>' +
        '<span class="clTag ' + tagCls + '">' + e.state + '</span>' +
        '<span class="muted">' + res + '</span>' +
        btn + '</div>';
    }).join('');
    $('expList').innerHTML = rows || '<div class="muted">Экспериментов пока нет.</div>';
    $('histCard').classList.remove('hidden');
    $('expList').querySelectorAll('[data-open]').forEach(function (b) {
      b.onclick = function () { openExp(b.getAttribute('data-open')); };
    });
    $('expList').querySelectorAll('[data-rerun]').forEach(function (b) {
      b.onclick = function () { openExp(b.getAttribute('data-rerun')); };
    });
    $('expList').querySelectorAll('[data-repeat]').forEach(function (b) {
      b.onclick = function () { doRepeat(b.getAttribute('data-repeat')); };
    });
  } catch (e) { /* список некритичен — статус стенда покажет проблему */ }
}
/* Открыть сохранённый эксперимент (с диска, без повторного инференса). */
async function openExp(id) {
  setErr(''); setOk('');
  try {
    var j = await api('experiments/' + id);
    S.eid = j.id;
    S.pseudo = false;
    S.duration_ms = (j.upload && j.upload.duration_ms) ||
                    (j.result && j.result.audio_ms) || 0;
    S.loadedSig = null; // повторное нажатие «Выбрать» = новая загрузка
    var au = $('player');
    au.src = base(j.id) + 'audio/wav';
    au.load();
    $('audioWrap').classList.remove('hidden');
    $('timeNow').textContent = '00:00:00.000 / ' + fmtFull(S.duration_ms);
    var oi = (j.upload && j.upload.original_info) || {};
    $('fileInfo').classList.remove('hidden');
    $('fileInfo').innerHTML =
      '<span>Файл: <b>' + (j.filename || '?') + '</b></span>' +
      '<span>Формат: <b>' + (j.format || '?').toUpperCase() + '</b></span>' +
      '<span>Длительность: <b>' + fmtFull(S.duration_ms) + '</b></span>' +
      (oi.sample_rate ? '<span>Частота: <b>' + oi.sample_rate + ' Hz</b></span>' : '') +
      '<span>Эксперимент: <b>' + j.id + '</b> (' + (j.state) + ')</span>';
    if (j.state === 'done') {
      resetRunUI();
      var u = await api('experiments/' + j.id + '/files/unified.json');
      var meta = null;
      try { meta = await api('experiments/' + j.id + '/files/experiment.json'); }
      catch (e) {}
      S.state = 'done';
      S.unified = u;
      S.expMeta = meta;
      renderUnified(u);
      setOk('Открыт сохранённый эксперимент ' + j.id + ' — ' +
        u.diarization_segments.length + ' сегментов, ' + u.transcript.length +
        ' слов. ASR/диаризация повторно не запускались.');
    } else if (j.state === 'uploaded') {
      resetRunUI();
      S.state = 'uploaded';
      setOk('Эксперимент ' + j.id + ' загружен, прогон не выполнялся — ' +
        'нажмите «Начать обработку».');
    } else {
      resetRunUI();
      S.state = 'idle';
      setErr('Эксперимент ' + j.id + ' в состоянии «' + j.state +
        (j.error ? '» — ' + j.error : '»') + '. Повтор — кнопкой «Повтор» ' +
        '(новый эксперимент, прежние результаты не перезаписываются).');
    }
    updateButtons();
    renderExpList();
  } catch (e) {
    setErr('Открыть эксперимент: ' + e.message);
  }
}
/* Повтор того же файла как НОВЫЙ эксперимент (параметры исходного). */
async function doRepeat(id) {
  setErr(''); setOk('');
  S.state = 'running';
  updateButtons();
  try {
    var j = await api('experiments/' + id + '/repeat', {});
    S.eid = j.id;
    S.pseudo = false;
    S.duration_ms = (j.upload && j.upload.duration_ms) || 0;
    S.loadedSig = null;
    var au = $('player');
    au.src = base(j.id) + 'audio/wav';
    au.load();
    $('audioWrap').classList.remove('hidden');
    $('timeNow').textContent = '00:00:00.000 / ' + fmtFull(S.duration_ms);
    $('fileInfo').classList.remove('hidden');
    $('fileInfo').innerHTML =
      '<span>Файл: <b>' + (j.filename || '?') + '</b></span>' +
      '<span>Повтор эксперимента ' + id + ' → новый: <b>' + j.id + '</b></span>' +
      '<span>Длительность: <b>' + fmtFull(S.duration_ms) + '</b></span>';
    resetRunUI();
    await loop();
  } catch (e) {
    S.state = 'error';
    setErr('Повтор: ' + e.message);
    updateButtons();
  }
}

/* ---------- инициализация: статус стенда + список экспериментов ---------- */
(async function init() {
  // Устаревший статус «Pseudo-Offline: embedder не READY (неизвестно)»
  // убран 2026-11-26: он опирался на проверку несуществующей модели
  // «embedder» и вводил в заблуждение относительно нового batch
  // Speaker Verification (wavlm_ecapa, :8011). Остальные сервисы
  // Pseudo-Offline (режим, upload/run) не затронуты.
  var st = null;
  try { st = await api('status'); } catch (e) {}
  if (!st) {
    $('standBody').innerHTML =
      '<span class="muted">Статус стенда недоступен.</span>';
    renderExpList(); renderPseudoExpList(); updateButtons();
    return;
  }
  var msgs = [];
  $('standBody').innerHTML =
    '<span>Модель: <b>' + st.model + '</b> (Triton HTTP ' + st.triton_url + ')</span>' +
    '<span>Triton: <b>' + (st.triton_live ? 'доступен' : 'НЕ доступен') +
      '</b>, состояние модели: <b>' + (st.model_state || '—') + '</b></span>' +
    '<span>ASR: <b>' + (st.asr_available ? 'доступна' : 'НЕдоступна') +
      '</b> (' + (st.asr_model || '—') + ', ' + (st.asr_triton_url || '—') + ')</span>' +
    '<span>Форматы: <b>' + (st.allowed_formats || []).join(', ') + '</b>, до ' +
      st.max_upload_mb + ' МБ, до ' + st.max_duration_sec + ' с</span>';
  if (!st.triton_live || st.model_state !== 'READY') {
    msgs.push('nemotron_diarization не READY на Triton (состояние: ' +
      (st.model_state || 'неизвестно') + ' — запуск не будет успешным.');
  }
  if (!st.asr_available) {
    msgs.push('ASR-ветка недоступна: ' + (st.asr_error || '—') +
      ' — прогон будет отклонён (пустой текст не выдаётся за успех).');
  }
  if (msgs.length) {
    $('standErr').textContent = msgs.join(' ');
    $('standErr').style.display = 'block';
  }
  renderExpList();
  renderPseudoExpList();
  updateButtons();
})();
</script>
</body>
</html>
"""
