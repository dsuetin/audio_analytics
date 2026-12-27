#!/usr/bin/env python3
"""Web-стенд offline_analysis_with_diarization (экспериментальный, изолированный).

Страница — точная копия вкладки `/audio` оригинального Offline Analysis
(stats_service, порт 8000): тот же layout, те же кнопки («+ Добавить
диалог» вверх/вниз, Play, скорость ×1/×1.5/×2, «Скачать», комментарий,
модалка «Добавить пропущенный диалог»), те же стили.

ЕДИНСТВЕННОЕ отличие (единственное новое поведение): при нажатии Play
непосредственно под выбранным диалогом раскрывается область
диаризированного транскрипта — слова с точными word timestamps
(подсветка следует за воспроизведением и перемоткой) и speaker ID
(разные цвета на диалог; speaker_id=0 — серое «S?»).

Источники (все read-only, inference = 0)
----------------------------------------
* result.json — результат эксперимента (dialogs: время, миссия, is_sale,
  reason, utterance_range — индексы реплик);
* daily-JSON (diarization_daily/v1) — слова со speaker_id и временными
  метками, VAD-сессии, audio_pieces (S3-чанки); путь берётся из
  meta.source_file result.json (провенанс результата);
* S3 bucket audio-sessions (MinIO) — исходные WAV-чанки 16k mono s16.

Аудиомеханика — БЕЗ ДУБЛИРОВАНИЯ: импортируется как библиотека модуль
стенда 8025 ``dd_viewer.viewer`` (build_stream_map / build_stream_window /
fetch_s3_object): окно дневного потока (конкатенация VAD-сессий, чанки
тайлят [0, dur) каждой сессии; непокрытие/разрыв — явная 502).
Аудио диалога — ТОЧНАЯ ОБРЕЗКА к границам фразы [start_at, end_at]:
тот же механизм склейки, что у оригинального ``/api/audio/download-by-dialog``
(dd_viewer.build_stream_window, S3 read-only), но окно потока режется ровно
по границам фразы (срез на 1-мс точности внутри S3-чанков) — без лишнего
аудио до начала и после конца. Механизм контроля длительности — тот же, что
в оригинале: заголовки X-Audio-Duration-Seconds (измерено) и
X-Audio-Expected-Duration-Seconds (ожидаемо = границам фразы). Файлы стенда
8025 не изменяются.

API — тот же контракт, что у оригинальной страницы (frontend без
изменений, кроме панели):
  GET  / , /audio                     — страница (копия /audio + панель)
  GET  /api/reports/dates             — {"dates": [...]}
  GET  /api/stores                    — {"stores": [...]}
  GET  /api/reports/{date}/data       — {"date","dialogs","stores","clients"}
  GET  /api/audio/boundaries          — границы аудио дня (для модалки)
  POST /api/audio/download-by-dialog  — WAV диалога (session_ids | store+time)
  GET  /audio/download                — WAV по времени (предпросмотр модалки)
  GET  /report.xlsx, /api/report      — XLSX ТОГО, ЧТО ВИДИТ UI
                                          (report_dialogs: колонки/порядок/
                                          нумерация таблицы, «other» скрыт,
                                          ручные диалоги включены; НОМЕРА —
                                          нумерация В РАМКАХ МАГАЗИНА 1..N,
                                          как UI при выбранном магазине;
                                          2026-12-27):
                                          ?all=1 — все даты (лист на дату);
                                          ?version=<v> — версия (лист
                                          «report»); ?date=<d>&store=<s> —
                                          каноническая версия магазина
                                          (лист store31); ?date=<d> — склейка
                                          канонических версий даты (лист на
                                          магазин); без параметров —
                                          версия по умолчанию
  GET  /api/diar                      — слова+спикеры+строки для панели
  GET  /api/comments?version=<v>      — комментарии СТРОГО версии <v>
                                         (ключ {date}_{store}_{ver}_{client});
                                         без version — все версии (debug)
  GET  /api/comments?scope=legacy     — legacy-комментарии (без версии;
                                         не показываются ни в одной версии)
  POST /api/comments                  — {key, comment, version}: создать/
                                         редактировать; ПУСТОЙ comment =
                                         удалить. Меняется только версия
                                         из version.
  DELETE /api/comments?key=..&version= — удалить (только версия version)
  GET  /api/manual-dialogs?version=<v> — ручные диалоги ТОЛЬКО версии <v>
  POST /api/manual-dialogs              — {…все поля…, version}: создать
  PUT    /api/manual-dialogs/<id>       — отредактировать (version обязателен;
  DELETE /api/manual-dialogs/<id>?version= — удалить; изменяется только
         своя версия — чужие версии не трогаются
  GET  /health, /api/day, /api/dialog/<id>, /api/stream_audio
                                       — legacy (debug/верификация)

State (комментарии, ручные диалоги) — только в
``offline_analysis_with_diarization/viewer/state/``; production-данные
и Stats Service не затрагиваются.

Запуск (свой порт 8026, свой конфиг — изолировано от 8025/8024/8023):
  .venv/bin/python3 -m offline_analysis_with_diarization.viewer.app
      [--port 8026] [--result PATH/result.json]

Окружение: OAD_VIEWER_PORT, OAD_VIEWER_RESULT; S3-креды — из .env
(DD_S3_KEY/DD_S3_SECRET, механизм dd_viewer).
"""
from __future__ import annotations

import argparse
import bisect
import json
import logging
import os
import sys
import threading
import uuid
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit, parse_qs, quote
from zoneinfo import ZoneInfo

# ---------------------------------------------------------------------------
# Пути и импорты (repo root в sys.path; dd_viewer — как библиотека)
# ---------------------------------------------------------------------------
VIEWER_DIR = Path(__file__).resolve().parent
REPO_ROOT = VIEWER_DIR.parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from dd_viewer import viewer as ddv  # noqa: E402  (аудиомеханика 8025)
from offline_analysis_with_diarization import config as ocfg  # noqa: E402
from offline_analysis_with_diarization.utterances import build_stream  # noqa: E402

log = logging.getLogger("oad_viewer")

DEFAULT_RESULT = str(
    REPO_ROOT / "offline_analysis_with_diarization" / "output"
    / "2026-12-06_minvody_moskovskaya_prompt_v3" / "result.json")

# Каталог версий результатов (сканируется read-only; версии НЕ переименовываются
# и не перезаписываются — реестр строится только по фактическим артефактам)
OUTPUT_DIR = REPO_ROOT / "offline_analysis_with_diarization" / "output"
# Снапшоты промптов по тегам (prompt_versions/<tag>/prompts.py)
PROMPT_VERSIONS_DIR = (REPO_ROOT / "offline_analysis_with_diarization"
                       / "prompt_versions")

# Изолированный state стенда (НЕ production-каталоги Stats Service)
STATE_DIR = VIEWER_DIR / "state"
COMMENTS_FILE = STATE_DIR / "oad_comments.json"
MANUAL_DIALOGS_FILE = STATE_DIR / "oad_manual_dialogs.json"
# read-only: логотип и favicon оригинального сервиса (те же файлы)
STATS_DIR = REPO_ROOT / "stats_service"

# Разрыв записи: wall-зазор между непрерывными VAD-сессиями > этого порога
# (шум меток VAD до ~5.5 с — не разрыв; как GAP_NOISE_SEC=5.0 audio_manifest)
RECORD_GAP_MS = 5000
# Группировка строк транскрипции: тот же спикер, разрыв <= 3 s (как 8025)
LINE_GAP_MS = 3000

SPEAKER_COLORS = ["#2563eb", "#059669", "#d97706", "#7c3aed", "#db2777",
                  "#0891b2", "#65a30d", "#0d9488", "#9333ea", "#b45309",
                  "#be123c", "#1d4ed8"]
UNKNOWN_COLOR = "#9ca3af"


class StartupError(Exception):
    """Несогласованность данных — стенд не должен стартовать."""


# ---------------------------------------------------------------------------
# Загрузка и подготовка данных (один раз, в памяти; всё read-only)
# ---------------------------------------------------------------------------
class DayContext:
    def __init__(self, result_path: Path, daily_path: Path):
        self.result_path = result_path
        self.daily_path = daily_path
        # id версии = имя каталога в OUTPUT_DIR (ключ реестра/кеша)
        self.vid = result_path.parent.name

        with open(result_path, "r", encoding="utf-8") as f:
            self.result = json.load(f)
        self.result_sha = ddv.hashlib.sha256(
            result_path.read_bytes()).hexdigest()
        self.daily_sha = ddv.hashlib.sha256(
            daily_path.read_bytes()).hexdigest()

        daily = ddv.load_json_cached(daily_path)
        self.daily = daily
        meta = self.result.get("meta") or {}
        self.store = meta.get("store") or daily.get("store") or ""
        self.store31 = meta.get("store31") or daily.get("store31") or ""
        self.date = meta.get("date") or daily.get("date") or ""
        self.timezone_name = daily.get("timezone") or "Europe/Moscow"
        self.tz = ZoneInfo(self.timezone_name)
        self.day_start_ms = int(daily.get("day_start_ms") or 0)

        # --- stream-карта (та же, что у 8025: валидация total == сумма)
        self.stream_map = ddv.get_stream_map(daily_path)
        self.vads = self.stream_map["vads"]           # {t0, wall0, dur, sid}
        self.total_ms = self.stream_map["total"]
        self._vad_starts = [v["t0"] for v in self.vads]
        self._vad_starts_wall = [v["wall0"] for v in self.vads]
        self._vad_ends_wall = [v["wall0"] + v["dur"] for v in self.vads]
        self.vad_by_sid = {v["sid"]: i for i, v in enumerate(self.vads)}

        # --- реплики (код самого сервиса) + слова в stream-порядке
        sessions = daily.get("sessions") or []
        self.stream = build_stream(sessions, self.tz)
        self.utes = [it[1] for it in self.stream if it[0] == "utterance"]
        self.words = self._all_words(sessions)

        self._validate()

        # --- по-диалоговые payload (предвычислены; O(1) на запрос)
        # --- Seller identity (read-only из result.json) ------------------
        # CONFIRMED-спикеры продавца (те, что помечены [S?✓] в LLM-вызовах):
        # колонка «Консультант» в таблице + маркер в диар-панели.
        # Лейблы — та же семантика, что в report.py::_display_label.
        meta_si = meta.get("seller_identity") or {}
        self.identity_meta = {
            "present": meta.get("seller_identity") is not None,
            "enabled": bool(meta_si.get("enabled")),
            "disabled_reason": meta_si.get("disabled_reason"),
            "algo_version": meta_si.get("algo_version") or "",
            "reference": meta_si.get("reference"),
            "n_sellers": meta_si.get("n_sellers"),
            "day_confirmed": bool(meta_si.get("day_confirmed")),
        }
        self.sales_split = self.result.get("sales_split") or {}
        self._seller_names: dict[str, str] = {}
        for s in meta_si.get("sellers") or []:
            sid = s.get("seller_id")
            name = s.get("seller_name") or s.get("name")
            if sid and name:
                self._seller_names[str(sid)] = name
        # dialog id -> {"labels": {spk: полный лейбл},
        #               "map": {"sess:spk": короткий лейбл для панели}}
        self._dialog_seller: dict[str, dict] = {}
        for d in self.result.get("dialogs") or []:
            labels: dict[int, str] = {}
            m: dict[str, str] = {}
            for v in d.get("speaker_identity") or []:
                if v.get("status") != "CONFIRMED":
                    continue
                spk = v.get("speaker_id")
                if spk is None:
                    continue
                name = self._seller_names.get(str(v.get("seller_id")))
                if spk not in labels:
                    labels[spk] = (name if name else
                                   f"S{spk} (подтв. продавец, "
                                   f"имя неизвестно)")
                m[f"{v.get('session_seq')}:{spk}"] = (
                    name if name else "продавец (имя неизвестно)")
            self._dialog_seller[d["id"]] = {"labels": labels, "map": m}

        self.dialogs: dict[str, dict] = {
            d["id"]: self._dialog_payload(d) for d in self.result.get("dialogs") or []
        }
        self.cards = self._cards()

        self._state_lock = threading.Lock()

    # ---------- слова в том же порядке, что их расходует build_stream ----------
    @staticmethod
    def _all_words(sessions: list[dict]) -> list[dict]:
        out = []
        for s in sessions:
            seq = s.get("session_seq")
            for b in s.get("blocks", []) or []:
                for w in b.get("words", []) or []:
                    word = (w.get("word") or "").strip()
                    if not word:
                        continue
                    out.append({
                        "sess": seq,
                        "text": word,
                        "w0": int(w["start_ms"]),
                        "w1": int(w["end_ms"]),
                        "spk": int(w.get("speaker_id", ocfg.UNKNOWN_SPEAKER_ID)),
                        "m": w.get("method") or "",
                    })
        return out

    # ---------- wall -> stream (бинарный поиск по VAD-цепочке; как 8025) ----------
    def wall_to_stream(self, wall: int):
        i = bisect.bisect_right(self._vad_starts_wall, wall) - 1
        if i < 0:
            return None
        v = self.vads[i]
        if wall >= v["wall0"] + v["dur"]:
            return None  # wall внутри разрыва записи
        return v["t0"] + (wall - v["wall0"])

    def vad_index_of_wall(self, wall: int) -> int:
        i = bisect.bisect_right(self._vad_starts_wall, wall) - 1
        if i < 0:
            return -1
        v = self.vads[i]
        return i if wall < v["wall0"] + v["dur"] else -1

    # ---------- точная обрезка к границам фразы ----------------------------
    def _nearest_covered_stream(self, wall: int) -> int:
        """wall-мс -> ближайшая ПОКРЫТАЯ точка stream (1:1, без тишины).

        wall внутри разрыва записи — ближайший край разрыва (в stream
        разрыва физически не существует: сессии склеены без тишины)."""
        if not self.vads:
            raise StartupError("нет VAD-сессий")
        i = bisect.bisect_right(self._vad_starts_wall, wall) - 1
        if i < 0:
            return self.vads[0]["t0"]
        if i + 1 >= len(self.vads):
            v = self.vads[i]
            # wall ВНУТРИ последней сессии — точный сдвиг; ПОСЛЕ — её конец
            if wall < v["wall0"] + v["dur"]:
                return v["t0"] + (wall - v["wall0"])
            return v["t0"] + v["dur"]
        a = self.vads[i]
        b = self.vads[i + 1]
        end_a = a["wall0"] + a["dur"]
        if wall < end_a:
            return a["t0"] + (wall - a["wall0"])
        if wall >= b["wall0"]:
            return b["t0"]
        # внутри разрыва — ближайшая покрытая граница
        if wall - end_a <= b["wall0"] - wall:
            return a["t0"] + a["dur"]
        return b["t0"]

    def hms_to_stream_ms(self, hms: str) -> int | None:
        """HH:MM:SS (wall) -> stream-мс; None — некорректный формат."""
        wall = self.hms_to_wall_ms(hms)
        if wall is None:
            return None
        return self._nearest_covered_stream(wall)

    def trimmed_stream_range(self, session_ids: list[str] | None = None,
                             wall0_ms: int | None = None,
                             wall1_ms: int | None = None,
                             trim_start_hms: str | None = None,
                             trim_end_hms: str | None = None):
        """(t0, t1) в stream-шкале: аудио диалога ТОЧНО по границам фразы.

        trim_start_hms/trim_end_hms (HH:MM:SS) — границы фразы; окно
        потока режется ровно по ним (срез на 1-мс точности внутри
        S3-чанков, dd_viewer.build_stream_window) — без лишнего аудио
        до начала и после конца фразы. Без trim — полное VAD-окно
        (legacy-семантика, для верификации).
        """
        r = self.resolve_window(session_ids, wall0_ms, wall1_ms)
        if r is None:
            return None
        t0a, t1a = r
        if not trim_start_hms or not trim_end_hms:
            return (t0a, t1a)
        s0 = self.hms_to_stream_ms(trim_start_hms)
        s1 = self.hms_to_stream_ms(trim_end_hms)
        if s0 is None or s1 is None:
            return None
        s0 = min(max(s0, t0a), t1a)
        s1 = min(max(s1, t0a), t1a)
        if s1 - s0 < 100:  # <100 мс — обрезка бессмысленна
            return None
        return (int(s0), int(s1))

    # ---------- стартовая валидация (защита от дрейфа маппинга) ----------
    def _validate(self):
        n_ute_words = sum(u.n_words for u in self.utes)
        if n_ute_words != len(self.words):
            raise StartupError(
                f"несогласованность: слова в репликах {n_ute_words} != "
                f"слова в daily-JSON {len(self.words)} — маппинг слов по "
                f"границам реплик невозможен (daily-JSON: {self.daily_path})")
        # префиксные границы + сверка текста каждого слова-слайса
        cum = [0]
        for u in self.utes:
            cum.append(cum[-1] + u.n_words)
        for u in self.utes:
            lo, hi = cum[u.idx], cum[u.idx + 1]
            joined = " ".join(w["text"] for w in self.words[lo:hi])
            if joined != u.text:
                raise StartupError(
                    f"реплика {u.idx}: текст не совпадает со словами "
                    f"(«{joined[:60]}…» vs «{u.text[:60]}…»)")
        self.cum = cum
        # stream-позиции слов (единая шкала аудио и текста).
        # СЛОВО ВНЕ VAD-СЕССИИ (в разрыве записи / до первой / после
        # последней сессии — дефект меток wall в daily-JSON, напр.
        # 2026-12-24 г_Ессентуки_ул_Володарского_27: 6 слов в 3-минутном
        # разрыве): раньше это роняло ВСЮ версию (StartupError) — все
        # диалоги дня становились невидимыми и в UI, и в XLSX-отчётах
        # (лист отсутствовал). Теперь: ближайшая ПОКРЫТАЯ точка stream
        # (край разрыва — _nearest_covered_stream); аудио этого слова
        # физически отсутствует (момент не записан), но текст слова и
        # все остальные диалоги/слова сохраняются. Структурные
        # инварианты (количество слов, текст реплик) остаются строгими.
        n_uncovered = 0
        first_bad = None
        for w in self.words:
            t = self.wall_to_stream(w["w0"])
            if t is None:
                w["t"] = self._nearest_covered_stream(w["w0"])
                w["uncovered"] = True
                n_uncovered += 1
                if first_bad is None:
                    first_bad = w
            else:
                w["t"] = t
        if n_uncovered:
            log.warning(
                "oad_viewer: %s: %d слов(а) вне VAD-сессий (разрыв "
                "записи) — маппинг на ближайшую границу записи; пример: "
                "%r (wall %d); версия загружается, диалоги на месте",
                self.vid, n_uncovered, first_bad["text"],
                first_bad["w0"])

    # ---------- разрывы записи (wall-зазоры между VAD-сессиями) ----------
    def _record_gaps(self):
        out = []
        for i in range(len(self.vads) - 1):
            a, b = self.vads[i], self.vads[i + 1]
            gap = b["wall0"] - (a["wall0"] + a["dur"])
            if gap > RECORD_GAP_MS:
                out.append({"t": b["t0"], "gap_ms": int(gap),
                            "wb": a["wall0"] + a["dur"], "wa": b["wall0"]})
        return out

    # ---------- контент панели (спикеры + строки + локальные времена) ----------
    def _panel_content(self, ws: list[dict], t0a: int,
                       seller_map: dict[str, str] | None = None) -> dict:
        """Спикеры/строки/слова для диар-панели.

        ``t0a`` — начало АУДИО диалога в stream-шкале (начало первого
        VAD-окна, накрывающего слова); времена слов — локальные
        (миллисекунды от t0a), т.е. 1:1 с audio.currentTime плеера.

        ``seller_map`` — {«sess:spk» → лейбл} подтверждённых продавцов
        (seller identity): лейбл спикера дополняется «· <лейбл> ✓».
        """
        spk_order: list[str] = []
        spk_stats: dict[str, dict] = {}
        for w in ws:
            key = f"{w['sess']}:{w['spk']}"
            st = spk_stats.setdefault(
                key, {"sess": w["sess"], "spk": w["spk"], "n": 0, "ms": 0})
            st["n"] += 1
            st["ms"] += max(0, w["w1"] - w["w0"])
            if key not in spk_order:
                spk_order.append(key)
        speakers = []
        rank = 0
        for key in spk_order:
            st = spk_stats[key]
            if st["spk"] == ocfg.UNKNOWN_SPEAKER_ID:
                speakers.append({"key": key, "sess": st["sess"], "spk": 0,
                                 "rank": 0, "label": "S?",
                                 "color": UNKNOWN_COLOR,
                                 "n_words": st["n"], "speech_ms": st["ms"]})
            else:
                rank += 1
                lab = f"Спикер {rank}"
                if seller_map and key in seller_map:
                    lab += f" · {seller_map[key]} ✓"
                speakers.append({
                    "key": key, "sess": st["sess"], "spk": st["spk"],
                    "rank": rank, "label": lab,
                    "color": SPEAKER_COLORS[(rank - 1) % len(SPEAKER_COLORS)],
                    "n_words": st["n"], "speech_ms": st["ms"]})
        spk_idx = {s["key"]: i for i, s in enumerate(speakers)}

        # строки: (сессия, спикер) + wall-разрыв > 3 s (как 8025)
        lines = []
        for w in ws:
            key = f"{w['sess']}:{w['spk']}"
            last = lines[-1] if lines else None
            gap = (w["w0"] - last["w1"]) if last else 1 << 60
            if last is not None and last["key"] == key and gap <= LINE_GAP_MS:
                last["ws"].append(w)
                last["t1"] = max(last["t1"], w["t"])
                last["w1"] = max(last["w1"], w["w1"])
            else:
                lines.append({"key": key, "t0": w["t"], "t1": w["t"],
                              "w0": w["w0"], "w1": w["w1"], "ws": [w]})
        line_out = []
        base = 0
        for ln in lines:
            line_out.append({"spk": spk_idx[ln["key"]], "a": base,
                             "n": len(ln["ws"])})
            base += len(ln["ws"])
        words = []
        for w in ws:
            t = w["t"] - t0a
            words.append({"t": t,
                          "t1": t + max(0, w["w1"] - w["w0"]),
                          "spk": spk_idx[f"{w['sess']}:{w['spk']}"],
                          "text": w["text"]})
        return {"speakers": speakers, "lines": line_out, "words": words}

    # ---------- payload одного диалога (legacy плеер + данные панели) ----------
    def _dialog_payload(self, d: dict) -> dict:
        lo, hi = (d.get("utterance_range") or [0, 0])
        if hi < lo or hi >= len(self.utes):
            raise StartupError(f"диалог {d.get('id')}: utterance_range "
                               f"{lo}..{hi} вне 0..{len(self.utes)-1}")
        a = self.cum[lo]
        b = self.cum[hi + 1]
        ws = self.words[a:b]
        if not ws:
            raise StartupError(f"диалог {d.get('id')}: нет слов")

        # АУДИО диалога: полные VAD-окна от окна первого слова до окна
        # последнего (слово не пересекает VAD-границу; все слова в wall-
        # диапазоне диалога принадлежат ему — слова отсортированы по wall,
        # utterance_range непрерывен). Та же семантика, что у оригинала:
        # склейка VAD-сессий, накрывающих диалог. Слова в разрыве записи
        # (uncovered, см. _validate) в окно аудио не входят — их аудио
        # отсутствует; если ВСЕ слова диалога вне сессий — окно пусто
        # (t0a/t1a=None, vad_sids=[]): диалог остаётся в таблице/отчёте,
        # проигрывание невозможно.
        covered = [w for w in ws if not w.get("uncovered")]
        if covered:
            i0 = self.vad_index_of_wall(covered[0]["w0"])
            i1 = self.vad_index_of_wall(covered[-1]["w0"])
            if i0 < 0 or i1 < 0:  # защита: после _validate невозможно
                raise StartupError(f"диалог {d.get('id')}: слова вне "
                                   f"VAD-сессий")
            t0a = self.vads[i0]["t0"]
            t1a = self.vads[i1]["t0"] + self.vads[i1]["dur"]
            vad_sids = [self.vads[i]["sid"] for i in range(i0, i1 + 1)]
        else:
            t0a = t1a = None
            vad_sids = []

        ds = self._dialog_seller.get(d.get("id")) or {}
        # локальная шкала панели — от начала аудио; без аудио — от
        # позиции первого слова (шкала слов остаётся связной)
        panel = self._panel_content(
            ws, t0a if t0a is not None else ws[0]["t"],
            ds.get("map") or None)
        t0 = ws[0]["t"]
        t1 = self.wall_to_stream(ws[-1]["w1"])
        if t1 is None:
            t1 = ws[-1]["t"]  # слово в разрыве — уже на границе записи
        t1 = max(t1, t0 + 500)
        # разрывы записи внутри диапазона диалога (для пометки в UI)
        gaps = [g for g in self._record_gaps() if t0 < g["t"] < t1]
        text = " ".join(u.text for u in self.utes[lo:hi + 1])

        return {
            "id": d["id"],
            "t0": t0, "t1": t1,
            "t0a": t0a, "t1a": t1a, "vad_sids": vad_sids,
            "wall0": ws[0]["w0"], "wall1": ws[-1]["w1"],
            "start_at": d.get("start_at"), "end_at": d.get("end_at"),
            "duration_s": d.get("duration_s"),
            "role": d.get("role"), "mission": d.get("mission"),
            "dialog_type": d.get("dialog_type"), "is_sale": d.get("is_sale"),
            "loss_reason": d.get("loss_reason"),
            "class_confidence": d.get("class_confidence"),
            "confidence": d.get("confidence"),
            "reason": d.get("reason"),
            "sessions": d.get("sessions") or [],
            "utterance_range": [lo, hi],
            "n_utterances": hi - lo + 1,
            "n_words": len(ws),
            "text": text,
            "speakers": panel["speakers"],
            "lines": panel["lines"],
            "words_local": panel["words"],
            # seller identity (read-only): атрибуция продажи + display-лейблы
            "sale_attribution": d.get("sale_attribution"),
            "speakers_display": d.get("speakers_display") or {},
            # legacy-вид для старых клиентов (абсолютные stream-координаты)
            "words": [{"t": w["t"],
                       "t1": w["t"] + max(0, w["w1"] - w["w0"]),
                       "w0": w["w0"], "w1": w["w1"], "text": w["text"],
                       "spk": w["spk"], "sess": w["sess"], "m": w["m"]}
                      for w in ws],
            "gaps": gaps,
        }

    # ---------- карточки списка посещений (legacy /api/day) ----------
    def _cards(self) -> list[dict]:
        cards = []
        for d in self.result.get("dialogs") or []:
            p = self.dialogs[d["id"]]
            cards.append({
                "id": d["id"],
                "start_at": d.get("start_at"), "end_at": d.get("end_at"),
                "duration_s": d.get("duration_s"),
                "mission": d.get("mission"),
                "dialog_type": d.get("dialog_type"),
                "is_sale": d.get("is_sale"),
                "loss_reason": d.get("loss_reason"),
                "class_confidence": d.get("class_confidence"),
                "confidence": d.get("confidence"),
                "reason": d.get("reason"),
                "sessions": d.get("sessions") or [],
                "n_utterances": p["n_utterances"],
                "n_words": p["n_words"],
                "speakers": [{"label": s["label"], "color": s["color"],
                              "spk": s["spk"], "sess": s["sess"],
                              "share": round(
                                  s["n_words"] / max(1, p["n_words"]), 3)}
                             for s in p["speakers"]],
            })
        return cards

    # ---------- payload /api/day (legacy) ----------
    def day_payload(self) -> dict:
        meta = self.result.get("meta") or {}
        params = meta.get("params") or {}
        summary = self.daily.get("summary") or {}
        total_s = sum(c["duration_s"] or 0 for c in self.cards)
        return {
            "ok": True,
            "service": "offline_analysis_with_diarization.viewer",
            "day": {"store": self.store, "store31": self.store31,
                    "date": self.date, "timezone": self.timezone_name,
                    "day_start_ms": self.day_start_ms},
            "result": {"path": str(self.result_path),
                       "sha256": self.result_sha,
                       "prompt_version": params.get("prompt_version"),
                       "source_run": params.get("source_run"),
                       "generated_at": meta.get("generated_at")},
            "daily": {"path": str(self.daily_path),
                      "sha256": self.daily_sha,
                      "total_audio_ms": self.total_ms,
                      "n_vad_sessions": summary.get("n_vad_sessions"),
                      "n_words": summary.get("n_words"),
                      "models": summary.get("models") or {}},
            "inference": 0,
            "totals": {"n_dialogs": len(self.cards),
                       "n_sales": sum(1 for c in self.cards if c["is_sale"]),
                       "dialog_time_s": round(total_s)},
            "seller_identity": self.identity_status(),
            "colors": {"palette": SPEAKER_COLORS,
                       "unknown": UNKNOWN_COLOR},
            "wallMap": [{"t0": v["t0"], "wall0": v["wall0"], "dur": v["dur"]}
                        for v in self.vads],
            "dialogs": self.cards,
        }

    # ======================================================================
    # ОРИГИНАЛЬНЫЙ КОНТРАКТ /audio (frontend-копия без изменений)
    # ======================================================================
    def store_matches(self, store_id: str, filter_store: str) -> bool:
        """То же, что match_store_id в оригинале: точное совпадение или
        совпадение с учётом truncation до 31 символа (лимит Excel)."""
        if not filter_store or filter_store == "all":
            return True
        a = (store_id or "")
        b = (filter_store or "")
        return a == b or a[:31] == b[:31] or b[:31] == a[:31]

    @property
    def report_xlsx(self) -> Path:
        """Отчёт XLSX результата (result.xlsx рядом с result.json)."""
        return self.result_path.with_name("result.xlsx")

    def _hms_span_sec(self, start_hms: str | None, end_hms: str | None):
        """end − start в секундах (0, если время некорректно).

        Фолбэк, когда точный фрагмент посчитать невозможно."""
        w0 = self.hms_to_wall_ms(start_hms)
        w1 = self.hms_to_wall_ms(end_hms)
        if w0 is None or w1 is None:
            return 0
        return int(round((w1 - w0) / 1000))

    def _trimmed_duration_sec(self, session_ids: list[str] | None,
                              start_hms: str | None,
                              end_hms: str | None) -> int:
        """Длительность ОБРЕЗАННОГО фрагмента (stream-мс / 1000).

        duration_sec в таблице — ТОЧНАЯ длительность воспроизводимого
        аудио (как в оригинале, где duration_sec == длине фрагмента;
        wall-разница может отличаться на 1-2 с из-за шума меток VAD —
        audio length всегда равен измеренному WAV)."""
        r = self.trimmed_stream_range(session_ids=session_ids or None,
                                      trim_start_hms=start_hms,
                                      trim_end_hms=end_hms)
        if r is not None:
            return int(round((r[1] - r[0]) / 1000))
        return self._hms_span_sec(start_hms, end_hms)

    def report_dialogs(self, store_filter: str | None = None) -> list[dict]:
        """Строки таблицы в формате оригинального /api/reports/{date}/data."""
        rows = []
        for d in self.result.get("dialogs") or []:
            p = self.dialogs[d["id"]]
            if store_filter and not self.store_matches(self.store, store_filter):
                continue
            # Консультант — из seller identity (CONFIRMED-спикеры диалога;
            # та же семантика лейблов, что в result.json/speakers_display).
            # Без identity (старые run / --no-seller-identity) — пусто.
            ds = self._dialog_seller.get(d["id"]) or {}
            labs = [ds["labels"][k] for k in sorted(ds.get("labels") or {})]
            sa = d.get("sale_attribution") or {}
            seller_note = ""
            if d.get("is_sale"):
                if sa.get("allowed"):
                    anchor = sa.get("anchor") or {}
                    seller_note = (
                        "Атрибуция продажи: " + (sa.get("reason") or "")
                        + ("; якорь «" + (anchor.get("text") or "") + "»"
                           if anchor.get("text") else ""))
                else:
                    seller_note = ("Продажа без атрибуции: "
                                   + (sa.get("reason") or ""))
            rows.append({
                "client_id": d["id"],
                "store_id": self.store,
                "seller_id": "; ".join(labs),
                "seller_note": seller_note,
                "start_time": d.get("start_at"),
                "end_time": d.get("end_at"),
                "duration_sec": self._trimmed_duration_sec(
                    p["vad_sids"], d.get("start_at"), d.get("end_at")),
                "session_ids": p["vad_sids"],
                "is_sale": bool(d.get("is_sale")),
                "dialog_type": d.get("dialog_type") or "unknown",
                "model_reasoning": d.get("class_reason") or d.get("reason") or "",
                "recognition_text": p["text"],
            })
        # ручные диалоги СТРОГО текущей версии (state стенда, v2)
        for md in manual_dialogs_for_version(self.vid):
            if md.get("date") != self.date:
                continue
            if (store_filter and store_filter != "all"
                    and not self.store_matches(md.get("store_id") or "",
                                               store_filter)):
                continue
            mw0 = self.hms_to_wall_ms(md.get("start_time") or "")
            mw1 = self.hms_to_wall_ms(md.get("end_time") or "")
            mdur = 0
            if mw0 is not None and mw1 is not None and mw1 > mw0:
                r = self.trimmed_stream_range(
                    wall0_ms=mw0, wall1_ms=mw1,
                    trim_start_hms=md.get("start_time"),
                    trim_end_hms=md.get("end_time"))
                if r:
                    mdur = int(round((r[1] - r[0]) / 1000))
            rows.append({
                "client_id": "Manual",
                "store_id": md.get("store_id"),
                "seller_id": md.get("seller_id", "—"),
                "start_time": md.get("start_time"),
                "end_time": md.get("end_time"),
                "duration_sec": mdur,
                "session_ids": [],
                "is_sale": md.get("result") == "Покупка",
                "dialog_type": md.get("dialog_type"),
                "model_reasoning": "Ручной диалог",
                "recognition_text": "",
                "is_manual": True,
                "manual_id": md.get("id"),
                "result": md.get("result"),
            })
        rows.sort(key=lambda x: x.get("start_time") or "")
        return rows

    def identity_status(self) -> dict:
        """Seller identity: компактный статус для строки в шапке UI.

        Нет в result.json (ранние run) → present=False, «нет данных»."""
        im = getattr(self, "identity_meta", None)
        ss = getattr(self, "sales_split", None) or {}
        if im is None or not im.get("present"):
            return {"present": False, "enabled": None,
                    "disabled_reason": None, "algo": "",
                    "reference_source": None, "reference_name": None,
                    "attributed": 0, "total_sales": 0}
        ref = im.get("reference") or {}
        return {
            "present": True,
            "enabled": im.get("enabled"),
            "disabled_reason": im.get("disabled_reason"),
            "algo": im.get("algo_version") or "",
            "reference_source": ref.get("source"),
            "reference_name": ref.get("seller_name"),
            "attributed": int(ss.get("attributed_count") or 0),
            "total_sales": (int(ss.get("attributed_count") or 0)
                            + int(ss.get("unattributed_count") or 0)),
        }

    def boundaries(self) -> dict:
        if not self.vads:
            return {"has_audio": False, "min_seconds": None,
                    "max_seconds": None, "sessions": []}
        first, last = self.vads[0], self.vads[-1]
        min_s = int((first["wall0"] - self.day_start_ms) // 1000)
        max_s = int((last["wall0"] + last["dur"] - self.day_start_ms) // 1000)

        def hhmmss(s: int) -> str:
            return f"{s // 3600:02d}:{(s % 3600) // 60:02d}:{s % 60:02d}"

        return {
            "has_audio": True,
            "min_seconds": min_s, "max_seconds": max_s,
            "min_time": hhmmss(min_s), "max_time": hhmmss(max_s),
            "sessions": [v["sid"] for v in self.vads],
        }

    # ---------- wall-время "HH:MM:SS" -> абсолютные wall-мс дня ----------
    def hms_to_wall_ms(self, hms: str) -> int | None:
        parts = str(hms).split(":")
        if len(parts) not in (2, 3):
            return None
        try:
            h, m = int(parts[0]), int(parts[1])
            s = int(parts[2]) if len(parts) == 3 else 0
        except ValueError:
            return None
        if h > 23 or m > 59 or s > 59:
            return None
        return self.day_start_ms + (h * 3600 + m * 60 + s) * 1000

    # ---------- окно потока: (t0a, t1a) или None ----------
    def resolve_window(self, session_ids: list[str] | None = None,
                       wall0_ms: int | None = None,
                       wall1_ms: int | None = None):
        """Набор VAD-окон -> непрерывный stream-диапазон (t0a, t1a).

        session_ids: явный набор VAD-сессий (строки из daily-JSON);
        wall0/wall1: wall-интервал (ручные диалоги) — окна, пересекающие
        [wall0, wall1].
        """
        if session_ids:
            idxs = [self.vad_by_sid[s] for s in session_ids
                    if s in self.vad_by_sid]
            if not idxs:
                return None
            i0, i1 = min(idxs), max(idxs)
        else:
            if wall0_ms is None or wall1_ms is None or wall1_ms <= wall0_ms:
                return None
            # первое окно, чей конец > wall0; последнее окно, чьё начало < wall1
            i0 = bisect.bisect_right(self._vad_ends_wall, wall0_ms) - 1
            i1 = bisect.bisect_left(self._vad_starts_wall, wall1_ms) - 1
            if i0 < 0 or i1 < 0 or i0 > i1:
                return None
        t0a = self.vads[i0]["t0"]
        t1a = self.vads[i1]["t0"] + self.vads[i1]["dur"]
        return (t0a, t1a)

    def window_words(self, t0a: int, t1a: int) -> list[dict]:
        """Слова внутри окна [t0a, t1a) — wall-границы окон."""
        # window-границы wall
        i0 = bisect.bisect_right(self._vad_starts, t0a) - 1
        i1 = bisect.bisect_left(self._vad_starts, t1a) - 1
        if i0 < 0:
            i0 = 0
        if i1 < i0:
            i1 = i0
        w0w = self.vads[i0]["wall0"]
        w1w = self.vads[i1]["wall0"] + self.vads[i1]["dur"]
        return [w for w in self.words if w0w <= w["w0"] < w1w]

    def diar_payload(self, session_ids: list[str] | None = None,
                     wall0_ms: int | None = None,
                     wall1_ms: int | None = None,
                     trim_start_hms: str | None = None,
                     trim_end_hms: str | None = None,
                     client_id: str | None = None) -> dict | None:
        """Слова/спикеры/строки для панели в шкале ОБРЕЗАННОГО аудио.

        trim_* — те же границы фразы, что у build_dialog_wav: локальные
        времена слов (мс от начала аудио) 1:1 с audio.currentTime.

        client_id — id диалога (для seller identity: маркер «· продавец ✓»
        на подтверждённых спикерах этого диалога)."""
        r = self.trimmed_stream_range(session_ids, wall0_ms, wall1_ms,
                                      trim_start_hms, trim_end_hms)
        if r is None:
            return None
        t0, t1 = r
        ws = [w for w in self.words if t0 <= w["t"] < t1]
        ds = self._dialog_seller.get(client_id) if client_id else None
        content = self._panel_content(ws, t0, ds.get("map") if ds else None) \
            if ws else {"speakers": [], "lines": [], "words": []}
        return {
            "ok": True,
            "duration_ms": t1 - t0,
            "t0": t0,
            "n_words": len(ws),
            **content,
        }

    def build_dialog_wav(self, session_ids: list[str] | None = None,
                         wall0_ms: int | None = None,
                         wall1_ms: int | None = None,
                         trim_start_hms: str | None = None,
                         trim_end_hms: str | None = None) -> bytes | None:
        """WAV аудио диалога: склейка VAD-окон (dd_viewer, S3 read-only).

        trim_start_hms/trim_end_hms (HH:MM:SS) — точная обрезка к границам
        фразы (длительность == end − start, 1-мс точность); без trim —
        полное VAD-окно (legacy, для верификации)."""
        r = self.trimmed_stream_range(session_ids, wall0_ms, wall1_ms,
                                      trim_start_hms, trim_end_hms)
        if r is None:
            return None
        return ddv.build_stream_window(self.daily_path, r[0], r[1])

    # ---------- state: комментарии и ручные диалоги ----------------------
    # СТРОГО по версиям отчёта: модульные функции в разделе
    # "state СТРОГО по версиям" (после класса). Класс-методы удалены.

    def _save_json(self, path: Path, obj) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(path.suffix + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(obj, f, ensure_ascii=False, indent=2)
        tmp.replace(path)




# ---------------------------------------------------------------------------
# state СТРОГО по версиям (изолированные state-файлы)
# ---------------------------------------------------------------------------
def _save_json(path: Path, obj) -> None:
    """Атомарная запись JSON (tmp + rename)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)
    tmp.replace(path)


# ---------- ручные диалоги: привязка к версии отчёта ---------------------
# Формат v2:
#   {
#     "format": "v2",
#     "items":   [{"id", "version": <vid>, "date", "store_id", ...}, ...],
#     "migration": {...}
#   }
# Каждый ручной диалог принадлежит ОДНОЙ версии (поле "version" ставится
# при создании; редактирование/удаление возможно только в своей версии).
# Старый формат (плоский список, без версии) — элементы остаются в
# "items" БЕЗ version: они НЕ отображаются ни в одной версии (legacy),
# пока версия не назначена явно (миграция).
_manual_lock = threading.Lock()


def _load_manual_store() -> dict:
    empty = {"format": "v2", "items": [], "migration": {}}
    if not MANUAL_DIALOGS_FILE.exists():
        return empty
    try:
        with open(MANUAL_DIALOGS_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
    except (json.JSONDecodeError, OSError):
        return empty
    if isinstance(data, dict) and data.get("format") == "v2":
        items = [dict(d) for d in (data.get("items") or [])
                 if isinstance(d, dict)]
        return {"format": "v2", "items": items,
                "migration": data.get("migration") or {}}
    if isinstance(data, list):
        items = [dict(d) for d in data if isinstance(d, dict)]
        return {
            "format": "v2",
            "items": items,
            "migration": {"note": "старый формат (список без версии): "
                                  "элементы без version — legacy, "
                                  "не отображаются ни в одной версии"},
        }
    return empty


def _save_manual_store(store: dict) -> None:
    _save_json(MANUAL_DIALOGS_FILE, store)


def manual_dialogs_for_version(vid: str) -> list[dict]:
    """Ручные диалоги ТОЛЬКО версии vid."""
    return [d for d in _load_manual_store()["items"]
            if d.get("version") == vid]


def upsert_manual_dialog(vid: str, dialog_id: str | None,
                         data: dict) -> dict:
    """Создать (dialog_id=None) / отредактировать ручной диалог версии
    vid. При создании ставится version=vid. Редактировать/менять можно
    ТОЛЬКО диалог, принадлежащий версии vid (чужие версии не трогаются)."""
    with _manual_lock:
        store = _load_manual_store()
        if dialog_id is None:
            nd = dict(data)
            nd["id"] = str(uuid.uuid4())
            nd["is_manual"] = True
            nd["version"] = vid
            nd["created_at"] = datetime.now().isoformat()
            store["items"].append(nd)
            _save_manual_store(store)
            return nd
        for d in store["items"]:
            if d.get("id") == dialog_id:
                if d.get("version") != vid:
                    raise KeyError(
                        f"ручной диалог {dialog_id} принадлежит версии "
                        f"{d.get('version')}, а не {vid} — чужая версия "
                        f"не изменяется")
                d.update({k: v for k, v in data.items()})
                d["version"] = vid
                _save_manual_store(store)
                return d
        raise KeyError(dialog_id)


def delete_manual_dialog(vid: str, dialog_id: str) -> None:
    """Удалить ручной диалог ТОЛЬКО если он принадлежит версии vid."""
    with _manual_lock:
        store = _load_manual_store()
        before = len(store["items"])
        store["items"] = [d for d in store["items"]
                          if not (d.get("id") == dialog_id
                                  and d.get("version") == vid)]
        if len(store["items"]) != before:
            _save_manual_store(store)


# ---------------------------------------------------------------------------
# Комментарии СТРОГО по версиям отчёта (изолированный state-файл)
# ---------------------------------------------------------------------------
# Формат v2:
#   {
#     "format": "v2",
#     "by_version": {"<date>_<store>_<version>_<client>": "текст", ...},
#     "legacy":     {"<старый ключ без версии>": "текст", ...},
#     "migration":  {...}
#   }
# Ключ однозначно определяет: дату + магазин + версию отчёта + внутренний
# ID диалога. Комментарии разных версий НЕ пересекаются и НИКОГДА не
# переносятся автоматически. Legacy (без определяемой версии) не
# показываются ни в одной версии — только через ?scope=legacy.
_comments_lock = threading.Lock()


def _load_comments_store() -> dict:
    """State-файл комментариев в формате v2.

    Старый плоский формат {key: text} (без версии) — НЕ интерпретируется
    как комментарии какой-либо версии: все записи попадают в legacy."""
    empty = {"format": "v2", "by_version": {}, "legacy": {}, "migration": {}}
    if not COMMENTS_FILE.exists():
        return empty
    try:
        with open(COMMENTS_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
    except (json.JSONDecodeError, OSError):
        return empty
    if not isinstance(data, dict):
        return empty
    if data.get("format") == "v2":
        return {
            "format": "v2",
            "by_version": {k: v for k, v in
                           (data.get("by_version") or {}).items()
                           if isinstance(k, str) and isinstance(v, str)},
            "legacy": {k: v for k, v in
                       (data.get("legacy") or {}).items()
                       if isinstance(k, str) and isinstance(v, str)},
            "migration": data.get("migration") or {},
        }
    # старый формат — без версии: legacy (не показывать в версиях)
    return {
        "format": "v2",
        "by_version": {},
        "legacy": {k: v for k, v in data.items()
                   if isinstance(k, str) and isinstance(v, str)},
        "migration": {"note": "старый формат (ключ без версии) — "
                              "перенесено в legacy"},
    }


def _write_comments_store(store: dict) -> None:
    _save_json(COMMENTS_FILE, store)


def version_comment_prefix(ctx: "DayContext", vid: str) -> str:
    """Префикс ключа комментариев версии: date_store_version_."""
    return f"{ctx.date}_{ctx.store}_{vid}_"


def comments_for_version(ctx: "DayContext", vid: str) -> dict:
    """Комментарии ТОЛЬКО версии vid (flat {key: text})."""
    prefix = version_comment_prefix(ctx, vid)
    store = _load_comments_store()
    return {k: v for k, v in store["by_version"].items()
            if k.startswith(prefix)}


def save_version_comment(ctx: "DayContext", vid: str, key: str,
                         comment: str) -> str:
    """Создать/отредактировать (пустой comment — удалить) комментарий
    версии vid. Валидация: ключ обязан начинаться с префикса версии —
    иначе запись в чужую/несуществующую версию невозможна."""
    prefix = version_comment_prefix(ctx, vid)
    if not isinstance(key, str) or not key.startswith(prefix):
        raise ValueError(
            f"ключ комментария не соответствует версии {vid}: "
            f"ожидается префикс {prefix!r}")
    client = key[len(prefix):]
    if not client:
        raise ValueError("в ключе комментария пустая часть client")
    with _comments_lock:
        store = _load_comments_store()
        existed = key in store["by_version"]
        if comment:
            store["by_version"][key] = comment
        else:
            store["by_version"].pop(key, None)
        _write_comments_store(store)
        if comment:
            return "saved"
        return "deleted" if existed else "not_found"


def delete_version_comment(ctx: "DayContext", vid: str, key: str) -> str:
    with _comments_lock:
        store = _load_comments_store()
        existed = key in store["by_version"]
        store["by_version"].pop(key, None)
        _write_comments_store(store)
    return "deleted" if existed else "not_found"


def legacy_comments() -> dict:
    """Legacy-комментарии (без определяемой версии). Не показываются
    в версиях автоматически."""
    return _load_comments_store()["legacy"]


# ---------------------------------------------------------------------------
# Реестр версий результатов (read-only скан OUTPUT_DIR)
# ---------------------------------------------------------------------------
def _version_entry(vid: str) -> dict | None:
    """Метаданные одной версии по фактическим артефактам в OUTPUT_DIR/<vid>/.

    Версия не выдаётся за существующую, если result.json отсутствует или
    не читается. Промпт-метаданные — без выдумывания: если снапшота/манифеста
    в каталоге run нет, фиксируется статус «none»/«tagged» с явной пометкой
    неполноты (постоянное правило версионирования от 2026-12-08).
    """
    d = OUTPUT_DIR / vid
    rp = d / "result.json"
    if not rp.is_file():
        return None
    try:
        res = json.loads(rp.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return None
    if not isinstance(res, dict):
        return None
    dialogs = res.get("dialogs") or []
    meta = res.get("meta") or {}
    params = meta.get("params") or {}
    tag = params.get("prompt_version") or None
    source_run = params.get("source_run") or None
    mode = params.get("mode") or (
        "reclassify-only" if source_run else "full-pipeline")

    # --- промпт-метаданные (честные статусы) -----------------------------
    prompt_sha = None
    prompt_status = "none"
    prompt_note = ("снапшота промпта в каталоге run нет (исторический run, "
                   "до правила версионирования 2026-12-08); точный текст "
                   "промпта не восстанавливается — неполнота метаданных "
                   "зафиксирована, не выдумана")
    ref_sha = None
    mani_p = d / "prompt_manifest.json"
    if mani_p.is_file():
        try:
            mani = json.loads(mani_p.read_text(encoding="utf-8"))
            prompt_sha = mani.get("sha256") or None
            prompt_status = "manifest"
            prompt_note = str(mani.get("changes")
                              or "manifest: prompt_manifest.json")
        except (json.JSONDecodeError, OSError):
            prompt_note += "; prompt_manifest.json не читается"
    snap_p = d / "prompt_snapshot" / "prompts.py"
    if snap_p.is_file():
        sha = ddv.hashlib.sha256(snap_p.read_bytes()).hexdigest()
        prompt_sha = sha
        prompt_status = "snapshot" if prompt_status == "none" else prompt_status
        prompt_note = "снапшот промпта в каталоге run (prompt_snapshot/)"
    if tag:
        ref_p = PROMPT_VERSIONS_DIR / tag / "prompts.py"
        if ref_p.is_file():
            ref_sha = ddv.hashlib.sha256(ref_p.read_bytes()).hexdigest()
            if prompt_status == "none":
                prompt_status = "tagged"
                prompt_note = (
                    f"тег «{tag}»; референсный снапшот "
                    f"prompt_versions/{tag}/prompts.py (sha {ref_sha[:10]}…) "
                    "существует, но его тождество файлу, использовавшемуся "
                    "в run, НЕ проверено (снапшота в каталоге run нет)")
        else:
            prompt_status = "tagged"
            prompt_note = (f"тег «{tag}», но снапшота "
                           f"prompt_versions/{tag}/prompts.py нет — "
                           "неполнота метаданных")

    try:
        result_sha = ddv.hashlib.sha256(rp.read_bytes()).hexdigest()
    except OSError:
        result_sha = None
    xlsx_p = rp.with_name("result.xlsx")
    return {
        "id": vid,
        "date": meta.get("date") or "",
        "store": meta.get("store") or "",
        "store31": meta.get("store31") or "",
        "generated_at": meta.get("generated_at") or "",
        "mode": mode,
        "source_run": source_run,
        "prompt_tag": tag,
        "prompt_version": tag,
        "prompt_sha256": prompt_sha,
        "prompt_ref_sha256": ref_sha,
        "prompt_status": prompt_status,
        "prompt_note": prompt_note,
        "result_sha256": result_sha,
        "result_xlsx": xlsx_p.is_file(),
        "source_file": meta.get("source_file") or "",
        "source_json_sha256": meta.get("sha256") or None,
        "n_dialogs": len(dialogs),
        "n_sales": sum(1 for x in dialogs if x.get("is_sale")),
        "llm_model": meta.get("llm_model") or "",
        "params": params,
    }


def list_versions() -> list[dict]:
    """Все версии из OUTPUT_DIR (только с валидным result.json), V1..Vn —
    в порядке generated_at. Подписи и описания выводятся из метаданных."""
    raw = []
    if OUTPUT_DIR.is_dir():
        for p in sorted(OUTPUT_DIR.iterdir()):
            if not p.is_dir():
                continue
            e = _version_entry(p.name)
            if e is not None:
                raw.append(e)
    raw.sort(key=lambda e: (e["date"], e["generated_at"], e["id"]))
    out = []
    for i, e in enumerate(raw, start=1):
        e = dict(e)
        e["vnum"] = f"V{i}"
        # Префикс «дата · магазин» в подписи: каждый run = одна дата +
        # один магазин; без него версии разных дат неразличимы в
        # селекторе главного экрана (магазин — store31, правило
        # truncation 31 символа)
        dd_mm = (e["date"] or "")[5:].split("-")
        dshort = (f"{dd_mm[1]}.{dd_mm[0]}"
                  if e["date"] and len(dd_mm) == 2 else (e["date"] or "—"))
        prefix = (f"{e['vnum']} · {dshort} · "
                  f"{e.get('store31') or e.get('store') or '—'}")
        if e["mode"] == "splice+reclassify":
            short = (f"сплит D08 (splice сегментации) · "
                     f"промпт {e['prompt_tag'] or '—'}")
            e["label"] = (f"{prefix} · {short} "
                          f"(база: {e['source_run']})")
        elif e["mode"] == "reclassify-only":
            short = f"переклассификация · промпт {e['prompt_tag'] or '—'}"
            e["label"] = (f"{prefix} · {short} "
                          f"(сегменты: {e['source_run']})")
        else:
            short = "полный пайплайн (сегментация+resplit+merge+rescan)"
            e["label"] = f"{prefix} · {short}"
        e["description"] = e.get("prompt_note")
        out.append(e)
    return out


_CTX_CACHE: dict[str, DayContext] = {}
_CTX_LOCK = threading.Lock()


def get_context(vid: str) -> DayContext:
    """DayContext версии (кеш; строится лениво, read-only). KeyError —
    неизвестная/несуществующая версия."""
    with _CTX_LOCK:
        ctx = _CTX_CACHE.get(vid)
        if ctx is not None:
            return ctx
    entry = _version_entry(vid)
    if entry is None:
        raise KeyError(vid)
    rp = OUTPUT_DIR / vid / "result.json"
    daily_rel = entry["source_file"]
    if not daily_rel:
        raise KeyError(f"{vid}: meta.source_file отсутствует")
    daily_path = (REPO_ROOT / daily_rel).resolve()
    ctx = DayContext(rp, daily_path)
    with _CTX_LOCK:
        _CTX_CACHE[vid] = ctx
    return ctx


def default_vid() -> str:
    """id текущей (по умолчанию) версии — каталог DEFAULT_RESULT."""
    return Path(DEFAULT_RESULT).parent.name


def _evict_contexts(vids: list[str]) -> None:
    """Убрать DayContext'ы из кеша (освобождение памяти).

    Скачивание «все дни» (?all=1) проходит все даты × все магазины:
    копировать все контексты в постоянный кеш нельзя (mem_limit 8G —
    2026-12-25 OOM-килл ~8.3G при ~160 контекстах). Контексты read-only
    и перестраиваются лениво: следующий get_context(vid) перечитает
    файлы (та же семантика, что после рестарта контейнера)."""
    with _CTX_LOCK:
        for v in vids:
            _CTX_CACHE.pop(v, None)


# ---------------------------------------------------------------------------
# Дата-вью (главный экран): дата первична. Все обработанные даты из реестра;
# по каждой дате — все магазины; на (дата, магазин) — КАНОНИЧЕСКАЯ версия
# (последний run по generated_at). Строка отчёта несёт _version — аудио/
# diar/комментарии/ручные диалоги запрашиваются строго в контексте СВОЕЙ
# версии строки. Явная ?version= — прежний контракт одной версии.
# ---------------------------------------------------------------------------
def versions_for_date(date_str: str) -> list[str]:
    """Все версии (запуски) для даты, в порядке list_versions()."""
    return [e["id"] for e in list_versions() if e["date"] == date_str]


def canonical_versions_for_date(date_str: str) -> dict[str, str]:
    """Каноническая версия на магазин для даты: {store: vid}.

    Последняя по generated_at (при равенстве — по id). Дата-вью использует
    только канонические версии — по одной на магазин: без дублей строк из
    разных промпт-версий одного дня (исторические reclassify/splice-запуски
    остаются доступны явным ?version= и на /compare)."""
    best: dict[str, tuple[str, str]] = {}
    for e in list_versions():
        if e["date"] != date_str or not e["store"]:
            continue
        cand = (e["generated_at"] or "", e["id"])
        cur = best.get(e["store"])
        if cur is None or cand > cur:
            best[e["store"]] = cand
    return {store: vid for store, (_gen, vid) in best.items()}


# ---------------------------------------------------------------------------
# Скачиваемые XLSX-отчёты 8026. КЛЮЧЕВОЕ СВОЙСТВО (2026-12-25): скачивается
# ТО, ЧТО ВИДИТ UI — строки берутся из report_dialogs() (result.json +
# ручные диалоги стенда) теми же колонками/порядком/номерами, что
# рендерит index.html: «other»-строки скрыты, но их порядковые номера
# сохраняются (без перенумерации), ручные диалоги — включены.
# Раньше ?date= отдавал склейку result.xlsx пайплайна (другие колонки,
# без ручных диалогов, с «other») — скачиваемое не совпадало с отображением.
#
# ДОПОЛНЕНИЕ (2026-12-27, фикс «диалога D08 нет в отчете»): НОМЕРА строк —
# нумерация В РАМКАХ МАГАЗИНА (1..N по полному списку магазина; скрытые
# не-ручные dialog_type='other' сохраняют свои номера — без перенумерации),
# ровно та, что UI показывает при выбранном магазине. Ранее в листах
# ?date= (лист на магазин) и ?all=1 (лист на дату) была ГЛОБАЛЬНАЯ
# нумерация даты (как UI store=all): один и тот же диалог в UI (D08) и в
# листе (№84) имел РАЗНЫЕ номера — пользователь видел «диалог отсутствует»,
# хотя строка на самом деле в отчёте присутствовала. Аудит 2026-12-22
# (19 магазинов) подтвердил: потерянных строк нет, расхождение только в
# номерах. Теперь один диалог ВСЕГДА имеет один номер во всех XLSX-артефактах
# (дата/магазин/все дни) и совпадает с UI-номером при выбранном магазине.
# ---------------------------------------------------------------------------

XLSX_HEADER = ["Магазин", "Консультант", "Клиент", "Начало", "Конец",
               "Длительность", "Цель визита", "Результат", "Комментарий",
               "Аудио"]

# те же лейблы, что getDialogTypeLabel() в index.html
DIALOG_TYPE_RU = {"help": "Помощь", "service": "Сервис",
                  "complaint": "Рекламация", "buy": "Покупка",
                  "other": "Другое", "unknown": "Неизвестно"}


def _fmt_duration(sec) -> str:
    """Как formatDuration() в index.html: MM:SS."""
    try:
        s = max(0, int(sec or 0))
    except (TypeError, ValueError):
        s = 0
    return f"{s // 60:02d}:{s % 60:02d}"


def ui_display_rows(pairs: list[tuple["DayContext", str]]
                    ) -> list[tuple[int, dict, str]]:
    """Строки таблицы ИМЕННО как их рендерит UI (index.html renderTable).

    pairs — [(DayContext, vid строки), ...]. Порядок — (start_time, store_id)
    (как API дата-вью), нумерация i+1 по ПОЛНОМУ списку pairs (как UI:
    скрытые не-ручные dialog_type='other' не перенумеровываются), скрытые
    в выдачу не попадают. Возврат: [(номер, строка report_dialogs, vid)].

    Семантика номера зависит от состава pairs:
      - pairs = ОДИН магазин [(ctx, vid)] → номера 1..N В РАМКАХ магазина —
        ровно как UI при выбранном магазине (этот вариант используется для
        ВСЕХ XLSX-отчётов: ?version=, ?date=&store=, листы ?date=, строки
        магазинов в листе ?all=1);
      - pairs = несколько магазинов → глобальная нумерация даты (как UI
        store=all) — только для отладочных сверок, в XLSX не используется."""
    rows: list[tuple[dict, str]] = []
    for ctx, vid in pairs:
        for d in ctx.report_dialogs():
            rows.append((dict(d), vid))
    rows.sort(key=lambda x: ((x[0].get("start_time") or ""),
                             (x[0].get("store_id") or "")))
    out: list[tuple[int, dict, str]] = []
    for i, (d, vid) in enumerate(rows, start=1):
        if not d.get("is_manual") and d.get("dialog_type") == "other":
            continue
        out.append((i, d, vid))
    return out


def _xlsx_audio_url(host: str, date_str: str, d: dict, vid: str) -> str:
    """GET-ссылка на аудио строки (тот же /audio/download, что предпросмотр
    UI; ?version= — версия СТРОКИ, как data-version в панели UI)."""
    store = d.get("store_id") or ""
    st = f"{date_str}T{d.get('start_time') or '00:00:00'}"
    en = f"{date_str}T{d.get('end_time') or '00:00:00'}"
    q = (f"store={quote(store, safe='')}"
         f"&start_time={quote(st, safe='T')}"
         f"&end_time={quote(en, safe='T')}"
         f"&version={quote(vid, safe='')}")
    return f"http://{host}/audio/download?{q}"


def _xlsx_cells(num: int, d: dict, vid: str, date_str: str,
                comments: dict, host: str) -> list:
    """Колонка-в-колонку с таблицей UI (XLSX_HEADER)."""
    is_manual = bool(d.get("is_manual"))
    store = d.get("store_id") or ""
    seller = (d.get("seller_id") or "").replace("_", " ") or "—"
    if is_manual:
        # UI: «N (Manual) Manual» + бейдж «Ручной»; длительность — 00:00
        client = f"{num} (Manual) Manual — Ручной"
        goal = d.get("dialog_type") or ""
        result = d.get("result") or ""
        dur = _fmt_duration(0)
        ckey = f"{date_str}_{store}_{vid}_manual_{d.get('manual_id')}"
    else:
        client = f"{num} ({str(d.get('client_id') or '').upper()})"
        dt = d.get("dialog_type") or ""
        goal = DIALOG_TYPE_RU.get(dt, dt or "-")
        result = "Покупка" if d.get("is_sale") else "Нет покупки"
        dur = _fmt_duration(d.get("duration_sec") or 0)
        ckey = f"{date_str}_{store}_{vid}_{d.get('client_id')}"
    return [store, seller, client,
            d.get("start_time") or "", d.get("end_time") or "",
            dur, goal, result,
            comments.get(ckey, ""),
            _xlsx_audio_url(host, date_str, d, vid)]


def _xlsx_sheet_name(base: str, used: set[str]) -> str:
    """store31 / дата — имя листа (лимит 31 символ, коллизии — суффикс)."""
    b = "".join("_" if ch in "[]:*?/\\" else ch for ch in base).strip() or "Sheet"
    name, i = b[:31], 2
    while name in used:
        name = f"{b[:28]}_{i}"[:31]
        i += 1
    used.add(name)
    return name


def _content_disposition(fn: str) -> str:
    """Content-Disposition для XLSX. Кириллица в HTTP-заголовке невозможна
    (latin-1, UnicodeEncodeError при ?date=&store=) — ASCII-fallback +
    RFC 5987 filename*=UTF-8''<percent-encoded> (браузеры берут его)."""
    if fn.isascii():
        return f'attachment; filename="{fn}"'
    ascii_fn = "".join(ch if (ch.isascii()
                              and (ch.isalnum() or ch in "-_."))
                       else "_" for ch in fn)
    return (f'attachment; filename="{ascii_fn}"; '
            f"filename*=UTF-8''{quote(fn, safe='')}")


def _write_xlsx(sheets: list[tuple[str, list[list]]]) -> bytes | None:
    """Workbook из листов (имя, строки с заголовком). None — если пусто."""
    import io
    from openpyxl import Workbook
    wb = Workbook()
    wb.remove(wb.active)
    used: set[str] = set()
    for title, rows in sheets:
        ws = wb.create_sheet(title=_xlsx_sheet_name(title, used))
        for r in rows:
            ws.append(list(r))
    if not wb.sheetnames:
        return None
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _canonical_pairs(date_str: str,
                     store_q: str | None = None) -> list[tuple["DayContext", str]]:
    """Канонические версии даты [(ctx, vid), ...] (store_q — фильтр)."""
    canon = canonical_versions_for_date(date_str)
    if store_q:
        if store_q not in canon:
            return []
        canon = {store_q: canon[store_q]}
    pairs: list[tuple[DayContext, str]] = []
    for store, vid in sorted(canon.items()):
        try:
            pairs.append((get_context(vid), vid))
        except (KeyError, StartupError):
            continue
    return pairs


def version_report_xlsx(vid: str, host: str) -> bytes | None:
    """XLSX одной версии (?version= и без параметров) — лист «report»,
    те же строки/номера/колонки, что UI в ?version= режиме."""
    ctx = get_context(vid)  # KeyError — неизвестная версия
    rows = ui_display_rows([(ctx, vid)])
    comments = _load_comments_store()["by_version"]
    sheet = [list(XLSX_HEADER)]
    for num, d, v in rows:
        sheet.append(_xlsx_cells(num, d, v, ctx.date, comments, host))
    return _write_xlsx([("report", sheet)])


def date_report_xlsx(date_str: str, store_q: str | None, host: str) -> bytes | None:
    """XLSX даты (дата-вью). ?date=&store= — один лист (store31); ?date= —
    лист на магазин (store31). Нумерация В РАМКАХ КАЖДОГО МАГАЗИНА 1..N
    (2026-12-27: как UI при выбранном магазине; раньше в листах ?date= была
    глобальная нумерация даты — «диалога D08 нет в отчете», хотя строка
    была в листе под глобальным номером). None — нет отчётов."""
    pairs = _canonical_pairs(date_str, store_q)
    if not pairs:
        return None
    comments = _load_comments_store()["by_version"]
    try:
        if store_q:
            rows = ui_display_rows(pairs)
            sheet = [list(XLSX_HEADER)]
            for num, d, v in rows:
                sheet.append(_xlsx_cells(num, d, v, date_str, comments, host))
            return _write_xlsx([(store_q, sheet)])
        by_store: dict[str, list[list]] = {ctx.store: [list(XLSX_HEADER)]
                                           for ctx, _ in pairs}
        for ctx, vid in pairs:
            # нумерация 1..N в рамках магазина (UI при выбранном магазине)
            for num, d, v in ui_display_rows([(ctx, vid)]):
                s = d.get("store_id") or ctx.store
                by_store.setdefault(s, [list(XLSX_HEADER)]).append(
                    _xlsx_cells(num, d, v, date_str, comments, host))
        return _write_xlsx([(s, by_store[s]) for s in sorted(by_store)])
    finally:
        # Память: контексты read-only и перестраиваются лениво — освобождаем
        # после отчёта (иначе последовательные скачивания дат копятся в кеше
        # и убивают контейнер по mem_limit — см. _evict_contexts).
        _evict_contexts([vid for _ctx, vid in pairs])


def all_days_report_xlsx(host: str) -> bytes | None:
    """XLSX целиком за ВСЕ обработанные даты (?all=1): лист на дату
    (имя = YYYY-MM-DD), строки — канонические версии всех магазинов даты
    (тот же порядок, что дата-вью UI; НОМЕРА — в рамках каждого магазина
    1..N, как UI при выбранном магазине — 2026-12-27). None — нет дат."""
    dates = sorted({e["date"] for e in list_versions() if e["date"]})
    comments = _load_comments_store()["by_version"]
    sheets: list[tuple[str, list[list]]] = []
    for date_str in dates:
        pairs = _canonical_pairs(date_str)
        if not pairs:
            continue
        # номера — в рамках каждого магазина; порядок листа — как дата-вью
        # UI store=all: (start_time, store_id)
        per_store: list[tuple[int, dict, str]] = []
        for ctx, vid in pairs:
            for num, d, v in ui_display_rows([(ctx, vid)]):
                per_store.append((num, d, v))
        per_store.sort(key=lambda x: ((x[1].get("start_time") or ""),
                                      (x[1].get("store_id") or "")))
        sheet = [list(XLSX_HEADER)]
        for num, d, v in per_store:
            sheet.append(_xlsx_cells(num, d, v, date_str, comments, host))
        sheets.append((date_str, sheet))
        # Память: дата обработана — её контексты освобождаем (см.
        # _evict_contexts), иначе кеш копится на все даты × магазины.
        _evict_contexts([vid for _ctx, vid in pairs])
    return _write_xlsx(sheets)


# ---------------------------------------------------------------------------
# Сопоставление диалогов двух версий (read-only, без пересчёта)
# ---------------------------------------------------------------------------
def _dialog_view(ctx: DayContext, d: dict, seq: int) -> dict:
    """Компактная карта диалога одной версии для /api/compare.

    порядковый номер (seq) = позиция в отсортированном по времени списке
    (как на стенде); внутренний ID — d["id"] (d04, d08, …) — отдельным
    полем, нигде не заменяет seq.
    """
    p = ctx.dialogs.get(d.get("id") or "") or {}
    return {
        "client_id": d.get("id"),
        "seq": seq,
        "start": d.get("start_at"),
        "end": d.get("end_at"),
        "start_ms": d.get("start_ms"),
        "end_ms": d.get("end_ms"),
        # длительность — из result.json (duration_s); p-карта стенда
        # её не хранит
        "duration_sec": d.get("duration_s"),
        "role": d.get("role"),
        "mission": d.get("mission"),
        "dialog_type": d.get("dialog_type"),
        "is_sale": bool(d.get("is_sale")),
        "loss_reason": d.get("loss_reason"),
        "class_confidence": d.get("class_confidence"),
        "class_reason": d.get("class_reason") or d.get("reason") or "",
        "speakers": d.get("speakers") or {},
        "utterance_range": d.get("utterance_range"),
        "session_ids": p.get("vad_sids") or d.get("sessions") or [],
        "source": d.get("source"),
        "text_len": d.get("text_len"),
    }


def _range_of(d: dict):
    """Интеграл диалога для сопоставления: (метод, t0, t1).

    Приоритет: 1) индексы реплик (utterance_range) — стабильны, пока
    ASR/диаризация (исходный daily-JSON) не менялась; 2) wall-время
    (start_ms/end_ms) — работает и после пересегментации; 3) None.
    """
    ur = d.get("utterance_range")
    if isinstance(ur, (list, tuple)) and len(ur) == 2 and \
            all(isinstance(x, (int, float)) for x in ur):
        return ("utterance", float(ur[0]), float(ur[1]))
    if isinstance(d.get("start_ms"), (int, float)) and \
            isinstance(d.get("end_ms"), (int, float)):
        return ("wall", float(d["start_ms"]), float(d["end_ms"]))
    return None


def _ranges_intersect(ri, rj) -> bool:
    if ri is None or rj is None:
        return False
    # разные шкалы (utterance vs wall) — не пересекаем: считаем
    # несопоставимым, а не совпавшим (не подменяем отсутствующие)
    if ri[0] != rj[0]:
        return False
    return ri[1] <= rj[2] and rj[1] <= ri[2]


def _overlap_ratio(ri, rj) -> float:
    """|∩| / |∪| по шкале ri (0..1)."""
    if ri is None or rj is None or ri[0] != rj[0]:
        return 0.0
    i0, i1 = max(ri[1], rj[1]), min(ri[2], rj[2])
    inter = max(0.0, i1 - i0)
    uni0, uni1 = min(ri[1], rj[1]), max(ri[2], rj[2])
    union = max(uni1 - uni0, 1e-9)
    return inter / union


def compare_versions(vid_a: str, vid_b: str) -> dict:
    """Сопоставление диалогов версий A и B.

    Приоритет признаков: стабильный идентификатор (индексы реплик) →
    временные границы → (совместимо с обоими: пересечение интервалов).
    Связные компоненты двудольного графа пересечений:
    paired (1:1), split (1→N), merged (N→1), resegmented (N→M),
    only_a / only_b. Ровно такой же порядок группировки — по времени.
    """
    ctx_a, ctx_b = get_context(vid_a), get_context(vid_b)
    da = ctx_a.result.get("dialogs") or []
    db = ctx_b.result.get("dialogs") or []

    # порядковые номера — как на стенде: отсортировано по start_time
    order_a = {d["id"]: i for i, d in enumerate(
        sorted(da, key=lambda x: (x.get("start_at") or "")), start=1)}
    order_b = {d["id"]: i for i, d in enumerate(
        sorted(db, key=lambda x: (x.get("start_at") or "")), start=1)}
    ra = {d["id"]: _range_of(d) for d in da}
    rb = {d["id"]: _range_of(d) for d in db}

    # двустороннее смежное (A↔B) — иначе BFS не соберёт компоненту
    # merged (N A → 1 B) и один B-диалог попадёт в две группы
    adj = {d["id"]: set() for d in da}
    for d in db:
        adj.setdefault(d["id"], set())
    for da_ in da:
        for db_ in db:
            if _ranges_intersect(ra[da_["id"]], rb[db_["id"]]):
                adj[da_["id"]].add(db_["id"])
                adj[db_["id"]].add(da_["id"])

    seen: set[str] = set()
    groups: list[dict] = []
    for da_ in sorted(da, key=lambda x: (x.get("start_at") or "")):
        aid = da_["id"]
        if aid in seen:
            continue
        comp = set()
        stack = [aid]
        while stack:
            x = stack.pop()
            if x in comp:
                continue
            comp.add(x)
            for y in adj.get(x, ()):  # type: ignore[arg-type]
                if y not in comp:
                    stack.append(y)
        seen |= comp
        members_a = [d for d in da if d["id"] in comp]
        members_b = [d for d in db if d["id"] in comp]
        na, nb = len(members_a), len(members_b)
        if nb == 0:
            gtype = "only_a"
        elif na == 1 and nb == 1:
            gtype = "paired"
        elif na == 1 and nb > 1:
            gtype = "split"
        elif na > 1 and nb == 1:
            gtype = "merged"
        else:
            gtype = "resegmented"
        grp: dict = {
            "type": gtype,
            "a": [_dialog_view(ctx_a, d, order_a[d["id"]]) for d in members_a],
            "b": [_dialog_view(ctx_b, d, order_b[d["id"]]) for d in members_b],
        }
        if gtype == "paired":
            va = grp["a"][0]
            vb = grp["b"][0]
            ra_, rb_ = ra[aid], rb[members_b[0]["id"]]
            grp["match"] = {
                "method": ra_[0] if ra_ else "none",
                "overlap": round(_overlap_ratio(ra_, rb_), 4),
                "identical_range": bool(ra_ and rb_ and
                                        ra_[1:] == rb_[1:]),
            }
            grp["changes"] = _paired_changes(va, vb)
        elif gtype in ("split", "merged", "resegmented"):
            # покрытие: доля объёма «исходной» стороны (одной стороны,
            # которая одна), покрытая частями другой стороны
            if na == 1:
                rsrc, dst_ids, dst_map = (ra[members_a[0]["id"]],
                                          [d["id"] for d in members_b], rb)
            else:
                rsrc, dst_ids, dst_map = (rb[members_b[0]["id"]],
                                          [d["id"] for d in members_a], ra)
            cov = 0.0
            if rsrc:
                c0, c1 = rsrc[1], rsrc[2]
                span = 0.0
                for did in dst_ids:
                    rd = dst_map[did]
                    if rd is not None and rd[0] == rsrc[0]:
                        span += max(0.0, min(rd[2], c1) -
                                    max(rd[1], c0))
                cov = span / max(c1 - c0, 1e-9)
            notes = {
                "split": f"один диалог A разделён на {nb} в B",
                "merged": (f"{na} диалогов A объединены в один B"),
                "resegmented": f"пересегментировано: {na} в A ↔ {nb} в B",
            }
            grp["match"] = {
                "method": (rsrc[0] if rsrc else "none"),
                "coverage": round(cov, 4),
                "note": notes[gtype],
            }
        else:  # only_a
            grp["match"] = None
        groups.append(grp)

    # несопоставленные диалоги B
    matched_b = {d for g in groups for d in
                 (x["client_id"] for x in g["b"])}
    for d in sorted(db, key=lambda x: (x.get("start_at") or "")):
        if d["id"] not in matched_b:
            groups.append({
                "type": "only_b",
                "a": [],
                "b": [_dialog_view(ctx_b, d, order_b[d["id"]])],
            })
    groups.sort(key=lambda g: min(
        [x["start_ms"] for x in (g["a"] or g["b"]) if x.get("start_ms")],
        default=0))

    stats = {t: sum(1 for g in groups if g["type"] == t)
             for t in ("paired", "split", "merged", "resegmented",
                       "only_a", "only_b")}
    return {
        "a": _version_brief(vid_a, da),
        "b": _version_brief(vid_b, db),
        "groups": groups,
        "stats": stats,
        "same_source": bool(ctx_a.daily_sha == ctx_b.daily_sha),
    }


def _version_brief(vid: str, dialogs: list) -> dict:
    e = _version_entry(vid) or {}
    return {
        "version": vid,
        "vnum": e.get("vnum"),
        "label": e.get("label"),
        "date": e.get("date"),
        "store": e.get("store"),
        "prompt_tag": e.get("prompt_tag"),
        "prompt_sha256": e.get("prompt_sha256"),
        "prompt_status": e.get("prompt_status"),
        "result_sha256": e.get("result_sha256"),
        "n_dialogs": len(dialogs),
    }


def _paired_changes(va: dict, vb: dict) -> dict:
    """Поле за полем: что изменилось у сопоставленной пары (1:1)."""
    fields = ("start", "end", "duration_sec", "role", "mission",
              "dialog_type", "is_sale", "class_confidence",
              "class_reason", "loss_reason", "source",
              "utterance_range")
    out = {}
    for f in fields:
        a, b = va.get(f), vb.get(f)
        out[f] = {"a": a, "b": b, "changed": a != b}
    sa, sb = va.get("speakers") or {}, vb.get("speakers") or {}
    keys = sorted(set(sa) | set(sb))
    spk = {k: {"a": sa.get(k), "b": sb.get(k),
               "changed": (round(sa.get(k) or 0, 4) !=
                           round(sb.get(k) or 0, 4))} for k in keys}
    out["speakers"] = {"changed": any(v["changed"] for v in spk.values()),
                       "by_speaker": spk}
    return out


# ---------------------------------------------------------------------------
# HTTP
# ---------------------------------------------------------------------------
class Handler(BaseHTTPRequestHandler):
    server_version = "oad-viewer/2.0"

    def log_message(self, fmt, *args):  # тишина в stdout (как dd_viewer)
        pass

    def _canonical_ctx_for(self, date_q: str, store_q: str) -> DayContext | None:
        """Дата-вью: контекст канонической версии (дата, магазин) из
        реестра; магазин — с учётом truncation до 31 символа. None — нет."""
        canon = canonical_versions_for_date(date_q)
        if not canon:
            return None
        pick = None
        for cstore in canon:
            if (cstore == store_q
                    or cstore[:31] == store_q[:31]):
                pick = canon[cstore]
                break
        if pick is None:
            return None
        try:
            return get_context(pick)
        except (KeyError, StartupError):
            return None

    def _norm_path(self) -> str:
        """self.path как str: percent-encoded — не трогаем (parse_qs
        расшифрует); сырой UTF-8 (curl) — передекодируем latin-1 -> utf-8."""
        if any(ord(c) > 127 for c in self.path):
            try:
                self.path = self.path.encode("latin-1").decode("utf-8")
            except (UnicodeEncodeError, UnicodeDecodeError):
                pass
        return self.path

    def _send(self, code: int, body: bytes,
              ctype: str = "application/json; charset=utf-8",
              headers: dict | None = None) -> None:
        try:
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            for k, v in (headers or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _json(self, code: int, obj) -> None:
        self._send(code, json.dumps(obj, ensure_ascii=False).encode())

    def _detail(self, code: int, detail: str) -> None:
        # формат ошибки как у FastAPI (frontend читает только status)
        self._json(code, {"detail": detail})

    def _body_json(self) -> dict | None:
        try:
            n = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            n = 0
        if n <= 0:
            return None
        try:
            return json.loads(self.rfile.read(n).decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            return None

    @staticmethod
    def _audio_integrity_headers(wav: bytes, expected_sec: float) -> dict:
        """Заголовки целостности — тот же механизм, что у оригинального
        ``download-by-dialog``: измеренная длительность (PCM / sample
        rate, 16k mono s16) против ожидаемой (границы фразы)."""
        measured_sec = max(0, (len(wav) - 44) / 32 / 1000)  # 32 байта/мс
        ok = abs(measured_sec - expected_sec) <= 0.002
        return {
            "X-Audio-Duration-Seconds": f"{measured_sec:.3f}",
            "X-Audio-Expected-Duration-Seconds": f"{expected_sec:.3f}",
            "X-Audio-Integrity": "OK" if ok else
                f"MISMATCH:measured={measured_sec:.3f},"
                f"expected={expected_sec:.3f}",
        }

    # ---------- GET ----------
    def _dispatch(self) -> None:
        srv = self.server  # type: ignore[attr-defined]
        self._norm_path()
        u = urlsplit(self.path)
        qs = {k: v[0] for k, v in parse_qs(u.query).items()}
        ctx: DayContext = srv.ctx  # type: ignore[attr-defined]
        # OAWD compare: необязательный ?version=<id версии> — контекст
        # указанной версии (read-only, из кеша, без пересчёта/перезапуска
        # обработки). Без параметра — версия по умолчанию (srv.ctx).
        vq = qs.get("version")
        if vq:
            try:
                ctx = get_context(vq)
            except KeyError:
                self._detail(404, f"Версия не найдена: {vq}")
                return
            except StartupError as e:
                self._detail(500, f"Версия {vq} не загрузилась: {e}")
                return

        # --- страница / статика -----------------------------------------
        if u.path in ("/", "/audio"):
            body = (VIEWER_DIR / "static" / "index.html").read_bytes()
            # no-cache: страница меняется с каждым исправлением стенда —
            # браузер обязан брать свежий JS (иначе «исправление не видно»)
            self._send(200, body, "text/html; charset=utf-8",
                       {"Cache-Control": "no-cache"})
            return
        if u.path == "/favicon.ico":
            p = STATS_DIR / "favicon.ico"
            if p.is_file():
                self._send(200, p.read_bytes(), "image/x-icon",
                           {"Cache-Control": "no-cache"})
            else:
                self._send(404, b"")
            return
        if u.path == "/logo":
            p = STATS_DIR / "batareyka.jpg"
            if p.is_file():
                self._send(200, p.read_bytes(), "image/jpeg",
                           {"Cache-Control": "no-cache"})
            else:
                self._send(404, b"")
            return
        if u.path == "/health":
            self._json(200, {"ok": True,
                             "service": "offline_analysis_with_diarization.viewer"})
            return
        # --- OAWD compare: страница сравнения версий -----------------------
        if u.path == "/compare":
            cp = VIEWER_DIR / "static" / "compare.html"
            if cp.is_file():
                self._send(200, cp.read_bytes(), "text/html; charset=utf-8")
            else:
                self._send(404, b"")
            return
        # --- OAWD compare: реестр версий (read-only, без пересчёта) --------
        if u.path == "/api/versions":
            versions = list_versions()
            self._json(200, {"versions": versions,
                             "default": default_vid(),
                             "output_dir": str(OUTPUT_DIR)})
            return
        if u.path.startswith("/api/versions/"):
            rest = u.path[len("/api/versions/"):]
            if rest.endswith("/day"):
                vid = rest[:-len("/day")]
            elif rest.endswith("/rows"):
                vid = rest[:-len("/rows")]
            else:
                self._json(404, {"ok": False, "error": "not found"})
                return
            try:
                vctx = get_context(vid)
            except KeyError:
                self._detail(404, f"Версия не найдена: {vid}")
                return
            except StartupError as e:
                self._detail(500, f"Версия {vid} не загрузилась: {e}")
                return
            if rest.endswith("/day"):
                payload = vctx.day_payload()
                payload["version"] = vid
                self._json(200, payload)
            else:
                store_filter = qs.get("store_filter") or qs.get("store")
                dialogs = vctx.report_dialogs(store_filter)
                self._json(200, {
                    "date": vctx.date,
                    "dialogs": dialogs,
                    "stores": [vctx.store],
                    "clients": sorted({d["client_id"] for d in dialogs}),
                    "version": vid,
                })
            return
        # --- OAWD compare: сопоставление двух версий (read-only) ----------
        if u.path == "/api/compare":
            va, vb = qs.get("a"), qs.get("b")
            if not va or not vb:
                self._json(400, {"ok": False,
                                 "error": "нужны ?a=<версия>&b=<версия>"})
                return
            try:
                data = compare_versions(va, vb)
            except KeyError:
                self._detail(404, f"Версия не найдена: {va or vb}")
                return
            except StartupError as e:
                self._detail(500, f"Версия не загрузилась: {e}")
                return
            self._json(200, data)
            return
        # OAWD: скачивание отчёта на главном адресе стенда (не удалено и
        # не скрыто заменой страницы на копию /audio); ?version= — версия
        if u.path in ("/report.xlsx", "/api/report"):
            # ВСЕ ветки — из тех же строк, что рендерит UI (report_dialogs):
            #   ?all=1            — целиком за все даты (лист на дату)
            #   ?version=<v>      — версия v (лист «report»)
            #   ?date=<d>&store=  — каноническая версия (дата, магазин)
            #   ?date=<d>         — склейка всех канонических версий даты
            #                       (лист на магазин, глобальная нумерация)
            #   без параметров    — версия по умолчанию (ctx)
            xlsx_ct = ("application/vnd.openxmlformats-officedocument"
                       ".spreadsheetml.sheet")
            vid = qs.get("version")
            date_q = qs.get("date")
            store_q = qs.get("store")
            all_q = (qs.get("all") or "").lower() not in ("", "0", "false")
            host = self.headers.get("Host") or "localhost:8026"
            if date_q:
                try:
                    datetime.strptime(date_q, "%Y-%m-%d")
                except ValueError:
                    self._detail(400, "Invalid date format. Use YYYY-MM-DD")
                    return
            try:
                if all_q:
                    body, fn = (all_days_report_xlsx(host),
                                "report_all_days.xlsx")
                elif vid:
                    body = version_report_xlsx(vid, host)
                    fn = f"report_{vid}.xlsx"
                elif date_q:
                    body = date_report_xlsx(date_q, store_q, host)
                    fn = (f"report_{date_q.replace('-', '')}"
                          + (f"_{store_q}" if store_q else "") + ".xlsx")
                else:
                    body = version_report_xlsx(default_vid(), host)
                    fn = f"report_{default_vid()}.xlsx"
            except KeyError:
                self._detail(404, f"Версия не найдена: {vid}")
                return
            except StartupError as e:
                self._detail(500, f"Версия не загрузилась: {e}")
                return
            if body is None:
                self._detail(
                    404, f"No report found"
                    + (f" for date {date_q}" if date_q else ""))
                return
            self._send(200, body, xlsx_ct,
                       {"Content-Disposition": _content_disposition(fn),
                        "Cache-Control": "no-store"})
            return

        # --- контракт /audio (дата-вью + явная версия) -------------------
        # Без ?version= — дата-вью: все обработанные даты из реестра, все
        # магазины даты, каноническая версия на (дата, магазин). С
        # ?version= — прежний контракт одной версии (EMBED /compare).
        if u.path == "/api/reports/dates":
            if vq:
                self._json(200, {"dates": [ctx.date]})
            else:
                dates = sorted({e["date"] for e in list_versions()
                                if e["date"]})
                self._json(200, {"dates": dates})
            return
        if u.path == "/api/stores":
            date_q = qs.get("date")
            if vq:
                self._json(200, {"stores": [ctx.store]})
            elif date_q:
                stores = sorted({e["store"] for e in list_versions()
                                 if e["date"] == date_q and e["store"]})
                self._json(200, {"stores": stores})
            else:
                self._json(200, {"stores": [ctx.store]})
            return
        if u.path.startswith("/api/reports/") and u.path.endswith("/data"):
            date_str = u.path[len("/api/reports/"):-len("/data")]
            try:
                datetime.strptime(date_str, "%Y-%m-%d")
            except ValueError:
                self._detail(400, "Invalid date format. Use YYYY-MM-DD")
                return
            store_filter = qs.get("store_filter") or qs.get("store")
            if vq:
                # явная версия — исходный контракт (одна дата + магазин)
                if date_str != ctx.date:
                    self._detail(404, f"No report found for date {date_str}")
                    return
                dialogs = ctx.report_dialogs(store_filter)
                self._json(200, {
                    "date": date_str,
                    "dialogs": dialogs,
                    "stores": [ctx.store],
                    "clients": sorted({d["client_id"] for d in dialogs}),
                    "store_versions": {ctx.store: ctx.vid},
                    "seller_identity": ctx.identity_status(),
                })
                return
            # дата-вью: все магазины даты — каноническая версия на магазин
            # (последний run); каждая строка помечена _version (аудио/diar/
            # комментарии/ручные диалоги — строго в контексте версии строки)
            canon = canonical_versions_for_date(date_str)
            if not canon:
                self._detail(404, f"No report found for date {date_str}")
                return
            dialogs = []
            for store, vid in sorted(canon.items()):
                try:
                    vctx = get_context(vid)
                except KeyError:
                    continue
                except StartupError as e:
                    log.warning("oad_viewer: каноническая версия %s "
                                "(%s) не загрузилась: %s", vid, store, e)
                    continue
                for d in vctx.report_dialogs(store_filter):
                    dd = dict(d)
                    dd["_version"] = vid
                    dialogs.append(dd)
            dialogs.sort(key=lambda x: (x.get("start_time") or "",
                                        x.get("store_id") or ""))
            self._json(200, {
                "date": date_str,
                "dialogs": dialogs,
                "stores": sorted(canon.keys()),
                "clients": sorted({d["client_id"] for d in dialogs}),
                "store_versions": canon,
            })
            return
        if u.path == "/api/audio/boundaries":
            if not vq:
                # дата-вью без явной версии: каноническая версия
                # (дата, магазин) из реестра
                date_q, store_q = qs.get("date"), qs.get("store")
                if date_q and store_q and date_q != ctx.date:
                    cctx = self._canonical_ctx_for(date_q, store_q)
                    if cctx is not None:
                        ctx = cctx
            if qs.get("date") not in (None, ctx.date):
                self._json(200, {"has_audio": False, "min_seconds": None,
                                 "max_seconds": None, "sessions": []})
                return
            self._json(200, ctx.boundaries())
            return
        if u.path == "/audio/download":
            # предпросмотр модалки: store + ISO-время
            store = qs.get("store") or ""
            st_iso, en_iso = qs.get("start_time") or "", qs.get("end_time") or ""
            try:
                st = datetime.fromisoformat(st_iso)
                en = datetime.fromisoformat(en_iso)
            except ValueError:
                self._detail(422, "Некорректный формат времени")
                return
            if not vq and store and st.date().isoformat() != ctx.date:
                # дата-вью без явной версии: каноническая версия
                # (дата, магазин) из реестра
                cctx = self._canonical_ctx_for(st.date().isoformat(), store)
                if cctx is not None:
                    ctx = cctx
            if st.date().isoformat() != ctx.date:
                self._detail(404, f"No report found for date {st.date().isoformat()}")
                return
            if st >= en:
                self._detail(400, "start_time must be before end_time")
                return
            w0 = ctx.day_start_ms + (st.hour * 3600 + st.minute * 60 + st.second) * 1000
            w1 = ctx.day_start_ms + (en.hour * 3600 + en.minute * 60 + en.second) * 1000
            # точная обрезка к границам интервала (без VAD-окон до/после)
            wav = ctx.build_dialog_wav(
                wall0_ms=w0, wall1_ms=w1,
                trim_start_hms=st.strftime("%H:%M:%S"),
                trim_end_hms=en.strftime("%H:%M:%S"))
            if wav is None:
                self._detail(404, "No audio sessions found")
                return
            # ожидаемая = длина ОБРЕЗАННОГО фрагмента (wall-разница может
            # отличаться на 1-2 с из-за шума меток VAD)
            r = ctx.trimmed_stream_range(
                wall0_ms=w0, wall1_ms=w1,
                trim_start_hms=st.strftime("%H:%M:%S"),
                trim_end_hms=en.strftime("%H:%M:%S"))
            headers = self._audio_integrity_headers(
                wav, ((r[1] - r[0]) / 1000) if r else (w1 - w0) / 1000)
            safe_store = "".join(c if ord(c) < 128 else "_" for c in store)
            fn = (f"audio_{ctx.date.replace('-', '')}_{safe_store}_"
                  f"{st.strftime('%H-%M-%S')}_to_{en.strftime('%H-%M-%S')}.wav")
            self._send(200, wav, "audio/wav",
                       {"Content-Disposition": f'inline; filename="{fn}"',
                        "Cache-Control": "no-store", **headers})
            return
        if u.path == "/api/diar":
            session_ids = (qs.get("session_ids") or "").split(",")
            session_ids = [s for s in session_ids if s] or None
            if not vq and session_ids:
                # дата-вью без явной версии: каноническая версия по
                # первому session_id (<YYYYMMDD>-<HHMMSS>-<store>-<mic>-<uuid>)
                parts = session_ids[0].split("-")
                if len(parts) >= 3 and len(parts[0]) == 8:
                    dstr = (f"{parts[0][:4]}-{parts[0][4:6]}-"
                            f"{parts[0][6:8]}")
                    if dstr != ctx.date:
                        cctx = self._canonical_ctx_for(dstr, parts[2])
                        if cctx is not None:
                            ctx = cctx
            wall0 = wall1 = None
            if session_ids is None:
                w0s, w1s = qs.get("start"), qs.get("end")
                if not w0s or not w1s:
                    self._json(400, {"ok": False,
                                     "error": "нужны session_ids= или start=/end="})
                    return
                wall0 = ctx.hms_to_wall_ms(w0s)
                wall1 = ctx.hms_to_wall_ms(w1s)
                if wall0 is None or wall1 is None:
                    self._json(400, {"ok": False,
                                     "error": "некорректное время (HH:MM:SS)"})
                    return
            # ОAWD: точная обрезка к границам фразы (те же start=/end=,
            # что у аудио) — локальные времена слов = аудио currentTime
            payload = ctx.diar_payload(
                session_ids, wall0, wall1,
                trim_start_hms=qs.get("start"),
                trim_end_hms=qs.get("end"),
                client_id=qs.get("client_id") or None)
            if payload is None:
                self._json(404, {"ok": False, "error":
                                 "в выбранном интервале нет аудио"})
                return
            self._json(200, payload)
            return
        if u.path == "/api/comments":
            # комментарии СТРОГО по версии: ?version=<v> — только версия v;
            # ?scope=legacy — legacy (без версии, не показывается в версиях);
            # без параметров — объединение всех версий (debug/верификация)
            if qs.get("scope") == "legacy":
                self._json(200, legacy_comments())
                return
            # ?version=<v> — ctx уже контекст версии v (разрешён выше);
            # без version — объединение всех версий (debug/верификация)
            vq = qs.get("version")
            if vq:
                self._json(200, comments_for_version(ctx, vq))
                return
            self._json(200, _load_comments_store()["by_version"])
            return
        if u.path == "/api/manual-dialogs":
            if vq:
                # ручные диалоги СТРОГО версии ctx (разрешена через ?version=)
                dialogs = manual_dialogs_for_version(ctx.vid)
                if qs.get("date"):
                    dialogs = [d for d in dialogs
                               if d.get("date") == qs["date"]]
                if qs.get("store"):
                    dialogs = [d for d in dialogs
                               if d.get("store_id") == qs["store"]]
                self._json(200, {"dialogs": dialogs})
                return
            # дата-вью (без версии): объединение ручных диалогов канонических
            # версий даты; каждая запись помечена _version
            date_q = qs.get("date")
            if not date_q:
                self._json(200, {"dialogs": []})
                return
            out = []
            for vid in canonical_versions_for_date(date_q).values():
                try:
                    vctx = get_context(vid)
                except (KeyError, StartupError):
                    continue
                for d in manual_dialogs_for_version(vid):
                    if d.get("date") != date_q:
                        continue
                    if qs.get("store") and \
                            not vctx.store_matches(d.get("store_id") or "",
                                                   qs["store"]):
                        continue
                    dd = dict(d)
                    dd["_version"] = vid
                    out.append(dd)
            self._json(200, {"dialogs": out})
            return

        # --- legacy (debug/верификация) ----------------------------------
        if u.path == "/api/day":
            self._json(200, ctx.day_payload())
            return
        if u.path.startswith("/api/dialog/"):
            did = u.path.rsplit("/", 1)[-1]
            p = ctx.dialogs.get(did)
            if p is None:
                self._json(404, {"ok": False, "error":
                                 f"диалог не найден: {did}"})
                return
            self._json(200, dict(p, ok=True))
            return
        if u.path == "/api/stream_audio":
            t0s, t1s = qs.get("t0"), qs.get("t1")
            if t0s is None or t1s is None:
                self._json(400, {"ok": False, "error": "нужны t0= и t1="})
                return
            try:
                t0, t1 = int(t0s), int(t1s)
                if t1 <= t0:
                    self._json(400, {"ok": False,
                                     "error": "t1 должен быть больше t0"})
                    return
                if t1 - t0 > ddv.STREAM_WIN_MAX_MS:
                    self._json(400, {"ok": False,
                                     "error": f"окно {t1 - t0} ms > макс "
                                              f"{ddv.STREAM_WIN_MAX_MS} ms"})
                    return
                wav = ddv.build_stream_window(ctx.daily_path, t0, t1)
                self._send(200, wav, "audio/wav",
                           {"Cache-Control": "no-store"})
            except ddv.PieceError as e:
                self._json(502, {"ok": False, "error": str(e),
                                 "hint": "оригинальный аудиообъект (S3 "
                                         "audio-sessions) отсутствует или "
                                         "недоступен; тишина не "
                                         "вставляется, замена на другой "
                                         "источник не выполняется"})
            except (ValueError, json.JSONDecodeError) as e:
                self._json(400, {"ok": False, "error": str(e)[:300]})
            return

        self._json(404, {"ok": False, "error": "not found"})

    def do_GET(self):  # noqa: N802
        try:
            self._dispatch()
        except Exception as e:  # noqa: BLE001
            log.exception("oad_viewer: GET %s", self.path)
            try:
                self._json(500, {"ok": False, "error": str(e)[:300]})
            except Exception:  # noqa: BLE001
                pass

    # ---------- POST / PUT / DELETE --------------------------------------
    def _write(self) -> None:
        srv = self.server  # type: ignore[attr-defined]
        ctx: DayContext = srv.ctx  # type: ignore[attr-defined]
        self._norm_path()
        u = urlsplit(self.path)
        qs = {k: v[0] for k, v in parse_qs(u.query).items()}
        body = self._body_json()

        # OAWD compare: POST /api/audio/download-by-dialog — необязательное
        # "version" (в JSON-теле или ?version=): контекст версии, из которого
        # строится аудио (read-only). Без него — версия по умолчанию.
        if (self.command == "POST"
                and u.path == "/api/audio/download-by-dialog"):
            vq = None
            if isinstance(body, dict):
                vq = body.get("version")
            if not vq:
                vq = parse_qs(u.query).get("version", [None])[0]
            if vq:
                try:
                    ctx = get_context(str(vq))
                except KeyError:
                    self._detail(404, f"Версия не найдена: {vq}")
                    return
                except StartupError as e:
                    self._detail(500, f"Версия {vq} не загрузилась: {e}")
                    return

        if self.command == "POST" and u.path == "/api/audio/download-by-dialog":
            if body is None:
                self._detail(422, "ожидается JSON-тело")
                return
            session_ids = body.get("session_ids")
            if isinstance(session_ids, str):
                session_ids = [s.strip() for s in session_ids.split(",")
                               if s.strip()]
            # OAWD: точные границы фразы (HH:MM:SS) — frontend передаёт их
            # вместе с session_ids (оригинальный frontend уже считает
            # audioData.start/end из строки таблицы, в payload их не было)
            trim_start = str(body.get("start_time") or "").strip() or None
            trim_end = str(body.get("end_time") or "").strip() or None
            expected_sec = 0.0
            if not session_ids:
                w0 = ctx.hms_to_wall_ms(body.get("start_time") or "")
                w1 = ctx.hms_to_wall_ms(body.get("end_time") or "")
                if w0 is None or w1 is None or w1 <= w0:
                    self._detail(422, "нужны session_ids или корректные "
                                      "start_time/end_time (HH:MM:SS)")
                    return
                wav = ctx.build_dialog_wav(
                    wall0_ms=w0, wall1_ms=w1,
                    trim_start_hms=trim_start, trim_end_hms=trim_end)
                expected_sec = (w1 - w0) / 1000
                fn_times = (f"{body.get('start_time')}_{body.get('end_time')}")
            else:
                wav = ctx.build_dialog_wav(
                    session_ids=session_ids,
                    trim_start_hms=trim_start, trim_end_hms=trim_end)
                r = ctx.trimmed_stream_range(
                    session_ids, trim_start_hms=trim_start,
                    trim_end_hms=trim_end)
                expected_sec = ((r[1] - r[0]) / 1000) if r else 0.0
                fn_times = (f"{session_ids[0][:19]}_x{len(session_ids)}"
                            if len(session_ids) > 1
                            else f"{session_ids[0][:19]}")
            if wav is None:
                self._detail(404, "No audio sessions found")
                return
            # ASCII-имя файла: латин-1 в HTTP-заголовках, кириллица — нет
            safe_store = "".join(c if ord(c) < 128 else "_"
                                 for c in ctx.store)
            fn = "".join(c if ord(c) < 128 else "_"
                         for c in (f"audio_{ctx.date.replace('-', '')}_"
                                   f"{safe_store}_{fn_times}.wav"))
            self._send(200, wav, "audio/wav",
                       {"Content-Disposition": f'inline; filename="{fn}"',
                        "Cache-Control": "no-store",
                        **self._audio_integrity_headers(wav, expected_sec)})
            return

        # Комментарии СТРОГО по версиям: версия обязательна, изменяется
        # только версия из version; пустой comment = удаление. Ключ
        # валидируется префиксом версии (date_store_version_client) —
        # запись в чужую версию невозможна.
        if (self.command in ("POST", "DELETE")
                and u.path == "/api/comments"):
            ckey = None
            cver = None
            ccomment = None
            if self.command == "POST":
                if not isinstance(body, dict):
                    self._detail(422, "ожидается JSON-тело")
                    return
                if not body.get("key"):
                    self._detail(400, "Missing key")
                    return
                if "comment" not in body:
                    self._detail(400, "Missing comment")
                    return
                ckey = str(body["key"])
                cver = body.get("version")
                ccomment = str(body.get("comment"))
            else:  # DELETE: ?key=..&version=..
                ckey = qs.get("key")
                cver = qs.get("version")
            if not cver:
                self._detail(400, "Missing version")
                return
            try:
                vctx = get_context(str(cver))
            except KeyError:
                self._detail(404, f"Версия не найдена: {cver}")
                return
            except StartupError as e:
                self._detail(500, f"Версия {cver} не загрузилась: {e}")
                return
            try:
                if self.command == "POST":
                    status = save_version_comment(vctx, str(cver), ckey,
                                                  ccomment)
                else:
                    if not ckey:
                        self._detail(400, "Missing key")
                        return
                    status = delete_version_comment(vctx, str(cver), ckey)
            except ValueError as e:
                self._detail(400, str(e))
                return
            self._json(200, {"status": status, "version": str(cver),
                             "key": ckey})
            return

        # Ручные диалоги — СТРОГО по версиям: версия обязательна
        # (?version= или body.version); создаётся/меняется только диалог
        # указанной версии.
        if (self.command in ("POST", "PUT")
                and (u.path == "/api/manual-dialogs"
                     or u.path.startswith("/api/manual-dialogs/"))):
            mvid = qs.get("version") or (
                body.get("version") if isinstance(body, dict) else None)
            if not mvid:
                self._detail(400, "Missing version — ручные диалоги "
                                  "строго привязаны к версии отчёта")
                return
            try:
                mctx = get_context(str(mvid))
            except KeyError:
                self._detail(404, f"Версия не найдена: {mvid}")
                return
            except StartupError as e:
                self._detail(500, f"Версия {mvid} не загрузилась: {e}")
                return
            if self.command == "POST":
                if not body:
                    self._detail(422, "ожидается JSON-тело")
                    return
                for field in ("date", "store_id", "start_time",
                              "end_time", "dialog_type", "result"):
                    if not body.get(field):
                        self._detail(400,
                                     f"Обязательное поле отсутствует: {field}")
                        return
                if body.get("date") != mctx.date:
                    self._detail(404,
                                 f"No report found for date {body.get('date')}")
                    return
                start = _normalize_hms(body["start_time"])
                end = _normalize_hms(body["end_time"])
                if start is None or end is None:
                    self._detail(400, "Неверный формат времени. "
                                      "Используйте HH:MM или HH:MM:SS")
                    return
                if start >= end:
                    self._detail(400,
                                 "Время начала должно быть раньше времени окончания")
                    return
                for d in manual_dialogs_for_version(mctx.vid):
                    if d.get("date") != body["date"] or \
                            d.get("store_id") != body["store_id"]:
                        continue
                    if _ranges_overlap(start, end,
                                       d.get("start_time"),
                                       d.get("end_time")):
                        self._detail(400, "Интервал пересекается с "
                                          f"существующей сессией: "
                                          f"{d['start_time']} — {d['end_time']}")
                        return
                nd = upsert_manual_dialog(mctx.vid, None, {
                    "date": mctx.date,
                    "store_id": body["store_id"],
                    "start_time": start,
                    "end_time": end,
                    "dialog_type": body["dialog_type"],
                    "result": body["result"],
                    "seller_id": (body.get("seller_id") or "").strip() or "—",
                })
                self._json(200, {"status": "ok", "dialog": nd})
                return
            # PUT
            dialog_id = u.path.rsplit("/", 1)[-1]
            if not body:
                self._detail(422, "ожидается JSON-тело")
                return
            for field in ("date", "store_id", "start_time", "end_time",
                          "dialog_type", "result"):
                if not body.get(field):
                    self._detail(400,
                                 f"Обязательное поле отсутствует: {field}")
                    return
            start = _normalize_hms(body["start_time"])
            end = _normalize_hms(body["end_time"])
            if start is None or end is None:
                self._detail(400, "Неверный формат времени. "
                                  "Используйте HH:MM или HH:MM:SS")
                return
            if start >= end:
                self._detail(400,
                             "Время начала должно быть раньше времени окончания")
                return
            for d in manual_dialogs_for_version(mctx.vid):
                if d.get("id") == dialog_id:
                    continue
                if d.get("date") != body.get("date") or \
                        d.get("store_id") != body.get("store_id"):
                    continue
                if _ranges_overlap(start, end, d.get("start_time"),
                                   d.get("end_time")):
                    self._detail(400, "Интервал пересекается с "
                                      f"существующей сессией: "
                                      f"{d['start_time']} — {d['end_time']}")
                    return
            try:
                upd = upsert_manual_dialog(mctx.vid, dialog_id, {
                    "date": body["date"],
                    "store_id": body["store_id"],
                    "start_time": start,
                    "end_time": end,
                    "dialog_type": body["dialog_type"],
                    "result": body["result"],
                    "seller_id": (body.get("seller_id") or "").strip() or "—",
                })
            except KeyError as e:
                self._detail(404, str(e))
                return
            self._json(200, {"status": "ok", "dialog": upd})
            return

        if self.command == "DELETE" and u.path.startswith("/api/manual-dialogs/"):
            dialog_id = u.path.rsplit("/", 1)[-1]
            mvid = qs.get("version")
            if not mvid:
                self._detail(400, "Missing version — ручные диалоги "
                                  "строго привязаны к версии отчёта")
                return
            if _version_entry(str(mvid)) is None:
                self._detail(404, f"Версия не найдена: {mvid}")
                return
            delete_manual_dialog(str(mvid), dialog_id)
            self._json(200, {"status": "ok"})
            return

        self._json(404, {"ok": False, "error": "not found"})

    def do_POST(self):  # noqa: N802
        self._guarded_write()

    def do_PUT(self):  # noqa: N802
        self._guarded_write()

    def do_DELETE(self):  # noqa: N802
        self._guarded_write()

    def _guarded_write(self) -> None:
        try:
            self._write()
        except Exception as e:  # noqa: BLE001
            log.exception("oad_viewer: %s %s", self.command, self.path)
            try:
                self._json(500, {"ok": False, "error": str(e)[:300]})
            except Exception:  # noqa: BLE001
                pass


# ---------------------------------------------------------------------------
# Вспомогательные функции (логика ручных диалогов — как в оригинале)
# ---------------------------------------------------------------------------
def _normalize_hms(time_str: str) -> str | None:
    """HH:MM -> HH:MM:SS; HH:MM:SS — как есть; иначе None."""
    parts = str(time_str).split(":")
    if len(parts) not in (2, 3):
        return None
    try:
        int(parts[0])
        int(parts[1])
        if len(parts) == 3:
            int(parts[2])
    except ValueError:
        return None
    if len(parts) == 2:
        return time_str + ":00"
    return time_str


def _time_to_seconds(time_str: str) -> float | None:
    try:
        parts = str(time_str).split(":")
        return (int(parts[0]) * 3600 + int(parts[1]) * 60
                + (int(parts[2]) if len(parts) > 2 else 0))
    except (ValueError, IndexError):
        return None


def _ranges_overlap(a0: str, a1: str, b0: str, b1: str) -> bool:
    x0, x1, y0, y1 = (_time_to_seconds(v) for v in (a0, a1, b0, b1))
    if None in (x0, x1, y0, y1):
        return False
    return x0 < y1 and x1 > y0


# ---------------------------------------------------------------------------
# main
# ---------------------------------------------------------------------------
def main() -> int:
    ap = argparse.ArgumentParser(
        description="offline_analysis_with_diarization: копия /audio + "
                    "диаризованная панель (изолированный стенд)")
    ap.add_argument("--port", type=int,
                    default=int(os.environ.get("OAD_VIEWER_PORT", "8026")))
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--result", default=os.environ.get("OAD_VIEWER_RESULT",
                                                       DEFAULT_RESULT),
                    help="путь к result.json (по умолчанию — v3, 06.12.2026)")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s oad_viewer %(levelname)s %(message)s")

    result_path = Path(args.result).resolve()
    if not result_path.is_file():
        log.error("result.json не найден: %s", result_path)
        return 2
    with open(result_path, "r", encoding="utf-8") as f:
        meta = (json.load(f).get("meta") or {})
    daily_rel = meta.get("source_file") or ""
    daily_path = (REPO_ROOT / daily_rel).resolve() if daily_rel else None
    if daily_path is None or not daily_path.is_file():
        log.error("daily-JSON не найден (meta.source_file=%r): %s",
                  daily_rel, daily_path)
        return 2

    try:
        ctx = DayContext(result_path, daily_path)
    except StartupError as e:
        log.error("СТАРТ ОТМЕНЁН: %s", e)
        return 3

    ThreadingHTTPServer.daemon_threads = True
    httpd = ThreadingHTTPServer((args.host, args.port), Handler)
    httpd.ctx = ctx  # type: ignore[attr-defined]
    log.info("oad-viewer :%d result=%s (sha %s…) daily=%s (sha %s…) "
             "dialogs=%d words=%d stream=%d ms",
             args.port, result_path.name, ctx.result_sha[:12],
             daily_path.name, ctx.daily_sha[:12], len(ctx.cards),
             len(ctx.words), ctx.total_ms)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
