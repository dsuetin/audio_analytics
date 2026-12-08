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
  GET  /api/diar                      — слова+спикеры+строки для панели
  GET/POST /api/comments              — комментарии (изолированный state-файл)
  GET/POST/PUT/DELETE /api/manual-dialogs — ручные диалоги (изолированно)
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
from urllib.parse import urlsplit, parse_qs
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
        for w in self.words:
            if self.wall_to_stream(w["w0"]) is None:
                raise StartupError(
                    f"слово {w['text']!r} (wall {w['w0']}) вне VAD-сессий — "
                    f"wall->stream невозможен")
        self.cum = cum
        # stream-позиции слов (единая шкала аудио и текста)
        for w in self.words:
            w["t"] = self.wall_to_stream(w["w0"])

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
    def _panel_content(self, ws: list[dict], t0a: int) -> dict:
        """Спикеры/строки/слова для диар-панели.

        ``t0a`` — начало АУДИО диалога в stream-шкале (начало первого
        VAD-окна, накрывающего слова); времена слов — локальные
        (миллисекунды от t0a), т.е. 1:1 с audio.currentTime плеера.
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
                speakers.append({
                    "key": key, "sess": st["sess"], "spk": st["spk"],
                    "rank": rank, "label": f"Спикер {rank}",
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
        # склейка VAD-сессий, накрывающих диалог.
        i0 = self.vad_index_of_wall(ws[0]["w0"])
        i1 = self.vad_index_of_wall(ws[-1]["w0"])
        if i0 < 0 or i1 < 0:
            raise StartupError(f"диалог {d.get('id')}: слова вне VAD-сессий")
        t0a = self.vads[i0]["t0"]
        t1a = self.vads[i1]["t0"] + self.vads[i1]["dur"]
        vad_sids = [self.vads[i]["sid"] for i in range(i0, i1 + 1)]

        panel = self._panel_content(ws, t0a)
        t0 = ws[0]["t"]
        t1 = self.wall_to_stream(ws[-1]["w1"])
        if t1 is None:
            raise StartupError(f"диалог {d.get('id')}: конец вне VAD-сессий")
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
            rows.append({
                "client_id": d["id"],
                "store_id": self.store,
                "seller_id": "",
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
        # ручные диалоги (изолированный state стенда) — как в оригинале
        for md in self.load_manual_dialogs():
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
                     trim_end_hms: str | None = None) -> dict | None:
        """Слова/спикеры/строки для панели в шкале ОБРЕЗАННОГО аудио.

        trim_* — те же границы фразы, что у build_dialog_wav: локальные
        времена слов (мс от начала аудио) 1:1 с audio.currentTime."""
        r = self.trimmed_stream_range(session_ids, wall0_ms, wall1_ms,
                                      trim_start_hms, trim_end_hms)
        if r is None:
            return None
        t0, t1 = r
        ws = [w for w in self.words if t0 <= w["t"] < t1]
        content = self._panel_content(ws, t0) if ws else {
            "speakers": [], "lines": [], "words": []}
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

    # ---------- state: комментарии и ручные диалоги (изолированно) ----------
    def load_manual_dialogs(self) -> list[dict]:
        if MANUAL_DIALOGS_FILE.exists():
            try:
                with open(MANUAL_DIALOGS_FILE, "r", encoding="utf-8") as f:
                    return json.load(f)
            except (json.JSONDecodeError, OSError):
                return []
        return []

    def _save_json(self, path: Path, obj) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(path.suffix + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(obj, f, ensure_ascii=False, indent=2)
        tmp.replace(path)

    def load_comments(self) -> dict:
        if COMMENTS_FILE.exists():
            try:
                with open(COMMENTS_FILE, "r", encoding="utf-8") as f:
                    return json.load(f)
            except (json.JSONDecodeError, OSError):
                return {}
        return {}

    def save_comment(self, key: str, comment: str) -> None:
        with self._state_lock:
            comments = self.load_comments()
            comments[key] = comment
            self._save_json(COMMENTS_FILE, comments)

    def upsert_manual_dialog(self, dialog_id: str | None,
                            data: dict) -> dict:
        with self._state_lock:
            dialogs = self.load_manual_dialogs()
            if dialog_id is None:
                nd = dict(data)
                nd["id"] = str(uuid.uuid4())
                nd["is_manual"] = True
                nd["created_at"] = datetime.now().isoformat()
                dialogs.append(nd)
                self._save_json(MANUAL_DIALOGS_FILE, dialogs)
                return nd
            for d in dialogs:
                if d.get("id") == dialog_id:
                    d.update({k: v for k, v in data.items()})
                    self._save_json(MANUAL_DIALOGS_FILE, dialogs)
                    return d
            raise KeyError(dialog_id)

    def delete_manual_dialog(self, dialog_id: str) -> None:
        with self._state_lock:
            dialogs = self.load_manual_dialogs()
            dialogs = [d for d in dialogs if d.get("id") != dialog_id]
            self._save_json(MANUAL_DIALOGS_FILE, dialogs)


# ---------------------------------------------------------------------------
# HTTP
# ---------------------------------------------------------------------------
class Handler(BaseHTTPRequestHandler):
    server_version = "oad-viewer/2.0"

    def log_message(self, fmt, *args):  # тишина в stdout (как dd_viewer)
        pass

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

        # --- страница / статика -----------------------------------------
        if u.path in ("/", "/audio"):
            body = (VIEWER_DIR / "static" / "index.html").read_bytes()
            self._send(200, body, "text/html; charset=utf-8")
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
        # OAWD: скачивание отчёта на главном адресе стенда (не удалено и
        # не скрыто заменой страницы на копию /audio)
        if u.path in ("/report.xlsx", "/api/report"):
            p = ctx.report_xlsx
            if not p.is_file():
                self._detail(404, "Отчёт XLSX не найден рядом с result.json")
                return
            self._send(
                200, p.read_bytes(),
                "application/vnd.openxmlformats-officedocument"
                ".spreadsheetml.sheet",
                {"Content-Disposition":
                    f'attachment; filename="final_report_{ctx.date.replace("-", "")}.xlsx"',
                 "Cache-Control": "no-store"})
            return

        # --- оригинальный контракт /audio --------------------------------
        if u.path == "/api/reports/dates":
            self._json(200, {"dates": [ctx.date]})
            return
        if u.path == "/api/stores":
            self._json(200, {"stores": [ctx.store]})
            return
        if u.path.startswith("/api/reports/") and u.path.endswith("/data"):
            date_str = u.path[len("/api/reports/"):-len("/data")]
            try:
                datetime.strptime(date_str, "%Y-%m-%d")
            except ValueError:
                self._detail(400, "Invalid date format. Use YYYY-MM-DD")
                return
            if date_str != ctx.date:
                self._detail(404, f"No report found for date {date_str}")
                return
            store_filter = qs.get("store_filter") or qs.get("store")
            dialogs = ctx.report_dialogs(store_filter)
            self._json(200, {
                "date": date_str,
                "dialogs": dialogs,
                "stores": [ctx.store],
                "clients": sorted({d["client_id"] for d in dialogs}),
            })
            return
        if u.path == "/api/audio/boundaries":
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
                trim_end_hms=qs.get("end"))
            if payload is None:
                self._json(404, {"ok": False, "error":
                                 "в выбранном интервале нет аудио"})
                return
            self._json(200, payload)
            return
        if u.path == "/api/comments":
            self._json(200, ctx.load_comments())
            return
        if u.path == "/api/manual-dialogs":
            dialogs = ctx.load_manual_dialogs()
            if qs.get("date"):
                dialogs = [d for d in dialogs if d.get("date") == qs["date"]]
            if qs.get("store"):
                dialogs = [d for d in dialogs
                           if d.get("store_id") == qs["store"]]
            self._json(200, {"dialogs": dialogs})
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
        body = self._body_json()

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

        if self.command == "POST" and u.path == "/api/comments":
            if not body or not body.get("key") or not body.get("comment"):
                self._detail(400, "Missing key or comment")
                return
            ctx.save_comment(str(body["key"]), str(body["comment"]))
            self._json(200, {"status": "ok"})
            return

        if self.command == "POST" and u.path == "/api/manual-dialogs":
            if not body:
                self._detail(422, "ожидается JSON-тело")
                return
            for field in ("date", "store_id", "start_time", "end_time",
                          "dialog_type", "result"):
                if not body.get(field):
                    self._detail(400,
                                 f"Обязательное поле отсутствует: {field}")
                    return
            if body.get("date") != ctx.date:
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
            for d in ctx.load_manual_dialogs():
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
            nd = ctx.upsert_manual_dialog(None, {
                "date": ctx.date,
                "store_id": body["store_id"],
                "start_time": start,
                "end_time": end,
                "dialog_type": body["dialog_type"],
                "result": body["result"],
                "seller_id": (body.get("seller_id") or "").strip() or "—",
            })
            self._json(200, {"status": "ok", "dialog": nd})
            return

        if self.command == "PUT" and u.path.startswith("/api/manual-dialogs/"):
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
            for d in ctx.load_manual_dialogs():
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
                upd = ctx.upsert_manual_dialog(dialog_id, {
                    "date": body["date"],
                    "store_id": body["store_id"],
                    "start_time": start,
                    "end_time": end,
                    "dialog_type": body["dialog_type"],
                    "result": body["result"],
                    "seller_id": (body.get("seller_id") or "").strip() or "—",
                })
            except KeyError:
                self._detail(404, "Manual dialog not found")
                return
            self._json(200, {"status": "ok", "dialog": upd})
            return

        if self.command == "DELETE" and u.path.startswith("/api/manual-dialogs/"):
            dialog_id = u.path.rsplit("/", 1)[-1]
            ctx.delete_manual_dialog(dialog_id)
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
