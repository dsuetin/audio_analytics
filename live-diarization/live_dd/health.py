"""live_dd.health — HTTP-сервер состояния + API (Docker
healthcheck + управление/наблюдение).

GET  /health               — JSON {ok, role, state, day, uptime_s, ...}
GET  /metrics              — строка счётчиков Metrics
GET  /api/store-days       — все store+day с статусами
GET  /api/progress?date=YYYY-MM-DD[&store=...] — реальный прогресс дня
GET  /api/daily?date=YYYY-MM-DD&store=...      — готовый daily JSON
POST /api/run              — запуск one-shot-обработки УКАЗАННОЙ даты
                              (дочерний процесс, 24/7 не прерывается)
Порт — LIVE_HEALTH_PORT (8028; <=0 — сервер не поднимается).
"""
from __future__ import annotations

import json
import logging
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Callable

from . import api as api_mod
from .config import Config
from .db import DB

log = logging.getLogger("ld.health")


class HealthServer:
    def __init__(self, port: int, state_fn: Callable[[], dict],
                 summary_fn: Callable[[], str] = lambda: "",
                 db: DB | None = None, cfg: Config | None = None):
        self.port = port
        self.state_fn = state_fn
        self.summary_fn = summary_fn
        self.db = db
        self.cfg = cfg
        self.started_at = time.monotonic()
        self._httpd: HTTPServer | None = None
        self._thread: threading.Thread | None = None

    class _Handler(BaseHTTPRequestHandler):
        server_version = "daily-diarization/2.1"
        # Регрессия 2026-12-09: одиночный сервер (не Threading!) — см. start()
        timeout = 15  # висячий/полуоткрытый клиент не блокирует сервер

        def log_message(self, fmt, *args):  # тишина в stdout
            pass

        # ---------- helpers ----------
        def _send(self, code: int, body: bytes,
                  ctype: str = "application/json; charset=utf-8") -> None:
            try:
                self.send_response(code)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass

        def _json(self, code: int, obj) -> None:
            self._send(code, json.dumps(obj, ensure_ascii=False).encode())

        def _err(self, code: int, msg: str) -> None:
            self._json(code, {"ok": False, "error": msg})

        def _dispatch(self, body: bytes | None) -> None:
            srv: HealthServer = self.server.health  # type: ignore[attr-defined]
            u = urllib.parse.urlsplit(self.path)
            path = u.path
            qs = {k: v[0] for k, v in urllib.parse.parse_qs(
                u.query).items()}
            try:
                if path == "/health":
                    st = dict(srv.state_fn())
                    st["uptime_s"] = round(
                        time.monotonic() - srv.started_at, 1)
                    self._json(200, st)
                elif path == "/metrics":
                    self._send(200, (srv.summary_fn() + "\n").encode())
                elif path == "/api/store-days" and self.command == "GET":
                    if srv.db is None or srv.cfg is None:
                        self._err(503, "API недоступен в этом режиме")
                        return
                    self._json(200, {"ok": True,
                                     "store_days":
                                         api_mod.store_days_list(
                                             srv.db, srv.cfg)})
                elif path == "/api/progress" and self.command == "GET":
                    if srv.db is None or srv.cfg is None:
                        self._err(503, "API недоступен в этом режиме")
                        return
                    date = qs.get("date")
                    if not date:
                        self._err(400, "нужен параметр date=YYYY-MM-DD")
                        return
                    try:
                        p = api_mod.progress_for_day(
                            srv.db, srv.cfg, date, qs.get("store") or None)
                        self._json(200, {"ok": True, **p})
                    except ValueError as e:
                        self._err(400, str(e))
                elif path == "/api/daily" and self.command == "GET":
                    if srv.cfg is None:
                        self._err(503, "API недоступен в этом режиме")
                        return
                    date, store = qs.get("date"), qs.get("store")
                    if not date or not store:
                        self._err(400, "нужны параметры date= и store=")
                        return
                    data = api_mod.daily_json_payload(srv.cfg, store, date)
                    if data is None:
                        self._err(404, {
                            "ok": False,
                            "error": f"daily JSON не найден: "
                                     f"{store}/{date} (ещё не финализирован "
                                     f"или в другом results_dir)",
                            "progress": (f"/api/progress?date={date}"
                                         f"&store={store}")})
                    else:
                        self._json(200, data)
                elif path == "/api/run" and self.command == "POST":
                    if srv.db is None or srv.cfg is None:
                        self._err(503, "API недоступен в этом режиме")
                        return
                    try:
                        req = json.loads(body or b"{}")
                    except json.JSONDecodeError as e:
                        self._err(400, f"некорректный JSON: {e}")
                        return
                    date = req.get("date")
                    store = req.get("store") or None
                    if store is not None:
                        store = str(store).strip() or None
                    results_dir = req.get("results_dir") or None
                    force = bool(req.get("force_refinalize", False))
                    try:
                        res = api_mod.launch_one_shot(
                            srv.cfg, date, store=store,
                            results_dir=results_dir,
                            force_refinalize=force, db=srv.db)
                    except ValueError as e:
                        self._err(400, str(e))
                        return
                    if res.get("ok"):
                        self._json(202, {"ok": True, **res})
                    else:
                        self._json(409, res)
                else:
                    self._err(404, "not found")
            except Exception as e:  # noqa: BLE001
                log.exception("health/api: %s %s: %s",
                              self.command, self.path, e)
                try:
                    self._err(500, str(e)[:300])
                except Exception:  # noqa: BLE001
                    pass

        def do_GET(self):  # noqa: N802
            self._dispatch(None)

        def do_POST(self):  # noqa: N802
            try:
                n = int(self.headers.get("Content-Length") or 0)
            except ValueError:
                n = 0
            body = self.rfile.read(n) if n > 0 else None
            self._dispatch(body)

    def start(self) -> None:
        if self.port is None or int(self.port) <= 0:
            log.info("health: порт %s — HTTP-сервер не поднимается",
                     self.port)
            return
        # Регрессия 2026-12-09: НЕ ThreadingHTTPServer. Прежний вариант
        # создавал НОВЫЙ поток на КАЖДЫЙ запрос (healthcheck каждые ~30 c):
        # каждый поток открывал своё thread-local DB-соединение, которое
        # при смерти потока закрывал только GC (60 c TIME_WAIT), а
        # счётчик open_connections текло вверх без возврата (26 -> 51 за
        # 12 минут в production). Теперь: однопоточный HTTPServer — все
        # запросы обрабатывает ОДИН долгоживущий поток serve_forever,
        # у которого ровно ОДНО thread-local DB-соединение на весь
        # процесс. Запросы короткие (DB-запросы к локальному postgres,
        # Popen one-shot), висячий клиент не блокирует сервер (timeout).
        self._httpd = HTTPServer(("0.0.0.0", int(self.port)),
                                 self._Handler)
        self._httpd.server_version = "daily-diarization/2.1"
        self._httpd.health = self  # type: ignore[attr-defined]
        self._thread = threading.Thread(
            target=self._httpd.serve_forever, daemon=True,
            name="health-http")
        self._thread.start()
        log.info("health/api: HTTP :%d", self.port)

    def stop(self) -> None:
        if self._httpd is not None:
            self._httpd.shutdown()
            self._httpd.server_close()
            self._httpd = None
