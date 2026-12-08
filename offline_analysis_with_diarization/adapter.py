"""Загрузка и валидация daily-JSON (diarization_daily/v1).

Файл лежит по схеме <root>/<store31>/<YYYY-MM-DD>.json (store31 = store[:31],
лимит имени листа Excel — см. AGENTS.md). Адаптер читает файл напрямую с диска;
стенд 8025 (dd_viewer) не используется и не модифицируется.
"""
from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from . import config


class ValidationError(ValueError):
    """Входной файл не соответствует схеме diarization_daily/v1 или запросу."""


def store31_of(store: str) -> str:
    return store[:31]


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


@dataclass
class DayData:
    source_path: str
    sha256: str
    store: str
    store31: str
    date: str
    status: str
    timezone_name: str
    day_start_ms: int
    day_end_ms: int
    sessions: list[dict] = field(default_factory=list)
    gaps: list[dict] = field(default_factory=list)
    summary: dict = field(default_factory=dict)
    file_config: dict = field(default_factory=dict)
    raw: dict = field(default_factory=dict, repr=False)


def find_daily_json(roots: list[str | Path], store: str, date: str) -> Path:
    """Ищет <root>/<store31>/<date>.json; store принимается полным или обрезанным."""
    s31 = store31_of(store)
    for root in roots:
        cand = Path(root) / s31 / f"{date}.json"
        if cand.is_file():
            return cand
        # допусковый вариант: каталог уже содержит store31 с другим обрезанием
        try:
            for d in Path(root).iterdir():
                if d.is_dir() and (
                    d.name == s31 or store31_of(d.name) == s31 or d.name[:31] == s31[:31]
                ):
                    alt = d / f"{date}.json"
                    if alt.is_file():
                        return alt
        except OSError:
            continue
    raise ValidationError(f"daily-JSON не найден: store={store!r} date={date} roots={roots}")


def load_daily_json(
    path: str | Path,
    date: str | None = None,
    store: str | None = None,
    expected_format: str = config.EXPECTED_FORMAT,
    expected_status: str = config.EXPECTED_STATUS,
) -> DayData:
    """Читает и валидирует daily-JSON.

    ``date``/``store`` — ожидаемые значения (если заданы): несоответствие =
    ValidationError (защита от запуска не на той дате/магазине).
    """
    p = Path(path)
    if not p.is_file():
        raise ValidationError(f"файл не найден: {p}")
    try:
        with open(p, "r", encoding="utf-8") as f:
            data = json.load(f)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ValidationError(f"некорректный JSON: {p} ({exc})") from exc
    if not isinstance(data, dict):
        raise ValidationError(f"ожидается JSON-объект верхнего уровня: {p}")

    fmt = data.get("format")
    if fmt != expected_format:
        raise ValidationError(f"format={fmt!r}, ожидается {expected_format!r}")

    status = data.get("status")
    if status != expected_status:
        raise ValidationError(f"status={status!r}, ожидается {expected_status!r}")

    store_full = data.get("store", "")
    s31 = data.get("store31") or store31_of(store_full)
    file_date = data.get("date", "")
    if not file_date:
        m = re.search(r"(\d{4}-\d{2}-\d{2})\.json$", p.name)
        file_date = m.group(1) if m else ""

    if date is not None and file_date and file_date != date:
        raise ValidationError(f"дата файла {file_date!r} != запрошенной {date!r}")
    if store is not None:
        s31_req = store31_of(store)
        if not (store == store_full or s31_req == store_full[:31] or s31_req == s31):
            raise ValidationError(f"магазин файла {store_full!r} != запрошенного {store!r}")

    sessions = data.get("sessions") or []
    if not isinstance(sessions, list) or not sessions:
        raise ValidationError("sessions[] отсутствует или пуст")

    return DayData(
        source_path=str(p),
        sha256=_sha256_file(p),
        store=store_full,
        store31=s31,
        date=file_date,
        status=status,
        timezone_name=data.get("timezone", "Europe/Moscow"),
        day_start_ms=int(data.get("day_start_ms", 0)),
        day_end_ms=int(data.get("day_end_ms", 0)),
        sessions=sessions,
        gaps=data.get("gaps") or [],
        summary=data.get("summary") or {},
        file_config=data.get("config") or {},
        raw=data,
    )
