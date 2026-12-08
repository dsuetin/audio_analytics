"""Компактный транскрипт окна времени из daily-JSON (для ручной валидации).

Запуск:
  python3 -m offline_analysis_with_diarization.transcript_window \
    --json "reports/diarization_repro_20261206/diarization_daily/г_Минеральные_Воды_ул_Московска/2026-12-06.json" \
    --from 09:24 --to 09:30 [--tz Europe/Moscow] [--out /tmp/window.txt]

Формат строки:  HH:MM:SS | [S?] текст-реплики
"""
from __future__ import annotations

import argparse
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from .adapter import load_daily_json
from .utterances import build_stream, utterances_of


def _parse_hm(s: str) -> datetime:
    for fmt in ("%H:%M:%S", "%H:%M"):
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            continue
    raise ValueError(f"неверное время {s!r} (нужно HH:MM или HH:MM:SS)")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Компактный транскрипт окна из daily-JSON")
    ap.add_argument("--json", required=True, help="путь к daily-JSON")
    ap.add_argument("--from", dest="t_from", required=True, help="HH:MM[:SS] (включительно)")
    ap.add_argument("--to", dest="t_to", required=True, help="HH:MM[:SS] (включительно)")
    ap.add_argument("--tz", default="Europe/Moscow")
    ap.add_argument("--out", default=None, help="файл вывода (по умолчанию stdout)")
    args = ap.parse_args(argv)

    day = load_daily_json(Path(args.json))
    tz = ZoneInfo(args.tz)
    base = datetime.strptime(day.date, "%Y-%m-%d")

    def in_window(ms: int) -> bool:
        t = datetime.fromtimestamp(ms / 1000.0, tz=tz).replace(tzinfo=None)
        t_lo = _parse_hm(args.t_from).replace(
            year=base.year, month=base.month, day=base.day)
        t_hi = _parse_hm(args.t_to).replace(
            year=base.year, month=base.month, day=base.day)
        return t_lo <= t <= t_hi

    stream = build_stream(day.sessions, tz=tz)
    lines = []
    for u in utterances_of(stream):
        if in_window(u.start_ms):
            t = datetime.fromtimestamp(u.start_ms / 1000.0, tz=tz).strftime("%H:%M:%S")
            lines.append(f"{t} | [{u.speaker_label}] {u.text}")

    out = "\n".join(lines) + "\n"
    if args.out:
        Path(args.out).write_text(out, encoding="utf-8")
        print(f"[transcript] строк: {len(lines)} -> {args.out}")
    else:
        sys.stdout.write(out)
        print(f"[transcript] строк: {len(lines)}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
