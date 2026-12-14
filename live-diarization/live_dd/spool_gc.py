"""Spool-GC: освобождение диска для FINALIZED store-дней.

Spool (cfg.spool_dir/nofilter/<store31>/<day8>/<sid>/) — кэш аудио,
восстанавливаемый из S3; сам по себе не ограничен (рост ≈40 ГБ/день на
все магазины) и без GC заполнит том за ~неделю, после чего discovery
не сможет спулить новые сессии и живой день сломается.

Правила удаления (жёсткие, перепроверяются непосредственно перед
rmtree):
  * день строго раньше живого дня (LIVE_TIMEZONE);
  * у каждого магазина, связанного с (store31, day) в БД:
    store_days.status='finalized', нет pending/active в q_asr/q_nemotron,
    нет минут 'planned'/'failed';
  * каталог без ссылок в БД (ни в store_days, ни в vad_sessions) —
    НЕ трогаем (только log).

Два механизма удаления сессий (2026-12-11):

  (A) RETENTION-МАРКЕР (новый): если audio-retention-monitor подтвердил
      удаление S3-копии сессии, он пишет маркер
      <reports>/retention/erased/<day8>/<sid>. Для таких сессий S3 уже
      пуст — старый день-уровневый S3-гард (B) блокировал бы их удаление
      навсегда ("spool = единственная копия"), хотя удаление фактически
      согласовано retention-политикой. Маркер-сессии удаляем по
      finalized+idle — БЕЗ S3-гарда. Маркер появляется только после
      подтверждённого S3-удаления в текущем retention-запуске, поэтому
      "legacy"-копии (стёртые ДО 2026-12-11, маркера нет) автоматическим
      путём НЕ удаляются — для них отдельный механизм миграции.

  (B) S3-гард (старый, без изменений): spool удаляем, только пока S3
      ЕЩЁ ХРАНИТ данные дня (retention стирает S3 от старых к новым —
      для дней без маркеров spool может быть единственной копией, её
      не трогаем НИКОГДА). Проверка: число session-каталогов S3 по дню
      >= числа closed vad_sessions в БД по дню. Ошибка S3-listing =
      консервативно «не удалять».

Общее: каталог дня = (store31, day8); store31 — обрезка имени до 31
символа, УНИКАЛЬНОСТЬ НЕ ГАРАНТИРОВАНА (напр. «…_Гагарина_73_А» и
«…_Гагарина_д_73А» дают одинаковую обрезку); поэтому удаление (B) —
только если ВСЕ магазины с этой обрезкой по данному дню finalized.
Маркер-пути (A) работают на уровне СЕССИЙ (sid уникален), но
консервативно используют тот же criterion на ВСЕ магазины обрезки.

События: spool_gc, spool_gc_erased, spool_gc_skip_s3, spool_gc_skip_noref.
"""
from __future__ import annotations

import logging
import os
import shutil
from typing import Optional

from .config import Config, today_day
from .db import DB
from .s3io import S3IO

log = logging.getLogger("ld.spool_gc")

NOFILTER = "nofilter"

# Маркеры стёртости, которые пишет audio-retention-monitor (2026-12-11):
# <reports>/retention/erased/<day8>/<sid> (host: ./reports/retention/erased).
ERASED_MARKER_SUBDIR = ("retention", "erased")


def _stores_for_day(db: DB, store31_name: str, day: str) -> list[str]:
    """Магазины с данной store31-обрезкой, связанные с днём в БД."""
    rows = db.fetch(
        f"SELECT DISTINCT store_id FROM {db.s}.store_days "
        f"WHERE day=%s AND left(store_id,31)=%s", (day, store31_name))
    if rows:
        return [r["store_id"] for r in rows]
    rows = db.fetch(
        f"SELECT DISTINCT store_id FROM {db.s}.vad_sessions "
        f"WHERE day=%s AND left(store_id,31)=%s", (day, store31_name))
    return [r["store_id"] for r in rows]


def _all_finalized_idle(db: DB, stores: list[str], day: str) -> bool:
    """Все магазины finalized и без незавершённой работы по дню."""
    if not stores:
        return False
    ph = ",".join(["%s"] * len(stores))
    r = db.fetch_one(
        f"SELECT count(*) AS n FROM {db.s}.store_days "
        f"WHERE day=%s AND store_id IN ({ph}) "
        f"AND status<>'finalized'", (day, *stores))
    if int(r["n"]) != 0:
        return False
    r = db.fetch_one(
        f"SELECT count(*) AS n FROM {db.s}.store_days "
        f"WHERE day=%s AND store_id IN ({ph})", (day, *stores))
    if int(r["n"]) != len(stores):
        return False  # не у всех есть строка store_days
    r = db.fetch_one(
        f"SELECT "
        f"(SELECT count(*) FROM {db.s}.q_asr WHERE day=%s "
        f"AND store_id IN ({ph}) AND status IN ('pending','active')) + "
        f"(SELECT count(*) FROM {db.s}.q_nemotron WHERE day=%s "
        f"AND store_id IN ({ph}) AND status IN ('pending','active')) "
        f"+ (SELECT count(*) FROM {db.s}.minutes WHERE day=%s "
        f"AND store_id IN ({ph}) AND status IN ('planned','failed')) AS n",
        (day, *stores, day, *stores, day, *stores))
    return int(r["n"]) == 0


def _s3_has_day(s3: Optional[S3IO], db: DB, d8: str, day: str) -> bool:
    """S3-гард: spool — кэш, удаляем, только пока S3 хранит данные дня.

    Retention стирает S3 от старых к новым; когда S3 по дню пуст (или
    неполон), spool становится единственной копией аудио — не трогаем
    (кроме сессий с retention-маркером — см. spool_gc_poll, путь A).
    Критерий «полон»: session-каталогов S3 >= closed vad_sessions в БД.
    Ошибка S3 -> False (консервативно)."""
    if s3 is None:
        return False
    try:
        s3_n = len(s3.list_day_session_dirs(d8))
    except Exception as e:  # noqa: BLE001 — S3-сбой не должен ронять GC
        log.warning("spool_gc: %s: S3-listing ошибка: %s — не трогаю", d8, e)
        return False
    r = db.fetch_one(
        f"SELECT count(*) AS n FROM {db.s}.vad_sessions "
        f"WHERE day=%s AND state='closed'", (day,))
    db_n = int(r["n"]) if r else 0
    return s3_n >= db_n


def _dir_size(p: str) -> int:
    total = 0
    for root, _dirs, files in os.walk(p):
        for f in files:
            try:
                total += os.path.getsize(os.path.join(root, f))
            except OSError:
                pass
    return total


def _remove_empty_parents(p: str, stop_at: str) -> None:
    """Убрать пустые родительские каталоги НАД p (сам p уже удалён),
    вверх до stop_at (stop_at не удаляется). Тот же helper, что в
    audio_retention/spool_sync.remove_empty_parents (образы разделены —
    локальная копия, поведение согласовано)."""
    stop = os.path.abspath(stop_at)
    cur = os.path.abspath(os.path.dirname(p))
    while True:
        if cur == stop or not cur.startswith(stop + os.sep):
            break
        try:
            if os.path.isdir(cur) and not os.listdir(cur):
                os.rmdir(cur)
            else:
                break
        except OSError:
            break
        cur = os.path.dirname(cur)


def _erased_session_dirs(ddir: str, md8: str) -> list[tuple[str, str]]:
    """(A): сессионные каталоги дня, у которых ЕСТЬ retention-маркер.

    Возвращает [(dirpath, rel_sid), ...]. Сессионный каталог — каталог с
    meta.json (последний файл, который пишет spool). sid может содержать
    '/' (магазины со слешами -> вложенные каталоги), поэтому обход —
    os.walk по дереву дня; rel_sid — относительный путь (он же = имя
    маркерного файла)."""
    out: list[tuple[str, str]] = []
    for dirpath, _dirs, files in os.walk(ddir):
        if 'meta.json' not in files:
            continue
        rel = os.path.relpath(dirpath, ddir)
        if os.path.isfile(os.path.join(md8, rel)):
            out.append((dirpath, rel))
    return out


def spool_gc_poll(db: DB, cfg: Config, s3: Optional[S3IO] = None) -> dict:
    """Один проход GC. Возвращает {'removed': n, 'erased_removed': n,
    'freed_mb': n} (erased_removed — сессии, удалённые по retention-маркеру)."""
    today = today_day(cfg.tz)
    root = os.path.join(cfg.spool_dir, NOFILTER)
    if not os.path.isdir(root):
        return {"removed": 0, "freed_mb": 0}
    marker_root = os.path.join(cfg.reports_dir, *ERASED_MARKER_SUBDIR)
    removed = 0
    erased_removed = 0
    freed = 0
    s3_cache: dict[str, bool] = {}   # d8 -> хранит ли S3 данные дня
    skip_logged: set = set()          # str(d8) | tuple(s31, d8) — антидубль логов
    for s31 in sorted(os.listdir(root)):
        sdir = os.path.join(root, s31)
        if not os.path.isdir(sdir):
            continue
        for d8 in sorted(os.listdir(sdir)):
            ddir = os.path.join(sdir, d8)
            if not os.path.isdir(ddir):
                continue
            if len(d8) != 8 or not d8.isdigit():
                continue
            day = f"{d8[:4]}-{d8[4:6]}-{d8[6:]}"
            if day >= today:
                continue
            # --- (A) 2026-12-11: сессии с подтверждённым retention-удалением
            # S3 (маркер <reports>/retention/erased/<d8>/<sid>). S3 по ним
            # уже пуст — S3-гард (B) их не пропустит, но удаление
            # согласовано retention-политикой: финал = finalized+idle.
            md8 = os.path.join(marker_root, d8)
            if os.path.isdir(md8):
                stores_a = _stores_for_day(db, s31, day)
                if stores_a and _all_finalized_idle(db, stores_a, day):
                    for dirpath, rel in _erased_session_dirs(ddir, md8):
                        size = _dir_size(dirpath)
                        shutil.rmtree(dirpath, ignore_errors=True)
                        if not os.path.isdir(dirpath):
                            removed += 1
                            erased_removed += 1
                            freed += size
                            # пустые промежуточные (sid с '/'), день, магазин
                            _remove_empty_parents(dirpath, root)
                            db.event("spool_gc_erased", None, day,
                                     dir=f"{s31}/{d8}/{rel}",
                                     freed_mb=size // (1024 * 1024))
                            log.info(
                                "spool_gc: %s/%s/%s (retention-маркер: S3 "
                                "стёрто подтверждено) освобождено %.1f MB",
                                s31, d8, rel, size / 1048576)
            # --- (B) старый путь: S3-гард (один раз на день)
            if not os.path.isdir(ddir):
                continue  # (A) уже освободил день целиком
            if d8 not in s3_cache:
                s3_cache[d8] = _s3_has_day(s3, db, d8, day)
                if not s3_cache[d8] and d8 not in skip_logged:
                    skip_logged.add(d8)
                    db.event("spool_gc_skip_s3", None, day,
                             reason="S3 retention: spool — единственная копия")
                    log.info("spool_gc: %s — S3 не хранит данные дня, "
                             "spool = единственная копия, НЕ трогаю", d8)
            if not s3_cache[d8]:
                continue
            stores = _stores_for_day(db, s31, day)
            if not stores:
                if (s31, d8) not in skip_logged:
                    skip_logged.add((s31, d8))
                    db.event("spool_gc_skip_noref", None, day,
                             dir=f"{s31}/{d8}",
                             reason="нет ссылок в БД")
                log.info("spool_gc: %s/%s — нет ссылок в БД, не трогаю",
                         s31, d8)
                continue
            if not _all_finalized_idle(db, stores, day):
                continue
            size = _dir_size(ddir)
            # перепроверка в момент удаления (состояние могло измениться)
            if not _s3_has_day(s3, db, d8, day) or \
                    not _all_finalized_idle(db, stores, day):
                continue
            shutil.rmtree(ddir, ignore_errors=True)
            if not os.path.isdir(ddir):
                removed += 1
                freed += size
                db.event("spool_gc", None, day, dir=f"{s31}/{d8}",
                         stores=stores, freed_mb=size // (1024 * 1024))
                log.info("spool_gc: %s/%s (stores=%d) освобождено %.1f MB",
                         s31, d8, len(stores), size / 1048576)
    return {"removed": removed,
            "erased_removed": erased_removed,
            "freed_mb": freed // (1024 * 1024)}
