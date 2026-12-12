#!/usr/bin/env python3
"""
spool_sync — согласованное удаление локальных копий spool (live_dd_spool)
ПОСЛЕ подтверждённого удаления объектов S3 retention-монитором.

Политика (зафиксировано 2026-12-11, ТЗ "СИНХРОНИЗАЦИЯ RETENTION MINIO S3
И LIVE-DIARIZATION SPOOL"):

  * локальная копия удаляется ТОЛЬКО после того, как удаление
    соответствующего S3-объекта подтверждено (ответ delete_objects без
    ошибки по этому ключу; batch без ошибок = все ключи batch подтверждены);
  * результат S3-удаления НЕИЗВЕСТЕН (ClientError/сеть) — ключ не входит в
    подтверждённый набор, локальная копия НЕ трогается;
  * сессия считается "стёртой из S3", когда её сессионный префикс
    `audio/<sid>/` пуст (list_objects_v2). Только для таких сессий пишется
    маркер стёртости: `<erased_root>/<day8>/<sid>` (JSON, атомарно).
    Маркер — персистентная запись "retention подтвердил удаление S3" для
    спутника live-diarization (spool_gc): по маркеру GC вправе удалить
    spool-каталог сессии, когда store-day finalized+idle (даже если S3 уже
    пуст и старый S3-гард GC блокирует удаление — "legacy-конфликт");
  * безопасность задачи: локальные файлы удаляются только для (store, day),
    который finalized + без незавершённой работы (те же критерии, что
    spool_gc: store_days.status='finalized', нет pending/active в
    q_asr/q_nemotron, нет минут 'planned'/'failed'). Проверка — read-only
    запросы к СОБСТВЕННОЙ БД live_dd (схема live). Сбой/недоступность БД =
    "неизвестно" = локальные копии НЕ удаляются (маркер при этом пишется —
    он фиксирует факт S3, а не факт очистки spool);
  * идемпотентность: повторный запуск не даёт ошибок — отсутствующие
    локальные файлы/каталоги учитываются (missing), маркер перезаписывается;
    маркеры прутьтся только по возрасту: spool-каталог отсутствует И маркер
    старше MARKER_KEEP_DAYS (fresh маркер живёт — audit + буфер для GC).

Разметка spool идентична live_dd.spool (не переисследовать):
  <spool_root>/nofilter/<store31>/<day8>/<sid>/
      chunk_000001.wav ...  pcm.wav  meta.json
где store31 = store[:31], store = 3-е '-'-поле sid, day8 = первое '-'-поле
sid (правила live_dd.sidutil, воспроизведены ниже 1:1).

Модуль не импортирует live_dd (отдельный образ); psycopg2 импортируется
лениво (SpoolGate) — без psycopg2 (старый образ) спул-гейт отсутствует,
маркеры пишутся, S3-логика retention не меняется.
"""

from __future__ import annotations

import json
import logging
import os
import re
import shutil
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple

logger = logging.getLogger('spool_sync')

# Те же regex, что в retention_monitor.classify_key (не дублируем импорт —
# цикл; согласованность проверяется тестом test_parse_vs_retention_classify).
_CHUNK_RE = re.compile(r'^\d{6}\.wav$')
_SESSION_RE = re.compile(
    r'^\d{8}-\d{6}-.+-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$')

NOFILTER = 'nofilter'

# Маркер стёртости живёт MARKER_KEEP_DAYS дней ПОСЛЕ исчезновения его
# spool-каталога (потреблён GC'ем / удалён retention / не спуливался):
# это audit-хвост + буфер, чтобы spool_gc успел увидеть маркер, если GC
# и retention работают в разных окнах. Потом prune (дерево маркеров —
# ~400 Б/сессия; без prune оно росло бы ~7 МБ/день).
MARKER_KEEP_DAYS = float(os.environ.get('SPOOL_MARKER_KEEP_DAYS', '30'))


def store31(store: str) -> str:
    return store[:31]


@dataclass(frozen=True)
class KeyInfo:
    key: str
    sid: str
    store: str
    day8: str
    day: str        # YYYY-MM-DD
    chunk_id: int


def parse_session_key(key: str) -> Optional[KeyInfo]:
    """S3-ключ `audio/<sid...>/NNNNNN.wav` -> KeyInfo или None (не аудио).

    Правила идентичны live_dd.sidutil: sid = всё между 'audio/' и чанком
    (может содержать '/' — магазины со слешами); store = sid.split('-')[2]
    (store НЕ содержит '-'); day8 = sid.split('-')[0]; mic = поля
    [3:-5] (здесь не нужен)."""
    parts = key.split('/')
    if len(parts) < 3 or parts[0] != 'audio':
        return None
    if not _CHUNK_RE.match(parts[-1]):
        return None
    sid = '/'.join(parts[1:-1])
    if not _SESSION_RE.match(sid):
        return None
    sp = sid.split('-')
    day8 = sp[0]
    store = sp[2]
    return KeyInfo(
        key=key,
        sid=sid,
        store=store,
        day8=day8,
        day=f'{day8[0:4]}-{day8[4:6]}-{day8[6:8]}',
        chunk_id=int(parts[-1][:6]),
    )


def session_dir_path(spool_root: str, store: str, day8: str, sid: str) -> str:
    """Локальный каталог сессии — идентичен live_dd.spool.session_dir."""
    return os.path.join(spool_root, NOFILTER, store31(store), day8, sid)


def chunk_local_path(spool_root: str, store: str, day8: str, sid: str,
                     chunk_id: int) -> str:
    return os.path.join(session_dir_path(spool_root, store, day8, sid),
                        f'chunk_{chunk_id:06d}.wav')


def marker_path(erased_root: str, day8: str, sid: str) -> str:
    """Маркер стёртости: <erased_root>/<day8>/<sid> (sid может содержать
    '/' — вложенные директории создаются)."""
    return os.path.join(erased_root, day8, sid)


def _dir_size(p: str) -> int:
    total = 0
    for root, _dirs, files in os.walk(p):
        for f in files:
            try:
                total += os.path.getsize(os.path.join(root, f))
            except OSError:
                pass
    return total


def remove_empty_parents(p: str, stop_at: str) -> None:
    """Убрать пустые родительские каталоги НАД p (сам p уже удалён),
    идя вверх, пока каталог пуст. Останавливается, дойдя до stop_at
    (stop_at сам НЕ удаляется). Для sid с '/' вложенные промежуточные
    каталоги после rmtree сессии остаются — без уборки день-каталог
    выглядел бы «непустым» навсегда. Непустые и чужие каталоги не
    трогаем; ошибки — игнор (уборка косметическая)."""
    stop = os.path.abspath(stop_at)
    cur = os.path.abspath(os.path.dirname(p))
    while True:
        if cur == stop:
            break
        if not cur.startswith(stop + os.sep):
            break  # вышли за stop_at — чужие каталоги не трогаем
        try:
            if os.path.isdir(cur) and not os.listdir(cur):
                os.rmdir(cur)
            else:
                break  # непусто — дальше не подниматься
        except OSError:
            break
        cur = os.path.dirname(cur)


class SpoolGate:
    """Read-only проверка состояния задачи в live_dd (schema live).

    finalized_idle(store, day) -> True  — день магазина finalized и без
    незавершённой работы (спул-аудио не нужно);
                                   False — нет (задачи pending/active и т.п.);
                                   None  — неизвестно (БД недоступна/ошибка)
                                            — трактуется КАК "не удалять".
    Один коннект на процесс, autocommit, только SELECT. Сбой навсегда
    отключает гейт на этот запуск (повторные попытки не имеют смысла:
    БД мёртвая — все результаты будут "неизвестно")."""

    def __init__(self, host: str, port: int, user: str, password: str,
                 database: str, schema: str):
        self.dsn = (f'host={host} port={port} user={user} '
                    f'password={password} dbname={database} '
                    f'connect_timeout=5 options=-csearch_path=public')
        self.schema = schema
        self._conn = None
        self.failed = False

    def _conn_lazy(self):
        if self._conn is not None:
            return self._conn
        import psycopg2  # лениво: образ может не иметь psycopg2
        c = psycopg2.connect(self.dsn)
        c.autocommit = True
        self._conn = c
        return c

    def finalized_idle(self, store: str, day: str) -> Optional[bool]:
        if self.failed:
            return None
        try:
            cur = self._conn_lazy().cursor()
            s = self.schema
            cur.execute(
                f'SELECT count(*) FROM {s}.store_days '
                f'WHERE day=%s AND store_id=%s', (day, store))
            if int(cur.fetchone()[0]) != 1:
                return False  # нет строки store_days = не finalized
            cur.execute(
                f'SELECT count(*) FROM {s}.store_days '
                f'WHERE day=%s AND store_id=%s AND status<>%s',
                (day, store, 'finalized'))
            if int(cur.fetchone()[0]) != 0:
                return False
            cur.execute(
                f'SELECT '
                f'(SELECT count(*) FROM {s}.q_asr WHERE day=%s AND store_id=%s '
                f'AND status IN (\'pending\',\'active\')) + '
                f'(SELECT count(*) FROM {s}.q_nemotron WHERE day=%s AND store_id=%s '
                f'AND status IN (\'pending\',\'active\')) + '
                f'(SELECT count(*) FROM {s}.minutes WHERE day=%s AND store_id=%s '
                f'AND status IN (\'planned\',\'failed\'))',
                (day, store, day, store, day, store))
            return int(cur.fetchone()[0]) == 0
        except Exception as e:  # noqa: BLE001 — БД-сбой не роняет retention
            self.failed = True
            logger.critical(
                'SPOOL_SYNC_GATE_FAILED: live_dd DB недоступна (%s) — '
                'локальные копии spool в этом запуске НЕ удаляются '
                '(маркеры стёртости S3 пишутся)', type(e).__name__)
            return None

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:  # noqa: BLE001
                pass
            self._conn = None


class SpoolSync:
    """Синхронизация spool с подтверждёнными S3-удалениями (per-batch)."""

    def __init__(self, s3_client, bucket: str, spool_root: str,
                 erased_root: str, gate: Optional[SpoolGate] = None,
                 run_ts: str = ''):
        self.client = s3_client
        self.bucket = bucket
        self.spool_root = spool_root
        self.erased_root = erased_root
        self.gate = gate
        self.run_ts = run_ts
        self.stats: Dict[str, int] = {
            'batches': 0,
            'sessions_total': 0,
            'sessions_erased_confirmed': 0,   # префикс S3 пуст (полная стёртость)
            'sessions_removed': 0,            # каталоги spool удалены
            'sessions_skipped_not_idle': 0,   # гейт: есть незавершённая работа
            'sessions_skipped_gate_unknown': 0,  # гейт неизвестен (БД сбой/нет)
            'missing_dirs': 0,                # каталога spool нет (идемпотентность)
            'chunks_removed': 0,              # файлы чанков (частичная стёртость)
            'chunks_missing': 0,              # локального файла чанка нет
            'partial_sessions': 0,            # сессий, стёртых частично (S3 неполон)
            'partial_sessions_kept': 0,       # ...но гейт не пропустил
            'markers_written': 0,
            'markers_pruned': 0,
            's3_check_errors': 0,             # list_objects_v2 упал = неизвестно
            'parse_errors': 0,
            'bytes_freed': 0,
        }

    # ---------------- S3 ----------------
    def _s3_prefix_empty(self, sid: str) -> Optional[bool]:
        """True — сессионный префикс пуст (сессия стёрта из S3); False — в
        S3 остаются объекты; None — результат неизвестен (ошибка listing)."""
        try:
            r = self.client.list_objects_v2(
                Bucket=self.bucket, Prefix=f'audio/{sid}/', MaxKeys=1)
            n = r.get('KeyCount')
            if n is None:
                n = len(r.get('Contents') or []) + len(r.get('CommonPrefixes') or [])
            return int(n) == 0
        except Exception as e:  # noqa: BLE001
            self.stats['s3_check_errors'] += 1
            logger.error('SPOOL_SYNC_S3_CHECK_ERROR sid=%s: %s', sid, e)
            return None

    # ---------------- маркеры ----------------
    def _write_marker(self, info: KeyInfo, n_confirmed: int,
                      spool_cleaned: bool, spool_skip: Optional[str]) -> None:
        p = marker_path(self.erased_root, info.day8, info.sid)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        data = {
            'sid': info.sid,
            'store': info.store,
            'day8': info.day8,
            'day': info.day,
            'erased_at_utc': datetime.now(timezone.utc).isoformat(),
            'run_ts': self.run_ts,
            'n_confirmed_keys_this_run': n_confirmed,
            's3_objects_at_erasure': 0,
            'spool_cleaned': spool_cleaned,
            'spool_skip': spool_skip,
        }
        tmp = p + '.tmp'
        with open(tmp, 'w') as f:
            json.dump(data, f, ensure_ascii=False, indent=1)
        os.replace(tmp, p)
        self.stats['markers_written'] += 1

    @staticmethod
    def _sid_info_from_marker(rel_sid: str) -> Optional[KeyInfo]:
        """rel_sid — sid как относительный путь (может содержать '/')."""
        if not _SESSION_RE.match(rel_sid):
            return None
        sp = rel_sid.split('-')
        day8 = sp[0]
        store = sp[2]
        return KeyInfo(key='', sid=rel_sid, store=store, day8=day8,
                       day=f'{day8[0:4]}-{day8[4:6]}-{day8[6:8]}',
                       chunk_id=0)

    def prune_stale_markers(self, now: Optional[datetime] = None,
                            keep_days: Optional[float] = None) -> None:
        """Убрать СТАЛЫЕ маркеры: чей spool-каталог уже отсутствует И
        маркеру больше keep_days (по erased_at_utc; fallback — mtime).

        Свежие маркеры НЕ трогаем: они (a) ещё могут понадобиться
        spool_gc (если spool живёт) и (b) — audit-запись подтверждённого
        S3-удаления. Чужие/некорректные файлы в erased/ не трогаем.
        Ограничено деревом erased/ (только файлы с валидным sid)."""
        if keep_days is None:
            keep_days = MARKER_KEEP_DAYS
        if now is None:
            now = datetime.now(timezone.utc)
        if not os.path.isdir(self.erased_root):
            return
        for day8 in sorted(os.listdir(self.erased_root)):
            daydir = os.path.join(self.erased_root, day8)
            if not os.path.isdir(daydir) or len(day8) != 8 or not day8.isdigit():
                continue
            for dirpath, _dirs, files in os.walk(daydir):
                for fn in files:
                    p = os.path.join(dirpath, fn)
                    if p.endswith('.tmp'):
                        continue
                    rel = os.path.relpath(p, daydir).replace(os.sep, '/')
                    info = self._sid_info_from_marker(rel)
                    if info is None:
                        continue  # чужой/некорректный файл — не трогаем
                    # (1) spool-каталог ещё есть -> маркер нужен spool_gc
                    if os.path.isdir(
                            session_dir_path(self.spool_root, info.store,
                                             info.day8, info.sid)):
                        continue
                    # (2) возраст маркера
                    age_days = self._marker_age_days(p, now)
                    if age_days is None or age_days <= keep_days:
                        continue  # свежий (или возраст неизвестен) -> ждём
                    try:
                        os.unlink(p)
                        self.stats['markers_pruned'] += 1
                    except OSError:
                        pass

    def _marker_age_days(self, p: str, now: datetime) -> Optional[float]:
        """Возраст маркера в днях по erased_at_utc из JSON; fallback — mtime.
        None, если и то, и другое не прочитать."""
        try:
            with open(p) as f:
                data = json.load(f)
            ts = datetime.fromisoformat(data['erased_at_utc'])
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            return (now - ts).total_seconds() / 86400.0
        except Exception:  # noqa: BLE001 — битый/чужой файл: только mtime
            try:
                mtime = datetime.fromtimestamp(os.path.getmtime(p),
                                               tz=timezone.utc)
                return (now - mtime).total_seconds() / 86400.0
            except OSError:
                return None

    # ---------------- основная логика ----------------
    def sync_keys(self, keys: List[str]) -> None:
        """Обработать набор ПОДТВЕРЖДЕННО удалённых S3-ключей (один чистый
        batch delete_objects). Идемпотентно; не бросает исключений."""
        self.stats['batches'] += 1
        by_sid: Dict[str, List[KeyInfo]] = {}
        for k in keys:
            info = parse_session_key(k)
            if info is None:
                self.stats['parse_errors'] += 1
                logger.error('SPOOL_SYNC_PARSE_ERROR key=%s — локальная копия '
                             'не определена однозначно, не трогаю', k)
                continue
            by_sid.setdefault(info.sid, []).append(info)

        gate_cache: Dict[Tuple[str, str], Optional[bool]] = {}
        for sid, infos in by_sid.items():
            info = infos[0]
            self.stats['sessions_total'] += 1
            prefix_empty = self._s3_prefix_empty(sid)
            if prefix_empty is None:
                # неизвестный результат S3-listing — НИЧЕГО не удаляем,
                # маркер НЕ пишем (стёртость не подтверждена)
                logger.warning('SPOOL_SYNC_SKIP_UNKNOWN sid=%s (S3-listing '
                               'unknown) — локальные копии не трогаю', sid)
                continue

            gkey = (info.store, info.day)
            if gkey not in gate_cache:
                gate_cache[gkey] = self.gate.finalized_idle(*gkey) \
                    if self.gate is not None else None

            if prefix_empty:
                # Сессия полностью стёрта из S3 (все её объекты удалены,
                # в т.ч. в предыдущих запусках) -> маркер (персистентный
                # факт для spool_gc) + локальная очистка, если гейт пуст.
                self.stats['sessions_erased_confirmed'] += 1
                g = gate_cache[gkey]
                d = session_dir_path(self.spool_root, info.store,
                                     info.day8, sid)
                if g is True:
                    self._write_marker(info, len(infos), True, None)
                    if os.path.isdir(d):
                        size = _dir_size(d)
                        shutil.rmtree(d, ignore_errors=True)
                        if not os.path.isdir(d):
                            self.stats['sessions_removed'] += 1
                            self.stats['bytes_freed'] += size
                            # пустые промежуточные каталоги (sid с '/')
                            remove_empty_parents(d, os.path.join(
                                self.spool_root, NOFILTER))
                            logger.info(
                                'SPOOL_SYNC_SESSION_REMOVED sid=%s freed=%d B '
                                '(S3 подтверждено retention)', sid, size)
                    else:
                        self.stats['missing_dirs'] += 1
                        logger.info(
                            'SPOOL_SYNC_SESSION_MISSING sid=%s (каталога spool '
                            'нет — уже очищен/не спулен)', sid)
                elif g is False:
                    self._write_marker(info, len(infos), False,
                                       'not_finalized_idle')
                    self.stats['sessions_skipped_not_idle'] += 1
                    logger.info(
                        'SPOOL_SYNC_SKIP_NOT_IDLE sid=%s store=%s day=%s — '
                        'S3 стёрто, spool оставлен (единственная копия, '
                        'незавершённая работа); маркер записан, spool_gc '
                        'очистит после finalized+idle', sid, info.store,
                        info.day)
                else:
                    self._write_marker(info, len(infos), False,
                                       'gate_unknown')
                    self.stats['sessions_skipped_gate_unknown'] += 1
                    logger.warning(
                        'SPOOL_SYNC_SKIP_GATE_UNKNOWN sid=%s — состояние '
                        'задач неизвестно (БД live_dd недоступна), spool '
                        'оставлен; маркер записан', sid)
            else:
                # Частичная стёртость: в S3 остались объекты сессии (cutoff
                # разрезал сессию по LastModified). Удаляем ТОЛЬКО локальные
                # копии подтверждённо удалённых чанков; pcm.wav/meta.json/
                # остальные чанки не трогаем. Маркера нет (сессия не стёрта).
                g = gate_cache[gkey]
                if g is True:
                    for c in infos:
                        p = chunk_local_path(self.spool_root, info.store,
                                             info.day8, sid, c.chunk_id)
                        if os.path.isfile(p):
                            os.unlink(p)
                            self.stats['chunks_removed'] += 1
                        else:
                            self.stats['chunks_missing'] += 1
                    self.stats['partial_sessions'] += 1
                    logger.info(
                        'SPOOL_SYNC_PARTIAL sid=%s removed_chunks=%d '
                        '(часть сессии ещё в S3; pcm/meta не тронуты)',
                        sid, len(infos))
                else:
                    self.stats['partial_sessions_kept'] += 1
                    logger.info(
                        'SPOOL_SYNC_PARTIAL_KEPT sid=%s (гейт=%s — локальные '
                        'копии не тронуты)', sid, 'idle' if g is True else g)
