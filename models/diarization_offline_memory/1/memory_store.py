"""SQLite-backed speaker memory для `diarization_offline_memory`.

Ключ памяти: "{business_date}_{store_id}". Одна БД на путь; таблицы
скоуплены по key. Атомарность: обработка файла = одна транзакция (дизайн §6).

Потоки (Stage 11, 2026-11-15): все обращения к store делает ОДИН
event-loop-поток Triton-бэкенда (instance count=1). Сериализацию секции
«считать реестр → matching → присвоить ID → коммит» обеспечивает per-key
asyncio.Lock в model_impl (пространство глобальных ID пер-ключевое, поэтому
достаточно сериализации внутри ключа). sqlite-соединение общее на поток;
WAL + busy_timeout=30s — для внешних читателей (backup API, проверки).

Политика старта (Stage 9, 2026-11-15 — персистентное хранилище):
  * путь БД — явный (model_impl: env `DIARIZATION_MEMORY_DB` > параметр
    config `memory_dir`); абсолютный путь обязателен;
  * явный путь (require_existing=True, т.е. задан через env):
    БД ОБЯЗАНА существовать; её отсутствие = явный отказ запуска —
    запрет молча создавать новую пустую БД «вместо недоступной
    существующей» (свежая установка: сначала создать файл БД, см.
    MOUNT.md/отчёт Stage 9);
  * fallback-путь (параметр config, env не задан): каталог/БД могут
    создаваться (container-local режим, fresh install);
  * создать/писать невозможно — явная ошибка (RuntimeError, load не
    произойдёт);
  * БД отсутствует, НО найден legacy-реестр
    (`/tmp/diar_memory/diar_memory.db`) с данными — ОТКАЗ: нельзя молча
    потерять связь с существующим реестром;
  * БД существует — `integrity_check` при открытии; повреждение = отказ
    запуска (без авто-репары и без «замены новой пустой»);
  * write-тест при старте; лог фактического пути и размера реестра.

Только stdlib (sqlite3) + numpy.
"""
import logging
import os
import sqlite3
import time

import numpy as np

SCHEMA = """
CREATE TABLE IF NOT EXISTS speakers(
  key TEXT NOT NULL,
  global_id INTEGER NOT NULL,
  centroid BLOB,
  obs_count INTEGER NOT NULL DEFAULT 0,
  file_count INTEGER NOT NULL DEFAULT 0,
  files TEXT NOT NULL DEFAULT '',
  first_seen_s REAL,
  last_seen_s REAL,
  mean_pair_cos REAL,
  min_best_cos REAL,
  max_best_cos REAL,
  intra_sum REAL NOT NULL DEFAULT 0,
  intra_n INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY(key, global_id)
);
CREATE TABLE IF NOT EXISTS speaker_refs(
  key TEXT NOT NULL,
  global_id INTEGER NOT NULL,
  emb BLOB,
  source_file TEXT,
  abs_begin_ms INTEGER,
  abs_end_ms INTEGER,
  added_at TEXT,
  PRIMARY KEY(key, global_id, source_file, abs_begin_ms, abs_end_ms)
);
CREATE TABLE IF NOT EXISTS processed_files(
  key TEXT NOT NULL,
  file_id TEXT NOT NULL,
  sha256 TEXT,
  processed_at TEXT,
  file_start_ms INTEGER NOT NULL DEFAULT 0,
  n_segments INTEGER,
  n_new_speakers INTEGER,
  response_json BLOB,
  meta_json TEXT,
  PRIMARY KEY(key, file_id)
);
CREATE INDEX IF NOT EXISTS idx_speaker_refs_key_gid
  ON speaker_refs(key, global_id, abs_begin_ms);
-- Stage 12: состояние дня (lifecycle). 'open' — день открыт (есть/будут
-- файлы), 'finished' — день завершён (finish_day), реестр иммутабилен:
-- новые файлы запрещены, пока не new_day (с confirm_reset).
CREATE TABLE IF NOT EXISTS day_state(
  key TEXT PRIMARY KEY,
  state TEXT NOT NULL,
  opened_at TEXT,
  finished_at TEXT,
  updated_at TEXT
);
"""

# Legacy-место реестра (до Stage 9): writable layer Triton-контейнера.
# Используется ТОЛЬКО в проверке «не потерять существующий реестр молча».
LEGACY_DB_PATH = "/tmp/diar_memory/diar_memory.db"

CENTROID_DIM = 256


def pack_vec(v):
    """(256,) f32 -> BLOB; None -> None (NULL). Мусор в БД не пишется."""
    if v is None:
        return None
    a = np.asarray(v, dtype=np.float32)
    if a.size != CENTROID_DIM:
        raise ValueError(
            f"pack_vec: ожидался вектор {CENTROID_DIM}d, получен {a.shape}")
    return a.tobytes()


def unpack_vec(b):
    return np.frombuffer(b, dtype=np.float32)


def _legacy_speaker_count(legacy_path):
    """Число строк speakers в legacy-БД (read-only). -1 — не прочитана."""
    try:
        c = sqlite3.connect(f"file:{legacy_path}?mode=ro", uri=True)
        try:
            return c.execute("SELECT COUNT(*) FROM speakers").fetchone()[0]
        finally:
            c.close()
    except sqlite3.Error:
        return -1


def _registry_counts(conn):
    def one(q):
        return conn.execute(q).fetchone()[0]
    return (
        one("SELECT COUNT(*) FROM (SELECT DISTINCT key FROM ("
            "SELECT key FROM speakers UNION SELECT key FROM processed_files))"),
        one("SELECT COUNT(*) FROM speakers"),
        one("SELECT COUNT(*) FROM speaker_refs"),
        one("SELECT COUNT(*) FROM processed_files"),
    )


class MemoryStore:
    """SQLite-реестр спикеров с атомарным коммитом результата файла."""

    def __init__(self, db_path, ref_cap=512, require_existing=False):
        if not os.path.isabs(db_path):
            raise RuntimeError(
                f"DIARIZATION_MEMORY: путь БД должен быть абсолютным: "
                f"{db_path!r}")
        self.path = db_path
        self.ref_cap = int(ref_cap)
        self.require_existing = bool(require_existing)
        created_new = False

        # --- 1) БД отсутствует ---
        if not os.path.exists(db_path):
            # 1a) явный путь (env): создание пустой БД запрещено —
            # молча потерять связь с существующим реестром нельзя.
            if self.require_existing:
                raise RuntimeError(
                    f"DIARIZATION_MEMORY: БД по явно указанному пути "
                    f"{db_path} не найдена. Создание новой пустой БД по "
                    f"явному пути запрещено: проверьте bind mount / "
                    f"восстановите БД из backup (Stage 13). Свежая "
                    f"установка: создайте файл БД на хосте заранее "
                    f"(см. отчёт Stage 9).")
            # 1b) БД по fallback-пути отсутствует, но legacy-реестр с
            # данными найден — не терять его молча.
            if (os.path.abspath(db_path) != os.path.abspath(LEGACY_DB_PATH)
                    and os.path.exists(LEGACY_DB_PATH)):
                n_legacy = _legacy_speaker_count(LEGACY_DB_PATH)
                if n_legacy != 0:
                    raise RuntimeError(
                        f"DIARIZATION_MEMORY: по пути {db_path} БД "
                        f"отсутствует, но по legacy-путью "
                        f"{LEGACY_DB_PATH} найден реестр с speakers="
                        f"{n_legacy}. Создание новой пустой БД запрещено: "
                        f"сначала перенесите legacy-реестр в персистентное "
                        f"хранилище (Stage 9, см. отчёт).")
            created_new = True

        # --- 2) каталог: существует или создаётся (только при новой БД;
        # для существующей БД каталог заведомо есть) ---
        if created_new:
            parent = os.path.dirname(db_path)
            if parent and not os.path.isdir(parent):
                try:
                    os.makedirs(parent, exist_ok=True)
                except OSError as e:
                    raise RuntimeError(
                        f"DIARIZATION_MEMORY: невозможно создать каталог "
                        f"{parent}: {e}")

        # --- 3) открытие ---
        try:
            self.conn = sqlite3.connect(
                db_path, check_same_thread=False, timeout=30.0)
        except sqlite3.Error as e:
            raise RuntimeError(
                f"DIARIZATION_MEMORY: не удалось открыть БД {db_path}: {e}")
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute("PRAGMA busy_timeout=30000")
        try:
            self.conn.executescript(SCHEMA)
            self.conn.commit()
        except sqlite3.Error as e:
            self.conn.close()
            raise RuntimeError(
                f"DIARIZATION_MEMORY: инициализация схемы {db_path}: {e}")

        # --- 4) целостность существующей БД ---
        if not created_new:
            ic = self.conn.execute("PRAGMA integrity_check").fetchone()[0]
            if ic != "ok":
                self.conn.close()
                raise RuntimeError(
                    f"DIARIZATION_MEMORY: БД {db_path} повреждена "
                    f"(integrity_check={ic!r}); запуск запрещён — "
                    f"восстановите из backup (Stage 13).")

        # --- 5) write-тест ---
        try:
            with self.conn:
                self.conn.execute(
                    "CREATE TABLE IF NOT EXISTS _diar_mem_write_probe"
                    "(x INTEGER)")
                self.conn.execute(
                    "INSERT INTO _diar_mem_write_probe VALUES(1)")
                self.conn.execute("DELETE FROM _diar_mem_write_probe")
                self.conn.execute("DROP TABLE _diar_mem_write_probe")
        except sqlite3.Error as e:
            self.conn.close()
            raise RuntimeError(
                f"DIARIZATION_MEMORY: БД {db_path} не доступна для записи: "
                f"{e}")

        self.is_new = created_new
        (self.n_keys, self.n_speakers,
         self.n_refs, self.n_files) = _registry_counts(self.conn)
        logging.info(
            "DIARIZATION_MEMORY: opened %s (new=%s) keys=%d speakers=%d "
            "refs=%d files=%d", db_path, created_new, self.n_keys,
            self.n_speakers, self.n_refs, self.n_files)

    @staticmethod
    def make_key(business_date, store_id):
        # Полное store_id БЕЗ 31-char truncation (дизайн §4.1: truncation
        # касается только имён листов Excel).
        return "{}_{}".format(business_date, store_id)

    # ------------------------------------------------------------------ reset
    def reset(self, key):
        """Полный сброс реестра ключа (используется с явным подтверждением,
        см. Stage 12: new_day не должен стирать существующий день молча).
        Stage 12: сбрасывает и состояние дня (day_state)."""
        with self.conn:
            self.conn.execute("DELETE FROM speakers WHERE key=?", (key,))
            self.conn.execute("DELETE FROM speaker_refs WHERE key=?", (key,))
            self.conn.execute(
                "DELETE FROM processed_files WHERE key=?", (key,))
            self.conn.execute("DELETE FROM day_state WHERE key=?", (key,))

    # ------------------------------------------------- day lifecycle (Stage 12)
    def day_get(self, key):
        """Состояние дня: {'state','opened_at','finished_at'} или None."""
        row = self.conn.execute(
            "SELECT state, opened_at, finished_at FROM day_state WHERE key=?",
            (key,)).fetchone()
        if row is None:
            return None
        return {"state": row[0], "opened_at": row[1], "finished_at": row[2]}

    def day_has_data(self, key):
        """Есть ли у ключа данные (спикеры или обработанные файлы).

        legacy-ключи (Stage 9–11) не имеют строки day_state, но данные есть —
        они трактуются как открытый день (авто-исцеление при следующем
        commit_file).
        """
        if self.conn.execute(
                "SELECT 1 FROM speakers WHERE key=? LIMIT 1",
                (key,)).fetchone():
            return True
        return self.conn.execute(
            "SELECT 1 FROM processed_files WHERE key=? LIMIT 1",
            (key,)).fetchone() is not None

    def day_close(self, key):
        """Открыть (если нет) и закрыть день в одной транзакции.

        Stage 12, кэш-путь: finish_day повторной (идемпотентной) отправки
        файла — файл уже закоммичен, осталось пометить день завершённым.
        Идемпотентно: повторный вызов на finished-день — no-op.
        """
        now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        with self.conn:
            self.conn.execute(
                """INSERT INTO day_state(key, state, opened_at, updated_at)
                   VALUES(?, 'open', ?, ?)
                   ON CONFLICT(key) DO NOTHING""", (key, now, now))
            self.conn.execute(
                """UPDATE day_state
                   SET state='finished', finished_at=?, updated_at=?
                   WHERE key=?""", (now, now, key))

    def key_counts(self, key):
        """(n_speakers, n_processed_files) ключа — для сообщений/отладки."""
        n_sp = self.conn.execute(
            "SELECT COUNT(*) FROM speakers WHERE key=?", (key,)).fetchone()[0]
        n_fl = self.conn.execute(
            "SELECT COUNT(*) FROM processed_files WHERE key=?",
            (key,)).fetchone()[0]
        return n_sp, n_fl

    # ------------------------------------------------------------- idempotency
    def get_processed(self, key, file_id):
        cur = self.conn.execute(
            "SELECT response_json, meta_json, sha256, processed_at "
            "FROM processed_files WHERE key=? AND file_id=?", (key, file_id))
        row = cur.fetchone()
        if row is None:
            return None
        return {"response_json": row[0], "meta_json": row[1],
                "sha256": row[2], "processed_at": row[3]}

    def list_processed(self, key):
        cur = self.conn.execute(
            "SELECT file_id, sha256, processed_at, file_start_ms, "
            "n_segments, n_new_speakers "
            "FROM processed_files WHERE key=? ORDER BY file_start_ms", (key,))
        return [{"file_id": r[0], "sha256": r[1], "processed_at": r[2],
                 "file_start_ms": r[3], "n_segments": r[4],
                 "n_new_speakers": r[5]} for r in cur.fetchall()]

    # ------------------------------------------------------------------ read
    def load_speakers(self, key):
        """{gid: {"centroid": (256,) f32 or None, "refs": (k,256) f64 or None,
                  "ref_begin_ms": [..] (порядок = ORDER BY abs_begin_ms),
                  "obs_count", "file_count", "files": [..],
                  "first_seen_s", "last_seen_s", "mean_pair_cos",
                  "min_best_cos", "max_best_cos", "intra_sum", "intra_n"}}"""
        out = {}
        cur = self.conn.execute(
            "SELECT global_id, centroid, obs_count, file_count, files, "
            "first_seen_s, last_seen_s, mean_pair_cos, min_best_cos, "
            "max_best_cos, intra_sum, intra_n FROM speakers WHERE key=? "
            "ORDER BY global_id", (key,))
        for (gid, centroid, obs, fcnt, files, first, last,
             mpair, minc, maxc, isum, in_) in cur.fetchall():
            rc = self.conn.execute(
                "SELECT emb, abs_begin_ms FROM speaker_refs "
                "WHERE key=? AND global_id=? ORDER BY abs_begin_ms",
                (key, gid))
            ref_rows = rc.fetchall()
            vecs = [r[0] for r in ref_rows]
            bms = [int(r[1]) for r in ref_rows]
            centroid_vec = None
            if centroid is not None:
                c = np.frombuffer(centroid, dtype=np.float32)
                if c.size == CENTROID_DIM:
                    centroid_vec = c
                else:
                    # повреждённый centroid (legacy NaN-4B, BUG-1 Stage 8):
                    # не прогонять в коммит — центр пересчитается из refs
                    logging.warning(
                        "DIARIZATION_MEMORY: corrupt centroid key=%s gid=%s "
                        "(len=%d) — treated as None", key, gid, len(centroid))
            out[int(gid)] = {
                "centroid": centroid_vec,
                "refs": (np.stack([unpack_vec(v) for v in vecs])
                         .astype(np.float64) if vecs else None),
                "ref_begin_ms": bms,
                "obs_count": int(obs), "file_count": int(fcnt),
                "files": files.split("|") if files else [],
                "first_seen_s": first, "last_seen_s": last,
                "mean_pair_cos": mpair, "min_best_cos": minc,
                "max_best_cos": maxc,
                "intra_sum": float(isum or 0.0), "intra_n": int(in_ or 0),
            }
        return out

    def next_id(self, key):
        cur = self.conn.execute(
            "SELECT COALESCE(MAX(global_id), 0) FROM speakers WHERE key=?", (key,))
        return cur.fetchone()[0] + 1

    # ------------------------------------------------------------------ write
    def commit_file(self, key, file_id, sha256, speakers, ref_additions,
                    response_bytes, meta_json, n_segments, n_new_speakers,
                    file_start_ms=0, day_finish=False):
        """Атомарный коммит результата одного файла.

        speakers:       {gid: {centroid: (256,) np or None, obs_count,
                                file_count, files: [file_id], first_seen_s,
                                last_seen_s, mean_pair_cos, min_best_cos,
                                max_best_cos, intra_sum, intra_n}}
                         — ПОЛНОЕ итоговое состояние (model уже смержил с
                         ранее загруженным реестром; замена целиком — модель
                         владеет merge-логикой, БД — только атомарное
                         хранилище). centroid=None пишется как NULL.
        ref_additions:  {gid: [(emb (256,) float, abs_begin_ms, abs_end_ms),
                                ...]} — окна ABSOLUTНЫЕ (время в дне; модель
                         добавила file_start_ms к локальным окнам файла).
        day_finish:     True (finish_day) — в ТОЙ ЖЕ транзакции, что коммит
                        файла: открыть день (если строки day_state нет) и
                        пометить завершённым. «День из одного файла» и
                        «закрыть после последнего файла» атомарны с коммитом
                        (Stage 12).
        """
        now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        with self.conn:
            for gid, sp in speakers.items():
                self.conn.execute(
                    """INSERT INTO speakers(key, global_id, centroid, obs_count,
                       file_count, files, first_seen_s, last_seen_s, mean_pair_cos,
                       min_best_cos, max_best_cos, intra_sum, intra_n)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
                       ON CONFLICT(key, global_id) DO UPDATE SET
                         centroid=excluded.centroid,
                         obs_count=excluded.obs_count,
                         file_count=excluded.file_count,
                         files=excluded.files,
                         first_seen_s=excluded.first_seen_s,
                         last_seen_s=excluded.last_seen_s,
                         mean_pair_cos=excluded.mean_pair_cos,
                         min_best_cos=excluded.min_best_cos,
                         max_best_cos=excluded.max_best_cos,
                         intra_sum=excluded.intra_sum,
                         intra_n=excluded.intra_n""",
                    (key, int(gid), pack_vec(sp.get("centroid")),
                     int(sp["obs_count"]), int(sp["file_count"]),
                     "|".join(sp["files"]), sp["first_seen_s"],
                     sp["last_seen_s"], sp["mean_pair_cos"],
                     sp["min_best_cos"], sp["max_best_cos"],
                     float(sp["intra_sum"]), int(sp["intra_n"])))
            for gid, refs in ref_additions.items():
                for emb, b_ms, e_ms in refs:
                    self.conn.execute(
                        """INSERT OR IGNORE INTO speaker_refs(key, global_id, emb,
                           source_file, abs_begin_ms, abs_end_ms, added_at)
                           VALUES(?,?,?,?,?,?,?)""",
                        (key, int(gid), pack_vec(emb), file_id,
                         int(b_ms), int(e_ms), now))
                # FIFO-cap: оставляем самые свежие REF_CAP (по времени в дне)
                self.conn.execute(
                    """DELETE FROM speaker_refs WHERE key=? AND global_id=? AND
                       rowid NOT IN (
                         SELECT rowid FROM speaker_refs
                         WHERE key=? AND global_id=?
                         ORDER BY abs_begin_ms DESC LIMIT ?)""",
                    (key, int(gid), key, int(gid), self.ref_cap))
            self.conn.execute(
                """INSERT INTO processed_files(key, file_id, sha256,
                   processed_at, file_start_ms, n_segments, n_new_speakers,
                   response_json, meta_json) VALUES(?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(key, file_id) DO UPDATE SET
                     sha256=excluded.sha256,
                     processed_at=excluded.processed_at,
                     file_start_ms=excluded.file_start_ms,
                     n_segments=excluded.n_segments,
                     n_new_speakers=excluded.n_new_speakers,
                     response_json=excluded.response_json,
                     meta_json=excluded.meta_json""",
                (key, file_id, sha256, now, int(file_start_ms),
                 int(n_segments), int(n_new_speakers),
                 bytes(response_bytes),
                 meta_json))
            if day_finish:
                # открыть (если нет) + закрыть в той же транзакции (Stage 12)
                self.conn.execute(
                    """INSERT INTO day_state(key, state, opened_at, updated_at)
                       VALUES(?, 'open', ?, ?)
                       ON CONFLICT(key) DO NOTHING""", (key, now, now))
                self.conn.execute(
                    """UPDATE day_state
                       SET state='finished', finished_at=?, updated_at=?
                       WHERE key=?""", (now, now, key))
            else:
                # legacy-ключ (Stage 9–11, без строки дня) — авто-исцеление:
                # после любого успешного коммита состояние дня существует.
                # 'finished' не затирается (ON CONFLICT DO NOTHING), и на
                # finished-день новые файлы не доходят (проверка в модели).
                self.conn.execute(
                    """INSERT INTO day_state(key, state, opened_at, updated_at)
                       VALUES(?, 'open', ?, ?)
                       ON CONFLICT(key) DO NOTHING""", (key, now, now))

    # ------------------------------------------------------------------- dump
    def dump_info(self, key):
        """Человекочитаемый дамп реестра (для UI/отладки)."""
        spks = self.load_speakers(key)
        out = []
        for gid in sorted(spks.keys()):
            sp = spks[gid]
            out.append({
                "global_id": gid,
                "obs_count": sp["obs_count"],
                "file_count": sp["file_count"],
                "files": sp["files"],
                "first_seen_s": sp["first_seen_s"],
                "last_seen_s": sp["last_seen_s"],
                "n_refs": 0 if sp["refs"] is None else len(sp["refs"]),
                "mean_pair_cos": sp["mean_pair_cos"],
                "min_best_cos": sp["min_best_cos"],
                "max_best_cos": sp["max_best_cos"],
            })
        return {"key": key, "n_speakers": len(out), "speakers": out,
                "processed_files": self.list_processed(key)}

    def close(self):
        try:
            self.conn.close()
        except Exception:
            pass
