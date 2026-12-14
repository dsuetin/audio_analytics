"""live_dd.s3io — S3-клиенты (boto3), live-diarization.

* src-бакет LIVE_S3_BUCKET (audio-sessions) — ТОЛЬКО чтение (исходное
  аудио production не трогаем, не удаляем, не модифицируем);
* art-бакет LIVE_S3_ART_BUCKET (diarization-daily) — наши артефакты:
  копия daily JSON (опционально: если бакет недоступен — warning,
  host-файл остаётся источником).

Discovery: список СЕССИЙНЫХ директорий дня (Delimiter="/", CommonPrefixes,
~16 страниц на день ВСЕХ магазинов) + список чанков только новых сессий
(1 страница). МинIO-quirk с list_objects_v2-продолжением не воспроизведён
(продолжение работает, проверено 2026-12-05).
"""
from __future__ import annotations

import logging
import time
from typing import Dict, Iterator, List, Optional

import boto3
from botocore.config import Config as BotoConfig

from .config import Config
from .sidutil import sid_store

log = logging.getLogger("ld.s3")


def _client(endpoint: str, key: str, secret: str):
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=key,
        aws_secret_access_key=secret,
        config=BotoConfig(
            retries={"max_attempts": 4, "mode": "adaptive"},
            s3={"addressing_style": "path"},
            connect_timeout=10,
            read_timeout=120,
            # пул соединений 10 -> 50: несколько потоков discovery
            # (catch-up, периодическая ревизия, основной цикл) + по 8
            # download-воркеров на сессию делят ОДИН клиент; дефолтный
            # пул 10 даёт «pool full, discarding connection» и лишние
            # TCP-хендшейки (регрессия 2026-12-09: медленный catch-up).
            max_pool_connections=50,
        ),
    )


class S3IO:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.src = _client(cfg.s3_src_endpoint, cfg.s3_key, cfg.s3_secret)
        self.art = _client(cfg.s3_art_endpoint, cfg.s3_key, cfg.s3_secret)
        self._art_ok: Optional[bool] = None

    # ---------------- readiness ----------------
    def ping(self) -> None:
        self.src.head_bucket(Bucket=self.cfg.s3_src_bucket)

    def _ensure_art_bucket(self) -> bool:
        if not self.cfg.s3_art_enabled:
            return False
        if self._art_ok is not None:
            return self._art_ok
        try:
            try:
                self.art.head_bucket(Bucket=self.cfg.s3_art_bucket)
            except Exception:  # noqa: BLE001
                self.art.create_bucket(Bucket=self.cfg.s3_art_bucket)
            self._art_ok = True
            log.info("s3: art-бакет %s доступен", self.cfg.s3_art_bucket)
        except Exception as e:  # noqa: BLE001
            self._art_ok = False
            log.warning("s3: art-бакет %s недоступен (%s) — S3-копии "
                        "daily JSON отключены (host-файл — источник)",
                        self.cfg.s3_art_bucket, e)
        return self._art_ok

    # ---------------- src (read-only) ----------------
    def get_src(self, key: str) -> bytes:
        t0 = time.monotonic()
        obj = self.src.get_object(Bucket=self.cfg.s3_src_bucket, Key=key)
        data = obj["Body"].read()
        log.debug("s3: GET %s (%d bytes, %.2fs)", key, len(data),
                  time.monotonic() - t0)
        return data

    def head_src(self, key: str) -> dict:
        return self.src.head_object(Bucket=self.cfg.s3_src_bucket, Key=key)

    def list_day_session_dirs(self, day8: str) -> List[str]:
        """Все СЕССИЙНЫЕ директории дня (все магазины):
        ['audio/<day8>-.../<...>/', ...] по CommonPrefixes (страницами)."""
        base = f"{self.cfg.s3_src_prefix}/{day8}-"
        out: List[str] = []
        cont: Optional[str] = None
        while True:
            kw = {"Bucket": self.cfg.s3_src_bucket,
                  "Prefix": base, "Delimiter": "/", "MaxKeys": 1000}
            if cont:
                kw["ContinuationToken"] = cont
            r = self.src.list_objects_v2(**kw)
            out += [p["Prefix"] for p in r.get("CommonPrefixes", [])]
            if not r.get("IsTruncated"):
                return out
            cont = r.get("NextContinuationToken")

    def list_all_session_dirs(self) -> List[str]:
        """Полная ревизия: ВСЕ сессионные директории ВСЕХ дней/магазинов
        (CommonPrefixes, страницами). Для S3-ревизии (источник правды):
        восстановление пропущенных Kafka-событий + авто-детект магазинов."""
        base = f"{self.cfg.s3_src_prefix}/"
        out: List[str] = []
        cont: Optional[str] = None
        while True:
            kw = {"Bucket": self.cfg.s3_src_bucket,
                  "Prefix": base, "Delimiter": "/", "MaxKeys": 1000}
            if cont:
                kw["ContinuationToken"] = cont
            r = self.src.list_objects_v2(**kw)
            out += [p["Prefix"] for p in r.get("CommonPrefixes", [])]
            if not r.get("IsTruncated"):
                return out
            cont = r.get("NextContinuationToken")

    def list_session_chunks(self, sid: str) -> List[Dict]:
        """Чанки одной сессии: [{chunk_id, s3_key, size_bytes}] (1 страница;
        сессии ~20-30 объектов; защита от truncation — ошибка)."""
        r = self.src.list_objects_v2(
            Bucket=self.cfg.s3_src_bucket, Prefix=f"{self.cfg.s3_src_prefix}/"
            f"{sid}/", MaxKeys=1000)
        if r.get("IsTruncated"):
            raise RuntimeError(f"{sid}: listing truncated (>1000 чанков)")
        out: List[Dict] = []
        for o in r.get("Contents", []):
            key = o["Key"]
            fname = key.rsplit("/", 1)[-1]
            if not fname.endswith(".wav"):
                continue
            try:
                cid = int(fname[:-4])
            except ValueError:
                continue
            out.append({"chunk_id": cid, "s3_key": key,
                        "size_bytes": int(o["Size"])})
        out.sort(key=lambda x: x["chunk_id"])
        return out

    # ---------------- art (write) ----------------
    def put_artifact(self, key: str, data: bytes,
                     content_type: str = "application/json") -> bool:
        if not self._ensure_art_bucket():
            return False
        try:
            self.art.put_object(Bucket=self.cfg.s3_art_bucket, Key=key,
                                Body=data, ContentType=content_type)
            return True
        except Exception as e:  # noqa: BLE001
            log.warning("s3: PUT %s/%s не удался (%s)",
                        self.cfg.s3_art_bucket, key, e)
            return False

    def get_artifact(self, key: str) -> bytes:
        r = self.art.get_object(Bucket=self.cfg.s3_art_bucket, Key=key)
        return r["Body"].read()


def store_of_sid(sid: str) -> str:
    return sid_store(sid)
