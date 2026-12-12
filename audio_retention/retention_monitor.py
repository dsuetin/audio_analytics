#!/usr/bin/env python3
"""
Audio Retention Monitor

Deletes audio objects from the MinIO bucket that are older than a configured
retention period (default: 7 days), once a day at 03:00 Europe/Moscow.

Design (fixed 2026-11-25, see reports/retention/AUDIT_2026-11-25.md):

  * schedule: zoneinfo-based, next run strictly after `now` (the old
    implementation had an unreachable run branch and never ran automatically);
  * catch-up: if the most recent scheduled target was missed (downtime),
    exactly ONE up-to-date run is scheduled shortly after start (never a
    series of back-to-back runs for missed days);
  * cutoff: `now(UTC) - retention_days`, timezone-aware, recomputed at run
    start and again before deletion (the cutoff only moves forward, so a
    manifest built at scan time stays valid for deletion);
  * key classification: generalized parser — audio chunks are
    `audio/<session_id...>/NNNNNN.wav` where session_id starts with
    `YYYYMMDD-HHMMSS-` and ends with `-<uuid>` and MAY contain '/' (store
    names with slashes). Unknown keys are NEVER deleted; they are written to
    an exclusions journal;
  * two-phase runs: scan -> manifest on disk -> safety gate (manifest
    freshness, absolute sane limits, bucket-fraction limit, anomaly vs run
    history, HEAD spot-check of sampled candidates) -> batched deletion with
    a per-batch journal and stop-on-error;
  * dry-run: reports `would_delete`/`would_delete_bytes`, never calls
    delete_objects, never inflates `deleted`;
  * concurrency: atomic O_CREAT|O_EXCL file lock with stale-lock takeover
    (age + PID liveness);
  * resilience: a failed run never kills the scheduler; SIGTERM stops
    cleanly after the current run;
  * reporting: per-run Markdown + JSON report outside /mnt/data
    (REPORT_DIR), history.json for anomaly detection, RETENTION_* log events.

No secrets (credentials) are ever written to logs or reports.
"""

import json
import logging
import os
import random
import re
import signal
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional, Tuple
from zoneinfo import ZoneInfo

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

import spool_sync

# ---------------------------------------------------------------------------
# Configuration (environment)
# ---------------------------------------------------------------------------
S3_ENDPOINT_URL = os.environ.get('S3_ENDPOINT_URL', 'http://minio:9000')
S3_ACCESS_KEY_ID = os.environ.get('S3_ACCESS_KEY_ID', 'minioadmin')
S3_SECRET_ACCESS_KEY = os.environ.get('S3_SECRET_ACCESS_KEY', 'minioadmin')
S3_BUCKET = os.environ.get('S3_BUCKET', 'audio-sessions')
AUDIO_RETENTION_DAYS = float(os.environ.get('AUDIO_RETENTION_DAYS', '7'))
TIMEZONE = os.environ.get('TIMEZONE', 'Europe/Moscow')
DRY_RUN = os.environ.get('DRY_RUN', 'true').lower() == 'true'
LOG_FILE = os.environ.get('LOG_FILE', '/var/log/audio_retention/retention.log')
LOCK_FILE = os.environ.get('LOCK_FILE', '/var/lib/audio_retention/retention.lock')
STATE_FILE = os.environ.get('STATE_FILE', '/var/lib/audio_retention/retention_state.json')
SCHEDULE_HOUR = int(os.environ.get('SCHEDULE_HOUR', '3'))
BATCH_SIZE = int(os.environ.get('BATCH_SIZE', '1000'))          # keys per delete_objects call (S3 limit)
MAX_PARALLEL_DELETES = int(os.environ.get('MAX_PARALLEL_DELETES', '10'))  # sub-chunk size inside a batch
DELETE_CHUNK_DELAY = float(os.environ.get('DELETE_CHUNK_DELAY', '0.1'))
REPORT_DIR = Path(os.environ.get('REPORT_DIR', '/var/retention/reports'))
MANIFEST_MAX_AGE_MIN = float(os.environ.get('MANIFEST_MAX_AGE_MIN', '180'))
SANE_MAX_CANDIDATES = int(os.environ.get('SANE_MAX_CANDIDATES', '5000000'))
SANE_MAX_CANDIDATE_BYTES = int(os.environ.get('SANE_MAX_CANDIDATE_BYTES', str(400 * 2 ** 30)))
MAX_BUCKET_FRACTION = float(os.environ.get('MAX_BUCKET_FRACTION', '0.8'))
ANOMALY_RATIO = float(os.environ.get('ANOMALY_RATIO', '5.0'))
ANOMALY_MIN_ABS = int(os.environ.get('ANOMALY_MIN_ABS', '1000'))
HEAD_CHECK_SAMPLES = int(os.environ.get('HEAD_CHECK_SAMPLES', '20'))
CATCHUP_DELAY_SECONDS = float(os.environ.get('CATCHUP_DELAY_SECONDS', '600'))
CATCHUP_MAX_AGE_HOURS = float(os.environ.get('CATCHUP_MAX_AGE_HOURS', '26.0'))  # 24h + 2h grace
LOCK_STALE_SECONDS = float(os.environ.get('LOCK_STALE_SECONDS', str(8 * 3600)))
MOUNT_FOR_DISK = os.environ.get('MOUNT_FOR_DISK', '/')
MANIFEST_KEEP = int(os.environ.get('MANIFEST_KEEP', '14'))
HISTORY_KEEP = int(os.environ.get('HISTORY_KEEP', '30'))

# --- spool sync (2026-12-11): удаление локальных копий live_dd_spool после
# подтверждённого удаления S3. SPOOL_SYNC_ENABLED: auto|true|false.
# auto = вкл., только если <LIVE_SPOOL_DIR>/nofilter смонтирован. ---
LIVE_SPOOL_DIR = os.environ.get('LIVE_SPOOL_DIR', '/spool')
SPOOL_SYNC_ENABLED = os.environ.get('SPOOL_SYNC_ENABLED', 'auto').lower()
LIVE_PG_HOST = os.environ.get('LIVE_PG_HOST', 'postgres')
LIVE_PG_PORT = int(os.environ.get('LIVE_PG_PORT', '5432'))
LIVE_PG_USER = os.environ.get('LIVE_PG_USER', 'speech')
LIVE_PG_PASSWORD = os.environ.get('LIVE_PG_PASSWORD', 'speech')
LIVE_PG_DATABASE = os.environ.get('LIVE_PG_DATABASE', 'live_dd')
LIVE_PG_SCHEMA = os.environ.get('LIVE_PG_SCHEMA', 'live')

# ---------------------------------------------------------------------------
# Timezone / time helpers
# ---------------------------------------------------------------------------
def _resolve_tz(name: str):
    """Resolve IANA timezone; fail fast on unknown zones (no silent UTC fallback)."""
    try:
        return ZoneInfo(name)
    except Exception:
        if name in ('Europe/Moscow', 'MSK'):
            # tzdata missing: Moscow is UTC+3 without DST since 2014
            return timezone(timedelta(hours=3))
        raise ValueError(f"unknown TIMEZONE={name!r} (no tzdata fallback for non-MSK zones)")


SCHEDULE_TZ = _resolve_tz(TIMEZONE)

# Logging
log_dir = Path(LOG_FILE).parent
log_dir.mkdir(parents=True, exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(LOG_FILE)
    ]
)
logger = logging.getLogger(__name__)


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def now_tz() -> datetime:
    return datetime.now(SCHEDULE_TZ)


def next_run_after(now: datetime) -> datetime:
    """Next scheduled run strictly after `now` (SCHEDULE_HOUR:00 in SCHEDULE_TZ)."""
    local = now.astimezone(SCHEDULE_TZ)
    cand = local.replace(hour=SCHEDULE_HOUR, minute=0, second=0, microsecond=0)
    if cand <= local:
        cand += timedelta(days=1)
    return cand


def compute_cutoff(now: Optional[datetime] = None, days: Optional[float] = None) -> datetime:
    """cutoff = now(UTC) - retention_days. Timezone-aware UTC.

    A naive `now` is treated as UTC (never as implicit system-local time),
    so it cannot silently shift the cutoff.
    """
    n = now if now is not None else now_utc()
    if n.tzinfo is None:
        n = n.replace(tzinfo=timezone.utc)
    return n.astimezone(timezone.utc) - timedelta(days=(AUDIO_RETENTION_DAYS if days is None else days))


def _safe_error(e: Exception, limit: int = 300) -> str:
    s = f"{type(e).__name__}: {e}"
    return s[:limit]


# ---------------------------------------------------------------------------
# Key classification
# ---------------------------------------------------------------------------
# Audio chunk:  <NNNNNN.wav>  (6 digits + .wav)
# Session id:   <YYYYMMDD-HHMMSS-...-uuid>  and MAY contain '/' because some
#               store names contain slashes (4- or 5-path-part keys).
_CHUNK_RE = re.compile(r'^\d{6}\.wav$')
_SESSION_RE = re.compile(
    r'^\d{8}-\d{6}-.+-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$')


def classify_key(key: str) -> Tuple[Optional[str], str]:
    """Classify an S3 key.

    Returns (key_date, status) where status is:
      'audio'                  -> known audio chunk, key_date = 'YYYYMMDD' from session id
      'excluded:<reason>'      -> never delete; write to exclusions journal
    """
    parts = key.split('/')
    if len(parts) < 3 or parts[0] != 'audio':
        return None, 'excluded:outside_audio_prefix'
    if not _CHUNK_RE.match(parts[-1]):
        return None, 'excluded:not_wav_chunk'
    session = '/'.join(parts[1:-1])
    if not _SESSION_RE.match(session):
        return None, 'excluded:unknown_session_structure'
    return session[:8], 'audio'


# ---------------------------------------------------------------------------
# File lock (atomic, with stale takeover)
# ---------------------------------------------------------------------------
def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False


class FileLock:
    """Atomic file lock (O_CREAT|O_EXCL) with stale-lock detection."""

    def __init__(self, lock_file: str):
        self.path = Path(lock_file)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.acquired = False

    def _is_stale(self) -> bool:
        data = {}
        try:
            data = json.loads(self.path.read_text())
        except Exception:
            pass
        age = None
        started = data.get('started_utc')
        if started:
            try:
                age = (now_utc() - datetime.fromisoformat(started)).total_seconds()
            except ValueError:
                age = None
        if age is None:
            try:
                age = time.time() - self.path.stat().st_mtime
            except OSError:
                return False
        if age > LOCK_STALE_SECONDS:
            return True
        pid = data.get('pid')
        if isinstance(pid, int) and not _pid_alive(pid):
            return True
        return False

    def acquire(self) -> bool:
        for _ in range(2):
            try:
                fd = os.open(str(self.path), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
                with os.fdopen(fd, 'w') as f:
                    json.dump({'pid': os.getpid(), 'started_utc': now_utc().isoformat()}, f)
                self.acquired = True
                return True
            except FileExistsError:
                if self._is_stale():
                    logger.warning("RETENTION_LOCK_STALE_TAKEOVER path=%s", self.path)
                    try:
                        self.path.unlink()
                    except FileNotFoundError:
                        pass
                    continue
                return False
            except OSError as e:
                logger.error("Failed to create lock file %s: %s", self.path, _safe_error(e))
                return False
        return False

    def release(self) -> None:
        if not self.acquired:
            return
        try:
            data = json.loads(self.path.read_text())
            if data.get('pid') == os.getpid():
                self.path.unlink()
            else:
                logger.error("Lock file %s owned by another pid; not removing", self.path)
        except FileNotFoundError:
            pass
        except Exception as e:
            logger.error("Failed to release lock %s: %s", self.path, _safe_error(e))
        finally:
            self.acquired = False

    def __enter__(self):
        if not self.acquire():
            raise RuntimeError("Failed to acquire lock - another instance may be running")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.release()


# ---------------------------------------------------------------------------
# State / history / disk helpers
# ---------------------------------------------------------------------------
def _load_state() -> dict:
    try:
        return json.loads(Path(STATE_FILE).read_text())
    except Exception:
        return {}


def _save_state(status: str, t_end: datetime) -> None:
    path = Path(STATE_FILE)
    path.parent.mkdir(parents=True, exist_ok=True)
    data = {
        'last_run_utc': t_end.isoformat(),
        'last_status': status,
        'updated_utc': now_utc().isoformat(),
    }
    if status in ('SUCCESS', 'DRY_RUN'):
        data['last_success_utc'] = t_end.isoformat()
    try:
        tmp = str(path) + '.tmp'
        with open(tmp, 'w') as f:
            json.dump(data, f)
        os.replace(tmp, path)
    except OSError as e:
        logger.error("Failed to write state file %s: %s", path, _safe_error(e))


def _load_history(report_dir: Path) -> list:
    try:
        d = json.loads((report_dir / 'history.json').read_text())
        return d if isinstance(d, list) else []
    except Exception:
        return []


def _append_history(report_dir: Path, entry: dict) -> None:
    hist = _load_history(report_dir)
    hist.append(entry)
    hist = hist[-HISTORY_KEEP:]
    try:
        tmp = str(report_dir / 'history.json') + '.tmp'
        with open(tmp, 'w') as f:
            json.dump(hist, f)
        os.replace(tmp, report_dir / 'history.json')
    except OSError as e:
        logger.error("Failed to write history file: %s", _safe_error(e))


def _statvfs(path: str) -> Optional[dict]:
    try:
        st = os.statvfs(path)
        return {
            'free_bytes': st.f_bavail * st.f_frsize,
            'total_bytes': st.f_blocks * st.f_frsize,
            'inodes_total': st.f_files,
            'inodes_free': st.f_ffree,
        }
    except OSError:
        return None


def _prune_old_manifests(dir_path: Path, keep: int) -> None:
    """Keep only the newest `keep` retention_*_manifest.tsv files (and their
    sibling _exclusions.tsv). Strictly scoped to this directory and prefix."""
    try:
        files = sorted(
            (p for p in dir_path.glob('retention_*_manifest.tsv') if p.is_file()),
            key=lambda p: p.stat().st_mtime, reverse=True)
        for p in files[keep:]:
            sibling = p.with_name(p.name.replace('_manifest.tsv', '_exclusions.tsv'))
            for victim in (p, sibling):
                try:
                    victim.unlink()
                except FileNotFoundError:
                    pass
    except OSError as e:
        logger.warning("Manifest prune failed: %s", _safe_error(e))


# ---------------------------------------------------------------------------
# Retention monitor
# ---------------------------------------------------------------------------
class RetentionMonitor:
    """Scans the bucket, builds a manifest, runs the safety gate, deletes (or
    dry-runs) old audio objects, and writes a per-run report."""

    def __init__(self, endpoint_url: str, access_key: str, secret_key: str,
                 bucket: str, retention_days: float, dry_run: bool = True,
                 report_dir: Path = REPORT_DIR, clock=None, client=None,
                 spool_sync=None):
        if client is None:
            self.client = boto3.client(
                's3',
                endpoint_url=endpoint_url,
                aws_access_key_id=access_key,
                aws_secret_access_key=secret_key,
                region_name='us-east-1',
                config=Config(signature_version='s3v4',
                              retries={'max_attempts': 5, 'mode': 'standard'},
                              read_timeout=120, connect_timeout=10))
            self.client.meta.events.register('needs-retry', self._on_retry)
        else:
            self.client = client
        self.bucket = bucket
        self.retention_days = retention_days
        self.dry_run = dry_run
        self.report_dir = Path(report_dir)
        self.clock = clock or now_utc
        # SpoolSync (live_dd_spool): None = синхронизация отключена (dry-run
        # образ без volume/БД или SPOOL_SYNC_ENABLED=false).
        self.spool_sync = spool_sync
        self.stats: dict = {}
        self.gate_failures: list = []
        self.status: Optional[str] = None
        self.stop_reason: Optional[str] = None
        self._reset_run_state()

    def _on_retry(self, **kwargs) -> None:
        # botocore 1.43 endpoint loop emits needs-retry after EVERY attempt
        # (including the first, successful one) to ask whether a retry is
        # needed; the attempt counter is in kwargs ('attempts' in 1.43+,
        # 'attempt' in older versions). Only events with attempt > 1 mean a
        # retry was actually performed, so those are the ones we count.
        attempts = kwargs.get('attempts', kwargs.get('attempt', 0))
        try:
            attempts = int(attempts)
        except (TypeError, ValueError):
            return
        if attempts > 1:
            self.stats['retries'] = self.stats.get('retries', 0) + 1

    def _reset_run_state(self) -> None:
        self.stats = {
            'checked': 0, 'candidates': 0, 'candidate_bytes': 0, 'kept': 0,
            'deleted': 0, 'deleted_bytes': 0,
            'would_delete': 0, 'would_delete_bytes': 0,
            'errors': 0, 'retries': 0, 'excluded': {},
        }
        self.gate_failures = []
        self.status = None
        self.stop_reason = None
        self.per_day = {}
        self.reservoir = []
        self.reservoir_n = 0
        self.min_lm = None
        self.max_lm = None
        self.total_objects = 0
        self.total_bytes = 0
        self.manifest_path: Optional[Path] = None
        self.exclusions_path: Optional[Path] = None
        self.journal_path: Optional[Path] = None
        self.t_start = self.t_end = None
        self.cutoff = None
        self.cutoff_msk_date = ''
        self.scan_started = self.scan_finished = None
        self.delete_started = self.delete_finished = None
        self.delete_aborted = False
        self.disk_before = self.disk_after = None
        self.run_ts = ''

    # ---------------------------- run phases ------------------------------
    def start_run(self, trigger: str) -> None:
        self.t_start = self.clock()
        self.cutoff = self.t_start - timedelta(days=self.retention_days)
        self.cutoff_msk_date = self.cutoff.astimezone(SCHEDULE_TZ).strftime('%Y%m%d')
        self.run_ts = self.t_start.strftime('%Y%m%dT%H%M%SZ')
        if self.spool_sync is not None:
            self.spool_sync.run_ts = self.run_ts
        self.disk_before = _statvfs(MOUNT_FOR_DISK)
        self.scan_started = time.time()
        logger.info(
            "RETENTION_RUN_STARTED trigger=%s dry_run=%s retention_days=%s bucket=%s "
            "cutoff_utc=%s cutoff_msk=%s",
            trigger, self.dry_run, self.retention_days, self.bucket,
            self.cutoff.isoformat(), self.cutoff.astimezone(SCHEDULE_TZ).isoformat())

    def _reservoir_add(self, key: str, lm_iso: str, size: int) -> None:
        """Reservoir sampling (Algorithm R) of candidate rows for HEAD checks."""
        self.reservoir_n += 1
        if len(self.reservoir) < HEAD_CHECK_SAMPLES:
            self.reservoir.append((key, lm_iso, size))
        else:
            j = random.randrange(self.reservoir_n)
            if j < HEAD_CHECK_SAMPLES:
                self.reservoir[j] = (key, lm_iso, size)

    def scan_bucket(self) -> None:
        man_dir = self.report_dir / 'manifests'
        man_dir.mkdir(parents=True, exist_ok=True)
        self.manifest_path = man_dir / f"retention_{self.run_ts}_manifest.tsv"
        self.exclusions_path = man_dir / f"retention_{self.run_ts}_exclusions.tsv"

        paginator = self.client.get_paginator('list_objects_v2')
        with open(self.manifest_path, 'w', buffering=1 << 20) as mf, \
                open(self.exclusions_path, 'w', buffering=1 << 20) as xf:
            for page in paginator.paginate(Bucket=self.bucket):
                for o in page.get('Contents', []):
                    key = o['Key']
                    size = int(o['Size'])
                    lm = o['LastModified']
                    self.stats['checked'] += 1
                    self.total_objects += 1
                    self.total_bytes += size
                    if self.min_lm is None or lm < self.min_lm:
                        self.min_lm = lm
                    if self.max_lm is None or lm > self.max_lm:
                        self.max_lm = lm

                    key_date, status = classify_key(key)
                    if status != 'audio':
                        self.stats['excluded'][status] = self.stats['excluded'].get(status, 0) + 1
                        xf.write(f"{key}\t{lm.isoformat()}\t{size}\t{status}\n")
                        continue

                    if lm >= self.cutoff:
                        self.stats['kept'] += 1
                        continue

                    # Key-date vs cutoff-date contradiction check (session ids
                    # are dated in MSK): a session dated AFTER the cutoff day
                    # but with an older LastModified is not deleted automatically.
                    if key_date > self.cutoff_msk_date:
                        reason = 'excluded:key_date_newer_than_cutoff'
                        self.stats['excluded'][reason] = self.stats['excluded'].get(reason, 0) + 1
                        xf.write(f"{key}\t{lm.isoformat()}\t{size}\t{reason}\n")
                        continue

                    self.stats['candidates'] += 1
                    self.stats['candidate_bytes'] += size
                    d = self.per_day.setdefault(lm.strftime('%Y-%m-%d'), [0, 0])
                    d[0] += 1
                    d[1] += size
                    mf.write(f"{key}\t{lm.isoformat()}\t{size}\t{key_date}\n")
                    self._reservoir_add(key, lm.isoformat(), size)

        self.scan_finished = time.time()
        _prune_old_manifests(man_dir, MANIFEST_KEEP)
        logger.info(
            "RETENTION_SCAN_COMPLETED checked=%d candidates=%d candidate_bytes=%d "
            "kept=%d excluded_total=%d min_lm=%s max_lm=%s elapsed=%.1fs",
            self.stats['checked'], self.stats['candidates'], self.stats['candidate_bytes'],
            self.stats['kept'], sum(self.stats['excluded'].values()),
            self.min_lm.isoformat() if self.min_lm else None,
            self.max_lm.isoformat() if self.max_lm else None,
            self.scan_finished - self.scan_started)
        logger.info(
            "RETENTION_MANIFEST_CREATED path=%s objects=%d bytes=%d",
            self.manifest_path, self.stats['candidates'], self.stats['candidate_bytes'])

    # ---------------------------- safety gate -----------------------------
    def safety_gate(self) -> bool:
        cands = self.stats['candidates']
        cbytes = self.stats['candidate_bytes']

        age_min = (time.time() - self.scan_finished) / 60.0
        if age_min > MANIFEST_MAX_AGE_MIN:
            self.gate_failures.append(f"manifest_age {age_min:.1f}min > {MANIFEST_MAX_AGE_MIN}min")
        if cands > SANE_MAX_CANDIDATES:
            self.gate_failures.append(f"candidates {cands} > sane_max {SANE_MAX_CANDIDATES}")
        if cbytes > SANE_MAX_CANDIDATE_BYTES:
            self.gate_failures.append(f"candidate_bytes {cbytes} > sane_max {SANE_MAX_CANDIDATE_BYTES}")
        if self.total_bytes > 0 and cbytes / self.total_bytes > MAX_BUCKET_FRACTION:
            self.gate_failures.append(
                f"candidate fraction {cbytes / self.total_bytes:.2f} > {MAX_BUCKET_FRACTION} of bucket")

        prev = [h.get('candidates', 0) for h in _load_history(self.report_dir)
                if h.get('status') in ('SUCCESS', 'DRY_RUN')][-5:]
        if prev:
            med = sorted(prev)[len(prev) // 2]
            if med >= 1 and cands >= ANOMALY_MIN_ABS and cands > ANOMALY_RATIO * med:
                self.gate_failures.append(
                    f"candidates {cands} > {ANOMALY_RATIO}x recent median {med} (anomaly vs history)")

        head_mismatches = 0
        if cands > 0:
            n = min(HEAD_CHECK_SAMPLES, cands)
            for key, lm_iso, size in self.reservoir[:n]:
                try:
                    r = self.client.head_object(Bucket=self.bucket, Key=key)
                except ClientError as e:
                    self.gate_failures.append(f"HEAD {key}: {_safe_error(e)}")
                    head_mismatches += 1
                    continue
                lm_live = r['LastModified']
                lm_man = datetime.fromisoformat(lm_iso)
                # HEAD Last-Modified has second precision (HTTP date header);
                # manifest stores milliseconds from list_objects_v2.
                if (lm_live != lm_man.replace(microsecond=0)
                        or int(r.get('ContentLength', -1)) != size
                        or lm_live >= self.cutoff):
                    head_mismatches += 1
                    logger.error(
                        "RETENTION_SAFETY_HEAD_MISMATCH key=%s live_lm=%s man_lm=%s "
                        "live_size=%s man_size=%s",
                        key, lm_live.isoformat(), lm_man.isoformat(),
                        r.get('ContentLength'), size)
            if head_mismatches:
                self.gate_failures.append(f"HEAD spot-check mismatches {head_mismatches}/{n}")

        ok = not self.gate_failures
        if ok:
            logger.info(
                "RETENTION_SAFETY_GATE_PASSED candidates=%d candidate_bytes=%d "
                "total_objects=%d total_bytes=%d head_samples=%d",
                cands, cbytes, self.total_objects, self.total_bytes,
                min(HEAD_CHECK_SAMPLES, cands))
        else:
            logger.error(
                "RETENTION_SAFETY_GATE_FAILED candidates=%d failures=%s",
                cands, "; ".join(self.gate_failures))
        return ok

    # ---------------------------- deletion --------------------------------
    def delete_manifest(self) -> None:
        self.delete_started = time.time()
        j_dir = self.report_dir / 'journals'
        j_dir.mkdir(parents=True, exist_ok=True)
        self.journal_path = j_dir / f"retention_{self.run_ts}_delete_journal.tsv"

        cutoff2 = self.clock() - timedelta(days=self.retention_days)
        if cutoff2 < self.cutoff:
            self.stop_reason = 'clock went backwards between scan and delete'
            self.delete_aborted = True
            logger.error("RETENTION_DELETE_FAILED %s", self.stop_reason)
            return

        batch_no = 0
        batch = []
        with open(self.journal_path, 'a', buffering=1 << 20) as jf, \
                open(self.manifest_path) as mf:
            for line in mf:
                if self.delete_aborted:
                    break
                line = line.rstrip('\n')
                if not line:
                    continue
                key, lm_iso, size_s, key_date = line.split('\t')
                if classify_key(key)[1] != 'audio':
                    self.stats['excluded']['excluded:manifest_revalidation'] = \
                        self.stats['excluded'].get('excluded:manifest_revalidation', 0) + 1
                    continue
                if datetime.fromisoformat(lm_iso) >= cutoff2:
                    # Defensive: cutoff only moves forward, so this must not happen.
                    self.stats['excluded']['excluded:revalidated_not_old_enough'] = \
                        self.stats['excluded'].get('excluded:revalidated_not_old_enough', 0) + 1
                    continue
                batch.append((key, int(size_s)))
                if len(batch) >= BATCH_SIZE:
                    batch_no += 1
                    logger.info("RETENTION_DELETE_BATCH_STARTED batch=%d objects=%d", batch_no, len(batch))
                    self._sync_spool(self._delete_batch(batch, batch_no, jf))
                    batch = []
            if batch and not self.delete_aborted:
                batch_no += 1
                logger.info("RETENTION_DELETE_BATCH_STARTED batch=%d objects=%d", batch_no, len(batch))
                self._sync_spool(self._delete_batch(batch, batch_no, jf))

        self.delete_finished = time.time()

    def _sync_spool(self, confirmed_keys: list) -> None:
        """Спул-синхронизация ПОСЛЕ чистого batch: удаляет локальные копии
        ТОЛЬКО подтверждённо удалённых S3-ключей (см. spool_sync). Ошибки
        спула не влияют на status S3-запуска (фиксируются в отчёте/логах)."""
        if self.spool_sync is None or not confirmed_keys:
            return
        try:
            self.spool_sync.sync_keys(confirmed_keys)
        except Exception as e:  # noqa: BLE001 — спул-сбой не роняет запуск
            logger.exception("SPOOL_SYNC_ERROR: %s", _safe_error(e))

    def _delete_batch(self, batch: list, batch_no: int, jf) -> list:
        """Возвращает список ПОДТВЕРЖДЕННО удалённых ключей (для спул-синхронизации).
        Sub-chunk подтверждён, когда delete_objects вернул ответ без ошибок по
        этим ключам; ключи sub-chunk'а с ClientError/непредвиденной ошибкой —
        результат неизвестен — в список НЕ входят (их локальные копии не
        удаляются — требование ТЗ "результат неизвестен = не трогать")."""
        err_codes = set()
        batch_ok = 0
        batch_err = 0
        confirmed: list = []
        for i in range(0, len(batch), MAX_PARALLEL_DELETES):
            chunk = batch[i:i + MAX_PARALLEL_DELETES]
            objects = [{'Key': k} for k, _ in chunk]
            try:
                resp = self.client.delete_objects(Bucket=self.bucket, Delete={'Objects': objects})
                errs = resp.get('Errors', [])
            except ClientError as e:
                self.stats['errors'] += len(chunk)
                err_codes.add(_safe_error(e, 60))
                logger.error("RETENTION_DELETE_FAILED batch=%d chunk=%d error=%s",
                             batch_no, i // MAX_PARALLEL_DELETES, _safe_error(e))
                jf.write(f"{batch_no}\t{len(chunk)}\t0\t{len(chunk)}\tclient_error\t{chunk[0][0]}\n")
                jf.flush()
                self.delete_aborted = True
                return confirmed
            except Exception as e:  # noqa: BLE001 - never kill the scheduler
                self.stats['errors'] += len(chunk)
                err_codes.add(_safe_error(e, 60))
                logger.error("RETENTION_DELETE_FAILED batch=%d chunk=%d unexpected=%s",
                             batch_no, i // MAX_PARALLEL_DELETES, _safe_error(e))
                jf.write(f"{batch_no}\t{len(chunk)}\t0\t{len(chunk)}\tunexpected_error\t{chunk[0][0]}\n")
                jf.flush()
                self.delete_aborted = True
                return confirmed

            err_keys = {e.get('Key') for e in errs}
            # Подтверждённые = ключи, ЯВНО перечисленные в Deleted ответа.
            # Ключ, которого нет ни в Deleted, ни в Errors, — результат
            # неизвестен -> в confirmed не попадает (локальная копия не
            # удаляется). Это корректно и для partial-ответа sub-chunk'а:
            # успешно удалённые соседи ошибочного ключа подтверждаются.
            deleted_keys = {d.get('Key') for d in (resp.get('Deleted') or [])}
            ok_n = len(chunk) - len(err_keys)
            batch_ok += ok_n
            batch_err += len(errs)
            for e in errs:
                err_codes.add(str(e.get('Code') or 'unknown_object_error'))
            self.stats['deleted'] += ok_n
            self.stats['deleted_bytes'] += sum(sz for k, sz in chunk if k not in err_keys)
            self.stats['errors'] += len(errs)
            for e in errs[:5]:
                logger.error("delete object error: key=%s code=%s", e.get('Key'), e.get('Code'))
            if err_keys:
                logger.error("RETENTION_DELETE_FAILED batch=%d object_errors=%d (stopping run)",
                             batch_no, len(err_keys))
            # Подтверждённые ключи sub-chunk'а — для спул-синхронизации.
            # Только явно из Deleted; при ошибке sub-chunk'а запуск
            # останавливается (delete_aborted), но уже подтверждённые
            # ключи этого sub-chunk'а синхронизируются.
            confirmed.extend(k for k, _ in chunk if k in deleted_keys)
            if not err_keys and i + MAX_PARALLEL_DELETES < len(batch):
                time.sleep(DELETE_CHUNK_DELAY)

        status = 'ok' if not err_codes else f"partial:{','.join(sorted(err_codes))[:80]}"
        jf.write(f"{batch_no}\t{len(batch)}\t{batch_ok}\t{batch_err}\t{status}\t{batch[0][0]}\n")
        jf.flush()
        if err_codes:
            self.delete_aborted = True
            logger.error("RETENTION_DELETE_FAILED batch=%d errors_present=%s", batch_no, status)
        else:
            logger.info("RETENTION_DELETE_BATCH_COMPLETED batch=%d objects=%d", batch_no, len(batch))
        return confirmed

    # ---------------------------- dry run ---------------------------------
    def dry_run_complete(self) -> None:
        self.stats['would_delete'] = self.stats['candidates']
        self.stats['would_delete_bytes'] = self.stats['candidate_bytes']
        logger.info(
            "RETENTION_DRY_RUN_COMPLETED would_delete=%d would_delete_bytes=%d "
            "(nothing was deleted)", self.stats['would_delete'], self.stats['would_delete_bytes'])

    # ---------------------------- reporting -------------------------------
    def _spool_md(self) -> str:
        d = self._spool_info()
        if not d.get('enabled'):
            return f"- {d.get('note', 'отключен')}"
        return (
            f"- Sessions: total={d['sessions_total']:,} "
            f"erased_confirmed={d['sessions_erased_confirmed']:,} "
            f"removed={d['sessions_removed']:,} "
            f"skipped_not_idle={d['sessions_skipped_not_idle']:,} "
            f"skipped_gate_unknown={d['sessions_skipped_gate_unknown']:,} "
            f"missing_dirs={d['missing_dirs']:,}\n"
            f"- Partial (S3 неполон): sessions={d['partial_sessions']:,} "
            f"kept={d['partial_sessions_kept']:,} "
            f"chunks_removed={d['chunks_removed']:,} "
            f"chunks_missing={d['chunks_missing']:,}\n"
            f"- Markers: written={d['markers_written']:,} "
            f"pruned={d['markers_pruned']:,}\n"
            f"- Errors: s3_check={d['s3_check_errors']} parse={d['parse_errors']}\n"
            f"- Freed: {d['bytes_freed']:,} B "
            f"({d['bytes_freed'] / 2 ** 30:.2f} GiB)")

    def _spool_info(self) -> dict:
        """Раздел отчёта по спул-синхронизации (live_dd_spool)."""
        if self.spool_sync is None:
            return {'enabled': False,
                    'note': 'SPOOL_SYNC отключен (нет volume/БД или '
                            'SPOOL_SYNC_ENABLED=false) — локальные копии '
                            'spool не удалялись; S3-удаления выполнены как обычно'}
        info = {'enabled': True, 'spool_dir': self.spool_sync.spool_root}
        info.update(self.spool_sync.stats)
        return info

    def _minio_check(self) -> Tuple[bool, str]:
        try:
            names = [b['Name'] for b in self.client.list_buckets().get('Buckets', [])]
            ok = self.bucket in names
            return ok, f"list_buckets ok, buckets={len(names)}, target_present={ok}"
        except Exception as e:  # noqa: BLE001
            return False, f"list_buckets failed: {_safe_error(e)}"

    def write_report(self, trigger: str) -> Path:
        self.t_end = self.clock()
        self.disk_after = _statvfs(MOUNT_FOR_DISK)
        minio_ok, minio_detail = self._minio_check()
        msk = SCHEDULE_TZ

        def _disk(d):
            if not d:
                return 'n/a'
            return (f"free {d['free_bytes'] / 2 ** 30:.2f} GiB "
                    f"({d['free_bytes'] / 1e9:.1f} GB), "
                    f"inodes used {d['inodes_total'] - d['inodes_free']:,}/{d['inodes_total']:,}")

        hist = _load_history(self.report_dir)[-5:]
        run_date = self.t_start.astimezone(msk).strftime('%Y-%m-%d')
        base = self.report_dir / f"retention_{run_date}"
        md_path = Path(f"{base}.md")
        if md_path.exists():
            md_path = Path(f"{base}_{self.t_start.astimezone(msk):%H%M%S}.md")
        self.report_dir.mkdir(parents=True, exist_ok=True)

        scan_dur = (self.scan_finished - self.scan_started) if self.scan_finished else 0.0
        del_dur = (self.delete_finished - self.delete_started) if self.delete_finished else None
        total_dur = (self.t_end - self.t_start).total_seconds()

        data = {
            'run_utc': self.t_start.isoformat(),
            'run_msk': self.t_start.astimezone(msk).isoformat(),
            'finish_utc': self.t_end.isoformat(),
            'cutoff_utc': self.cutoff.isoformat(),
            'cutoff_msk': self.cutoff.astimezone(msk).isoformat(),
            'bucket': self.bucket,
            'mode': 'DRY_RUN' if self.dry_run else 'DELETE',
            'trigger': trigger,
            'retention_days': self.retention_days,
            'status': self.status,
            'total_objects': self.total_objects,
            'total_bytes': self.total_bytes,
            'candidates': self.stats['candidates'],
            'candidate_bytes': self.stats['candidate_bytes'],
            'kept': self.stats['kept'],
            'excluded': self.stats['excluded'],
            'excluded_total': sum(self.stats['excluded'].values()),
            'deleted': self.stats['deleted'],
            'deleted_bytes': self.stats['deleted_bytes'],
            'would_delete': self.stats['would_delete'],
            'would_delete_bytes': self.stats['would_delete_bytes'],
            'errors': self.stats['errors'],
            'retries': self.stats['retries'],
            'scan_duration_sec': round(scan_dur, 1),
            'delete_duration_sec': round(del_dur, 1) if del_dur is not None else None,
            'total_duration_sec': round(total_dur, 1),
            'safety_gate': 'FAILED' if self.gate_failures else 'PASSED',
            'safety_gate_failures': self.gate_failures,
            'stop_reason': self.stop_reason,
            'oldest_object': self.min_lm.isoformat() if self.min_lm else None,
            'newest_object': self.max_lm.isoformat() if self.max_lm else None,
            'manifest': str(self.manifest_path) if self.manifest_path else None,
            'exclusions_file': str(self.exclusions_path) if self.exclusions_path else None,
            'journal': str(self.journal_path) if self.journal_path else None,
            'disk_before': self.disk_before,
            'disk_after': self.disk_after,
            'minio_check': {'ok': minio_ok, 'detail': minio_detail},
            'per_day_candidates': self.per_day,
            'spool_sync': self._spool_info(),
            'history_recent': hist,
        }

        md = f"""# Retention run — {run_date}

- **Status:** `{data['status']}`
- **Mode:** {data['mode']} (dry_run={self.dry_run})
- **Trigger:** {trigger}
- **Start:** {data['run_utc']} (UTC) / {data['run_msk']} (MSK)
- **Finish:** {data['finish_utc']} (UTC)
- **Cutoff:** {data['cutoff_utc']} (UTC) / {data['cutoff_msk']} (MSK)
- **Bucket:** `{self.bucket}`
- **Retention:** {self.retention_days} days

## Bucket (scanned)

- Objects: {data['total_objects']:,}
- Size: {data['total_bytes']:,} B ({data['total_bytes'] / 2 ** 30:.2f} GiB)
- Oldest: {data['oldest_object']}
- Newest: {data['newest_object']}

## Candidates (older than cutoff)

- Objects: {data['candidates']:,}
- Size: {data['candidate_bytes']:,} B ({data['candidate_bytes'] / 2 ** 30:.2f} GiB)
- Kept (>= cutoff): {data['kept']:,}
- Excluded (unknown/contradiction, never deleted): {data['excluded_total']:,}
{('  - ' + '; '.join(f"{k}: {v:,}" for k, v in sorted(self.stats['excluded'].items()))) if self.stats['excluded'] else '  - (none)'}

## Deletion

- Deleted: {data['deleted']:,} / {data['deleted_bytes']:,} B
- Would delete (dry-run): {data['would_delete']:,} / {data['would_delete_bytes']:,} B
- Errors: {data['errors']}
- Retries: {data['retries']}
- Scan duration: {scan_dur:.1f} s
- Delete duration: {(f"{del_dur:.1f} s" if del_dur is not None else 'n/a (no deletion)')}
- Total duration: {total_dur:.1f} s

## Spool sync (live_dd_spool)

{self._spool_md()}

## Safety gate

- Result: **{data['safety_gate']}**
- Failures: {'; '.join(data['safety_gate_failures']) if data['safety_gate_failures'] else '(none)'}
- Stop reason: {data['stop_reason'] or '(none)'}

## Disk {MOUNT_FOR_DISK}

- Before: {_disk(self.disk_before)}
- After: {_disk(self.disk_after)}

## MinIO check

- {minio_detail}

## Artifacts

- Manifest: `{data['manifest']}`
- Exclusions: `{data['exclusions_file']}`
- Delete journal: `{data['journal'] or '(no deletion)'}`

## Recent history (candidates per run)

{chr(10).join(f"- {h.get('run_utc')}: status={h.get('status')} candidates={h.get('candidates'):,} bytes={h.get('candidate_bytes'):,}" for h in hist) or '(no previous runs)'}
"""
        md_path.write_text(md)
        json_path = Path(str(md_path)[:-3] + '.json')
        json_path.write_text(json.dumps(data, indent=2, ensure_ascii=False))

        _append_history(self.report_dir, {
            'run_utc': data['run_utc'],
            'status': data['status'],
            'candidates': data['candidates'],
            'candidate_bytes': data['candidate_bytes'],
            'total_objects': data['total_objects'],
            'total_bytes': data['total_bytes'],
            'deleted': data['deleted'],
            'errors': data['errors'],
            'spool_sessions_removed': data['spool_sync'].get('sessions_removed', 0)
            if data['spool_sync'].get('enabled') else 0,
        })
        logger.info("RETENTION_REPORT_WRITTEN md=%s json=%s", md_path, json_path)
        return md_path

    # ---------------------------- orchestration ---------------------------
    def run_retention(self, trigger: str) -> dict:
        self.start_run(trigger)
        try:
            self.scan_bucket()
            if self.safety_gate():
                if self.dry_run:
                    self.dry_run_complete()
                    self.status = 'DRY_RUN'
                else:
                    self.delete_manifest()
                    if self.delete_aborted or self.stats['errors']:
                        self.status = 'ERROR'
                        self.stop_reason = self.stop_reason or (
                            f"delete aborted/errors: errors={self.stats['errors']}")
                    else:
                        self.status = 'SUCCESS'
            else:
                self.status = 'ABORTED_SAFETY_CHECK'
                self.stop_reason = '; '.join(self.gate_failures)
                logger.info("RETENTION_RUN_ABORTED reason=safety_gate trigger=%s failures=%s",
                            trigger, self.stop_reason)
        except Exception as e:  # noqa: BLE001 - never kill the scheduler
            self.status = 'ERROR'
            self.stop_reason = _safe_error(e)
            logger.exception("RETENTION_RUN_ERROR trigger=%s error=%s", trigger, _safe_error(e))
        finally:
            if self.spool_sync is not None:
                try:
                    # уборка маркеров, чьи spool-каталоги уже отсутствуют
                    self.spool_sync.prune_stale_markers()
                except Exception as e:  # noqa: BLE001
                    logger.exception("SPOOL_SYNC_PRUNE_ERROR: %s", _safe_error(e))
            self.write_report(trigger)
            _save_state(self.status, self.t_end)
            logger.info(
                "RETENTION_RUN_COMPLETED status=%s trigger=%s checked=%d candidates=%d "
                "deleted=%d would_delete=%d errors=%d retries=%d elapsed=%.1fs",
                self.status, trigger, self.stats['checked'], self.stats['candidates'],
                self.stats['deleted'], self.stats['would_delete'],
                self.stats['errors'], self.stats['retries'],
                (self.t_end - self.t_start).total_seconds())
        result = dict(self.stats)
        result['status'] = self.status
        return result


def _build_spool_sync(client) -> Optional[spool_sync.SpoolSync]:
    """SpoolSync по env; None = синхронизация отключена (graceful: старый
    образ без volume/psycopg2 работает ровно как раньше)."""
    if SPOOL_SYNC_ENABLED == 'false':
        return None
    nofilter = os.path.join(LIVE_SPOOL_DIR, 'nofilter')
    if not os.path.isdir(nofilter):
        if SPOOL_SYNC_ENABLED in ('auto', 'true'):
            logger.warning(
                "SPOOL_SYNC_DISABLED: %s не найден (volume live_dd_spool не "
                "смонтирован в retention-контейнер?) — S3-удаления без "
                "очистки локальных копий", nofilter)
        return None
    gate = None
    try:
        gate = spool_sync.SpoolGate(
            host=LIVE_PG_HOST, port=LIVE_PG_PORT, user=LIVE_PG_USER,
            password=LIVE_PG_PASSWORD, database=LIVE_PG_DATABASE,
            schema=LIVE_PG_SCHEMA)
        # не подключаемся здесь (лениво при первом запросе) — БД-сбой не
        # должен мешать запуску: гейт вернёт None -> spool не трогать
    except Exception as e:  # noqa: BLE001
        logger.error("SPOOL_SYNC_GATE_INIT_ERROR: %s — гейт состояния "
                     "задач отключен (spool-копии не будут удаляться)",
                     _safe_error(e))
    logger.info(
        "SPOOL_SYNC_ENABLED spool_dir=%s erased_dir=%s gate=%s",
        LIVE_SPOOL_DIR, os.path.join(REPORT_DIR, 'erased'),
        LIVE_PG_DATABASE)
    return spool_sync.SpoolSync(
        s3_client=client, bucket=S3_BUCKET, spool_root=LIVE_SPOOL_DIR,
        erased_root=str(REPORT_DIR / 'erased'), gate=gate)


def _build_monitor() -> RetentionMonitor:
    m = RetentionMonitor(
        endpoint_url=S3_ENDPOINT_URL,
        access_key=S3_ACCESS_KEY_ID,
        secret_key=S3_SECRET_ACCESS_KEY,
        bucket=S3_BUCKET,
        retention_days=AUDIO_RETENTION_DAYS,
        dry_run=DRY_RUN,
    )
    try:
        m.spool_sync = _build_spool_sync(m.client)
    except Exception as e:  # noqa: BLE001
        logger.exception("SPOOL_SYNC_BUILD_ERROR: %s — запускаюсь без "
                         "спул-синхронизации", _safe_error(e))
        m.spool_sync = None
    return m


def _run_once_safe(trigger: str) -> Optional[dict]:
    """Run one retention check under the file lock. Never raises: a failed run
    must not kill the scheduler."""
    try:
        lock = FileLock(LOCK_FILE)
    except Exception as e:  # noqa: BLE001 - never kill the scheduler
        logger.error("RETENTION_LOCK_ERROR path=%s error=%s", LOCK_FILE, _safe_error(e))
        return None
    if not lock.acquire():
        logger.warning("RETENTION_RUN_SKIPPED reason=lock_held path=%s", LOCK_FILE)
        return None
    logger.info("RETENTION_LOCK_ACQUIRED path=%s pid=%d", LOCK_FILE, os.getpid())
    try:
        return _build_monitor().run_retention(trigger)
    except Exception as e:  # noqa: BLE001 - second safety net
        logger.exception("RETENTION_RUN_ERROR uncaught trigger=%s: %s", trigger, _safe_error(e))
        return None
    finally:
        try:
            lock.release()
        except Exception as e:  # noqa: BLE001
            logger.error("RETENTION_LOCK_RELEASE_ERROR: %s", _safe_error(e))


# ---------------------------------------------------------------------------
# Scheduler
# ---------------------------------------------------------------------------
_stop = threading.Event()


def _handle_signal(signum, _frame) -> None:
    logger.info("RETENTION_SIGNAL_RECEIVED signal=%d; stopping after current run", signum)
    _stop.set()


def _decide_catchup(now_local: datetime):
    """Return (catchup_at, reason) or (None, None).

    A catch-up run is scheduled only when the most recently PASSED scheduled
    target has no successful run covering it (downtime / never ran). Exactly
    one run, after CATCHUP_DELAY_SECONDS, with the current cutoff — never a
    series of runs for missed days.

    `now_local` is the current time (any timezone-aware datetime); it is
    injectable so the decision can be re-evaluated at catch-up trigger time
    and unit-tested with a fake clock.
    """
    most_recent_passed_target = next_run_after(now_local) - timedelta(days=1)
    state = _load_state()
    last_success = state.get('last_success_utc')
    if last_success:
        try:
            ls = datetime.fromisoformat(last_success)
            if ls.tzinfo is None:
                ls = ls.replace(tzinfo=timezone.utc)
        except ValueError:
            ls = None
        if ls is not None and ls >= most_recent_passed_target:
            return None, None
        return (now_local + timedelta(seconds=CATCHUP_DELAY_SECONDS),
                f"last success {last_success} < missed target "
                f"{most_recent_passed_target.isoformat()}")
    return (now_local + timedelta(seconds=CATCHUP_DELAY_SECONDS),
            "no successful run recorded yet")


def run_scheduler(run_fn=None, now_fn=None, sleeper=None) -> None:
    if run_fn is None:
        run_fn = _run_once_safe
    if now_fn is None:
        now_fn = now_tz
    if sleeper is None:
        sleeper = _stop.wait

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)
    logger.info(
        "RETENTION_SCHEDULER_STARTED dry_run=%s retention_days=%s tz=%s schedule=%02d:00 "
        "bucket=%s", DRY_RUN, AUDIO_RETENTION_DAYS, TIMEZONE, SCHEDULE_HOUR, S3_BUCKET)

    catchup_at, catchup_reason = _decide_catchup(now_fn())
    if catchup_at is not None:
        logger.info("RETENTION_CATCHUP_SCHEDULED at=%s delay=%.0fs reason=%s",
                    catchup_at.isoformat(), CATCHUP_DELAY_SECONDS, catchup_reason)

    next_at = next_run_after(now_fn())
    last_logged_target = None
    last_heartbeat = time.time()

    while not _stop.is_set():
        now = now_fn()
        if catchup_at is not None and now >= catchup_at:
            catchup_at_local = catchup_at
            catchup_at = None
            # Re-evaluate at trigger time: if a successful run now covers the
            # missed target (e.g. today's scheduled run already finished),
            # skip the redundant catch-up.
            recheck_at, _recheck_reason = _decide_catchup(now)
            if recheck_at is None:
                logger.info("RETENTION_CATCHUP_SKIPPED reason=missed_target_already_covered")
            else:
                logger.info("RETENTION_CATCHUP_TRIGGERED reason=%s", catchup_reason)
                try:
                    run_fn('catchup')
                except Exception as e:  # noqa: BLE001 - never kill the scheduler
                    logger.exception("RETENTION_RUN_ERROR catchup run_fn raised: %s", _safe_error(e))
                now = now_fn()
                # If the catch-up run happens at/after today's scheduled target,
                # it covers that target — do not run the scheduled run twice today.
                if next_at <= catchup_at_local:
                    next_at = next_run_after(now_fn())
        if now >= next_at:
            try:
                run_fn('scheduled')
            except Exception as e:  # noqa: BLE001 - never kill the scheduler
                logger.exception("RETENTION_RUN_ERROR scheduled run_fn raised: %s", _safe_error(e))
            next_at = next_run_after(now_fn())
        if next_at != last_logged_target:
            logger.info("RETENTION_NEXT_RUN at=%s (in %.1f hours)",
                        next_at.isoformat(),
                        max(0.0, (next_at - now_fn()).total_seconds()) / 3600.0)
            last_logged_target = next_at
            last_heartbeat = time.time()
        elif time.time() - last_heartbeat >= 3600:
            logger.info("RETENTION_HEARTBEAT next_run=%s dry_run=%s",
                        next_at.isoformat(), DRY_RUN)
            last_heartbeat = time.time()
        sleeper(5)

    logger.info("RETENTION_SCHEDULER_STOPPED")


def run_bucket_summary() -> None:
    """Print bucket summary without making any changes (MODE=summary)."""
    monitor = _build_monitor()
    paginator = monitor.client.get_paginator('list_objects_v2')
    total_objects = total_size = audio_objects = audio_size = 0
    sessions = set()
    for page in paginator.paginate(Bucket=monitor.bucket):
        for o in page.get('Contents', []):
            total_objects += 1
            total_size += o['Size']
            key_date, status = classify_key(o['Key'])
            if status == 'audio':
                audio_objects += 1
                audio_size += o['Size']
                parts = o['Key'].split('/')
                sessions.add('/'.join(parts[1:-1]))
    logger.info("BUCKET SUMMARY bucket=%s total=%d (%.2f GiB) audio=%d (%.2f GiB) sessions=%d",
                monitor.bucket, total_objects, total_size / 2 ** 30,
                audio_objects, audio_size / 2 ** 30, len(sessions))


def main() -> None:
    mode = os.environ.get('MODE', 'scheduled')  # scheduled, once, summary
    logger.info("Audio Retention Monitor starting (mode=%s, dry_run=%s, retention=%sd, tz=%s)",
                mode, DRY_RUN, AUDIO_RETENTION_DAYS, TIMEZONE)

    if mode == 'summary':
        run_bucket_summary()
    elif mode == 'once':
        stats = _run_once_safe('manual')
        status = (stats or {}).get('status')
        if stats is None or status not in ('SUCCESS', 'DRY_RUN'):
            logger.error("MODE=once finished with status=%s; exit 1", status)
            sys.exit(1)
        sys.exit(0)
    else:
        run_scheduler()


if __name__ == '__main__':
    main()
