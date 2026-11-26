"""Единый аудиоманифест диалога — единая модель длительности и состава аудио.

Один и тот же манифест является единственным источником для:
  * расчёта длительности диалога в отчёте (``offline_analysis/run.py``);
  * скачивания и объединения аудио при воспроизведении
    (``stats_service/api.py`` — ``/api/audio/download-by-dialog``);
  * проверки целостности (чанки, дубли, sample rate, пропуски);
  * фиксации интервалов отсутствия записи (отключение питания и т.п.).

Семантика длительности
-----------------------
``audio_duration_sec`` (основное поле отчёта)
    = ``total_pcm_samples / sample_rate`` — фактическая длительность аудио,
    которое попадает в итоговый WAV воспроизведения. НИКАКОГО другого способа
    расчёта основного поля не существует.

``timeline_span_sec``
    = ``last_transcript_ts - first_transcript_ts`` — временной размах диалога
    (от первой до последней реплики). Это НЕ длительность аудио: в размах
    могут входить интервалы, когда запись велась, но речи не было (тихие
    сессии — они входят в аудио), и, наоборот, реальные разрывы записи
    (они НЕ входят в аудио и НЕ компенсируются фиктивной тишиной).

Запрещено: использовать ``FAREWELL - GREETING`` как длительность аудио,
добавлять фиктивную тишину, обрезать аудио, менять скорость, сдвигать
временные метки ради совпадения цифр.

Состав аудио диалога
--------------------
``core``
    сессии, содержащие строки транскрипта этого диалога (``session_ids``
    сегмента) — доказанная привязка;
``bridge``
    S3-сессии того же магазина/даты, время начала которых строго между
    ``start(core[0])`` и ``start(core[-1])``. Это непрерывная запись между
    двумя частями одного клиентского диалога (тихие сессии, паузы, речь
    без ASR-строк) — они входят в аудио диалога;
``lead/tail``
    соседние сессии сразу за границами размаха — исключаются: доказанной
    временной/структурной связи с диалогом нет (pre/post-roll, речь
    персонала). Исключение фиксируется в манифесте с причиной.

Тихую сессию НЕ исключают только потому, что в ней нет строк ASR —
исключение применяется только к lead/tail без структурной связи.

Модель интервалов отсутствия записи (T6)
----------------------------------------
``gap <= GAP_NOISE_SEC``
    -> ``BOUNDARY_NOISE``: шум границ/квантования меток (наблюдается до
    ~1.5 c), не является отсутствием записи;
``gap > GAP_NOISE_SEC``
    -> интервал отсутствия записи. Причина:
      * ``RECORDING_GAP_UNKNOWN`` — по умолчанию: отсутствие чанков САМО ПО
        СЕБЕ не доказывает отключение питания;
      * ``POWER_OUTAGE_CONFIRMED`` — только при явном внешнем подтверждении
        (журналы питания, оператор), передается через ``gap_confirmations``;
      * ``EQUIPMENT_OFF_CONFIRMED`` — подтверждено другое плановое
        отключение оборудования.
Интервал отсутствия записи не объединяет и не разрывает диалоги, не
меняет группировку и не увеличивает длительность аудио.

Целостность (T5)
----------------
``AUDIO_INTEGRITY_FAILED`` — пропущенные/повторенные номера чанков,
неверные параметры PCM, ошибка чтения S3, пустая сессия, или размах
времени загрузки чанков сильно превышает длительность PCM (признак
переноса сегмента через день/перезапуск — F1).
``AUDIO_INTEGRITY_PASSED`` — все проверки пройдены.
``AUDIO_INTEGRITY_PENDING`` — проверка не выполнялась (нет доступа к S3);
передача отчёта на ручную проверку при PENDING блокируется.
Молча формировать успешный отчёт при неполных данных запрещено.
"""

from __future__ import annotations

import datetime as _dt
import io
import re
import wave
from dataclasses import dataclass, field
from typing import Iterable


def _lastmod_to_epoch(value) -> float:
    """boto3 отдаёт LastModified как datetime (UTC) или число — к эпохе."""
    if value is None:
        return 0.0
    if isinstance(value, _dt.datetime):
        return value.timestamp()
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0

# Файл чанка — WAV 16 kHz mono 16-bit с фиксированным заголовком 44 байта.
RIFF_HEADER_SIZE = 44
EXPECTED_PARAMS = (1, 16000, 2)  # (channels, sample_rate, sample_width)

# Граница между "шумом меток" и реальным отсутствием записи.
GAP_NOISE_SEC = 5.0

# Допустимое превышение времени загрузки чанков над длительностью PCM
# (burst-доставка после задержек клиента). Сверх этого — признак переноса
# сегмента через перезапуск/день (F1).
UPLOAD_SPAN_TOLERANCE_SEC = 300.0

_SESSION_ID_RE = re.compile(r"^(\d{8})-(\d{6})-(.+)$")


# ---------------------------------------------------------------------------
# Статусы
# ---------------------------------------------------------------------------

class GapStatus:
    NONE = "NONE"
    BOUNDARY_NOISE = "BOUNDARY_NOISE"
    RECORDING_GAP_UNKNOWN = "RECORDING_GAP_UNKNOWN"
    POWER_OUTAGE_CONFIRMED = "POWER_OUTAGE_CONFIRMED"
    EQUIPMENT_OFF_CONFIRMED = "EQUIPMENT_OFF_CONFIRMED"


class IntegrityStatus:
    PENDING = "AUDIO_INTEGRITY_PENDING"
    PASSED = "AUDIO_INTEGRITY_PASSED"
    FAILED = "AUDIO_INTEGRITY_FAILED"


# ---------------------------------------------------------------------------
# Модель
# ---------------------------------------------------------------------------

@dataclass
class SessionAudio:
    """Аудиоданные одной S3-сессии: чанки, PCM, целостность."""

    session_id: str
    date: str                      # YYYYMMDD (из session_id)
    start_sec: float               # сек от полуночи (из session_id, MSK)
    n_chunks: int = 0
    chunk_min: int = 0
    chunk_max: int = 0
    missing_chunks: list[int] = field(default_factory=list)
    duplicate_chunks: list[int] = field(default_factory=list)
    pcm_samples: int = 0
    sample_rate: int = 16000
    channels: int = 1
    sample_width: int = 2
    role: str = "included"         # core | bridge | excluded
    reason: str = ""
    errors: list[str] = field(default_factory=list)
    s3_first: float | None = None  # время загрузки (НЕ время захвата)
    s3_last: float | None = None

    @property
    def pcm_duration_sec(self) -> float:
        return self.pcm_samples / self.sample_rate if self.sample_rate else 0.0

    @property
    def end_sec(self) -> float:
        return self.start_sec + self.pcm_duration_sec

    @property
    def sequence_ok(self) -> bool:
        return (
            self.n_chunks > 0
            and not self.missing_chunks
            and not self.duplicate_chunks
        )

    @property
    def params_ok(self) -> bool:
        return (self.channels, self.sample_rate, self.sample_width) == EXPECTED_PARAMS

    @property
    def ok(self) -> bool:
        return self.sequence_ok and self.params_ok and not self.errors

    @property
    def label(self) -> str:
        return self.session_id.split("-")[1] if "-" in self.session_id else self.session_id


@dataclass
class GapEvent:
    """Интервал между двумя включёнными сессиями манифеста."""

    after: str                     # session_id
    before: str                    # session_id
    gap_sec: float
    status: str                    # GapStatus.*


@dataclass
class DialogManifest:
    """Манифест аудио одного диалога. Единственный источник для отчёта
    и воспроизведения."""

    store: str
    date: str                      # YYYYMMDD
    client_id: str
    sessions: list[SessionAudio] = field(default_factory=list)   # included, по порядку
    excluded: list[SessionAudio] = field(default_factory=list)   # lead/tail
    gaps: list[GapEvent] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    integrity: str = IntegrityStatus.PENDING
    sample_rate: int = 16000

    # --- длительности -----------------------------------------------------

    @property
    def total_pcm_samples(self) -> int:
        return sum(s.pcm_samples for s in self.sessions)

    @property
    def total_pcm_sec(self) -> float:
        """Фактическая длительность воспроизводимого аудио (ОСНОВНОЕ поле)."""
        return self.total_pcm_samples / self.sample_rate if self.sample_rate else 0.0

    @property
    def span_start_sec(self) -> float:
        return self.sessions[0].start_sec if self.sessions else 0.0

    @property
    def span_end_sec(self) -> float:
        return self.sessions[-1].end_sec if self.sessions else 0.0

    @property
    def span_sec(self) -> float:
        return self.span_end_sec - self.span_start_sec

    # --- интервалы отсутствия записи --------------------------------------

    @property
    def recording_gaps(self) -> list[GapEvent]:
        return [
            g for g in self.gaps
            if g.status not in (GapStatus.NONE, GapStatus.BOUNDARY_NOISE)
        ]

    @property
    def recording_gap_count(self) -> int:
        return len(self.recording_gaps)

    @property
    def recording_gap_total_sec(self) -> float:
        return sum(g.gap_sec for g in self.recording_gaps)

    @property
    def recording_gap_reason(self) -> str:
        seen = []
        for g in self.recording_gaps:
            if g.status not in seen:
                seen.append(g.status)
        return "; ".join(seen) if seen else GapStatus.NONE

    # --- состав ------------------------------------------------------------

    def session_id_list(self) -> list[str]:
        return [s.session_id for s in self.sessions]

    def chunk_count(self) -> int:
        return sum(s.n_chunks for s in self.sessions)

    def report_fields(
        self,
        timeline_start=None,
        timeline_end=None,
    ) -> dict:
        """Поля отчёта. ``dialog_duration_sec`` — фактическое аудио (PCM),
        ``timeline_span_sec`` — временной размах транскрипта (не аудио)."""
        span = None
        if timeline_start is not None and timeline_end is not None:
            span = (timeline_end - timeline_start).total_seconds()
        return {
            "dialog_duration_sec": round(self.total_pcm_sec, 3),
            "timeline_span_sec": round(span, 3) if span is not None else None,
            "session_ids": ", ".join(self.session_id_list()),
            "audio_session_count": len(self.sessions),
            "audio_chunk_count": self.chunk_count(),
            "recording_gap_duration_sec": round(self.recording_gap_total_sec, 3),
            "recording_gap_count": len(self.recording_gaps),
            "recording_gap_reason": self.recording_gap_reason,
            "recording_integrity_status": self.integrity,
        }

    def to_dict(self) -> dict:
        """Полный сериализованный манифест (debug/аудит)."""
        return {
            "store": self.store,
            "date": self.date,
            "client_id": self.client_id,
            "sample_rate": self.sample_rate,
            "total_pcm_samples": self.total_pcm_samples,
            "total_pcm_sec": round(self.total_pcm_sec, 3),
            "span": {
                "start_sec": self.span_start_sec,
                "end_sec": self.span_end_sec,
                "sec": round(self.span_sec, 3),
            },
            "integrity": self.integrity,
            "notes": self.notes,
            "sessions": [
                {
                    "session_id": s.session_id,
                    "role": s.role,
                    "reason": s.reason,
                    "start_sec": s.start_sec,
                    "end_sec": round(s.end_sec, 3),
                    "n_chunks": s.n_chunks,
                    "chunk_min": s.chunk_min,
                    "chunk_max": s.chunk_max,
                    "missing_chunks": s.missing_chunks,
                    "duplicate_chunks": s.duplicate_chunks,
                    "pcm_samples": s.pcm_samples,
                    "pcm_duration_sec": round(s.pcm_duration_sec, 3),
                    "sample_rate": s.sample_rate,
                    "errors": s.errors,
                    "s3_first": s.s3_first,
                    "s3_last": s.s3_last,
                }
                for s in self.sessions
            ],
            "excluded": [
                {
                    "session_id": s.session_id,
                    "role": s.role,
                    "reason": s.reason,
                    "start_sec": s.start_sec,
                    "pcm_duration_sec": round(s.pcm_duration_sec, 3),
                    "errors": s.errors,
                }
                for s in self.excluded
            ],
            "gaps": [
                {
                    "after": g.after,
                    "before": g.before,
                    "gap_sec": round(g.gap_sec, 3),
                    "status": g.status,
                }
                for g in self.gaps
            ],
        }


# ---------------------------------------------------------------------------
# Разбор session_id / совпадение магазинов
# ---------------------------------------------------------------------------

def parse_session_id(session_id: str) -> tuple[str, float, str] | None:
    """Возвращает (date YYYYMMDD, start_sec, store) или None."""
    m = _SESSION_ID_RE.match(session_id)
    if not m:
        return None
    date = m.group(1)
    t = m.group(2)
    rest = m.group(3).split("-")
    store = rest[0] if rest else ""
    start_sec = int(t[:2]) * 3600 + int(t[2:4]) * 60 + int(t[4:6])
    return date, float(start_sec), store


def store_matches(a: str, b: str) -> bool:
    """Совпадение названия магазина с учётом обрезки до 31 символа
    (имена листов Excel). Обрезка — только по префиксу."""
    a, b = (a or "").strip(), (b or "").strip()
    if not a or not b:
        return False
    if a == b:
        return True
    short, long = (a, b) if len(a) <= len(b) else (b, a)
    return len(short) >= 10 and long.startswith(short)


def _compact_date(date_str: str) -> str:
    return date_str.replace("-", "")[:8]


# ---------------------------------------------------------------------------
# Работа с S3
# ---------------------------------------------------------------------------

def list_store_sessions(s3, bucket: str, date_str: str, store_name: str) -> list[str]:
    """Все session_id магазина за дату, отсортированные по времени начала."""
    compact = _compact_date(date_str)
    prefix = f"audio/{compact}-"
    found: dict[str, float] = {}
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            parts = obj["Key"].split("/")
            if len(parts) < 3:
                continue
            sid = parts[1]
            if not sid.startswith(f"{compact}-") or sid in found:
                continue
            parsed = parse_session_id(sid)
            if parsed is None:
                continue
            _, start_sec, store = parsed
            if store_matches(store, store_name):
                found[sid] = start_sec
    return [sid for sid, _ in sorted(found.items(), key=lambda kv: (kv[1], kv[0]))]


def _samples_from_size(size: int) -> int:
    """Сэмплы PCM в чанке по размеру объекта (заголовок фиксированный)."""
    payload = size - RIFF_HEADER_SIZE
    return max(0, payload // 2)


def read_session_audio(
    s3,
    bucket: str,
    session_id: str,
    role: str = "included",
    reason: str = "",
    verify_header: bool = True,
) -> SessionAudio:
    """Читает метаданные аудио сессии из S3 и проверяет целостность.

    Длительность считается по количеству PCM-сэмплов чанков
    (размер объекта минус 44-байтовый заголовок); при ``verify_header``
    заголовок первого чанка проверяется парсингом WAV.
    """
    parsed = parse_session_id(session_id)
    if parsed is None:
        return SessionAudio(
            session_id=session_id, date="", start_sec=0.0, role=role,
            reason=reason, errors=["invalid session id"],
        )
    date, start_sec, _store = parsed
    sa = SessionAudio(
        session_id=session_id, date=date, start_sec=start_sec,
        role=role, reason=reason,
    )

    prefix = f"audio/{session_id}/"
    chunks: list[tuple[int, int, float]] = []
    seen_nums: dict[int, int] = {}
    paginator = s3.get_paginator("list_objects_v2")
    try:
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                parts = obj["Key"].split("/")
                if len(parts) < 3:
                    continue
                fn = parts[2]
                if not re.fullmatch(r"\d+\.wav", fn):
                    continue
                num = int(fn[:-4])
                size = int(obj.get("Size", 0))
                lastmod = _lastmod_to_epoch(obj.get("LastModified"))
                chunks.append((num, size, lastmod))
                seen_nums[num] = seen_nums.get(num, 0) + 1
    except Exception as exc:  # noqa: BLE001 — фиксируем, не падаем
        sa.errors.append(f"S3 list error: {exc!r}")
        return sa

    if not chunks:
        sa.errors.append("no chunks in S3")
        return sa

    chunks.sort()
    nums = [c[0] for c in chunks]
    sa.n_chunks = len(nums)
    sa.chunk_min = nums[0]
    sa.chunk_max = nums[-1]
    sa.missing_chunks = [
        n for n in range(sa.chunk_min, sa.chunk_max + 1) if n not in seen_nums
    ]
    sa.duplicate_chunks = sorted(n for n, k in seen_nums.items() if k > 1)
    if sa.missing_chunks:
        sa.errors.append(f"missing chunk numbers: {sa.missing_chunks[:20]}")
    if sa.duplicate_chunks:
        sa.errors.append(f"duplicate chunk numbers: {sa.duplicate_chunks[:20]}")

    # PCM-сэмплы по размерам объектов
    total_samples = 0
    for num, size, _lm in chunks:
        if size < RIFF_HEADER_SIZE:
            sa.errors.append(f"chunk {num} smaller than RIFF header ({size} B)")
            continue
        total_samples += _samples_from_size(size)
    sa.pcm_samples = total_samples

    # Проверка заголовка первого чанка (sample rate, каналы, ширина)
    if verify_header:
        first_num = sa.chunk_min
        try:
            obj = s3.get_object(
                Bucket=bucket, Key=f"audio/{session_id}/{first_num:06d}.wav"
            )
            data = obj["Body"].read()
            with io.BytesIO(data) as bio, wave.open(bio, "rb") as wf:
                ch, rate, width = wf.getnchannels(), wf.getframerate(), wf.getsampwidth()
                nframes = wf.getnframes()
                pcm = wf.readframes(nframes)
            if (ch, rate, width) != EXPECTED_PARAMS:
                sa.errors.append(
                    f"unexpected PCM params: ({ch}, {rate}, {width}) != {EXPECTED_PARAMS}"
                )
                sa.channels, sa.sample_rate, sa.sample_width = ch, rate, width
            else:
                sa.channels, sa.sample_rate, sa.sample_width = ch, rate, width
                if len(pcm) != nframes * ch * width:
                    sa.errors.append(
                        f"chunk {first_num}: data length {len(pcm)} != nframes*ch*width"
                    )
        except Exception as exc:  # noqa: BLE001
            sa.errors.append(f"header check failed for chunk {first_num}: {exc!r}")

    if total_samples <= 0:
        sa.errors.append("zero PCM samples")

    sa.s3_first = min(c[2] for c in chunks if c[2] > 0) if any(c[2] > 0 for c in chunks) else None
    sa.s3_last = max(c[2] for c in chunks if c[2] > 0) if any(c[2] > 0 for c in chunks) else None

    # Признак переноса сегмента через перезапуск/день (F1): время загрузки
    # чанков на порядок больше длительности самого аудио.
    if (
        sa.s3_first is not None and sa.s3_last is not None
        and sa.s3_last - sa.s3_first > sa.pcm_duration_sec + UPLOAD_SPAN_TOLERANCE_SEC
    ):
        sa.errors.append(
            f"upload span {sa.s3_last - sa.s3_first:.0f}s exceeds PCM duration "
            f"{sa.pcm_duration_sec:.1f}s (possible cross-day segment continuation)"
        )

    return sa


# ---------------------------------------------------------------------------
# Сборка манифеста диалога
# ---------------------------------------------------------------------------

def build_dialog_manifest(
    s3,
    bucket: str,
    date_str: str,
    store_name: str,
    core_session_ids: list[str],
    client_id: str = "",
    gap_confirmations: dict[str, str] | None = None,
    verify_header: bool = True,
    chain: list[str] | None = None,
) -> DialogManifest:
    """Строит манифест аудио диалога.

    ``core_session_ids`` — сессии со строками транскрипта диалога
    (``session_ids`` сегмента). Остальный состав определяется правилом из
    модульного docstring (bridge строго между первой и последней core-сессией).

    ``gap_confirmations`` — явные внешние подтверждения причин отсутствия
    записи: ``{session_id_ПЕРЕД_разрывом: GapStatus.POWER_OUTAGE_CONFIRMED}``.
    Без подтверждения причина всегда ``RECORDING_GAP_UNKNOWN``.

    ``chain`` — готовый список session_id магазина за дату
    (``list_store_sessions``); передается для кэширования между диалогами.
    """
    gap_confirmations = gap_confirmations or {}
    date = _compact_date(date_str)
    manifest = DialogManifest(store=store_name, date=date, client_id=client_id)

    if chain is None:
        chain = list_store_sessions(s3, bucket, date_str, store_name)
    chain_set = set(chain)

    # --- core -------------------------------------------------------------
    core: list[SessionAudio] = []
    seen: set[str] = set()
    for sid in core_session_ids:
        sid = (sid or "").strip()
        if not sid or sid in seen:
            continue
        seen.add(sid)
        if sid not in chain_set:
            parsed = parse_session_id(sid)
            core.append(SessionAudio(
                session_id=sid,
                date=parsed[0] if parsed else date,
                # время из id берём даже при отсутствии в S3:
                # иначе start_sec=0 ломает окно bridge и порядок
                start_sec=parsed[1] if parsed else 0.0,
                role="core",
                reason="dialog transcript rows",
                errors=["core session not found in S3 listing for this store/date"],
            ))
            continue
        core.append(read_session_audio(
            s3, bucket, sid, role="core",
            reason="dialog transcript rows", verify_header=verify_header,
        ))

    core_ok = [s for s in core if parse_session_id(s.session_id) is not None]
    if not core_ok:
        manifest.notes.append("no valid core sessions — manifest empty")
        manifest.integrity = IntegrityStatus.FAILED
        return manifest

    core_ok.sort(key=lambda s: (s.start_sec, s.session_id))
    first, last = core_ok[0], core_ok[-1]

    # --- bridge: строго между start(core[0]) и start(core[-1]) -------------
    bridge: list[SessionAudio] = []
    for sid in chain:
        parsed = parse_session_id(sid)
        if parsed is None:
            continue
        _, t, _store = parsed
        if first.start_sec < t < last.start_sec and sid not in seen:
            bridge.append(read_session_audio(
                s3, bucket, sid, role="bridge",
                reason="silent session inside dialog span "
                       "(continuous recording, no ASR rows)",
                verify_header=verify_header,
            ))
    bridge.sort(key=lambda s: (s.start_sec, s.session_id))

    included = sorted(core + bridge, key=lambda s: (s.start_sec, s.session_id))
    manifest.sessions = included

    # --- lead/tail (соседи за границами размаха) ----------------------------
    if chain:
        positions = {sid: i for i, sid in enumerate(chain)}
        i_first = positions.get(included[0].session_id)
        i_last = positions.get(included[-1].session_id)
        if i_first is not None and i_first > 0:
            sid = chain[i_first - 1]
            manifest.excluded.append(read_session_audio(
                s3, bucket, sid, role="excluded",
                reason="lead: before first dialog session "
                       "(no proven connection to dialog)",
                verify_header=verify_header,
            ))
        if i_last is not None and i_last + 1 < len(chain):
            sid = chain[i_last + 1]
            manifest.excluded.append(read_session_audio(
                s3, bucket, sid, role="excluded",
                reason="tail: after last dialog session "
                       "(post-roll, no proven connection to dialog)",
                verify_header=verify_header,
            ))

    # --- разрывы между включёнными сессиями ---------------------------------
    for a, b in zip(included, included[1:]):
        delta = b.start_sec - a.end_sec
        if abs(delta) < 1e-9:
            continue
        if delta <= GAP_NOISE_SEC:
            status = GapStatus.BOUNDARY_NOISE
        else:
            status = gap_confirmations.get(b.session_id, GapStatus.RECORDING_GAP_UNKNOWN)
        manifest.gaps.append(GapEvent(after=a.session_id, before=b.session_id,
                                      gap_sec=delta, status=status))

    # --- целостность ---------------------------------------------------------
    manifest.sample_rate = next(
        (s.sample_rate for s in included if s.sample_rate), 16000
    )
    problems = []
    for s in included:
        if not s.ok:
            problems.append(f"{s.label}: {'; '.join(s.errors) or 'sequence/params error'}")
    if manifest.total_pcm_samples <= 0:
        problems.append("zero total PCM samples")
    if problems:
        manifest.integrity = IntegrityStatus.FAILED
        manifest.notes.extend(problems)
    else:
        manifest.integrity = IntegrityStatus.PASSED
    return manifest


# ---------------------------------------------------------------------------
# Gate ручного релиза диалога (T5/T6)
# ---------------------------------------------------------------------------

class ReleaseGate:
    READY = "RELEASE_READY"
    READY_POWER_NOTE = "RELEASE_READY_POWER_NOTE"
    BLOCKED_PENDING = "RELEASE_BLOCKED_PENDING"
    BLOCKED_INTEGRITY = "RELEASE_BLOCKED_INTEGRITY"


def release_gate(integrity: str, gap_reason: str = GapStatus.NONE) -> str:
    """Статус готовности диалога к ручной проверке/релизу.

    * ``AUDIO_INTEGRITY_PASSED`` + подтверждённое отключение питания /
      плановое отключение оборудования в причинах разрывов
      -> ``RELEASE_READY_POWER_NOTE``: НЕ блокируется автоматически, но
      разрыв обязан быть виден в диагностике;
    * ``AUDIO_INTEGRITY_PASSED`` (без подтверждённых разрывов)
      -> ``RELEASE_READY``;
    * ``AUDIO_INTEGRITY_PENDING`` (проверка не выполнялась, нет S3)
      -> ``RELEASE_BLOCKED_PENDING`` — молча отпускать нельзя;
    * ``AUDIO_INTEGRITY_FAILED`` -> ``RELEASE_BLOCKED_INTEGRITY``.
    """
    if integrity == IntegrityStatus.PASSED:
        confirmed = (
            GapStatus.POWER_OUTAGE_CONFIRMED in (gap_reason or "")
            or GapStatus.EQUIPMENT_OFF_CONFIRMED in (gap_reason or "")
        )
        return ReleaseGate.READY_POWER_NOTE if confirmed else ReleaseGate.READY
    if integrity == IntegrityStatus.PENDING:
        return ReleaseGate.BLOCKED_PENDING
    return ReleaseGate.BLOCKED_INTEGRITY


# ---------------------------------------------------------------------------
# Объединение PCM (без фиктивной тишины)
# ---------------------------------------------------------------------------

def merge_pcm(buffers: Iterable[bytes]) -> bytes:
    """Конкатенация PCM-фрагментов в заданном порядке.

    Без padding/тишины/скоростных изменений: результат = ровно сумма
    длительностей фрагментов. Порядок определяется манифестом.
    """
    return b"".join(b for b in buffers if b)
