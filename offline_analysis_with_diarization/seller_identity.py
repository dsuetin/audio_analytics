"""Seller identity (v2-multi): Multi-Seller Identity Resolution.

Стадия offline_analysis_with_diarization (добавлена 2026-12-16; v2-multi
2026-12-17). Механизм идентификации переиспользует ``scripts/identify_seller.py``
БЕЗ дублирования: модель (WavLM-Large + ECAPA-TDNN, CPU-only), эмбеддинг,
выборку сегмента-кандидата, извлечение аудио.

v2-multi (спецификация + уточнения пользователя 2026-12-17): стадия находит
ВСЕХ продавцов дня (все авторизационные фразы «Имя консультанта …», не только
первую), строит голосовой эталон на каждого (provenance: vad_sid, S3-ключ,
cut-окно, фраза, sha256) и сопоставляет КАЖДЫЙ speaker ID КАЖДОГО блока со
ВСЕМИ эталонами. Три отдельных результата:

* ``seller_identity``  — кто есть кто: list продавцов (seller_id, имя,
  source, provenance эталона, статус качества);
* ``speaker_identity`` — соответствие технического speaker ID реальному
  человеку: вердикт per (session_seq, block_seq, speaker_id);
* ``sale_seller_id``   — подтверждённый автор конкретной продажи (только по
  связи конкретного события продажи с репликами; R1–R5, см. attribute_sale).

``active_sellers`` per block — множество подтверждённых продавцов, говорящих
в блоке. Термина «владелец микрофона» НЕТ: микрофон может лежать на столе и
с ним могут одновременно работать несколько продавцов; по голосовым данным
устанавливаются личности говорящих, а не физический владелец. RMS — только
аудит: не участвует в определении личности и атрибуции.

Правила (зафиксированы 2026-12-17):
* Правило «один owner на store+date/день/блок» ОТСУТСТВУЕТ: идентичность
  определяется для каждого (block, speaker_id) независимо (Nemotron
  перемечивает ID между часовыми окнами — смена говорящего за микрофоном
  (сценарии B/C) определяется по собственному эталону нового говорящего, а не
  по предыдущему владельцу).
* Один финальный вердикт на (block, speaker_id): winner по score уникален —
  сегмент НЕ может быть подтверждён как два разных продавца. В блоке может
  быть несколько РАЗНЫХ speaker ID, подтверждённых как РАЗНЫЕ продавцы
  (сценарий A: двое за одним столом).
* seller_id == 0 (UNKNOWN/AMBIGUOUS) никогда не входит в карту.
* Подтверждение НЕ переносится между окнами: каждый
  (session_seq, block_seq, speaker_id) оценивается независимо.
* ГЕЙТ ИМЕНИ (решение пользователя 18.12): стадия запускается ТОЛЬКО если
  имя консультанта произнесено (надёжно извлечена фраза «Имя консультанта
  <Имя Фамилия>» из авторизационной VAD-сессии) либо эталон с именем задан
  вручную (manual_cli/refs). Имя не произнесено — стадия НЕ запускается
  (disabled с причиной). Payment anchor (атрибуция «продавец по моменту
  оплаты, имя неизвестно») из run_seller_identity НЕ вызывается — отключён
  этим же решением (_payment_anchor_identity — legacy, только unit-тесты).
* Имя произнесено, но пригодных голосовых эталонов нет (вырез/длительность/
  embedding непригодны) — авто-назначения «по самому похожему» НЕТ: стадия
  отключается с причиной (не угадываем).
* Имена: разные люди НЕ объединяются по совпадению имени. Совпадение
  нормализованного имени — только кандидат; решение о том же человеке — по
  сходству голосовых эталонов (>= T_HIGH). При неоднозначности — отдельные
  записи + name_conflict для ручной проверки.
* Атрибуция продажи (sale_seller_id) требует доказанной СВЯЗИ конкретного
  события продажи (реплика-якорь «акт оплаты») с CONFIRMED-репликой продавца
  в одном непрерывном обмене; >=2 разных продавца, связанных с событиями
  dialog, -> UNATTRIBUTED. Наличие CONFIRMED-реплики в dialog само по себе
  недостаточно. Сомнительное -> sales_unattributed (не угадываем).
"""
from __future__ import annotations

import hashlib
import importlib.util
import io
import json
import logging
import math
import os
import re
import struct
import sys
import wave
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np

from . import config
from .adapter import DayData

log = logging.getLogger("seller_identity")

# CPU-only: фиксируем ПЕРЕД импортом torch (torch импортится на уровне
# модуля scripts/identify_seller.py).
os.environ["CUDA_VISIBLE_DEVICES"] = ""
os.environ["NVIDIA_VISIBLE_DEVICES"] = ""

STATUS_CONFIRMED = "CONFIRMED"
STATUS_MANUAL_REVIEW = "MANUAL_REVIEW"
STATUS_UNKNOWN = "UNKNOWN_SPEAKER"
STATUS_NOT_EVALUATED = "NOT_EVALUATED"

# Статусы качества голосового эталона per seller (v2-multi).
REF_OK = "OK"
REF_INVALID = "REFERENCE_INVALID"
REF_REVIEW = "REFERENCE_REVIEW"

# Приоритет источника эталона при объединении «тот же человек»
# (меньше = выше приоритет; ручной эталон приоритетнее auto-выреза).
SOURCE_RANK = {
    "manual_cli": 0,
    "refs_dir": 1,
    "refs_multi": 2,
    "auto_auth_session": 3,
}

_SR = 16000
_WAV_HEADER = 44

_IDENTIFY_SELLER: Any = None
_S3_CLIENT: Any = None


# ---------------------------------------------------------------------------
# Переиспользование scripts/identify_seller.py (импорт, не копирование)
# ---------------------------------------------------------------------------

def _repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


def _identify_seller() -> Any:
    """Загружает scripts/identify_seller.py как модуль (один раз)."""
    global _IDENTIFY_SELLER
    if _IDENTIFY_SELLER is None:
        path = _repo_root() / "scripts" / "identify_seller.py"
        if not path.is_file():
            raise RuntimeError(f"не найден {path} (переиспользуемый механизм)")
        spec = importlib.util.spec_from_file_location("identify_seller", path)
        mod = importlib.util.module_from_spec(spec)
        sys.modules["identify_seller"] = mod
        spec.loader.exec_module(mod)
        _IDENTIFY_SELLER = mod
    return _IDENTIFY_SELLER


# ---------------------------------------------------------------------------
# Данные
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class SpeakerVerdict:
    """Вердикт speaker_identity для одного (session_seq, block_seq, speaker_id).

    v2-multi: ``seller_id`` — подтверждённый продавец (только CONFIRMED);
    ``scores`` — similarity по ВСЕМ пригодным эталонам {seller_id: sim}
    (трассировка; top — в ``similarity``)."""
    session_seq: int
    block_seq: int
    speaker_id: int
    status: str
    similarity: float | None
    selection_tier: str | None
    selected_segment: dict | None
    audio_parts: list | None
    extracted_ms: int | None
    reason: str
    n_segments_in_block: int
    rms_db: float | None = None
    seller_id: str | None = None
    scores: dict | None = None


def _sellers_public(sellers: list[dict]) -> list[dict]:
    """Сериализуемая часть seller-списка (без wav/embedding)."""
    keys = ("seller_id", "name", "source", "status", "duration_sec",
            "sha256", "provenance", "merged_from", "conflict", "note")
    return [{k: s.get(k) for k in keys} for s in sellers]


@dataclass
class IdentityMap:
    """Карта multi-seller identity (v2-multi).

    ``sellers`` — list seller-словарей (seller_identity: кто есть кто).
    ``reference`` — legacy-поле: info ПЕРВОГО пригодного эталона либо маркер
    ``{"source": "payment_anchor"}``; source of truth — ``sellers``.
    """
    enabled: bool
    algo_version: str
    sellers: list
    reference: dict | None
    model: dict | None
    params: dict
    disabled_reason: str | None = None
    entries: dict = field(default_factory=dict)   # (s, b, spk) -> SpeakerVerdict
    blocks: list = field(default_factory=list)    # block-уровневый отчёт
    n_embed_calls: int = 0
    name_conflicts: list = field(default_factory=list)

    # --- совместимость (legacy-доступы v1) ---------------------------------
    @property
    def seller_name(self) -> str | None:
        """Имя продавца только если пригодных эталонов ровно один и имя есть;
        иначе None (не угадываем, кого из нескольких называть «тем самым»)."""
        ok = [s for s in self.sellers if s.get("status") == REF_OK]
        if len(ok) == 1 and ok[0].get("name"):
            return ok[0]["name"]
        return None

    def _seller_by_id(self, seller_id: str | None) -> dict | None:
        if seller_id is None:
            return None
        for s in self.sellers:
            if s.get("seller_id") == seller_id:
                return s
        return None

    # --- доступы ------------------------------------------------------------
    def verdict(self, session_seq: int, block_seq: int, speaker_id: int) -> SpeakerVerdict | None:
        if not self.enabled or speaker_id == 0:
            return None
        return self.entries.get((session_seq, block_seq, speaker_id))

    def is_confirmed(self, session_seq: int, block_seq: int, speaker_id: int) -> bool:
        """CONFIRMED для ЛЮБОГО подтверждённого продавца (пометка [S?✓])."""
        if not self.enabled or speaker_id == 0:
            return False
        e = self.entries.get((session_seq, block_seq, speaker_id))
        return e is not None and e.status == STATUS_CONFIRMED

    def seller_id_of(self, session_seq: int, block_seq: int, speaker_id: int) -> str | None:
        e = self.verdict(session_seq, block_seq, speaker_id)
        if e is not None and e.status == STATUS_CONFIRMED:
            return e.seller_id
        return None

    def seller_name_of(self, session_seq: int, block_seq: int, speaker_id: int) -> str | None:
        sid = self.seller_id_of(session_seq, block_seq, speaker_id)
        s = self._seller_by_id(sid)
        return s.get("name") if s else None

    def seller_name_by_id(self, seller_id: str | None) -> str | None:
        s = self._seller_by_id(seller_id)
        return s.get("name") if s else None

    def day_confirmed(self) -> bool:
        return self.enabled and any(
            e.status == STATUS_CONFIRMED for e in self.entries.values()
        )

    def to_meta(self) -> dict:
        """Полная детерминированная сериализация для meta/debug (без timestamp).

        Аудит (требование 2026-12-17): кто из продавцов определён (sellers +
        provenance эталонов), какой speaker ID в каком блоке кому соответствует
        (entries + blocks.active_sellers), на каком основании (scores, sha256
        эталонов), какие конфликты (name_conflicts)."""
        entries = [
            {
                "session_seq": e.session_seq, "block_seq": e.block_seq,
                "speaker_id": e.speaker_id, "status": e.status,
                "similarity": e.similarity, "selection_tier": e.selection_tier,
                "selected_segment": e.selected_segment,
                "audio_parts": e.audio_parts, "extracted_ms": e.extracted_ms,
                "reason": e.reason, "n_segments_in_block": e.n_segments_in_block,
                "rms_db": e.rms_db, "seller_id": e.seller_id,
                "scores": e.scores,
            }
            for (k, e) in sorted(self.entries.items())
        ]
        by_status: dict[str, int] = {}
        for e in self.entries.values():
            by_status[e.status] = by_status.get(e.status, 0) + 1
        return {
            "algo_version": self.algo_version,
            "enabled": self.enabled,
            "disabled_reason": self.disabled_reason,
            "sellers": _sellers_public(self.sellers),
            "n_sellers": len(self.sellers),
            "n_sellers_ok": sum(1 for s in self.sellers if s.get("status") == REF_OK),
            "reference": self.reference,
            "day_confirmed": self.day_confirmed(),
            "model": self.model,
            "params": self.params,
            "n_blocks": len(self.blocks),
            "n_entries": len(self.entries),
            "entries_by_status": by_status,
            "n_embed_calls": self.n_embed_calls,
            "entries": entries,
            "blocks": self.blocks,
            "name_conflicts": self.name_conflicts,
        }


def _disabled_map(reason: str, params: dict | None = None,
                  sellers: list | None = None) -> IdentityMap:
    # sellers (18.12): обнаруженные продавцы фиксируются в meta для аудита
    # (кто был найден и почему эталоны непригодны), даже если стадия выкл.
    return IdentityMap(
        enabled=False,
        algo_version=config.SELLER_IDENTITY_ALGO_VERSION,
        sellers=sellers or [], reference=None, model=None,
        params=params or {}, disabled_reason=reason,
    )

# ---------------------------------------------------------------------------
# Разрешение эталонов (v2-multi): store_id + business_date -> list sellers
# ---------------------------------------------------------------------------

_NAME_TOKEN = re.compile(r"[A-Za-zА-Яа-яЁё][A-Za-zА-Яа-яЁё\-]*")
# \w* — целиком слово «консультантА», иначе «а» попадает в токены имени
_AUTH_PHRASE = re.compile(r"имя\s+консультант\w*", re.IGNORECASE)


def _norm_name(name: str | None) -> str | None:
    """Нормализация имени для сравнения: casefold + схлопывание пробелов."""
    if not name:
        return None
    return re.sub(r"\s+", " ", name.strip()).casefold()


def _ref_dict(source: str, path: Path, wav: np.ndarray, name: str,
              extra: dict | None = None) -> dict:
    out = {
        "source": source,
        "path": str(path),
        "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        "duration_sec": round(float(wav.size) / _SR, 3),
        "seller_name": name,
    }
    if extra:
        out.update(extra)
    return out


def find_auth_session_meta(day: DayData):
    """Первая авторизационная VAD-сессия дня (mic == 'Подтвердите личность!').

    Возвращает (vad_session_dict | None, reason_if_none)."""
    vs = day.raw.get("vad_sessions") or []
    auth = [v for v in vs
            if (v.get("mic") or "").strip() == config.SELLER_AUTH_MIC_STATE]
    if not auth:
        return None, f"нет VAD-сессии с mic={config.SELLER_AUTH_MIC_STATE!r}"
    auth.sort(key=lambda v: int(v.get("wall_start_ms", 0)))
    return auth[0], None


def find_auth_segment(day: DayData, auth_vad: dict):
    """Сегмент с фразой «Имя консультанта <Имя Фамилия>» в авторизационной сессии.

    Возвращает (dict(vad_sid, cut_ms, phrase, name) | None, reason_if_none).
    Имя берётся ТОЛЬКО из ASR-слов сегмента; если не извлекается надёжно —
    авто-вырез отказывается (не угадываем имя)."""
    pat = _AUTH_PHRASE
    for s in day.sessions:
        for b in s.get("blocks", []):
            if not (set(b.get("vad_sids", [])) & {auth_vad["vad_sid"]}):
                continue
            for seg in b.get("segments", []):
                text = (seg.get("text") or "").strip()
                m = pat.search(text)
                if not m:
                    continue
                rest = text[m.end():].strip(" .,!?:;\"'()[]—-–")
                toks = [t for t in re.split(r"\s+", rest) if t]
                toks = [t for t in toks if _NAME_TOKEN.fullmatch(t)]
                if len(toks) < 2:
                    return None, (f"фраза авторизации найдена, но имя не "
                                   f"извлечено надёжно: {text[:80]!r}")
                name = " ".join(toks[:2]).title()
                t0 = int(seg["start_ms"]) - 300
                t1 = int(seg["end_ms"]) + 300
                v0 = int(auth_vad["wall_start_ms"])
                v1 = v0 + int(auth_vad["dur_ms"])
                return {
                    "vad_sid": auth_vad["vad_sid"],
                    "session_seq": auth_vad.get("session_seq"),
                    "cut_ms": [max(t0, v0), min(t1, v1)],
                    "phrase": text[:120],
                    "name": name,
                }, None
    return None, "сегмент с фразой «Имя консультанта …» не найден в авторизационной сессии"


def _extract_auth_name(text: str):
    """Имя из текста авторизационного сегмента (None, если не надёжно)."""
    m = _AUTH_PHRASE.search(text)
    if not m:
        return None
    rest = text[m.end():].strip(" .,!?:;\"'()[]—-–")
    toks = [t for t in re.split(r"\s+", rest) if t]
    toks = [t for t in toks if _NAME_TOKEN.fullmatch(t)]
    if len(toks) < 2:
        return None
    return " ".join(toks[:2]).title()


def find_all_auth_segments(day: DayData):
    """ВСЕ авторизационные VAD-сессии дня + фраза «Имя консультанта …».

    v2-multi: в отличие от find_auth_session_meta/find_auth_segment (первая
    сессия), здесь сканируются ВСЕ auth-сессии — повторные авторизации и
    разные продавцы. Возвращает (found, skipped):
      found   — list {"auth_vad": vad, "seg": seg_meta} (seg_meta — как в
                find_auth_segment);
      skipped — list {"vad_sid", "reason"} (фраза не найдена / имя не
                извлечено надёжно — сессия НЕ создаёт продавца, не угадываем).
    Детерминированно: порядок auth-сессий по wall_start_ms."""
    vs = day.raw.get("vad_sessions") or []
    auth = [v for v in vs
            if (v.get("mic") or "").strip() == config.SELLER_AUTH_MIC_STATE]
    if not auth:
        return [], [{"vad_sid": None,
                     "reason": f"нет VAD-сессии с mic={config.SELLER_AUTH_MIC_STATE!r}"}]
    auth.sort(key=lambda v: (int(v.get("wall_start_ms", 0)), str(v.get("vad_sid"))))
    # Индекс vad_sid -> блоки (одна VAD-сессия может пересекать границу блока).
    idx: dict[str, list] = {}
    for s in day.sessions:
        for b in s.get("blocks", []):
            for sid in b.get("vad_sids", []):
                idx.setdefault(sid, []).append(b)
    found: list[dict] = []
    skipped: list[dict] = []
    for v in auth:
        hit = None
        unrel_name = False
        for b in idx.get(v["vad_sid"], []):
            for seg in b.get("segments", []):
                text = (seg.get("text") or "").strip()
                if not _AUTH_PHRASE.search(text):
                    continue
                name = _extract_auth_name(text)
                if name is None:
                    unrel_name = True
                    break
                t0 = int(seg["start_ms"]) - 300
                t1 = int(seg["end_ms"]) + 300
                v0 = int(v["wall_start_ms"])
                v1 = v0 + int(v["dur_ms"])
                hit = {
                    "vad_sid": v["vad_sid"],
                    "session_seq": v.get("session_seq"),
                    "cut_ms": [max(t0, v0), min(t1, v1)],
                    "phrase": text[:120],
                    "name": name,
                }
                break
            if hit is not None:
                break
        if hit is not None:
            found.append({"auth_vad": v, "seg": hit})
        elif unrel_name:
            skipped.append({
                "vad_sid": v["vad_sid"],
                "reason": "фраза авторизации найдена, но имя не извлечено "
                          "надёжно — продавец НЕ создаётся (не угадываем имя)",
            })
        else:
            skipped.append({
                "vad_sid": v["vad_sid"],
                "reason": "фраза «Имя консультанта …» не найдена",
            })
    return found, skipped


def resolve_references(day: DayData, *, manual_ref: str | None = None,
                       manual_name: str | None = None,
                       refs_root: str | Path | None = None):
    """Разрешает ВСЕ голосовые эталоны дня (v2-multi).

    Возвращает (sellers, pending_auto, ref_err):
      sellers      — list seller-словарей (local-поля _wav/_embedding/_auth_vad/
                     _seg/_auth_sessions добавляются на следующих шагах;
                     seller_id присваивается ПОСЛЕ объединения/разъединения);
      pending_auto — list {"auth_vad", "seg", "name", "name_norm"} (авто-вырезы,
                     которым нужен скачанный аудио-файл сессии);
      ref_err      — причина, если ручных эталонов нет и авто-кандидатов тоже
                     (None, если кандидаты есть).

    Приоритеты источников (для provenance, НЕ для объединения людей):
      (1) ручной --seller-ref; (2) плоская конвенция refs/<store31>/<date>.wav
      (+ sidecar .json); (3) мульти-конвенция refs/<store31>/<date>/seller_N/
      (reference.wav + reference.json); (4) auto-обнаружение по ВСЕМ
      авторизационным VAD-сессиям.
    """
    isel = _identify_seller()
    name_cli = (manual_name or "").strip() or None
    sellers: list[dict] = []
    pending_auto: list[dict] = []

    def _mk(source: str, name: str | None, wav: np.ndarray | None,
            provenance: dict, sha256: str | None = None) -> dict:
        dur = round(float(wav.size) / _SR, 3) if wav is not None else None
        return {
            "seller_id": None,
            "name": (name or "").strip() or None,
            "name_norm": _norm_name(name),
            "source": source,
            "status": None,
            "duration_sec": dur,
            "sha256": sha256,
            "provenance": provenance,
            "merged_from": None,
            "conflict": None,
            "note": None,
            "_wav": wav,
            "_embedding": None,
            "_auth_vad": None,
            "_seg": None,
            "_auth_sessions": None,
            "_order": len(sellers),
        }

    # 1) ручной эталон — максимальный приоритет
    if manual_ref:
        p = Path(manual_ref)
        if not p.is_file():
            return None, None, f"ручной эталон не найден: {p}"
        try:
            wav = isel.read_wav_16k_mono(str(p))
        except Exception as e:  # noqa: BLE001 — неверный формат = отказ
            return None, None, f"ручной эталон не читается (16k mono PCM16): {e}"
        if not name_cli:
            return None, None, "ручной эталон задан, но имя продавца не указано (--seller-name)"
        sellers.append(_mk("manual_cli", name_cli, wav,
                           {"path": str(p), "cli_name": name_cli},
                           hashlib.sha256(p.read_bytes()).hexdigest()))

    # 2) конвенции каталога refs/ (плоская + мульти; обе совместимы)
    root = Path(refs_root if refs_root is not None else config.SELLER_REFS_ROOT)
    flat = root / day.store31 / f"{day.date}.wav"
    if flat.is_file():
        sidecar = flat.parent / f"{day.date}.json"
        sidecar_name = None
        if sidecar.is_file():
            try:
                sc = json.loads(sidecar.read_text(encoding="utf-8"))
                sidecar_name = (sc.get("seller_name") or "").strip() or None
            except (json.JSONDecodeError, OSError):
                sidecar = None  # битый sidecar — не блокируем
        name = name_cli or sidecar_name
        wav = isel.read_wav_16k_mono(str(flat))
        prov = {"path": str(flat), "sidecar": str(sidecar) if sidecar else None}
        sellers.append(_mk("refs_dir", name, wav, prov,
                           hashlib.sha256(flat.read_bytes()).hexdigest()))

    multi = root / day.store31 / day.date
    if multi.is_dir():
        for d in sorted(p for p in multi.iterdir()
                        if p.is_dir() and p.name.startswith("seller_")):
            wav_p = d / "reference.wav"
            if not wav_p.is_file():
                log.warning("мульти-референс %s: нет reference.wav — пропускаю", d)
                continue
            name = None
            json_p = d / "reference.json"
            if json_p.is_file():
                try:
                    j = json.loads(json_p.read_text(encoding="utf-8"))
                    name = (j.get("name") or j.get("seller_name") or "").strip() or None
                except (json.JSONDecodeError, OSError):
                    pass
            wav = isel.read_wav_16k_mono(str(wav_p))
            sellers.append(_mk("refs_multi", name, wav,
                               {"path": str(wav_p),
                                "json": str(json_p) if json_p.is_file() else None},
                               hashlib.sha256(wav_p.read_bytes()).hexdigest()))

    # 4) auto-обнаружение: ВСЕ авторизационные VAD-сессии
    found, skipped = find_all_auth_segments(day)
    for f in found:
        sellers.append({
            **_mk("auto_auth_session", f["seg"]["name"], None, {}),
            "_auth_vad": f["auth_vad"],
            "_seg": f["seg"],
        })
        pending_auto.append({"auth_vad": f["auth_vad"], "seg": f["seg"],
                             "name": f["seg"]["name"],
                             "name_norm": _norm_name(f["seg"]["name"])})

    if not sellers:
        err = ("эталон не разрешён: нет ручного эталона, "
               "refs/<store31>/<date>.wav(*/) и фразы "
               "«Имя консультанта …» в авторизационных VAD-сессиях "
               f"(mic={config.SELLER_AUTH_MIC_STATE!r})")
        # причины пропуска auth-сессий — в ошибку (аудит: почему нет
        # продавца); не больше 20 — на день их может быть >1000 и meta
        # не должна раздуваться
        shown = [sk for sk in skipped if sk.get("vad_sid")][:20]
        for sk in shown:
            err += f"; auth {sk['vad_sid']}: {sk['reason']}"
        n_total = len([sk for sk in skipped if sk.get("vad_sid")])
        if n_total > len(shown):
            err += f"; … ещё {n_total - len(shown)} пропущенных auth-сессий"
        return None, None, err
    return sellers, pending_auto, None


def _cut_ref_wav(session_wav: np.ndarray, auth_vad: dict, seg_meta: dict) -> np.ndarray:
    """Вырезает референс из wav сессии (samples) по cut_ms (abs wall)."""
    v0 = int(auth_vad["wall_start_ms"])
    t0, t1 = seg_meta["cut_ms"]
    s0 = int(max(0, (t0 - v0) / 1000.0 * _SR))
    s1 = int(min(session_wav.size, (t1 - v0) / 1000.0 * _SR))
    if s1 <= s0:
        raise ValueError("пустой вырез эталона (cut не пересекает сессию)")
    return session_wav[s0:s1]


# ---------------------------------------------------------------------------
# Аудио: read-only S3 + кэш + проверка целостности (требование C)
# ---------------------------------------------------------------------------

def _load_env_file(path: Path) -> None:
    """Мини-.env (паттерн dd_viewer): не перезаписывает уже заданные переменные."""
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, _, v = line.partition("=")
        k, v = k.strip(), v.strip().strip('"').strip("'")
        if k and k not in os.environ:
            os.environ[k] = v


def _s3(endpoint: str | None = None, bucket: str | None = None):
    global _S3_CLIENT
    if _S3_CLIENT is None:
        _load_env_file(_repo_root() / ".env")
        key = (os.environ.get("SELLER_IDENTITY_S3_KEY")
               or os.environ.get("DD_S3_KEY") or "")
        secret = (os.environ.get("SELLER_IDENTITY_S3_SECRET")
                  or os.environ.get("DD_S3_SECRET") or "")
        if not (key and secret):
            raise RuntimeError("S3-креды не заданы (DD_S3_KEY/DD_S3_SECRET или "
                               "SELLER_IDENTITY_S3_KEY/SECRET)")
        import boto3
        _S3_CLIENT = (
            boto3.client(
                "s3", endpoint_url=endpoint or config.SELLER_S3_ENDPOINT,
                aws_access_key_id=key, aws_secret_access_key=secret,
            ),
            bucket or config.SELLER_S3_BUCKET,
        )
    return _S3_CLIENT


def _wav_cache_ok(path: Path) -> bool:
    """RIFF/WAVE, declared size == фактический (паттерн dd_viewer)."""
    try:
        size = path.stat().st_size
        if size <= _WAV_HEADER:
            return False
        with open(path, "rb") as fh:
            head = fh.read(12)
        if len(head) < 12 or head[:4] != b"RIFF" or head[8:12] != b"WAVE":
            return False
        declared = struct.unpack_from("<I", head, 4)[0] + 8
        return declared == size
    except OSError:
        return False


def _pcm_sha_of_wav_file(path: Path) -> str | None:
    """sha256 PCM-части wav (без 44-байтового заголовка); None если не wav."""
    if not _wav_cache_ok(path):
        return None
    try:
        with open(path, "rb") as f:
            f.seek(_WAV_HEADER)
            h = hashlib.sha256()
            for chunk in iter(lambda: f.read(1 << 20), b""):
                h.update(chunk)
        return h.hexdigest()
    except OSError:
        return None


def _wav_bytes_from_pcm(pcm: bytes) -> bytes:
    """Канонический 44-байтовый заголовок 16k/mono/PCM16 (как у S3-чанков)."""
    n = len(pcm)
    hdr = struct.pack("<4sI4s", b"RIFF", 36 + n, b"WAVE")
    hdr += struct.pack("<4sIHHIIHH", b"fmt ", 16, 1, 1, _SR, _SR * 2, 2, 16)
    hdr += struct.pack("<4sI", b"data", n)
    return hdr + pcm


def _assemble_session_wav(s3, bucket: str, vad: dict, out_path: Path) -> str:
    """Скачивает чанки 000001..n_chunks, склеивает PCM, проверяет pcm_sha256,
    пишет <vad_sid>.wav. Возвращает "ok" / "untrusted" / "error:<msg>"."""
    pcm = b""
    n = int(vad.get("n_chunks") or 0)
    if n <= 0:
        return "error: n_chunks отсутствует"
    try:
        for i in range(1, n + 1):
            key = f"audio/{vad['vad_sid']}/{i:06d}.wav"
            body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
            if body[:4] != b"RIFF" or body[8:12] != b"WAVE":
                return "error: чанк не WAV"
            with wave.open(io.BytesIO(body)) as w:
                if (w.getframerate(), w.getnchannels(), w.getsampwidth()) != (_SR, 1, 2):
                    return "error: чанк не 16kHz/mono/PCM16"
            pcm += body[_WAV_HEADER:]
    except Exception as e:  # noqa: BLE001
        return f"error: S3: {e}"
    expected = vad.get("pcm_sha256")
    if expected:
        actual = hashlib.sha256(pcm).hexdigest()
        if actual != expected:
            return "untrusted"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_path.with_name(out_path.name + ".tmp")
    tmp.write_bytes(_wav_bytes_from_pcm(pcm))
    os.replace(tmp, out_path)
    return "ok"


def ensure_session_wavs(vads: list[dict], cache_dir: Path,
                        user_audio_dir: Path | None = None) -> dict:
    """Готовит локальные <vad_sid>.wav для нужных VAD-сессий.

    user_audio_dir задан -> только проверка этих файлов (S3 НЕ трогаем).
    Иначе — кэш cache_dir: файл уже есть -> проверка (RIFF + pcm_sha256),
    нет -> download+assembly из S3 (read-only).

    Возвращает vad_sid -> {"path", "status": "ok"|"ok_unverified"|"missing"|
    "untrusted", "detail"}."""
    isel = _identify_seller()
    out: dict[str, dict] = {}
    dir_for_check = user_audio_dir or cache_dir
    for vad in vads:
        sid = vad["vad_sid"]
        p = dir_for_check / f"{sid}.wav"
        expected = vad.get("pcm_sha256")
        if p.is_file():
            actual = _pcm_sha_of_wav_file(p)
            if actual is None:
                out[sid] = {"path": str(p), "status": "untrusted",
                            "detail": "файл некорректный WAV (RIFF/size)"}
                continue
            if expected and actual != expected:
                out[sid] = {"path": str(p), "status": "untrusted",
                            "detail": f"sha256(PCM) {actual[:12]}… != "
                                      f"pcm_sha256 {expected[:12]}… — "
                                      "аудио не подтверждено, НЕ используется"}
                continue
            out[sid] = {"path": str(p),
                        "status": "ok" if expected else "ok_unverified",
                        "detail": "кэш"}
            continue
        if user_audio_dir is not None:
            out[sid] = {"path": str(p), "status": "missing",
                        "detail": "файл отсутствует в --seller-identity-audio-dir"}
            continue
        # S3 download + assembly (read-only)
        try:
            s3, bucket = _s3()
            st = _assemble_session_wav(s3, bucket, vad, cache_dir / f"{sid}.wav")
        except Exception as e:  # noqa: BLE001
            out[sid] = {"path": str(p), "status": "missing",
                        "detail": f"S3 недоступен: {e}"}
            continue
        p2 = cache_dir / f"{sid}.wav"
        if st == "ok":
            out[sid] = {"path": str(p2), "status": "ok", "detail": "S3"}
        elif st == "untrusted":
            out[sid] = {"path": str(p2), "status": "untrusted",
                        "detail": "sha256(PCM) скачанного != pcm_sha256 — "
                                  "НЕ используется"}
        else:
            out[sid] = {"path": str(p2), "status": "missing", "detail": st}
    return out


def _model_info(emb: Any) -> dict:
    try:
        weights = emb._weights_meta()
    except Exception:  # noqa: BLE001 — mock-embedder в тестах
        weights = []
    return {
        "name": "WavLM-Large + ECAPA-TDNN (emb_dim=256, CPU)",
        "model_dir": getattr(emb, "model_dir", None),
        "params_m": getattr(emb, "params_m", None),
        "weights": weights,
        "cpu_only": {
            "cuda_visible_devices_env": os.environ.get("CUDA_VISIBLE_DEVICES", ""),
            "cpu_proof": getattr(emb, "cpu_proof", None),
        },
    }

# ---------------------------------------------------------------------------
# Основная стадия (v2-multi)
# ---------------------------------------------------------------------------

def _pair_similarity(isel, a: dict, b: dict) -> float:
    return round(isel.cosine(a["_embedding"], b["_embedding"]), 4)


def _resolve_same_person(sellers: list[dict], isel: Any, t_high: float):
    """Объединяет продавцов «тот же человек» (D3 + защита от ложного слияния).

    Правила (детерминированные):
      * одинаковое нормализованное ИМЯ — кандидат в «тот же человек»; решение —
        ТОЛЬКО по сходству эталонов: >= t_high -> тот же человек (объединить),
        < t_high -> РАЗНЫЕ люди с одинаковым именем (отдельные записи +
        name_conflict для ручной проверки — не объединяем по имени);
      * один из продавцов без имени: >= t_high -> тот же человек (имя берётся
        из именованного эталона), иначе — отдельные записи;
      * разные имена — никогда не объединяются (разные имена = разные люди);
      * кластер объединяется, только если сходны ВСЕ пары внутри него, иначе
        распадается в отдельные записи (защита от транзитивного ложного
        слияния).
    Приоритет при объединении (этalon «выигрывает»): (source rank:
    manual_cli < refs_dir < refs_multi < auto), затем порядок обнаружения.

    Возвращает (kept, removed, name_conflicts)."""
    ok = [s for s in sellers
          if s.get("status") == REF_OK and s.get("_embedding") is not None]
    parent = list(range(len(ok)))

    def find(i: int) -> int:
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    def union(i: int, j: int) -> None:
        ri, rj = find(i), find(j)
        if ri != rj:
            parent[max(ri, rj)] = min(ri, rj)

    raw_conflicts: list[tuple] = []   # (a, b, sim)
    for i in range(len(ok)):
        for j in range(i + 1, len(ok)):
            a, b = ok[i], ok[j]
            na, nb = a.get("name_norm"), b.get("name_norm")
            if na is None and nb is None:
                continue  # оба без имени — оснований для слияния нет
            if na is not None and nb is not None and na != nb:
                continue  # разные имена = разные люди
            sim = _pair_similarity(isel, a, b)
            if sim >= t_high:
                union(i, j)
            elif na is not None and nb is not None:
                raw_conflicts.append((a, b, sim))

    clusters: dict[int, list] = {}
    for i, s in enumerate(ok):
        clusters.setdefault(find(i), []).append(s)

    kept: list[dict] = []
    removed_ids: set[int] = set()
    for root, grp in sorted(clusters.items()):
        # Валидация: объединяем, только если сходны ВСЕ пары кластера.
        valid = True
        for x in range(len(grp)):
            for y in range(x + 1, len(grp)):
                if _pair_similarity(isel, grp[x], grp[y]) < t_high:
                    valid = False
        if not valid or len(grp) == 1:
            kept.extend(grp)
            continue
        grp.sort(key=lambda s: (SOURCE_RANK.get(s["source"], 99),
                                s.get("_order", 0)))
        rep = grp[0]
        merged = []
        also_authed = []
        for s in grp[1:]:
            merged.append({
                "name": s.get("name"), "source": s["source"],
                "sha256": s.get("sha256"), "provenance": s.get("provenance"),
            })
            if s["source"] == "auto_auth_session" and s.get("_auth_vad"):
                v, seg = s["_auth_vad"], s["_seg"]
                also_authed.append({
                    "vad_sid": v["vad_sid"],
                    "wall_start_ms": v.get("wall_start_ms"),
                    "cut_ms": seg["cut_ms"], "phrase": seg["phrase"],
                })
            removed_ids.add(id(s))
        rep["merged_from"] = merged
        if also_authed:
            prov = dict(rep.get("provenance") or {})
            prov["also_authed_in"] = also_authed
            rep["provenance"] = prov
        if not rep.get("name"):
            named = next((s for s in grp if s.get("name")), None)
            if named is not None:
                rep["name"] = named["name"]
                rep["name_norm"] = named["name_norm"]
                rep["note"] = ((rep.get("note") or "") +
                               " имя взято из эталона того же человека").strip()
        kept.append(rep)

    kept.sort(key=lambda s: s.get("_order", 0))
    name_conflicts = [
        {
            "name": a.get("name"),
            "name_norm": a.get("name_norm"),
            "sellers": [
                {"name": a.get("name"), "source": a["source"],
                 "sha256": a.get("sha256")},
                {"name": b.get("name"), "source": b["source"],
                 "sha256": b.get("sha256")},
            ],
            "similarity": sim,
            "t_high": t_high,
            "note": "одинаковое имя, но голосовые эталоны несходны "
                    "(< T_HIGH) — рассматриваем как РАЗНЫХ людей; "
                    "проверить вручную",
        }
        for (a, b, sim) in raw_conflicts
    ]
    return kept, removed_ids, name_conflicts


def _collect_candidates(day: DayData, isel: Any, min_seg_sec: float,
                        min_seg_sec_fallback: float) -> dict:
    """Кандидаты (s_seq, b_seq, spk) -> сегмент-кандидат (только текст)."""
    cands: dict[tuple, dict] = {}
    for s in day.sessions:
        s_seq = int(s["session_seq"])
        for b in s.get("blocks", []):
            b_seq = int(b.get("block_seq", 0))
            b_ws = int(b.get("wall_start_ms", 0))
            b_we = int(b.get("wall_end_ms", 0))
            b_sids = set(b.get("vad_sids", []))
            by_spk: dict[int, list] = {}
            for g in b.get("segments", []):
                spk = int(g.get("speaker_id", 0))
                if spk == 0:
                    continue  # UNKNOWN никогда не идентифицируется
                by_spk.setdefault(spk, []).append(g)
            for spk in sorted(by_spk):
                sel, tier = isel.pick_speaker_candidate(
                    by_spk[spk], int(min_seg_sec * 1000),
                    int(min_seg_sec_fallback * 1000))
                if sel is None:
                    continue
                t0, t1 = int(sel["start_ms"]), int(sel["end_ms"])
                # Требование C: сегмент обязан лежать в границах блока.
                if t0 < b_ws or t1 > b_we:
                    log.warning("s%db%d spk=%d: сегмент [%d..%d] вне блока "
                                "[%d..%d] — кандидат отклонён",
                                s_seq, b_seq, spk, t0, t1, b_ws, b_we)
                    continue
                cands[(s_seq, b_seq, spk)] = {
                    "seg": sel, "tier": tier, "t0": t0, "t1": t1,
                    "block_vad_sids": b_sids, "n_segs": len(by_spk[spk]),
                    "b_ws": b_ws, "b_we": b_we,
                }
    return cands


def run_seller_identity(
    day: DayData,
    *,
    enabled: bool = config.SELLER_IDENTITY_ENABLED,
    out_dir: str | Path | None = None,
    audio_dir: str | Path | None = None,
    manual_ref: str | None = None,
    manual_name: str | None = None,
    refs_root: str | Path | None = None,
    t_high: float = config.SELLER_SIM_HIGH,
    t_low: float = config.SELLER_SIM_LOW,
    margin: float = config.SELLER_MARGIN_MIN,
    min_seg_sec: float = config.SELLER_MIN_SEG_SEC,
    min_seg_sec_fallback: float = config.SELLER_MIN_SEG_SEC_FALLBACK,
    max_seg_sec: float = config.SELLER_MAX_SEG_SEC,
    ref_max_sec: float = config.SELLER_REF_MAX_SEC,
    ref_min_sec: float = config.SELLER_REF_MIN_SEC,
    ref_review_sec: float = config.SELLER_REF_REVIEW_SEC,
    embedder: Any = None,
    s3: tuple | None = None,
) -> IdentityMap:
    """Считает multi-seller карту идентичности для daily-JSON ``day``.

    v2-multi (2026-12-17): находит ВСЕХ продавцов дня (все авторизационные
    фразы + ручные эталоны + конвенции refs/), строит эталон на каждого
    (проверка качества: REFERENCE_INVALID/REFERENCE_REVIEW исключаются из
    matching; остальные продавцы продолжают работать), объединяет «тот же
    человек» (только по сходству эталонов, не по имени), присваивает
    seller_id и сопоставляет каждый speaker ID каждого блока со ВСЕМИ
    пригодными эталонами. Winner уникален per (block, speaker_id); в блоке
    может быть несколько разных подтверждённых продавцов (``active_sellers``).
    Атрибуция продажи — отдельно (``attribute_sale``, R1–R5).

    ГЕЙТ ИМЕНИ (решение 18.12): имя консультанта не произнесено (и ручных
    эталонов с именем нет) — стадия НЕ запускается: disabled с причиной;
    payment anchor («продавец по моменту оплаты, имя неизвестно») НЕ
    применяется. Имя произнесено, но пригодных голосовых эталонов нет —
    тоже disabled (не угадываем). Атрибуция и
    идентификация НЕ переносятся между окнами: каждый
    (session_seq, block_seq, speaker_id) оценивается независимо.

    ``embedder`` — для тестов: объект с .embed(wav)->np(256,), .cosine и
    атрибутами model_dir/cpu_proof (mock). Иначе — SellerEmbedder из
    scripts/identify_seller.py (реальная модель, CPU-only).
    ``s3`` — (client, bucket) для тестов; иначе — ленивый read-only клиент.
    Детерминированно: тот же вход + эталоны + аудио => та же карта.
    """
    params = {
        "t_high": t_high, "t_low": t_low, "margin": margin,
        "min_seg_sec": min_seg_sec, "min_seg_sec_fallback": min_seg_sec_fallback,
        "max_seg_sec": max_seg_sec, "ref_max_sec": ref_max_sec,
        "ref_min_sec": ref_min_sec, "ref_review_sec": ref_review_sec,
        "attribution_gap_ms": config.ATTRIBUTION_GAP_MS,
        "attribution_span_ms": config.ATTRIBUTION_SPAN_MS,
        "payment_anchor_min": config.SELLER_PAYMENT_ANCHOR_MIN,
        "payment_anchor_dominance": config.SELLER_PAYMENT_ANCHOR_DOMINANCE,
    }
    if not enabled:
        return _disabled_map("стадия отключена (--no-seller-identity)", params)

    isel = _identify_seller()

    # --- ВСЕ голосовые эталоны дня (v2-multi) --------------------------------
    sellers, pending_auto, ref_err = resolve_references(
        day, manual_ref=manual_ref, manual_name=manual_name, refs_root=refs_root)
    if sellers is None:
        # ГЕЙТ ИМЕНИ (18.12): имя консультанта не произнесено (фразы
        # «Имя консультанта <имя>» нет) и ручных эталонов нет — стадия
        # НЕ запускается. Payment anchor (атрибуция без имени) отключён.
        reason = (ref_err or "эталон не разрешён") + (
            " — имя консультанта не произнесено (или не извлечено надёжно) "
            "— стадия НЕ запускается (решение 18.12: без имени "
            "идентификация не выполняется; payment anchor отключён)")
        log.info("[identity] OFF: имя консультанта не произнесено (%s)",
                 ref_err)
        return _disabled_map(reason, params)

    # --- кандидаты (только текст; audio ещё не нужен) -------------------------
    cands = _collect_candidates(day, isel, min_seg_sec, min_seg_sec_fallback)

    # --- какие VAD-сессии нужны -----------------------------------------------
    need: dict[str, dict] = {}
    for c in cands.values():
        # сессия должна пересекать [t0,t1] кандидата
        for sid in _sids_overlapping(day, c["block_vad_sids"], c["t0"], c["t1"]):
            v = _vad_by_sid(day, sid)
            if v is not None:
                need[sid] = v
    for pa in pending_auto:
        need.setdefault(pa["auth_vad"]["vad_sid"], pa["auth_vad"])

    # --- аудио -----------------------------------------------------------------
    audio_status: dict = {}
    user_ad = Path(audio_dir) if audio_dir else None
    cache_dir = None
    if need:
        if user_ad is not None:
            audio_status = ensure_session_wavs(list(need.values()), user_ad, user_ad)
        else:
            cache_dir = Path(out_dir) / config.SELLER_AUDIO_CACHE_DIRNAME if out_dir else None
            if cache_dir is None:
                return _disabled_map("нет каталога результата для аудио-кэша (out_dir)",
                                     params)
            audio_status = ensure_session_wavs(list(need.values()), cache_dir)

    # --- авто-вырезы: эталон на КАЖДОГО auto-продавца (после аудио) ------------
    for s in sellers:
        if s.get("source") != "auto_auth_session" or s.get("_auth_vad") is None:
            continue
        auth_vad, seg_meta = s["_auth_vad"], s["_seg"]
        st = audio_status.get(auth_vad["vad_sid"], {})
        if st.get("status") == "ok":
            wav = isel.read_wav_16k_mono(st["path"])
            try:
                s["_wav"] = _cut_ref_wav(wav, auth_vad, seg_meta)
            except ValueError as e:
                s["_wav"] = None
                s["note"] = f"авто-вырез: {e}"
                continue
            # sha256 вырезанных PCM — детерминированная трассировка эталона
            s["sha256"] = hashlib.sha256(s["_wav"].tobytes()).hexdigest()
            s["duration_sec"] = round(float(s["_wav"].size) / _SR, 3)
            s["provenance"] = {
                "source": "auto_auth_session",
                "audio_path": st["path"],
                "vad_sid": auth_vad["vad_sid"],
                "session_seq": auth_vad.get("session_seq"),
                "mic": auth_vad.get("mic"),
                "wall_start_ms": auth_vad.get("wall_start_ms"),
                "dur_ms": auth_vad.get("dur_ms"),
                "pcm_sha256": auth_vad.get("pcm_sha256"),
                "s3_key_scheme": "audio/<vad_sid>/<chunk_id:06d>.wav",
                "cut_ms": seg_meta["cut_ms"],
                "phrase": seg_meta["phrase"],
                "name_source": "words (ASR) авторизационного сегмента",
            }
        else:
            s["_wav"] = None
            s["note"] = (f"авто-вырез: аудио авторизационной сессии "
                         f"{st.get('status')} ({st.get('detail')})")

    # --- качество эталонов (статус per seller) ---------------------------------
    for s in sellers:
        wav = s.get("_wav")
        if wav is None:
            s["status"] = REF_INVALID
            s["note"] = (f"{s.get('note') or 'эталон недоступен'} — "
                         "исключён из авто-сопоставления").strip()
            continue
        if wav.size > int(ref_max_sec * _SR):
            s["_wav"] = wav[: int(ref_max_sec * _SR)]
            s["note"] = f"{s.get('note') or ''} обрезан до {ref_max_sec:g} s".strip()
        dur = float(s["_wav"].size) / _SR
        s["duration_sec"] = round(dur, 3)
        if dur < ref_min_sec:
            s["status"] = REF_INVALID
            s["note"] = (f"{s.get('note') or ''} длительность {dur:.2f} s "
                         f"< {ref_min_sec:g} s — эталон непригоден").strip()
        elif dur < ref_review_sec:
            s["status"] = REF_REVIEW
            s["note"] = (f"{s.get('note') or ''} длительность {dur:.2f} s "
                         f"< {ref_review_sec:g} s — подозрительно коротко, "
                         "проверить вручную").strip()
        else:
            s["status"] = REF_OK

    ok_sellers = [s for s in sellers if s["status"] == REF_OK]
    if not ok_sellers:
        # Пригодных голосовых эталонов НЕТ -> стадия НЕ запускается
        # (18.12: payment anchor отключён — не угадываем продавца).
        ref_reason = "; ".join(
            f"{s.get('name') or s['source']}: {s.get('note') or s['status']}"
            for s in sellers) or ref_err
        log.info("[identity] OFF: пригодных голосовых эталонов нет (%s)",
                 ref_reason)
        return _disabled_map(
            "имя есть, но пригодных голосовых эталонов нет: " + ref_reason
            + " — стадия НЕ запускается (payment anchor отключён, "
              "решение 18.12)", params, sellers=sellers)

    # --- модель -----------------------------------------------------------------
    if embedder is not None:
        emb = embedder
    else:
        model_dir = None
        for cand in isel.DEFAULT_MODEL_DIRS:
            p = Path(cand) / "models" / "speaker_similarity" / "ecapa_tdnn.py"
            if p.is_file():
                model_dir = str(Path(cand).resolve())
                break
        if model_dir is None:
            return _disabled_map("каталог модели не найден "
                                 f"(пробовал: {isel.DEFAULT_MODEL_DIRS})", params)
        try:
            emb = isel.SellerEmbedder(model_dir, 4)
        except Exception as e:  # noqa: BLE001
            return _disabled_map(f"загрузка модели: {e}", params)
    model_info = _model_info(emb)

    # --- эмбеддинг каждого пригодного эталона (один раз) ------------------------
    for s in ok_sellers:
        try:
            s["_embedding"] = emb.embed(s["_wav"])
        except Exception as e:  # noqa: BLE001 — эталон короче минимума и т.п.
            s["status"] = REF_INVALID
            s["note"] = f"{s.get('note') or ''} embedding: {e}".strip()
    ok_sellers = [s for s in sellers if s["status"] == REF_OK]
    if not ok_sellers:
        ref_reason = "; ".join(
            f"{s.get('name') or s['source']}: {s.get('note') or s['status']}"
            for s in sellers)
        log.info("[identity] OFF: embedding эталонов не получено (%s)",
                 ref_reason)
        return _disabled_map(
            "имя есть, но пригодных голосовых эталонов нет (embedding): "
            + ref_reason + " — стадия НЕ запускается (payment anchor "
              "отключён, решение 18.12)", params, sellers=sellers)

    # --- «тот же человек» (D3): объединение по сходству эталонов ----------------
    # Ручной эталон приоритетнее auto для того же человека; разные люди НЕ
    # объединяются по имени (name_conflict — для ручной проверки).
    _kept, removed_ids, name_conflicts = _resolve_same_person(sellers, isel,
                                                              t_high)
    if removed_ids:
        sellers = [s for s in sellers if id(s) not in removed_ids]
    # seller_id — после объединения/разъединения (стабильный порядок: порядок
    # обнаружения; S1, S2, ...)
    for i, s in enumerate(sellers, start=1):
        s["seller_id"] = f"S{i}"
    ok_sellers = [s for s in sellers if s.get("status") == REF_OK]
    ref_emb = {s["seller_id"]: s["_embedding"] for s in ok_sellers}

    # legacy-поле reference: info ПЕРВОГО пригодного эталона (source of truth
    # — sellers); совместимость со старыми потребителями.
    first_ok = ok_sellers[0]
    _prov0 = first_ok.get("provenance") or {}
    legacy_ref = {
        "source": first_ok["source"],
        "path": _prov0.get("path") or _prov0.get("audio_path"),
        "sha256": first_ok.get("sha256"),
        "duration_sec": first_ok.get("duration_sec"),
        "seller_name": first_ok.get("name"),
    }
    if len(ok_sellers) > 1:
        legacy_ref["note"] = (f"{len(ok_sellers)} пригодных эталонов; "
                              "source of truth — meta.seller_identity.sellers")

    # --- оценка: каждый speaker ID каждого блока vs ВСЕ эталоны -----------------
    # vad_map только для доверенных сессий (untrusted/missing исключены —
    # требование C: чужое/битое аудио в идентификацию не попадает).
    vad_map_all = isel.build_vad_map(day.raw, str(user_ad or (cache_dir or "")))
    vad_map = {sid: v for sid, v in vad_map_all.items()
               if audio_status.get(sid, {}).get("status")
               in ("ok", "ok_unverified")}
    max_seg_ms = int(max_seg_sec * _SR)
    entries: dict[tuple, SpeakerVerdict] = {}
    blocks_report: list[dict] = []
    n_embed = 0

    for s in day.sessions:
        s_seq = int(s["session_seq"])
        for b in s.get("blocks", []):
            b_seq = int(b.get("block_seq", 0))
            b_sids = set(b.get("vad_sids", []))
            by_spk: dict[int, list] = {}
            for g in b.get("segments", []):
                spk = int(g.get("speaker_id", 0))
                if spk != 0:
                    by_spk.setdefault(spk, []).append(g)
            if not by_spk:
                continue
            scored: list[dict] = []
            skip: dict[int, str] = {}
            for spk in sorted(by_spk):
                key = (s_seq, b_seq, spk)
                c = cands.get(key)
                if c is None:
                    skip[spk] = ("no_segment: нет сегментов >= "
                                 f"{min_seg_sec_fallback:g} s "
                                 f"(всего {len(by_spk[spk])} сегм.)")
                    continue
                # Требование C: чужое/битое аудио не попадает в идентификацию.
                overlap = _sids_overlapping(day, b_sids, c["t0"], c["t1"])
                bad = [sid for sid in overlap
                       if audio_status.get(sid, {}).get("status") == "untrusted"]
                if bad:
                    skip[spk] = ("audio_untrusted: sha256 не подтверждён: "
                                 + "; ".join(bad[:3]))
                    continue
                miss = [sid for sid in overlap
                        if audio_status.get(sid, {}).get("status")
                        in (None, "missing")]
                if miss:
                    skip[spk] = ("audio_missing: " + "; ".join(miss[:3]))
                    continue
                wav, parts, missing = isel.extract_segment_audio(
                    c["t0"], c["t1"], vad_map, b_sids)
                if wav is None or wav.size < int(isel.MIN_SEC * _SR):
                    skip[spk] = ("audio_short: < "
                                 f"{isel.MIN_SEC:g} s"
                                 + (f" (extract: {missing[:3]})" if missing else ""))
                    continue
                truncated = False
                if wav.size > max_seg_ms:
                    wav = wav[:max_seg_ms]
                    truncated = True
                try:
                    e_vec = emb.embed(wav)
                except Exception as exc:  # noqa: BLE001
                    skip[spk] = f"embed_error: {exc}"
                    continue
                n_embed += 1
                # RMS сегмента — ТОЛЬКО для аудита (2026-12-17): не участвует
                # в определении личности и атрибуции.
                rms = float(np.sqrt(np.mean(np.square(wav.astype(np.float64)))))
                rms_db = round(20.0 * math.log10(rms), 2) if rms > 1e-9 else None
                # scores vs ВСЕ пригодные эталоны; winner — детерминированно:
                # макс. score, при равенстве — меньший seller_id.
                scores = {sid2: round(isel.cosine(e_ref, e_vec), 4)
                          for sid2, e_ref in ref_emb.items()}
                ranked = sorted(scores.items(),
                                key=lambda kv: (-kv[1], int(kv[0][1:])))
                winner_sid, w_sim = ranked[0]
                second_sim = ranked[1][1] if len(ranked) > 1 else None
                scored.append({
                    "speaker_id": spk,
                    "scores": scores,
                    "winner": winner_sid,
                    "similarity": w_sim,
                    "second_sim": second_sim,
                    "tier": c["tier"],
                    "seg": c["seg"],
                    "parts": parts,
                    "extracted_ms": int(wav.size / _SR * 1000),
                    "truncated": truncated,
                    "n_segs": c["n_segs"],
                    "rms_db": rms_db,
                })

            # --- решение per (block, speaker_id) (независимо друг от друга) ----
            # Один финальный вердикт: winner по score уникален — спикер НЕ может
            # быть подтверждён как два разных продавца. Несколько РАЗНЫХ
            # speaker ID в блоке могут быть подтверждены как РАЗНЫЕ продавцы
            # (сценарий A: двое за одним столом).
            prelim: list[dict] = []
            for spk in sorted(by_spk):
                e = next((x for x in scored if x["speaker_id"] == spk), None)
                if e is None:
                    entries[(s_seq, b_seq, spk)] = SpeakerVerdict(
                        s_seq, b_seq, spk, STATUS_UNKNOWN, None, None, None,
                        None, None, skip.get(spk, "нет данных"),
                        len(by_spk[spk]))
                    continue
                w_sim, s2, w_sid = e["similarity"], e["second_sim"], e["winner"]
                if w_sim >= t_high and (s2 is None or (w_sim - s2) >= margin):
                    status = STATUS_CONFIRMED
                    reason = (f"{w_sid}: score={w_sim:.4f} >= T_HIGH={t_high:g}"
                              + (f", margin={w_sim - s2:.4f} >= {margin:g}"
                                 if s2 is not None
                                 else ", единственный пригодный эталон"))
                elif w_sim >= t_high:
                    status = STATUS_MANUAL_REVIEW
                    reason = (f"{w_sid}: score={w_sim:.4f} >= T_HIGH={t_high:g}, "
                              f"но margin={w_sim - s2:.4f} < {margin:g} — "
                              f"слишком близко ко второму ({s2:.4f}); "
                              "проверить вручную")
                elif w_sim >= t_low:
                    status = STATUS_MANUAL_REVIEW
                    reason = (f"{w_sid}: score={w_sim:.4f}: средняя полоса "
                              f"({t_low:g} <= score < {t_high:g}) — "
                              "проверить вручную")
                else:
                    status = STATUS_UNKNOWN
                    reason = (f"max score={w_sim:.4f} ({w_sid}): "
                              "не идентифицирован")
                prelim.append({"speaker_id": spk, "status": status,
                               "reason": reason, "e": e})

            # --- защита от «двойной идентификации» (внутри блока) ----------
            # Два РАЗНЫХ speaker ID одного блока с близкими scores
            # (разница < MARGIN) к ОДНОМУ И ТОМУ ЖЕ эталону: подтвердить
            # обоих «тем же человеком» нельзя. Либо диаризация разделила
            # одного человека на два ID, либо это два разных похожих голоса —
            # в обоих случаях близкие scores требуют ручной проверки, а не
            # двух CONFIRMED. (Разные эталоны — разные люди — не конфликт:
            # сценарий A «двое за одним столом» работает.)
            close: set[int] = set()
            close_detail: list[str] = []
            for i, p in enumerate(prelim):
                for q in prelim[i + 1:]:
                    if (p["status"] != STATUS_CONFIRMED
                            or q["status"] != STATUS_CONFIRMED
                            or p["e"]["winner"] != q["e"]["winner"]):
                        continue
                    d = abs(p["e"]["similarity"] - q["e"]["similarity"])
                    if d < margin:
                        close.update({p["speaker_id"], q["speaker_id"]})
                        close_detail.append(
                            f"S{p['speaker_id']}={p['e']['similarity']:.4f}/"
                            f"S{q['speaker_id']}={q['e']['similarity']:.4f}"
                            f" -> {p['e']['winner']} "
                            f"(margin={d:.4f} < {margin:g})")
            active: list[dict] = []
            for p in prelim:
                e = p["e"]
                status, reason = p["status"], p["reason"]
                if p["speaker_id"] in close:
                    status = STATUS_MANUAL_REVIEW
                    reason += ("; близкий score другого спикера блока к тому "
                               f"же эталону {e['winner']} (margin < "
                               f"{margin:g}) — проверить вручную")
                if status == STATUS_CONFIRMED:
                    active.append({"seller_id": e["winner"],
                                   "speaker_id": p["speaker_id"],
                                   "similarity": e["similarity"]})
                entries[(s_seq, b_seq, p["speaker_id"])] = SpeakerVerdict(
                    s_seq, b_seq, p["speaker_id"], status, e["similarity"],
                    e["tier"],
                    {
                        "start_ms": int(e["seg"]["start_ms"]),
                        "end_ms": int(e["seg"]["end_ms"]),
                        "dur_ms": int(e["seg"]["end_ms"]) - int(e["seg"]["start_ms"]),
                        "text": (e["seg"].get("text") or "")[:120],
                    },
                    [{"vad_sid": pp[0], "wall_start_ms": pp[1],
                      "wall_end_ms": pp[2]}
                     for pp in e["parts"]] if e["parts"] else None,
                    e["extracted_ms"], reason, e["n_segs"], e["rms_db"],
                    seller_id=(e["winner"] if status == STATUS_CONFIRMED
                               else None),
                    scores=e["scores"])

            active.sort(key=lambda a: int(a["seller_id"][1:]))
            for a in active:
                a["name"] = next((s.get("name") for s in sellers
                                  if s.get("seller_id") == a["seller_id"]),
                                 None)
            if close:
                b_status = STATUS_MANUAL_REVIEW
                b_reason = ("близкие scores спикеров блока к одному эталону "
                            f"(margin < {margin:g}): "
                            + "; ".join(close_detail)
                            + " — проверить вручную")
            elif active:
                b_status = "ACTIVE_SELLERS"
                b_reason = ("подтверждён(ы) продавец(и): "
                            + "; ".join(
                                f"S{a['speaker_id']}->{a['seller_id']}"
                                + (f" ({a['name']})" if a["name"] else "")
                                for a in active))
            elif any(e.status == STATUS_MANUAL_REVIEW for e in
                     (entries[(s_seq, b_seq, sp)] for sp in sorted(by_spk))):
                b_status = STATUS_MANUAL_REVIEW
                b_reason = "нет подтверждённых продавцов; есть MANUAL_REVIEW"
            else:
                b_status = STATUS_UNKNOWN
                b_reason = "нет подтверждённых продавцов"
            blocks_report.append({
                "block": f"s{s_seq}b{b_seq}",
                "session_seq": s_seq,
                "block_seq": b_seq,
                "wall_start_ms": b.get("wall_start_ms"),
                "wall_end_ms": b.get("wall_end_ms"),
                "n_speakers": len(by_spk),
                "block_status": b_status,
                "block_reason": b_reason,
                "active_sellers": active,
                "scores": {str(x["speaker_id"]): x["scores"] for x in scored},
            })

    return IdentityMap(
        enabled=True,
        algo_version=config.SELLER_IDENTITY_ALGO_VERSION,
        sellers=sellers,
        reference=legacy_ref,
        model=model_info,
        params=params,
        entries=entries,
        blocks=blocks_report,
        n_embed_calls=n_embed,
        name_conflicts=name_conflicts,
    )


def _payment_anchor_identity(day: DayData, params: dict, ref_reason: str | None,
                             sellers: list | None = None) -> IdentityMap | None:
    """Payment anchor (2026-12-17; LEGACY с 18.12): карта идентичности
    по МОМЕНТУ ОПЛАТЫ.

    С 18.12 (решение пользователя) из run_seller_identity НЕ вызывается:
    имя консультанта не произнесено -> стадия не запускается вовсе
    (атрибуция «имя неизвестно» не создаётся). Функция сохраняется как
    unit-тестируемая логика; attribute_sale по-прежнему обрабатывает
    anchor-карту, если она построена вручную (тесты).

    Исходный смысл: запускается только когда НИ ОДНОГО пригодного
    голосового эталона нет (D4: при наличии хотя бы одного пригодного
    эталона действует строгая голосовая атрибуция R1–R5, а не anchor).
    Продавцом в часовом блоке
    считается спикер, который «пробивает оплату»: якорь = сегмент с фразой
    акта оплаты (``config.SALE_EVENT_PATTERNS`` — тот же список, что в
    атрибуции). Только текст: ни аудио, ни модель не нужны.

    Решение по блоку (детерминированно):
      * якорей нет -> все спикеры UNKNOWN;
      * кандидат = спикер с макс. числом якорей (tie: более ранний первый
        якорь, затем меньший speaker_id);
      * CONFIRMED, если у кандидата >= SELLER_PAYMENT_ANCHOR_MIN якорей И
        его якорей >= SELLER_PAYMENT_ANCHOR_DOMINANCE * у второго;
      * иначе (якорь есть) -> MANUAL_REVIEW (данных мало/неоднозначно).

    seller_name=None (имя неизвестно); enabled=True; n_embed_calls=0.
    ``sellers`` — обнаруженные продавцы (на этом пути эталоны непригодны;
    фиксируются в meta для аудита). seller_id у anchor-спикеров None: это
    НЕ один из обнаруженных продавцов (связи нет).
    Возвращает None, если ни в одном блоке нет ни одного якоря.
    """
    min_a = config.SELLER_PAYMENT_ANCHOR_MIN
    dom = config.SELLER_PAYMENT_ANCHOR_DOMINANCE
    patterns = config.SALE_EVENT_PATTERNS
    entries: dict[tuple, SpeakerVerdict] = {}
    blocks_report: list[dict] = []
    n_anchored_blocks = 0
    for s in day.sessions:
        s_seq = int(s["session_seq"])
        for b in s.get("blocks", []):
            b_seq = int(b.get("block_seq", 0))
            by_spk: dict[int, list] = {}
            for g in b.get("segments", []):
                spk = int(g.get("speaker_id", 0))
                if spk != 0:
                    by_spk.setdefault(spk, []).append(g)
            if not by_spk:
                continue
            # Якоря: сегменты с фразами акта оплаты (первая сошедшаяся фраза).
            anchors: dict[int, list] = {}
            for g in b.get("segments", []):
                spk = int(g.get("speaker_id", 0))
                if spk == 0:
                    continue
                t = _norm_text(g.get("text") or "")
                if not t:
                    continue
                for p in patterns:
                    m = re.search(p, t)
                    if m:
                        anchors.setdefault(spk, []).append({
                            "start_ms": int(g["start_ms"]),
                            "end_ms": int(g["end_ms"]),
                            "matched": m.group(0), "text": t[:80],
                        })
                        break
            # Самая длинная запись спикера в блоке (для записи в verdict).
            longest: dict[int, dict] = {}
            for spk, segs in by_spk.items():
                segs_sorted = sorted(
                    segs, key=lambda g: (-(int(g["end_ms"]) - int(g["start_ms"])),
                                         int(g["start_ms"])))
                longest[spk] = segs_sorted[0]

            def _verdict(spk: int, status: str, reason: str) -> SpeakerVerdict:
                g = longest[spk]
                return SpeakerVerdict(
                    s_seq, b_seq, spk, status, None, "payment_anchor",
                    {"start_ms": int(g["start_ms"]), "end_ms": int(g["end_ms"]),
                     "dur_ms": int(g["end_ms"]) - int(g["start_ms"]),
                     "text": (g.get("text") or "")[:120]},
                    None, None, reason, len(by_spk[spk]),
                    seller_id=None, scores=None)

            if not anchors:
                for spk in sorted(by_spk):
                    entries[(s_seq, b_seq, spk)] = _verdict(
                        spk, STATUS_UNKNOWN,
                        "payment anchor: в блоке нет фраз акта оплаты")
                blocks_report.append({
                    "block": f"s{s_seq}b{b_seq}", "session_seq": s_seq,
                    "block_seq": b_seq,
                    "wall_start_ms": b.get("wall_start_ms"),
                    "wall_end_ms": b.get("wall_end_ms"),
                    "n_speakers": len(by_spk),
                    "block_status": STATUS_UNKNOWN,
                    "block_reason": "payment anchor: в блоке нет якорей",
                    "anchor_speaker_id": None,
                    "seller_speaker_id": None,
                    "active_sellers": [],
                    "anchor_counts": {},
                })
                continue

            n_anchored_blocks += 1
            counts = {spk: len(v) for spk, v in anchors.items()}
            first_ms = {spk: v[0]["start_ms"] for spk, v in anchors.items()}
            ranked = sorted(counts, key=lambda sp: (-counts[sp], first_ms[sp], sp))
            cand = ranked[0]
            runner = counts[ranked[1]] if len(ranked) > 1 else 0
            if counts[cand] >= min_a and counts[cand] >= dom * runner:
                status, seller_spk = STATUS_CONFIRMED, cand
                reason = (f"payment anchor: {counts[cand]} якоря(ов) акта оплаты "
                          f"(у второго {runner}); спикер в момент оплаты — "
                          "продавец (имя неизвестно)")
            else:
                status, seller_spk = STATUS_MANUAL_REVIEW, None
                reason = (f"payment anchor: S{cand} — {counts[cand]} якоря(ов), "
                          f"у второго {runner}; доминирования нет "
                          f"(нужно >= {min_a} и >= {dom}x) — человек вручную")
            for spk in sorted(by_spk):
                if spk == cand:
                    entries[(s_seq, b_seq, spk)] = _verdict(spk, status, reason)
                else:
                    entries[(s_seq, b_seq, spk)] = _verdict(
                        spk, STATUS_UNKNOWN,
                        f"не спикер payment anchor (якорей: {counts.get(spk, 0)})")
            blocks_report.append({
                "block": f"s{s_seq}b{b_seq}", "session_seq": s_seq,
                "block_seq": b_seq,
                "wall_start_ms": b.get("wall_start_ms"),
                "wall_end_ms": b.get("wall_end_ms"),
                "n_speakers": len(by_spk),
                "block_status": status,
                "block_reason": reason,
                "anchor_speaker_id": cand,
                "seller_speaker_id": seller_spk,
                "active_sellers": [],
                "anchor_counts": {str(k): v for k, v in sorted(counts.items())},
                "anchors": [
                    {"speaker_id": spk, "start_ms": a["start_ms"],
                     "end_ms": a["end_ms"], "matched": a["matched"]}
                    for spk in sorted(anchors) for a in anchors[spk]
                ][:40],
            })
    if n_anchored_blocks == 0:
        return None
    return IdentityMap(
        enabled=True,
        algo_version=config.SELLER_IDENTITY_ALGO_VERSION,
        sellers=sellers or [],
        reference={
            "source": "payment_anchor",
            "note": ("пригодных голосовых эталонов нет — продавец определён по "
                     "моменту оплаты (спикер фраз акта оплаты); имя "
                     "неизвестно, атрибуция разрешена; seller_id=None "
                     "(связи с обнаруженными продавцами нет)"),
            "voice_reference_error": ref_reason,
        },
        model=None,
        params=params,
        entries=entries,
        blocks=blocks_report,
        n_embed_calls=0,
    )


def _is_payment_anchor(identity: IdentityMap) -> bool:
    return bool(identity.reference) and \
        identity.reference.get("source") == "payment_anchor"


def _vad_by_sid(day: DayData, sid: str) -> dict | None:
    for v in day.raw.get("vad_sessions") or []:
        if v.get("vad_sid") == sid:
            return v
    return None


def _sids_overlapping(day: DayData, b_sids: set, t0: int, t1: int) -> list:
    """VAD-сессии блока, пересекающие [t0, t1] (abs wall ms)."""
    out = []
    for sid in sorted(b_sids):
        v = _vad_by_sid(day, sid)
        if v is None:
            continue
        v0 = int(v["wall_start_ms"])
        if t0 < v0 + int(v["dur_ms"]) and t1 > v0:
            out.append(sid)
    return out


# ---------------------------------------------------------------------------
# Атрибуция события продажи (детерминированные правила R1–R5; v2-multi)
# ---------------------------------------------------------------------------

def _norm_text(t: str) -> str:
    return re.sub(r"\s+", " ", (t or "").lower()).strip()


def find_sale_anchors(utes: list) -> list[dict]:
    """Реплики-якоря события продажи (фразы акта оплаты из config)."""
    out = []
    for u in utes:
        t = _norm_text(u.text)
        for p in config.SALE_EVENT_PATTERNS:
            m = re.search(p, t)
            if m:
                out.append({"idx": u.idx, "pattern": p,
                            "matched": m.group(0),
                            "start_ms": u.start_ms, "end_ms": u.end_ms,
                            "text": (u.text or "")[:80]})
                break
    return out


def _neighborhood(utes: list, pos: int, gap_ms: int, span_ms: int) -> set:
    """Непрерывный обмен вокруг pos: шаг влево/вправо допустим, если
    пауза между соседними репликами <= gap_ms и суммарный охват <= span_ms.

    Связь реплики с якорем — это связь именно с КОНКРЕТНЫМ событием продажи:
    непрерывный обмен (короткие паузы, ограниченный охват), а не просто
    временная близость (за одним столом могут одновременно работать
    два продавца с двумя покупателями — чужой обмен не попадает в hood).
    """
    anchor = utes[pos]
    out = {pos}
    left = pos
    while left - 1 >= 0:
        prev = utes[left - 1]
        cur = utes[left]
        # шаг влево: пауза МЕЖДУ СОСЕДНИМИ репликами <= gap_ms и суммарный
        # охват от якоря <= span_ms (цепочка непрерывного обмена, а не
        # «всё в gap_ms от якоря»)
        gap = cur.start_ms - prev.end_ms
        if gap > gap_ms or (anchor.end_ms - prev.start_ms) > span_ms:
            break
        left -= 1
        out.add(left)
    right = pos
    while right + 1 < len(utes):
        cur = utes[right]
        nxt = utes[right + 1]
        gap = nxt.start_ms - cur.end_ms
        if gap > gap_ms or (nxt.end_ms - anchor.start_ms) > span_ms:
            break
        right += 1
        out.add(right)
    return out


def attribute_sale(seg_utes: list, identity: IdentityMap) -> dict:
    """Атрибуция продажи dialog-у (v2-multi, правила R1–R5).

    ``seg_utes`` — реплики dialog в порядке idx.

    Payment-anchor режим (ни одного пригодного голосового эталона):
      подтверждённый спикер (момент оплаты) в непрерывном обмене с якорем
      «акт оплаты» -> allowed, sale_seller_id=None, имя неизвестно.

    Голосовой режим (есть пригодные эталоны) — строгие правила:
      R1  ровно ОДИН подтверждённый продавец связан с событием продажи
          (его CONFIRMED-реплика в непрерывном обмене с якорем) ->
          allowed, sale_seller_id = этот продавец;
      R2  ДВА И БОЛЕЕ разных подтверждённых продавца связаны с событиями
          dialog -> UNATTRIBUTED (multiple_sellers_linked_to_sale_event);
      R3  якоря «акт оплаты» в dialog нет -> UNATTRIBUTED;
      R4  якорь есть, но в его непрерывном обмене нет CONFIRMED-реплики ->
          UNATTRIBUTED (speaker якоря не идентифицирован);
      R5  в dialog нет ни одной CONFIRMED-реплики продавца -> UNATTRIBUTED.

    Fallback «единственный подтверждённый в dialog» НЕ СУЩЕСТВУЕТ: наличие
    CONFIRMED-реплики в dialog без связи с конкретным событием продажи не
    является доказательством авторства. Факт авторизации, близость к
    микрофону и присутствие голоса в записи авторством НЕ являются.
    Сомнительное -> sales_unattributed (не угадываем).
    """
    def deny(reason: str, **extra) -> dict:
        d = {"allowed": False, "reason": reason}
        d.update(extra)
        return d

    if not identity.enabled:
        return deny("identity_stage_disabled",
                    detail=identity.disabled_reason)

    if _is_payment_anchor(identity):
        confirmed = [u for u in seg_utes
                     if identity.is_confirmed(u.session_seq, u.block_seq,
                                               u.speaker_id)]
        if not confirmed:
            return deny("no_confirmed_seller_in_dialog")
        anchors = find_sale_anchors(seg_utes)
        if not anchors:
            return deny("no_sale_event_anchor_in_dialog")
        for a in anchors:
            pos = next(i for i, u in enumerate(seg_utes) if u.idx == a["idx"])
            hood = _neighborhood(seg_utes, pos, config.ATTRIBUTION_GAP_MS,
                                 config.ATTRIBUTION_SPAN_MS)
            for i in sorted(hood):
                u = seg_utes[i]
                if identity.is_confirmed(u.session_seq, u.block_seq,
                                         u.speaker_id):
                    return {
                        "allowed": True,
                        "reason": "sale_event_linked_payment_anchor",
                        "sale_seller_id": None,
                        "seller_name": "payment_anchor (имя неизвестно)",
                        "anchor": a,
                        "linked_utterance": {
                            "idx": u.idx, "start_ms": u.start_ms,
                            "end_ms": u.end_ms, "speaker_id": u.speaker_id,
                            "session_seq": u.session_seq,
                            "block_seq": u.block_seq,
                        },
                    }
        return deny("seller_not_in_sale_event_neighborhood",
                    anchors=[{k: a[k] for k in ("idx", "pattern", "matched")}
                             for a in anchors],
                    confirmed_idxs=[u.idx for u in confirmed])

    # --- голосовой режим: R1–R5 ---------------------------------------------
    confirmed = [u for u in seg_utes
                 if identity.is_confirmed(u.session_seq, u.block_seq,
                                           u.speaker_id)]
    if not confirmed:
        return deny("no_confirmed_seller_in_dialog")            # R5
    if not identity.day_confirmed():
        return deny("no_confirmed_seller_in_day")
    anchors = find_sale_anchors(seg_utes)
    if not anchors:
        return deny("no_sale_event_anchor_in_dialog")           # R3
    # Связь продавца с событиями dialog: CONFIRMED-реплика продавца в
    # непрерывном обмене с каким-то якорем. Union по ВСЕМ якорям dialog.
    linked: dict[str, dict] = {}
    anchor_of: dict[str, dict] = {}
    for a in anchors:
        pos = next(i for i, u in enumerate(seg_utes) if u.idx == a["idx"])
        hood = _neighborhood(seg_utes, pos, config.ATTRIBUTION_GAP_MS,
                             config.ATTRIBUTION_SPAN_MS)
        for i in sorted(hood):
            u = seg_utes[i]
            sid = identity.seller_id_of(u.session_seq, u.block_seq,
                                        u.speaker_id)
            if sid is not None and sid not in linked:
                linked[sid] = {
                    "idx": u.idx, "start_ms": u.start_ms,
                    "end_ms": u.end_ms, "speaker_id": u.speaker_id,
                    "session_seq": u.session_seq,
                    "block_seq": u.block_seq,
                }
                anchor_of[sid] = a
    if not linked:
        return deny("seller_not_in_sale_event_neighborhood",   # R4
                    anchors=[{k: a[k] for k in ("idx", "pattern", "matched")}
                             for a in anchors],
                    confirmed_idxs=[u.idx for u in confirmed])
    if len(linked) > 1:
        return deny("multiple_sellers_linked_to_sale_event",   # R2
                    seller_ids=sorted(linked, key=lambda k: int(k[1:])),
                    linked_utterances={k: linked[k]
                                       for k in sorted(linked,
                                                       key=lambda k: int(k[1:]))},
                    anchors=[{k: a[k] for k in ("idx", "pattern", "matched")}
                             for a in anchors])
    (sid, lu), = linked.items()
    return {
        "allowed": True,
        "reason": "sale_event_linked",
        "sale_seller_id": sid,                                   # R1
        "seller_name": identity.seller_name_by_id(sid)
                       or "(имя неизвестно, личность подтверждена голосом)",
        "anchor": anchor_of[sid],
        "linked_utterance": lu,
    }
