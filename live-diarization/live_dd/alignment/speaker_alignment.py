"""[VENDORED] daily_diarization: точная копия stats_service/speaker_alignment.py
(скопировано 2026-11-26; diff с оригиналом — только эта шапка).
Копия для независимости сервиса от stats_service; пороги и логика
НЕ изменены (parity с reference-экспериментом 20261125_160937_7f09f30e).

--- оригинальный модуль ---
Выравнивание слов ASR с сегментами диаризации (Nemotron и др.).

Чистый модуль: без зависимостей от stats_service/Triton/GPU — unit-testable
на хосте. Трёхуровневая атрибуция слова -> спикер (см. Phase-1 отчёт
reports/ASR_DIARIZATION_ALIGNMENT_PHASE1.md, §3):

  L1 EXACT_OVERLAP      — суммарное пересечение интервала слова с сегментами
                          каждого спикера; победитель по
                          (overlap, margin над 2-м спикером, центр).
                          Мало пересечения (< min_overlap_ms) или разрыв
                          между двумя спикерами < margin_ms -> AMBIGUOUS
                          (без случайного выбора).
  L2 TEMPORAL_TOLERANCE — пересечения нет; ближайший сегмент в пределах
                          АДАПТИВНОГО допуска:
                              tol = min(max_tol_ms, base_tol_ms + tol_alpha*длина)
                          + continuity_bonus_ms, если предыдущее (по времени)
                          слово атрибутировано к этому же спикеру.
                          Единственный кандидат -> назначаем; «ничья» по
                          зазору между разными спикерами -> AMBIGUOUS.
  L3 CONTEXT_RECOVERY   — слово в гэпе: предыдущее И следующее
                          атрибутированные слова одного спикера S, между
                          ними нет сегментов других спикеров, расстояние до
                          сегмента S <= context_gap_max_ms -> назначаем S.
                          Иначе UNKNOWN.

UNKNOWN (0) и AMBIGUOUS сохраняются честно — принудительных назначений нет
(анти metric-gaming; уроки /diarization-merge v1). Каждое слово получает
`method` + `reason` (per-word provenance). Модуль также возвращает
диагностику (счётчики по методам, coverage до/после) и список проблемных
интервалов для выгрузки.

Совместимость с nemotron_offline._attribute_words_nemotron:
  * сегменты — 1-based speaker_id, 0=UNKNOWN; таймстемпы — одна абсолютная
    шкала ms от начала файла (без сдвигов);
  * слова — объекты с .start_ms/.end_ms/.word/.confidence (AsrWord) либо
    dict {start_ms, end_ms, word|text, confidence};
  * формат результата per-word: тот же, что у старого алгоритма, плюс поля
    method/reason (старые потребители — unified.json/unified.txt — не
    ломаются: _unified_txt_from читает только text/speaker_id/start_ms/end_ms).
"""
from __future__ import annotations

import re
from dataclasses import dataclass, asdict
from typing import List, Optional, Tuple

# ---------------------------------------------------------------------------
# Методы атрибуции (per-word provenance)
# ---------------------------------------------------------------------------

METHOD_EXACT = "EXACT_OVERLAP"
METHOD_TOL = "TEMPORAL_TOLERANCE"
METHOD_CTX = "CONTEXT_RECOVERY"
METHOD_AMB = "AMBIGUOUS"
METHOD_UNK = "UNKNOWN"

ALL_METHODS: Tuple[str, ...] = (
    METHOD_EXACT, METHOD_TOL, METHOD_CTX, METHOD_AMB, METHOD_UNK)
# методы, при которых слова считается атрибутированным (speaker_id > 0)
ASSIGNED_METHODS: Tuple[str, ...] = (METHOD_EXACT, METHOD_TOL, METHOD_CTX)

# ---------------------------------------------------------------------------
# UNKNOWN breakdown (диагностика; атрибуцию НЕ меняет)
# ---------------------------------------------------------------------------

# Первичные категории UNKNOWN (непересекающиеся, по 1 на слово):
UNK_NO_COVERAGE = "UNKNOWN_NO_COVERAGE"  # слово не покрыто НИМ сегментом
                                         # (диаризация «молчит» там)
UNK_ALIGNMENT = "UNKNOWN_ALIGNMENT"      # сегменты рядом (в пределах
                                         # tolerance-диапазона), но L2-допуск
                                         # и L3-контекст не назначили
UNK_OTHER = "UNKNOWN_OTHER"              # прочее

UNKNOWN_CATEGORIES: Tuple[str, ...] = (
    UNK_NO_COVERAGE, UNK_ALIGNMENT, UNK_OTHER)

# Вторичные флаги (могут сосуществовать; из причины L3):
_UNK_FLAG_TOKENS = ("ctx_mismatch", "other_spk_between",
                    "no_ctx_left", "no_ctx_right", "ctx_gap")
_UNK_GAP_RE = re.compile(r"no_overlap_min_gap=(\d+)ms")


def classify_unknown(reason: str,
                     cfg: AlignmentConfig) -> Tuple[str, List[str]]:
    """Классификация причины UNKNOWN (только диагностика).

    Возвращает (primary, flags):
      * UNKNOWN_NO_COVERAGE — слово не пересечено ни одним сегментом
        диаризации: нет сегментов вообще либо ближайший дальше
        «alignment-диапазона» (max_tol_ms + continuity_bonus_ms —
        те же пороги, которыми пользуется L2; нового порога не вводим).
        Причина — в диаризации (гэп/тишина), а не в выравнивании.
      * UNKNOWN_ALIGNMENT — сегменты есть рядом (min_gap <= диапазона),
        но слово не атрибутировано: сдвиг за пределы допуска /
        контекст не восстановился. Причина — в выравнивании
        (tolerance/context).
      * UNKNOWN_OTHER — формат причины не распознан.
    flags — вторичные причины из reason (ctx_mismatch, other_spk_between,
    no_ctx_left/right, ctx_gap).
    """
    flags = [f for f in _UNK_FLAG_TOKENS if f in (reason or "")]
    if not reason:
        return UNK_OTHER, flags
    if "no_segments" in reason:
        return UNK_NO_COVERAGE, flags
    m = _UNK_GAP_RE.search(reason)
    if m is None:
        return UNK_OTHER, flags
    near_limit = cfg.max_tol_ms + cfg.continuity_bonus_ms
    if int(m.group(1)) > near_limit:
        return UNK_NO_COVERAGE, flags
    return UNK_ALIGNMENT, flags


@dataclass
class AlignmentConfig:
    """Пороги трёхуровневого выравнивания (все расстояния — ms)."""

    # L1: минимум суммарного пересечения слова с сегментами одного спикера,
    # иначе пересечение считается шумовым (слово «не в сегменте»).
    min_overlap_ms: int = 20
    # L1: минимальное преимущество победителя над 2-м по пересечению
    # спикером, иначе слово AMBIGUOUS (реальное разделение речи).
    margin_ms: int = 20
    # L2: базовый допуск + tol_alpha * длина слова (адаптация: длинные слова
    # сдвигаются сильнее из-за квантования кадровых сеток ASR/диаризации).
    base_tol_ms: int = 80
    tol_alpha: float = 0.30
    max_tol_ms: int = 350
    # L2: расширение допуска ТОЛЬКО для спикера, к которому атрибутировано
    # предыдущее (по времени) слово — непрерывность реплики.
    continuity_bonus_ms: int = 150
    # L2: «ничья» по зазору (мс) между разными спикерами -> AMBIGUOUS.
    tie_eps_ms: int = 5
    # L3: максимальное расстояние от слова до сегмента контекстного
    # спикера, иначе контекст считается «слишком далёким».
    context_gap_max_ms: int = 1500


# ---------------------------------------------------------------------------
# Нормализация входных данных (объекты AsrWord или dict)
# ---------------------------------------------------------------------------

@dataclass
class _Word:
    idx: int
    start_ms: int
    end_ms: int
    text: str
    confidence: float


def _norm_word(idx: int, w) -> _Word:
    """Слово из AsrWord-объекта (атрибуты) или dict (start_ms/end_ms/
    word|text/confidence) в единый _Word."""
    if isinstance(w, dict):
        start = int(w.get("start_ms", 0) or 0)
        end = int(w.get("end_ms", 0) or 0)
        text = str(w.get("word", w.get("text", "")) or "")
        conf = float(w.get("confidence", 0.0) or 0.0)
    else:
        start = int(getattr(w, "start_ms", 0) or 0)
        end = int(getattr(w, "end_ms", 0) or 0)
        text = str(getattr(w, "word", "") or "")
        conf = float(getattr(w, "confidence", 0.0) or 0.0)
    if end < start:
        start, end = end, start
    return _Word(idx, start, end, text, conf)


def _norm_segs(segments) -> dict:
    """Сегменты (dict: speaker_id/start_ms/end_ms) -> {spk: [(start, end)]},
    отсортировано по времени. speaker_id — как есть (1-based, 0 не
    используется; если встретится 0 — игнорируется)."""
    spk_segs = {}
    for s in segments or []:
        spk = int(s["speaker_id"])
        if spk <= 0:
            continue
        spk_segs.setdefault(spk, []).append(
            (int(s["start_ms"]), int(s["end_ms"])))
    for lst in spk_segs.values():
        lst.sort()
    return spk_segs


def _word_out(w: _Word, spk: int, method: str, reason: str) -> dict:
    """Per-word результат: тот же формат, что у старого алгоритма,
    плюс method/reason (provenance)."""
    return {
        "start_ms": int(w.start_ms),
        "end_ms": int(w.end_ms),
        "text": w.text,
        "confidence": round(w.confidence, 3),
        "speaker_id": int(spk),
        "method": method,
        "reason": reason,
    }


# ---------------------------------------------------------------------------
# L1: EXACT_OVERLAP — суммарное пересечение по спикеру
# ---------------------------------------------------------------------------

def _overlap_by_speaker(w: _Word, spk_segs: dict) -> dict:
    """spk -> (total_overlap_ms, nearest_center_dist_ms)."""
    ws, we = w.start_ms, w.end_ms
    wc = (ws + we) / 2.0
    ov = {}
    for spk, segs in spk_segs.items():
        tot, nearest = 0, None
        for ss, ee in segs:
            o = min(we, ee) - max(ws, ss)
            if o > 0:
                tot += o
                d = abs((ss + ee) / 2.0 - wc)
                if nearest is None or d < nearest:
                    nearest = d
        if tot > 0:
            ov[spk] = (tot, nearest)
    return ov


def _l1(w: _Word, spk_segs: dict, cfg: AlignmentConfig):
    """L1. Возвращает (result_dict | None, fell_through: bool).
    None+True — пересечения нет, пробовать L2.
    result_dict с method AMBIGUOUS — пересечение есть, но честного
    назначения нет (финальное)."""
    ov = _overlap_by_speaker(w, spk_segs)
    if not ov:
        return None, True
    # (max overlap, ближайший центр, меньший id) — детерминированно
    ranked = sorted(ov.items(),
                    key=lambda kv: (-kv[1][0], kv[1][1] if kv[1][1] is not None
                                    else 0.0, kv[0]))
    best_spk, (best_tot, best_near) = ranked[0]
    if best_tot < cfg.min_overlap_ms:
        # шумовое пересечение (< min_overlap_ms) — как «на границе»:
        # пробовать L2 (gap к тому же сегменту будет ~0)
        return None, True
    if len(ranked) == 1:
        return _word_out(w, best_spk, METHOD_EXACT,
                         f"sole_overlap={best_tot}ms"), False
    second_spk, (second_tot, _) = ranked[1]
    margin = best_tot - second_tot
    if margin >= cfg.margin_ms:
        return _word_out(
            w, best_spk, METHOD_EXACT,
            f"overlap={best_tot}ms vs spk{second_spk}={second_tot}ms "
            f"margin={margin}ms"), False
    top = ",".join(f"spk{s}:{t}ms" for s, (t, _) in ranked[:3])
    return _word_out(
        w, 0, METHOD_AMB,
        f"overlap_split[{top}] margin={margin}ms<{cfg.margin_ms}ms"), False


# ---------------------------------------------------------------------------
# L2: TEMPORAL_TOLERANCE — адаптивный допуск к границе сегмента
# ---------------------------------------------------------------------------

def _adaptive_tol(w: _Word, cfg: AlignmentConfig) -> float:
    """Адаптивный допуск: база + доля длины слова, с потолком."""
    dur = max(1, w.end_ms - w.start_ms)
    return min(float(cfg.max_tol_ms),
               cfg.base_tol_ms + cfg.tol_alpha * dur)


def _l2(w: _Word, wlist: List[_Word], i: int, spk_segs: dict,
        cfg: AlignmentConfig, prev_spk: Optional[int]):
    """L2. Возвращает (result_dict | None, fell_through: bool)."""
    tol = _adaptive_tol(w, cfg)
    ws, we = w.start_ms, w.end_ms
    wc = (ws + we) / 2.0
    cands = []       # (gap, center_dist, tol_used, spk)
    overall_gap = None
    for spk, segs in spk_segs.items():
        t = tol + (cfg.continuity_bonus_ms
                   if (prev_spk is not None and prev_spk == spk) else 0.0)
        best_gap, best_cd = None, None
        for ss, ee in segs:
            gap = max(ss - we, ws - ee, 0)
            if overall_gap is None or gap < overall_gap:
                overall_gap = gap
            if gap <= t:
                cd = abs((ss + ee) / 2.0 - wc)
                if best_gap is None or (gap, cd) < (best_gap, best_cd):
                    best_gap, best_cd = gap, cd
        if best_gap is not None:
            cands.append((best_gap, best_cd, t, spk))
    if not cands:
        if overall_gap is None:
            return _word_out(w, 0, METHOD_UNK, "no_segments"), False
        return _word_out(
            w, 0, METHOD_UNK,
            f"no_overlap_min_gap={overall_gap}ms tol={tol:.0f}ms"
            + (f"+{cfg.continuity_bonus_ms}cont" if prev_spk is not None
               else "")), False
    g0 = min(c[0] for c in cands)
    close = [c for c in cands if c[0] <= g0 + cfg.tie_eps_ms]
    spks = {c[3] for c in close}
    if len(spks) == 1:
        c = min(close, key=lambda c: (c[0], c[1], c[3]))
        cont = (prev_spk is not None and prev_spk == c[3]
                and c[2] > tol)
        return _word_out(
            w, c[3], METHOD_TOL,
            f"gap={c[0]}ms tol={c[2]:.0f}ms"
            + (" (continuity)" if cont else "")), False
    top = ",".join(f"spk{s}:{g}ms"
                   for g, _cd, _t, s in sorted(close,
                                               key=lambda c: (c[0], c[3]))[:3])
    return _word_out(w, 0, METHOD_AMB, f"tol_tie[{top}] eps={cfg.tie_eps_ms}ms"), False


# ---------------------------------------------------------------------------
# L3: CONTEXT_RECOVERY — слово в гэпе между словами одного спикера
# ---------------------------------------------------------------------------

def _l3(w: _Word, wlist: List[_Word], i: int, res: List[Optional[dict]],
        spk_segs: dict, cfg: AlignmentConfig):
    """L3. Возвращает result_dict (method CTX/UNK).
    Условия (все обязательны — честность):
      * слева есть атрибутированное слово S, справа — такое же (AMBIGUOUS
        блокирует контекст: рядом реальная неоднозначность; UNKNOWN
        пропускается — может быть восстановлен позже);
      * между контекстными словами нет сегментов других спикеров;
      * расстояние до сегмента S <= context_gap_max_ms."""
    # --- левый контекст
    prev_j = None
    for j in range(i - 1, -1, -1):
        r = res[j]
        if r["method"] == METHOD_AMB:
            break
        if r["speaker_id"] > 0:
            prev_j = j
            break
    if prev_j is None:
        return _word_out(w, 0, METHOD_UNK, "no_ctx_left")
    # --- правый контекст
    next_j = None
    for j in range(i + 1, len(wlist)):
        r = res[j]
        if r["method"] == METHOD_AMB:
            break
        if r["speaker_id"] > 0:
            next_j = j
            break
    if next_j is None:
        return _word_out(w, 0, METHOD_UNK, "no_ctx_right")
    s_left = res[prev_j]["speaker_id"]
    s_right = res[next_j]["speaker_id"]
    if s_left != s_right:
        return _word_out(w, 0, METHOD_UNK,
                         f"ctx_mismatch left=spk{s_left} right=spk{s_right}")
    s = s_left
    prev_w, next_w = wlist[prev_j], wlist[next_j]
    # --- между контекстными словами чужая речь блокирует восстановление
    for spk, segs in spk_segs.items():
        if spk == s:
            continue
        for ss, ee in segs:
            if ee > prev_w.end_ms and ss < next_w.start_ms:
                return _word_out(w, 0, METHOD_UNK,
                                 f"other_spk_between=spk{spk} "
                                 f"[{ss}-{ee}]")
    # --- расстояние до сегмента контекстного спикера
    gap = None
    for ss, ee in spk_segs[s]:
        g = max(ss - w.end_ms, w.start_ms - ee, 0)
        if gap is None or g < gap:
            gap = g
    if gap is None or gap > cfg.context_gap_max_ms:
        return _word_out(w, 0, METHOD_UNK,
                         f"ctx_gap={gap}ms>{cfg.context_gap_max_ms}ms "
                         f"spk{s}")
    return _word_out(
        w, s, METHOD_CTX,
        f"ctx spk{s} prev={w.start_ms - prev_w.end_ms}ms "
        f"next={next_w.start_ms - w.end_ms}ms seg_gap={gap}ms")


# ---------------------------------------------------------------------------
# Оркестрация + диагностика
# ---------------------------------------------------------------------------

@dataclass
class AlignmentResult:
    """Результат выравнивания.

    words       — per-word dicts в ИСХОДНОМ порядке входа (формат старого
                  алгоритма + method/reason);
    diagnostics — счётчики по методам, coverage до/после, config;
    problems    — проблемные интервалы (AMBIGUOUS/UNKNOWN) с ближайшими
                  сегментами — для выгрузки в отчёт.
    """
    words: List[dict]
    diagnostics: dict
    problems: List[dict]
    config: AlignmentConfig


def _diagnostics(wlist: List[_Word], res: List[dict],
                 cfg: AlignmentConfig) -> dict:
    by_method = {m: 0 for m in ALL_METHODS}
    for r in res:
        by_method[r["method"]] += 1
    # UNKNOWN breakdown (первичные категории непересекающиеся; флаги —
    # вторичные причины, могут сосуществовать). Только диагностика:
    # атрибуцию не меняет.
    unk_cat = {c: 0 for c in UNKNOWN_CATEGORIES}
    unk_flags: dict = {}
    for r in res:
        if r["method"] != METHOD_UNK:
            continue
        cat, flags = classify_unknown(r["reason"], cfg)
        unk_cat[cat] += 1
        for f in flags:
            unk_flags[f] = unk_flags.get(f, 0) + 1
    n = len(res)
    assigned = sum(1 for r in res if r["speaker_id"] > 0)
    pct = lambda x: round(100.0 * x / n, 2) if n else 0.0  # noqa: E731
    return {
        "n_words": n,
        "by_method": by_method,
        # «coverage до» — только L1 (строгое пересечение); «после» — с
        # допуском и контекстным восстановлением.
        "l1_only_assigned": by_method[METHOD_EXACT],
        "l1_only_pct": pct(by_method[METHOD_EXACT]),
        "n_assigned": assigned,
        "assigned_pct": pct(assigned),
        "n_unknown": by_method[METHOD_UNK],
        "unknown_pct": pct(by_method[METHOD_UNK]),
        # UNKNOWN breakdown: первичные (непересекающиеся) категории +
        # вторичные флаги (ctx_mismatch/other_spk_between/no_ctx_left/
        # no_ctx_right/ctx_gap) — «почему именно это слово без спикера».
        "unknown_breakdown": unk_cat,
        "unknown_flags": unk_flags,
        "n_ambiguous": by_method[METHOD_AMB],
        "ambiguous_pct": pct(by_method[METHOD_AMB]),
        "recovered_by_tolerance": by_method[METHOD_TOL],
        "recovered_by_context": by_method[METHOD_CTX],
        "config": asdict(cfg),
    }


def _problems(wlist: List[_Word], res: List[dict], spk_segs: dict,
              cfg: Optional[AlignmentConfig] = None,
              limit: int = 500) -> List[dict]:
    """Проблемные интервалы: каждое AMBIGUOUS/UNKNOWN слово с 3 ближайшими
    сегментами (для разбора причин и выгрузки). Для UNKNOWN — первичная
    категория (unknown_category) + вторичные флаги (flags)."""
    cfg = cfg or AlignmentConfig()
    out = []
    for i, w in enumerate(wlist):
        r = res[i]
        if r["speaker_id"] > 0:
            continue
        cat, flags = classify_unknown(r["reason"], cfg) \
            if r["method"] == METHOD_UNK else (None, [])
        near = []
        for spk, segs in spk_segs.items():
            for ss, ee in segs:
                gap = max(ss - w.end_ms, w.start_ms - ee, 0)
                near.append((gap, spk, ss, ee))
        near.sort(key=lambda t: (t[0], t[1]))
        out.append({
            "word_idx": w.idx,
            "start_ms": w.start_ms,
            "end_ms": w.end_ms,
            "text": w.text,
            "method": r["method"],
            "reason": r["reason"],
            "unknown_category": cat,
            "flags": flags,
            "nearest_segments": [
                {"speaker_id": s, "start_ms": a, "end_ms": b, "gap_ms": g}
                for g, s, a, b in near[:3]
            ],
        })
        if len(out) >= limit:
            break
    return out


def align_words(words, segments,
                config: Optional[AlignmentConfig] = None) -> AlignmentResult:
    """Трёхуровневое выравнивание слов ASR с сегментами диаризации.

    words    — AsrWord-объекты (start_ms/end_ms/word/confidence) или dict
               того же содержания; порядок — по времени (дефensively
               пересортировка, вывод — в исходном порядке).
    segments — list dict {speaker_id (1-based, 0=UNKNOWN), start_ms, end_ms};
               одна абсолютная шкала ms, сдвигов нет.
    config   — AlignmentConfig (по умолчанию — значения из Phase-1).

    Два прохода (оба по возрастанию времени):
      1. L1 + L2 (L2 видит предыдущее слово для continuity-бонуса);
      2. L3 для слов, у которых остался UNKNOWN (восстановление
         распространяется слева направо; правый контекст берётся из
         результата прохода 1, AMBIGUOUS блокирует, UNKNOWN пропускается).
    """
    cfg = config or AlignmentConfig()
    wlist = [_norm_word(i, w) for i, w in enumerate(words or [])]
    wlist.sort(key=lambda x: (x.start_ms, x.end_ms, x.idx))
    spk_segs = _norm_segs(segments)

    n = len(wlist)
    res: List[Optional[dict]] = [None] * n
    for i, w in enumerate(wlist):
        # continuity-бонус — только если пред. слово реально
        # атрибутировано (speaker_id > 0)
        prev_spk = res[i - 1]["speaker_id"] if (
            i > 0 and res[i - 1]["speaker_id"] > 0) else None
        out, fell = _l1(w, spk_segs, cfg)
        if out is None:
            out, _ = _l2(w, wlist, i, spk_segs, cfg, prev_spk)
        res[i] = out
    for i, w in enumerate(wlist):
        if res[i]["method"] == METHOD_UNK:
            l3 = _l3(w, wlist, i, res, spk_segs, cfg)
            if l3["reason"] != res[i]["reason"]:
                # полный provenance: причина из L2 + причина из L3
                l3["reason"] = f"{res[i]['reason']} | {l3['reason']}"
            res[i] = l3

    out_words = [None] * n
    for i, w in enumerate(wlist):
        out_words[w.idx] = res[i]
    return AlignmentResult(
        words=out_words,
        diagnostics=_diagnostics(wlist, res, cfg),
        problems=_problems(wlist, res, spk_segs, cfg),
        config=cfg)


def attribute(words, segments, config: Optional[AlignmentConfig] = None) -> List[dict]:
    """Drop-in замена nemotron_offline._attribute_words_nemotron:
    только per-word список (тот же формат + method/reason). 1-based,
    0=UNKNOWN. Диагностика/проблемы не нужны — см. align_words()."""
    return align_words(words, segments, config).words
