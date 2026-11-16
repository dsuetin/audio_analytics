"""Local→global speaker mapping для `diarization_offline_memory`.

Чистая numpy-логика (без зависимостей Triton) — unit-testable на хосте.
Дизайн: reports/OFFLINE_DIARIZATION_MEMORY_DESIGN.md §4–5.

Вход:
  clusters — local-кластеры текущего WAV (результат clusterer):
    [{"local": int, "embs": (m,256) float raw (НЕ нормированные),
      "windows": [(begin_s, end_s), ...], "dur_s": float}]
  registry — существующий реестр памяти (MemoryStore.load_speakers):
    {gid: {"refs": (k,256) L2-normed float or None, ...}}

Вывод:
  {
    "cluster_map": {local: {"gid": int, "type": matched|bridged|new|singleton|weak,
                            "best": float, "second": float,
                            "intra": float, "n_subseg": int}},
    "ref_additions": {gid: [(emb(256,) L2-normed float64, begin_ms, end_ms)]},
    "stats": {gid: {"obs": int, "first_s": float, "last_s": float,
                    "min_best": float, "max_best": float,
                    "intra_sum": float, "intra_n": int}},
    "new_gids": [int, ...]          — новые глобальные ID, созданные этим файлом
  }

Пороги — калибровка PF-v2 (см. дизайн §5.2/5.3); финальная перекалибровка
на реальных WAV — Stage 7 (тест-отчёт).
"""
import numpy as np

# --- Калиброванные пороги (Stage 7, на реальных WAV f2–f6; см. тест-отчёт) ---
# Базовые значения = значения config.pbtxt; config переопределяет их.
ASSIGN_MIN = 0.55        # порог до лучшего reference (cross-voice зазор 0.55–0.70)
STRONG_COS = 0.85        # best >= значения: margin не требуется (высокая уверенность)
MARGIN = 0.05            # отрыв от второго спикера (анти-«монетка»)
BRIDGE_COS = 0.50        # return-bridge: группа/кластер -> известный спикер
BRIDGE_MARGIN = 0.03     # отрыв для bridge
NEW_MIN_PAIR = 0.20      # intra-кластер 0.257–0.571; ниже минимума (bootstrap)
NEW_GROUP_COS = 0.65     # merge pass: два новых кластера -> один ID
REF_ADD_MIN = 0.40       # cos(emb,centroid): держит ~90% ref (p25=0.483)
REF_CAP = 512            # потолок references на спикера (FIFO)
TOPK_REPR = 5            # representatives кластера для scoring
SINGLETON_REF_MIN_S = 1.2  # singleton: ref добавляется только если >= 1.2s


def l2_normalize(v):
    v = np.asarray(v, dtype=np.float64)
    n = np.linalg.norm(v)
    return v / n if n > 1e-9 else np.zeros_like(v)


def l2_normalize_rows(mat):
    mat = np.asarray(mat, dtype=np.float64)
    n = np.linalg.norm(mat, axis=1, keepdims=True)
    return mat / np.maximum(n, 1e-9)


def cluster_stats(embs_norm):
    """(среднее попарное cos, L2-normed centroid) для набора нормированных embs."""
    embs = np.asarray(embs_norm, dtype=np.float64)
    if len(embs) == 1:
        return 1.0, l2_normalize(embs[0])
    S = embs @ embs.T
    iu = np.triu_indices(len(embs), k=1)
    mean_pair = float(S[iu].mean())
    return mean_pair, l2_normalize(embs.mean(axis=0))


def topk_representatives(embs_norm, centroid, k=TOPK_REPR):
    """Top-k embedding'ов по cos к centroid (отбрасывает шумные «хвосты»)."""
    embs = np.asarray(embs_norm, dtype=np.float64)
    if len(embs) <= k:
        return embs
    scores = embs @ centroid
    idx = np.argsort(-scores)[:k]
    return embs[idx]


def _max_max_cos(rep_embs, refs):
    """max cos(rep, ref) по всем парам (оба L2-normalized). -2.0 — пусто."""
    if refs is None or len(refs) == 0 or len(rep_embs) == 0:
        return -2.0
    S = rep_embs @ refs.T
    return float(S.max())


def match_local_clusters(clusters, registry, th=None):
    """Определяет global ID для каждого local-кластера файла (дизайн §4.4)."""
    th = th or {}
    assign_min = float(th.get("assign_min", ASSIGN_MIN))
    strong_cos = float(th.get("strong_cos", STRONG_COS))
    margin = float(th.get("margin", MARGIN))
    bridge_cos = float(th.get("bridge_cos", BRIDGE_COS))
    bridge_margin = float(th.get("bridge_margin", BRIDGE_MARGIN))
    new_min_pair = float(th.get("new_min_pair", NEW_MIN_PAIR))
    new_group_cos = float(th.get("new_group_cos", NEW_GROUP_COS))
    ref_add_min = float(th.get("ref_add_min", REF_ADD_MIN))
    singleton_ref_min_s = float(th.get("singleton_ref_min_s", SINGLETON_REF_MIN_S))

    # --- Шаг 1: per-кластер агрегация ---
    prepped = []
    for c in clusters:
        embs = l2_normalize_rows(c["embs"])
        intra, centroid = cluster_stats(embs)
        reps = topk_representatives(embs, centroid)
        wins = c.get("windows") or []
        begin_s = min((w[0] for w in wins), default=0.0)
        end_s = max((w[1] for w in wins), default=0.0)
        prepped.append({
            "local": int(c["local"]), "embs": embs, "centroid": centroid,
            "reps": reps, "intra": intra,
            "dur_s": float(c.get("dur_s", max(0.0, end_s - begin_s))),
            "n": len(embs), "begin_s": float(begin_s), "end_s": float(end_s),
            "windows": wins,
        })

    ref_mats = {gid: sp["refs"] for gid, sp in registry.items()
                if sp.get("refs") is not None and len(sp["refs"])}
    next_id = (max(registry.keys()) + 1) if registry else 1

    cluster_map = {}
    new_locals = []

    # --- Шаг 2: matching существующих спикеров ---
    for p in prepped:
        if not ref_mats:
            new_locals.append(p)
            cluster_map[p["local"]] = {"gid": None, "type": "new",
                                       "best": -1.0, "second": -1.0,
                                       "intra": p["intra"], "n_subseg": p["n"]}
            continue
        scored = sorted(
            ((_max_max_cos(p["reps"], refs), gid) for gid, refs in ref_mats.items()),
            reverse=True)
        best, best_gid = scored[0]
        second = scored[1][0] if len(scored) > 1 else -2.0
        if len(ref_mats) == 1:
            dec = best_gid if best >= assign_min else None
        else:
            strong = best >= strong_cos
            dec = best_gid if (best >= assign_min and
                               (strong or (best - second) >= margin)) else None
        if dec is not None:
            ptype = "matched"
        elif best >= bridge_cos and (best - second) >= bridge_margin:
            dec, ptype = best_gid, "bridged"
        else:
            dec, ptype = None, None
        if dec is not None:
            cluster_map[p["local"]] = {"gid": int(dec), "type": ptype,
                                       "best": float(best), "second": float(second),
                                       "intra": p["intra"], "n_subseg": p["n"]}
        else:
            new_locals.append(p)

    # --- Шаги 3–4: новые спикеры + merge pass (один голос не станет двумя ID) ---
    # Тип нового:
    #   n==1                         -> singleton (ref только если dur >= 1.2s)
    #   n>=2, intra >= new_min_pair  -> new (все embs в ref)
    #   n>=2, intra <  new_min_pair  -> weak  (без ref: не когерентно, возможно шум)
    new_locals.sort(key=lambda p: p["local"])  # детерминированный порядок (время)
    merged = [False] * len(new_locals)
    new_gid_of_local = {}
    groups = []  # {"gid": int, "members": [p, ...]}
    for i, p in enumerate(new_locals):
        if merged[i]:
            continue
        gid = next_id
        next_id += 1
        group = {"gid": gid, "members": [p]}
        merged[i] = True
        for j in range(i + 1, len(new_locals)):
            if merged[j]:
                continue
            s = _max_max_cos(new_locals[j]["reps"],
                             np.vstack([q["embs"] for q in group["members"]]))
            if s >= new_group_cos:
                group["members"].append(new_locals[j])
                merged[j] = True
        for q in group["members"]:
            new_gid_of_local[q["local"]] = gid
        groups.append(group)
        for q in group["members"]:
            cluster_map[q["local"]] = {
                "gid": gid,
                "type": ("singleton" if q["n"] == 1 else
                         ("weak" if q["intra"] < new_min_pair else "new")),
                "best": -1.0, "second": -1.0,
                "intra": q["intra"], "n_subseg": q["n"]}
    # Для singleton/weak «best» фиксируем как max score до существующих (debug):
    if ref_mats:
        for p in new_locals:
            cm = cluster_map[p["local"]]
            if cm["best"] < 0:
                best = max(_max_max_cos(p["reps"], refs) for refs in ref_mats.values())
                others = sorted((_max_max_cos(p["reps"], refs)
                                 for refs in ref_mats.values()), reverse=True)
                second = others[1] if len(others) > 1 else -2.0
                cm["best"] = float(best)
                cm["second"] = float(second)

    # --- Шаг 5: ref-добавления + stats ---
    ref_additions = {}
    stats = {}

    def _stat(gid):
        return stats.setdefault(gid, {"obs": 0, "first_s": float("inf"),
                                      "last_s": 0.0, "min_best": float("inf"),
                                      "max_best": float("-inf"),
                                      "intra_sum": 0.0, "intra_n": 0})

    for p in prepped:
        cm = cluster_map[p["local"]]
        gid = cm["gid"]
        st = _stat(gid)
        st["obs"] += p["n"]
        st["first_s"] = min(st["first_s"], p["begin_s"])
        st["last_s"] = max(st["last_s"], p["end_s"])
        st["intra_sum"] += p["intra"] * p["n"]
        st["intra_n"] += p["n"]
        # min/max best-cos: для matched/bridged — score до назначенного спикера;
        # для новых — score до ближайшего СУЩЕСТВУЮЩЕГО (evidence «не похож»)
        if cm["type"] in ("matched", "bridged"):
            st["min_best"] = min(st["min_best"], cm["best"])
            st["max_best"] = max(st["max_best"], cm["best"])
        elif cm["best"] > -1.0:
            st["min_best"] = min(st["min_best"], cm["best"])
            st["max_best"] = max(st["max_best"], cm["best"])
        # ref-добавления (append-only, L2-normed): (emb, window) — парами,
        # окно принадлежит конкретному embedding'у
        cands = []
        if cm["type"] in ("matched", "bridged"):
            cands = [(e, w) for e, w in zip(p["embs"], p["windows"])
                     if float(e @ p["centroid"]) >= ref_add_min]
        elif cm["type"] == "new":
            cands = list(zip(p["embs"], p["windows"]))
        elif cm["type"] == "singleton" and p["dur_s"] >= singleton_ref_min_s:
            cands = list(zip(p["embs"], p["windows"]))
        # weak — без ref
        for e, (w0, w1) in cands:
            ref_additions.setdefault(gid, []).append(
                (np.asarray(e, dtype=np.float64),
                 int(round(w0 * 1000)), int(round(w1 * 1000))))

    for gid, st in stats.items():
        st["first_s"] = 0.0 if st["first_s"] == float("inf") else st["first_s"]
        st["min_best"] = -1.0 if st["min_best"] == float("inf") else st["min_best"]
        st["max_best"] = -1.0 if st["max_best"] == float("-inf") else st["max_best"]

    return {
        "cluster_map": cluster_map,
        "ref_additions": ref_additions,
        "stats": stats,
        "new_gids": sorted(g["gid"] for g in groups),
        "next_id_after": next_id,
    }
