"""Задача 19 — точечная проверка подозрительных стыков часовых блоков
диаризации Nemotron (реран ТОЛЬКО на таких фрагментах, ночной offline).

Метод
-----
1. Из daily-JSON: все границы блоков (block_cap=3600000 ms) и сессий.
2. Подозрительный стык = речь есть на ОБОИХ сторонах границы (±60 с) и
   пауза между последним словом до и первым словом после < 30 с
   (взаимодействие перерезано границей блока).
3. Для каждого стыка: окно [T−120с, T+120с] вырезается из S3 audio
   (audio_pieces, бакет audio-sessions — ТОЛЬКО чтение), PCM
   конкатенируется, один вызов Nemotron (Triton HTTP, mode=offline —
   тот же протокол, что в stats_service/nemotron_offline.py:
   POST /v2/models/nemotron_diarization/infer, бинарный PCM16).
4. Сравнение реруна с daily-JSON словами в [T−30с, T+30с]:
   маппинг спикеров реруна <-> спикеров daily по времени перекрытия;
   непрерывность одного спикера реруна через границу.

Вердикты:
  continuity_confirmed — реран: ОДИН непрерывный спикер через границу
    (смена/неопределённость ID в daily — артефакт нового блока);
  daily_consistent     — реран тоже показывает смену спикера/паузу;
  ambiguous            — недостаточно данных (шум, нет речи).

Порог подозрительности и окна — параметры CLI. Реран НЕ изменяет ни
daily-JSON, ни production: результат — только JSON/MD отчёт.
"""
from __future__ import annotations

import argparse
import datetime as dt
import io
import json
import wave
from pathlib import Path
from zoneinfo import ZoneInfo

import boto3
import numpy as np
import requests

SAMPLE_RATE = 16000
TRITON_URL_DEFAULT = "http://localhost:18200"
MODEL_NAME = "nemotron_diarization"
S3_ENDPOINT_DEFAULT = "http://localhost:9000"
S3_BUCKET = "audio-sessions"


def load_daily(path: str) -> dict:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def build_bounds(day: dict) -> list[tuple[int, str]]:
    out = []
    for s in day["sessions"]:
        for bi, b in enumerate(s["blocks"]):
            if bi > 0:
                out.append((b["wall_start_ms"],
                            f"block s{s['session_seq']}/b{b['block_seq']}"))
            if bi == 0 and s["session_seq"] > 1:
                out.append((s["wall_start_ms"], f"SESSION s{s['session_seq']}"))
    out.sort()
    return out


def collect_words(day: dict) -> list[dict]:
    out = []
    for s in day["sessions"]:
        for b in s["blocks"]:
            for w in b.get("words", []):
                out.append({"start_ms": w["start_ms"], "end_ms": w.get("end_ms"),
                            "session_seq": s["session_seq"],
                            "block_seq": b["block_seq"],
                            "nem_session_id": b.get("nem_session_id"),
                            "speaker_id": w["speaker_id"],
                            "word": w.get("word", "")})
    out.sort(key=lambda w: w["start_ms"])
    return out


def find_suspicious(bounds, words, side_win_ms: int = 60000,
                    gap_max_ms: int = 30000) -> list[dict]:
    sus = []
    for t, label in bounds:
        before = [w for w in words if t - side_win_ms <= w["start_ms"] < t]
        after = [w for w in words if t <= w["start_ms"] < t + side_win_ms]
        if not before or not after:
            continue
        gap = after[0]["start_ms"] - before[-1]["start_ms"]
        if gap < gap_max_ms:
            sus.append({
                "t_ms": t, "label": label, "gap_ms": int(gap),
                "n_before": len(before), "n_after": len(after),
                "spk_before": sorted({w["speaker_id"] for w in before[-40:]}),
                "spk_after": sorted({w["speaker_id"] for w in after[:40]}),
                "last_before": " ".join(w["word"] for w in before[-8:]),
                "first_after": " ".join(w["word"] for w in after[:8]),
            })
    return sus


# ---------------- S3 (read-only) ----------------

def s3_client(endpoint: str):
    import botocore
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id="minioadmin",
        aws_secret_access_key="minioadmin",
        config=botocore.config.Config(
            s3={"addressing_style": "path"},
            connect_timeout=10, read_timeout=120),
    )


def pieces_for_window(day: dict, t0_ms: int, t1_ms: int) -> list[dict]:
    out = []
    for p in day["audio_pieces"]:
        if p["wall_start_ms"] + p["dur_ms"] > t0_ms and p["wall_start_ms"] < t1_ms:
            out.append(p)
    out.sort(key=lambda p: p["wall_start_ms"])
    return out


def _wav_to_pcm(data: bytes) -> np.ndarray:
    with wave.open(io.BytesIO(data), "rb") as w:
        if w.getframerate() != SAMPLE_RATE or w.getnchannels() != 1:
            raise ValueError(
                f"неожиданный формат WAV: {w.getframerate()} Hz, "
                f"{w.getnchannels()} ch")
        return np.frombuffer(w.readframes(w.getnframes()),
                             dtype=np.int16)


GAP_PAD_MS = 2000  # междучанковые паузы > 2 с восстанавливаются тишиной


def download_window_pcm(s3, pieces: list[dict]) -> tuple[np.ndarray, int]:
    """Конкатенация PCM по wall-порядку.
    Возвращает (pcm, wall_start_ms первого чанка).
    Междусессионные паузы (не загруженные в S3 — это тишина)
    восстанавливаются нулями, чтобы конкатенация совпадала с
    wall-временем: позиция T в pcm = T - wall_start.
    """
    parts = []
    prev_end = None
    for p in sorted(pieces, key=lambda x: x["wall_start_ms"]):
        data = s3.get_object(Bucket=p["bucket"],
                             Key=p["s3_key"])["Body"].read()
        pcm_p = _wav_to_pcm(data)
        if prev_end is not None:
            gap = p["wall_start_ms"] - prev_end
            if gap > GAP_PAD_MS:
                parts.append(np.zeros(int(gap / 1000.0 * SAMPLE_RATE),
                                      dtype=np.int16))
        parts.append(pcm_p)
        prev_end = p["wall_start_ms"] + len(pcm_p) * 1000 // SAMPLE_RATE
    pcm = np.concatenate(parts)
    return pcm, sorted(p["wall_start_ms"] for p in pieces)[0]


# ---------------- Triton ( Nemotron, тот же протокол, что
# stats_service/nemotron_offline.TritonHTTP.infer, mode=offline ) ----

def triton_infer_offline(triton_url: str, pcm: np.ndarray,
                         session_id: str,
                         timeout: float = 600.0) -> list[dict]:
    pcm_arr = np.ascontiguousarray(pcm, dtype=np.int16)
    raw = pcm_arr.tobytes()
    body = {
        "inputs": [
            {"name": "pcm", "shape": [1, int(pcm_arr.size)],
             "datatype": "INT16",
             "parameters": {"binary_data_size": len(raw)}},
            {"name": "sample_rate", "shape": [1, 1],
             "datatype": "INT64", "data": [SAMPLE_RATE]},
            {"name": "session_id", "shape": [1, 1],
             "datatype": "BYTES", "data": [session_id]},
            {"name": "mode", "shape": [1, 1],
             "datatype": "BYTES", "data": ["offline"]},
            {"name": "is_first", "shape": [1, 1],
             "datatype": "BOOL", "data": [False]},
            {"name": "is_last", "shape": [1, 1],
             "datatype": "BOOL", "data": [False]},
            {"name": "t_start", "shape": [1, 1],
             "datatype": "FP32", "data": [0.0]},
        ],
        "outputs": [{"name": "segments"}, {"name": "stream_state"},
                    {"name": "error"}],
    }
    hjson = json.dumps(body).encode()
    r = requests.post(
        f"{triton_url.rstrip('/')}/v2/models/{MODEL_NAME}/infer",
        data=hjson + raw,
        headers={"Content-Type": "application/octet-stream",
                 "Inference-Header-Content-Length": str(len(hjson))},
        timeout=(15, timeout))
    if r.status_code != 200:
        raise RuntimeError(f"Triton HTTP {r.status_code}: {r.text[:400]}")
    out = {o["name"]: (o.get("data") or [None])[0]
           for o in r.json().get("outputs", [])}
    if out.get("error"):
        raise RuntimeError(f"Nemotron error: {out['error']}")
    segs_raw = out.get("segments")
    segs = json.loads(segs_raw) if segs_raw else []
    # та же конвенция, что в _ms_to_seg: speaker 0-based -> 1-based
    return [{"start_ms": int(round(float(s["start"]) * 1000)),
             "end_ms": int(round(float(s["end"]) * 1000)),
             "speaker": int(s["speaker"]) + 1,
             "confidence": s.get("confidence")} for s in segs]


# ---------------- Сравнение с daily-JSON ----------------

def _spans(words):
    return [(w["start_ms"],
             w["end_ms"] if w["end_ms"] else w["start_ms"] + 400,
             w["speaker_id"]) for w in words]


def compare_boundary(j: dict, win0_ms: int, segs: list[dict],
                     words: list[dict], pieces: list[dict],
                     half_ms: int = 30000) -> dict:
    T = j["t_ms"]
    # Конкатенация с восстановленными паузами совпадает с wall-временем:
    # позиция границы = T - начало окна.
    t_c = T - win0_ms
    # Аудио-пауза (не загруженная в S3) прямо до границы: разрыв между
    # концом ПОСЛЕДНЕГО чанка до T и самим T.
    ends = [p["wall_start_ms"] + p["dur_ms"] for p in pieces
            if p["wall_start_ms"] < T]
    audio_gap_ms = max(0, T - max(ends)) if ends else 0
    w_before = [w for w in words if T - half_ms <= w["start_ms"] < T]
    w_after = [w for w in words if T <= w["start_ms"] < T + half_ms]
    spk_before = sorted({w["speaker_id"] for w in w_before})
    spk_after = sorted({w["speaker_id"] for w in w_after})

    def covering(lo, hi):
        return sorted({s["speaker"] for s in segs
                       if s["start_ms"] < hi and s["end_ms"] > lo})

    pre = covering(t_c - 5000, t_c - 500)
    at = covering(t_c - 500, t_c + 500)
    post = covering(t_c + 500, t_c + 5000)
    rerun_spks = sorted({s["speaker"] for s in segs
                         if s["start_ms"] < t_c + half_ms
                         and s["end_ms"] > t_c - half_ms})

    # маппинг: спикер реруна -> {side: daily_spk с макс. перекрытием}.
    # Сегменты реруна — в координатах окна (от начала конкатенации),
    # слова daily — абсолютные: сдвигаем слова в координаты окна.
    # Перекрытия суммируются по сегментам того же спикера.
    spans_b, spans_a = _spans(w_before), _spans(w_after)
    spans_b = [(ws - win0_ms, we - win0_ms, spk)
               for ws, we, spk in spans_b]
    spans_a = [(ws - win0_ms, we - win0_ms, spk)
               for ws, we, spk in spans_a]
    acc = {}  # (rerun_spk, side) -> {daily_spk: overlap_ms}
    for s in segs:
        if not (s["start_ms"] < t_c + half_ms
                and s["end_ms"] > t_c - half_ms):
            continue
        for side, spans in (("before", spans_b), ("after", spans_a)):
            for ws, we, spk in spans:
                v = max(0, min(s["end_ms"], we)
                        - max(s["start_ms"], ws))
                if v > 0:
                    d = acc.setdefault((s["speaker"], side), {})
                    d[spk] = d.get(spk, 0) + v
    mapping = {}
    for (rspk, side), d in acc.items():
        mapping.setdefault(str(rspk), {})[side] = max(d, key=d.get)

    note = ""
    n_daily_known = len({s for s in (spk_before + spk_after) if s != 0})
    # Речь реруна до/после границы (для расчёта паузы речи).
    ends_before = [s["end_ms"] for s in segs if s["end_ms"] <= t_c - 500]
    starts_after = [s["start_ms"] for s in segs if s["start_ms"] >= t_c + 500]
    if not rerun_spks:
        verdict = "no_speech_in_rerun"
    elif at:
        # Сегмент реруна ПЕРЕКРЫВАЕТ границу (речь через t_c).
        if len(at) == 1:
            known_b = sorted({x for x in spk_before if x})
            known_a = sorted({x for x in spk_after if x})
            if (known_b and known_a
                    and not (set(known_b) & set(known_a))):
                verdict = "reindex_split"
                note = ("реран: один голос через границу, а daily — "
                        "РАЗНЫЕ известные ID по сторонам — один человек "
                        "перенумерован на границе блока")
            else:
                verdict = "continuity_confirmed"
                cont = sorted(set(known_b) & set(known_a))
                new_a = sorted(set(known_a) - set(known_b))
                if cont:
                    note = (f"реран: один голос через границу; daily: "
                            f"spk {cont} продолжается"
                            + (f", после границы появляется {new_a}"
                               if new_a else ""))
                elif 0 in spk_before or 0 in spk_after:
                    note = ("реран: один голос через границу; в daily "
                            "одна сторона — unknown (0)")
                if len(rerun_spks) == 1 and n_daily_known >= 2:
                    note = (note + "; за всё окно реран видел 1 голос, "
                            f"а в daily {n_daily_known} спикера — "
                            "возможная двойная атрибуция внутри блока "
                            "(не стык)")
        else:
            verdict = "daily_consistent"
            note = (f"на границе одновременно {len(at)} голоса "
                    "(перебивка/двойная атрибуция)")
    elif ends_before and starts_after:
        speech_gap = starts_after[0] - ends_before[-1]
        if speech_gap <= 3000:
            verdict = "continuity_confirmed"
            note = f"пауза речи {speech_gap // 1000}с на границе"
        else:
            # Тишина на границе (внутри загруженного аудио или между
            # чанками): речь НЕ проходит через границу — сравниваем
            # участников до и после паузы.
            pre_part = {s["speaker"] for s in segs
                        if s["end_ms"] > ends_before[-1] - 15000
                        and s["start_ms"] < ends_before[-1]}
            post_part = {s["speaker"] for s in segs
                         if s["start_ms"] >= starts_after[0]
                         and s["end_ms"] < starts_after[0] + 15000}
            if pre_part & post_part:
                verdict = "continuity_confirmed"
                note = (f"тишина {speech_gap // 1000}с на границе; "
                        f"участники {sorted(pre_part & post_part)} "
                        "продолжили после паузы")
            elif pre_part and post_part:
                verdict = "daily_consistent"
                note = (f"тишина {speech_gap // 1000}с на границе; "
                        f"до={sorted(pre_part)} после={sorted(post_part)} — "
                        "состав участников изменился")
            else:
                verdict = "ambiguous"
                note = f"тишина {speech_gap // 1000}с; данных мало"
    else:
        verdict = "ambiguous"
        note = "речь реруна только с одной стороны границы"

    segs_near = [[round((s["start_ms"] - t_c) / 1000.0, 1),
                  round((s["end_ms"] - t_c) / 1000.0, 1), s["speaker"]]
                 for s in segs
                 if s["start_ms"] < t_c + 15000 and s["end_ms"] > t_c - 15000]

    return {"verdict": verdict, "note": note, "segs_near": segs_near,
            "audio_gap_ms": audio_gap_ms,
            "daily_spk_before": spk_before, "daily_spk_after": spk_after,
            "rerun_pre": pre, "rerun_at": at, "rerun_post": post,
            "rerun_spks_window": rerun_spks,
            "mapping": {str(k): v for k, v in mapping.items()},
            "n_words_before": len(w_before), "n_words_after": len(w_after)}


def tss_of(tz, ms) -> str:
    return dt.datetime.fromtimestamp(ms / 1000, tz=tz).strftime("%H:%M:%S")


def write_report(path: Path, day: dict, tz, bounds, words, results) -> None:
    L = [f"# Задача 19 — стыки часовых блоков Nemotron ({day['date']})",
         "",
         f"Daily-JSON: `{day['store31']}` — {len(bounds)} границ "
         f"({day['summary']['n_blocks']} блоков, 5 сессий).",
         "Подозрительный стык = речь на обеих сторонах (±60 с) и пауза "
         "между словами < 30 с. Реран = окно ±120 с из S3, один вызов "
         "Nemotron (mode=offline); паузы > 2 с в конкатенации "
         "восстанавливаются тишиной (wall-совпадение).",
         "",
         "Вердикты: **continuity_confirmed** — реран подтверждает "
         "непрерывность речи/участников через границу; "
         "**daily_consistent** — реран тоже показывает смену "
         "спикера/паузу; **reindex_split** — один человек "
         "перенумерован на границе (реальная проблема); "
         "**ambiguous** — недостаточно данных.",
         "",
         "| стык | тип | пауза слов | аудио-пауза | spk daily до | "
         "spk daily после | спикеры реруна (до/у/после) | вердикт |",
         "|------|-----|-------|-------------|--------------|-----------------|---------------------------|---------|"]
    for j in results:
        c = {k: j.get(k) for k in
             ("daily_spk_before", "daily_spk_after", "rerun_pre",
              "rerun_at", "rerun_post")}
        gap = j.get("audio_gap_ms")
        L.append(
            f"| {tss_of(tz, j['t_ms'])} | {j['label']} | {j['gap_ms']}ms "
            f"| {gap // 1000 if gap is not None else '—'}с "
            f"| {c['daily_spk_before']} | {c['daily_spk_after']} "
            f"| {c['rerun_pre']}/{c['rerun_at']}/{c['rerun_post']} "
            f"| **{j.get('verdict')}** |")
    L += ["", "## Детали", ""]
    for j in results:
        L.append(f"### {tss_of(tz, j['t_ms'])} — {j['label']}")
        L.append(f"- пауза между словами: **{j['gap_ms']}ms**; "
                 f"аудио-пауза до границы: {j.get('audio_gap_ms')}ms; "
                 f"слов ±30с: до={j.get('n_words_before')}, "
                 f"после={j.get('n_words_after')}")
        L.append(f"- до: …{j['last_before']}")
        L.append(f"- после: {j['first_after']} …")
        if j.get("n_pieces") is not None:
            L.append(f"- окно: {j['n_pieces']} S3-чанков, "
                     f"{j.get('audio_ms', 0) // 1000}с аудио, "
                     f"реран {j.get('n_rerun_segs')} сегм., "
                     f"{j.get('infer_wall_s')}с, "
                     f"spk={j.get('rerun_spk_window')}")
            L.append(f"- маппинг (спикер реруна -> daily): "
                     f"{j.get('mapping')}")
            sn = j.get("segs_near") or []
            if sn:
                L.append(f"- сегменты реруна ±15с от границы "
                         f"(сек, spk): {sn[:30]}")
            if j.get("note"):
                L.append(f"- примечание: {j['note']}")
        L.append(f"- **вердикт: {j.get('verdict')}**")
        L.append("")
    path.write_text("\n".join(L), encoding="utf-8")


def main(argv=None) -> int:
    import time
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--json", required=True)
    ap.add_argument("--out-dir", required=True)
    ap.add_argument("--window-s", type=int, default=120)
    ap.add_argument("--half-s", type=int, default=30)
    ap.add_argument("--side-win-s", type=int, default=60)
    ap.add_argument("--gap-max-s", type=int, default=30)
    ap.add_argument("--triton-url", default=TRITON_URL_DEFAULT)
    ap.add_argument("--s3-endpoint", default=S3_ENDPOINT_DEFAULT)
    ap.add_argument("--only", default=None,
                    help="только стыки с этими метками (через запятую)")
    args = ap.parse_args(argv)

    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    day = load_daily(args.json)
    tz = ZoneInfo(day["timezone"])
    bounds = build_bounds(day)
    words = collect_words(day)
    sus = find_suspicious(bounds, words, args.side_win_s * 1000,
                          args.gap_max_s * 1000)
    if args.only:
        sel = set(args.only.split(","))
        sus = [j for j in sus
               if j["label"] in sel or tss_of(tz, j["t_ms"]) in sel]
    print(f"[task19] границ: {len(bounds)}, подозрительных: "
          f"{len(sus)}: "
          + ", ".join(f"{tss_of(tz, j['t_ms'])}({j['gap_ms']}ms)"
                      for j in sus))
    if not sus:
        return 0
    s3 = s3_client(args.s3_endpoint)
    results = []
    for i, j in enumerate(sus, 1):
        t = j["t_ms"]
        pieces = pieces_for_window(
            day, t - args.window_s * 1000, t + args.window_s * 1000)
        if len(pieces) < 10:
            j["verdict"] = "no_audio_pieces"
            j["n_pieces"] = len(pieces)
            results.append(j)
            continue
        print(f"[task19] {i}/{len(sus)} {tss_of(tz, t)} {j['label']} "
              f"gap={j['gap_ms']}ms pieces={len(pieces)} — S3…", flush=True)
        pcm, wall0 = download_window_pcm(s3, pieces)
        sid = "task19_20261206_j" + tss_of(tz, t).replace(":", "")
        print(f"[task19]   PCM {len(pcm) // SAMPLE_RATE}с -> Nemotron…",
              flush=True)
        t0 = time.time()
        segs = triton_infer_offline(args.triton_url, pcm, sid)
        wall_s = round(time.time() - t0, 1)
        cmp = compare_boundary(j, wall0, segs, words, pieces,
                               args.half_s * 1000)
        j.update(n_pieces=len(pieces), wall0_ms=wall0,
                 audio_ms=int(len(pcm) / SAMPLE_RATE * 1000),
                 infer_wall_s=wall_s, n_rerun_segs=len(segs),
                 rerun_spk_window=sorted({s["speaker"] for s in segs}),
                 **cmp)
        results.append(j)
        print(f"[task19]   {wall_s}с: {len(segs)} segs, "
              f"spk={j['rerun_spk_window']} -> {cmp['verdict']}",
              flush=True)
    (out / "junctions.json").write_text(
        json.dumps({"bounds_total": len(bounds), "suspicious": results},
                   ensure_ascii=False, indent=1), encoding="utf-8")
    write_report(out / "report.md", day, tz, bounds, words, results)
    print(f"[task19] отчёт: {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
