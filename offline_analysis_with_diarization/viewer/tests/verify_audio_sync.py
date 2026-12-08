"""Верификация соответствия аудио/визуала (Stage 8) + маппинга слов.

Запуск (стенд должен работать, по умолчанию :8026):
  .venv/bin/python3 offline_analysis_with_diarization/viewer/tests/verify_audio_sync.py \
      [--base http://localhost:8026] [--daily PATH] [--result PATH]

Проверки:
  1. Маппинг слов: для каждого диалога n_words / wall0 / wall1 /
     n_utterances совпадают с независимым пересчётом через
     utterances.build_stream; слова отсортированы; строки покрывают
     все слова без пробелов/дублей.
  2. WAV: параметры 16k mono s16, длительность == t1-t0 окна.
  3. Систематическое смещение: span_rms по всем словам при сдвиге окна
     дельта=-600..+600 мс; максимум должен быть в пределах ±200 мс от 0
     (иначе — систематический сдвиг word-таймстампов относительно аудио).
  4. Слова на речи: доля слов с span_rms >= FLOOR; слова ниже пола —
     тихие/односложные (выводятся списком, это не ошибка, а ограничение
     точности word-таймстампов ASR).
"""
import argparse
import io
import json
import statistics
import struct
import sys
import urllib.request
import wave
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(REPO_ROOT))

from offline_analysis_with_diarization.utterances import build_stream  # noqa: E402
from zoneinfo import ZoneInfo

FLOOR = 15.0
DELTAS = list(range(-600, 601, 100))


def fetch_wav(base, t0, t1):
    d = urllib.request.urlopen(
        f"{base}/api/stream_audio?t0={t0}&t1={t1}").read()
    w = wave.open(io.BytesIO(d))
    pcm = w.readframes(w.getnframes())
    return w, struct.unpack(f"<{len(pcm)//2}h", pcm)


def rms(samples, a, b):
    seg = samples[a:b]
    return (sum(x * x for x in seg) / len(seg)) ** 0.5 if seg else 0.0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://localhost:8026")
    ap.add_argument("--daily",
                    default="reports/diarization_repro_20261206/"
                            "diarization_daily/"
                            "г_Минеральные_Воды_ул_Московска/2026-12-06.json")
    ap.add_argument("--result",
                    default="offline_analysis_with_diarization/output/"
                            "2026-12-06_minvody_moskovskaya_prompt_v3/"
                            "result.json")
    args = ap.parse_args()
    base = args.base.rstrip("/") + "/"

    daily = json.load(open(REPO_ROOT / args.daily))
    res = json.load(open(REPO_ROOT / args.result))
    utes = [it[1] for it in build_stream(
        daily["sessions"], ZoneInfo("Europe/Moscow"))
        if it[0] == "utterance"]

    # ---------- 1. маппинг слов ----------
    ok = True
    for d in res["dialogs"]:
        lo, hi = d["utterance_range"]
        n = sum(u.n_words for u in utes[lo:hi + 1])
        w0, w1 = utes[lo].start_ms, utes[hi].end_ms
        p = json.load(urllib.request.urlopen(f"{base}/api/dialog/{d['id']}"))
        lines = p["lines"]
        contig = (lines[0]["a"] == 0
                  and all(lines[i]["a"] + lines[i]["n"] == lines[i + 1]["a"]
                          for i in range(len(lines) - 1))
                  and lines[-1]["a"] + lines[-1]["n"] == p["n_words"])
        checks = [
            p["n_words"] == n,
            p["wall0"] == w0, p["wall1"] == w1,
            p["n_utterances"] == hi - lo + 1,
            all(p["words"][i]["t"] <= p["words"][i + 1]["t"]
                for i in range(len(p["words"]) - 1)),
            sum(l["n"] for l in lines) == p["n_words"],
            contig,
        ]
        if not all(checks):
            ok = False
            print(f"  {d['id']} MAPPING FAIL: {checks}")
    print(f"1. word mapping, {len(res['dialogs'])} dialogs:",
          "OK" if ok else "FAILED")
    assert ok

    # ---------- 2. WAV ----------
    p = json.load(urllib.request.urlopen(f"{base}/api/dialog/d18"))
    t0, t1 = p["t0"], p["t0"] + 60000
    w, _ = fetch_wav(base, t0, t1)
    assert (w.getframerate(), w.getnchannels(), w.getsampwidth()) == (
        16000, 1, 2)
    assert abs(w.getnframes() / 16000 - 60.0) < 0.01
    print("2. WAV params/duration: OK")

    # ---------- 3. систематическое смещение ----------
    sample_ids = ["d04", "d08", "d15", "d18", "d19", "d22"]
    words = []
    for did in sample_ids:
        pp = json.load(urllib.request.urlopen(f"{base}/api/dialog/{did}"))
        ws = pp["words"]
        words += [(did, ws[len(ws) * k // 12]) for k in range(12)]
    medians = {}
    for delta in DELTAS:
        vals = []
        for did, w in words:
            D = 600
            s = fetch_wav(base, w["t"] - D, w["t1"] + D)[1]
            # цель: [t-50+delta, t1+50+delta) в координатах окна;
            # каждый конец клампится независимо
            a_int = (D - 50) + delta
            b_int = a_int + (w["t1"] - w["t"]) + 100
            a = max(0, a_int)
            b = min(len(s), b_int)
            vals.append(rms(s, a * 16, b * 16))
        medians[delta] = statistics.median(vals)
    best = max(medians, key=medians.get)
    print(f"3. offset scan (median span_rms): best delta={best:+d} ms, "
          f"delta=0 -> {medians[0]:.1f}, best -> {medians[best]:.1f}")
    assert abs(best) <= 200, f"систематическое смещение {best:+d} ms!"
    print("   no systematic offset: OK")

    # ---------- 4. слова на речи ----------
    spans, quiet = [], []
    for did, w in words:
        D = 300
        s = fetch_wav(base, w["t"] - D, w["t1"] + D)[1]
        a = D - 50
        b = a + (w["t1"] - w["t"]) + 100
        sr = rms(s, a * 16, b * 16)
        spans.append(sr)
        if sr < FLOOR:
            quiet.append((did, w["text"], round(sr)))
    n = len(spans)
    above = n - len(quiet)
    print(f"4. speech at word positions: {above}/{n} "
          f"({100 * above / n:.0f}%) span_rms >= {FLOOR:.0f}; "
          f"median={statistics.median(spans):.0f}")
    if quiet:
        print("   тихие слова (RMS ~ цифрового пола; ограничение точности "
              "word-таймстампов, НЕ рассинхрон):")
        for q in quiet:
            print("   ", q)
    print("AUDIO SYNC VERIFICATION: OK")


if __name__ == "__main__":
    main()
