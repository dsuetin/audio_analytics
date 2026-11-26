"""
AUDIO CONTINUITY — Stage 7: the 15 mandatory synthetic scenarios for
client/client_vad_service.py (PART 7 of the AUDIO CONTINUITY task),
plus the Stage D empty-chunk guard regression test (S16).

Method (task requirement: "искусственные сигналы и известные временные
метки, чтобы можно было точно измерить потерянные или продублированные
samples"):

  * every mic chunk i is a 2400-sample (150 ms @ 16 kHz) int16 block where
    every sample carries the value base_value + i — any stored chunk or
    pre-roll slice can be identified down to the chunk and the sample
    position is known exactly (sample_start = 2400 * <non-empty chunks
    before i>);
  * the real VADGateway.StreamMic runs in-process against a fake Triton
    (a per-chunk mark plan, like client/test_vad_marks.py) and a fake
    storage that records every AudioChunk in arrival order;
  * no real S3 / Kafka / VAD / network is touched — safe to run anywhere.

Scenario -> task PART 7 item:
  S01  1. speech starts immediately after mic start (cold BEGIN, chunk 0)
  S02  2. speech starts after several seconds of silence (full pre-roll)
  S03  3. speech starts after a short pause (gap captured as pre-roll)
  S04  4. speech ends with a quiet word end (post-roll tail kept in S3)
  S05  5. several words with short pauses (one session, no false END)
  S06  6. several phrases with long pauses (one session per phrase,
         each with its pause as pre-roll, no overlap, no gaps)
  S07  7. END and BEGIN in the same response (the P0-1 case)
  S08  8. forced termination at max duration (30 s split, no loss)
  S09  9. microphone reconnects (fresh sample timeline, no stale state)
  S10 10. two microphones work simultaneously (per-mic isolation)
  S11 11. pre-roll buffer overflows (whole-chunk eviction, <= 5.0 s cap)
  S12 12. the last chunk of a session is stored fully (byte-identical)
  S13 13. no chunk loss across session switches
  S14 14. no boundary-chunk duplication (exact sample accounting)
  S15 15. timestamps/samples match the real order of the audio
  S16  Stage D: empty MicChunks are suppressed (no Triton call, no
         0-byte storage write, timeline stays contiguous)

Run from the repo root:
    PROTOCOL_BUFFERS_PYTHON_IMPLEMENTATION=python \
        .venv/bin/python client/test_audio_continuity.py
"""

import asyncio
import contextlib
import importlib
import io
import os
import re
import sys
import types
import unittest
from types import SimpleNamespace
from unittest import mock

import numpy as np

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)

# Pin the audio mode BEFORE the service import (the module reads the env
# once at import time): this suite tests the VAD_FILTERED path; a host
# environment with VAD_ENABLED=false must not silently switch the
# dispatcher to the CONTINUOUS_BYPASS path.
os.environ["VAD_ENABLED"] = "true"

CHUNK_SAMPLES = 2400  # 150 ms @ 16 kHz (production chunk size, must not change)
PRE_ROLL_MAX = svc_pre_roll_samples = 80000  # 5.0 s @ 16 kHz (VAD_PRE_ROLL_SECONDS)

# mark types (vad_pb/output.proto: NONE=0, BEGIN=1, END=2)
NONE, BEGIN, END = 0, 1, 2


# ---------------------------------------------------------------------------
# Import the real service module (stub only the image-generated audio protos)
# ---------------------------------------------------------------------------
def _ensure_audio_protos():
    for mod_name in ("audio_pb2", "audio_pb2_grpc"):
        try:
            importlib.import_module(mod_name)
        except Exception:
            mod = types.ModuleType(mod_name)

            class _AudioChunk:
                def __init__(self, **kw):
                    self.__dict__.update(kw)

            class _Stub:
                pass

            if mod_name == "audio_pb2":
                mod.AudioChunk = _AudioChunk
            else:
                mod.AudioIngestionStub = _Stub
            sys.modules[mod_name] = mod


_ensure_audio_protos()

import client.client_vad_service as svc  # noqa: E402
from vad_pb.output_pb2 import Response  # noqa: E402


# ---------------------------------------------------------------------------
# Fakes: Triton (mark plan + call recording) + storage (records what the
# gateway "sent"), exactly like client/test_vad_marks.py
# ---------------------------------------------------------------------------
class _FakeTritonResult:
    def __init__(self, marks):
        resp = Response()
        for t in marks:
            resp.va_marks.add(mark_type=t, offset_ms=0)
        self._bytes = resp.SerializeToString()

    def as_numpy(self, _name):
        return np.array([self._bytes], dtype=object)


class _RecordingInferInput:
    """Stand-in for tritonclient InferInput: records the numpy payload."""

    def __init__(self, name, shape, datatype):
        self.name = name
        self._np = None

    def set_data_from_numpy(self, np_data):
        self._np = np_data


class FakeTritonClient:
    def __init__(self):
        self.decide = None
        self.calls = []  # (n_samples, sequence_id, sequence_start) per infer

    def infer(self, model, infer_inputs, outputs=None, **kw):
        arr = np.asarray(infer_inputs[0]._np, dtype=np.int16).reshape(-1)
        self.calls.append(
            (len(arr), kw.get("sequence_id"), kw.get("sequence_start"))
        )
        value = int(arr[0])
        marks = self.decide(value) if self.decide else []
        return _FakeTritonResult(marks)


class FakeStorage:
    def __init__(self):
        self.received = {}  # session_id -> [chunk, ...] in arrival order

    async def StreamAudio(self, request_iterator, context=None):
        for chunk in request_iterator:
            self.received.setdefault(chunk.session_id, []).append(chunk)
        return None


# ---------------------------------------------------------------------------
# Mic stream generation with known sample timestamps
# ---------------------------------------------------------------------------
async def _mic_chunks(mic_id, n_chunks, base_value, empties=frozenset()):
    """Async generator: gRPC client streams provide an async iterator to
    StreamMic. Chunk i carries value base_value+i in every sample unless i
    is in `empties` (a 0-byte MicChunk — the Stage D guard input)."""
    for i in range(n_chunks):
        if i in empties:
            audio = b""
        else:
            audio = np.full(CHUNK_SAMPLES, base_value + i, dtype=np.int16).tobytes()
        yield SimpleNamespace(session_id=mic_id, audio=audio, sample_rate=svc.SAMPLE_RATE)


def _chunk_index(chunk, base_value=1000):
    # every sample of chunk i carries value base_value+i, so the first
    # sample identifies the chunk (also for trimmed pre-roll slices)
    return int(np.frombuffer(chunk.audio, dtype=np.int16)[0]) - base_value


def _expected_start(chunk_idx, empties=frozenset()):
    # sample counter advances by len(chunk.audio)//2: empty chunks advance
    # the chunk index but NOT the sample timeline
    return CHUNK_SAMPLES * sum(1 for j in range(chunk_idx) if j not in empties)


def _patched_gateway_context(fake_triton):
    # both patches must stay active while StreamMic runs:
    # InferenceServerClient at gateway construction, InferInput in _run_vad
    return (
        mock.patch.object(svc.grpcclient, "InferenceServerClient", lambda url: fake_triton),
        mock.patch.object(svc.grpcclient, "InferInput", _RecordingInferInput),
    )


@contextlib.contextmanager
def _gateway_context(triton, storage):
    patch_client, patch_input = _patched_gateway_context(triton)
    with patch_client, patch_input:
        yield svc.VADGateway(storage)


def _run_streams(triton, streams, decide):
    """Run one or more mic streams (in parallel) through one gateway.

    streams: list of (mic_id, n_chunks, base_value, empties)
    decide:  value -> [mark_type, ...]
    Returns (storage, gateway, per-stream [(events, empty_counter_snapshots)])
    """
    storage = FakeStorage()
    triton.decide = decide

    async def one(mic_id, n_chunks, base_value, empties):
        events = []
        snapshots = []
        async for ev in gw.StreamMic(
            _mic_chunks(mic_id, n_chunks, base_value, empties), None
        ):
            events.append(ev)
            snapshots.append(dict(gw._empty_chunk_counts))
        return events, snapshots

    async def drive():
        return await asyncio.gather(*[one(*s) for s in streams])

    with _gateway_context(triton, storage) as gw:
        per_stream = asyncio.run(drive())
    return storage, gw, per_stream


# ---------------------------------------------------------------------------
# Shared assertions (audio preservation rules)
# ---------------------------------------------------------------------------
def _assert_no_empty_in_storage(testcase, storage):
    for sid, chunks in storage.received.items():
        for c in chunks:
            testcase.assertGreater(len(c.audio), 0, f"empty chunk stored in {sid}")


def _session_indices(chunks, base_value):
    return [_chunk_index(c, base_value) for c in chunks]


def _contiguous_ranges(testcase, chunks, base_value, empties=frozenset()):
    """Delivered chunks must be contiguous in sample space (no gaps, no
    overlaps, correct order). Returns the list of (start, end)."""
    ranges = []
    for c in chunks:
        idx = _chunk_index(c, base_value)
        start = _expected_start(idx, empties)
        ranges.append((start, start + len(c.audio) // 2))
    for a, b in zip(ranges, ranges[1:]):
        testcase.assertEqual(a[1], b[0], f"sample gap/overlap: {a} -> {b}")
    return ranges


# ---------------------------------------------------------------------------
# S01–S05
# ---------------------------------------------------------------------------
class TestScenario01_05(unittest.TestCase):
    def test_s01_speech_immediately_after_mic_start(self):
        # 1. cold start: BEGIN in the very first chunk
        triton = FakeTritonClient()
        storage, gw, _ = _run_streams(
            triton, [("micA", 11, 1000, frozenset())],
            lambda v: {0: [BEGIN], 10: [END]}.get(v - 1000, []),
        )
        _assert_no_empty_in_storage(self, storage)
        self.assertEqual(len(storage.received), 1)
        sid, chunks = next(iter(storage.received.items()))
        self.assertEqual(_session_indices(chunks, 1000), list(range(11)))
        self.assertEqual((chunks[0].is_begin, chunks[0].is_end), (True, False))
        self.assertEqual((chunks[-1].is_begin, chunks[-1].is_end), (False, True))
        self.assertEqual([c.sequence for c in chunks], list(range(1, 12)))
        _contiguous_ranges(self, chunks, 1000)
        # no pre-roll existed before chunk 0; Triton saw every chunk
        self.assertEqual(len(triton.calls), 11)
        print("  S01 ok: cold start BEGIN@chunk0, full session, no loss")

    def test_s02_speech_after_several_seconds_of_silence(self):
        # 2. 20 chunks (3.0 s) of silence, then BEGIN
        triton = FakeTritonClient()
        storage, gw, _ = _run_streams(
            triton, [("micA", 31, 1000, frozenset())],
            lambda v: {20: [BEGIN], 30: [END]}.get(v - 1000, []),
        )
        _assert_no_empty_in_storage(self, storage)
        self.assertEqual(len(storage.received), 1)
        sid, chunks = next(iter(storage.received.items()))
        # the whole 3.0 s of silence fits the 5.0 s buffer -> full pre-roll:
        # chunks 0..19 pre-roll, 20 boundary, 21..30 speech
        self.assertEqual(_session_indices(chunks, 1000), list(range(31)))
        self.assertEqual(len(triton.calls), 31)
        ranges = _contiguous_ranges(self, chunks, 1000)
        # nothing before the BEGIN was lost: the session starts at sample 0
        self.assertEqual(ranges[0][0], 0, "silence before the first word lost")
        self.assertEqual(chunks[0].sequence, 1)
        print("  S02 ok: 3.0 s of silence fully preserved as pre-roll")

    def test_s03_speech_after_a_short_pause(self):
        # 3. S1 0..10, pause 1 chunk, S2 begins at 12
        triton = FakeTritonClient()
        storage, gw, _ = _run_streams(
            triton, [("micA", 21, 1000, frozenset())],
            lambda v: {0: [BEGIN], 10: [END], 12: [BEGIN], 20: [END]}
            .get(v - 1000, []),
        )
        _assert_no_empty_in_storage(self, storage)
        self.assertEqual(len(storage.received), 2)
        s1, s2 = list(storage.received)
        self.assertEqual(_session_indices(storage.received[s1], 1000), list(range(11)))
        # the 1-chunk pause (chunk 11) is S2's pre-roll — captured, not lost
        self.assertEqual(_session_indices(storage.received[s2], 1000), list(range(11, 21)))
        self.assertEqual(storage.received[s2][0].is_begin, True)
        # no overlap between the sessions, no gap
        self.assertEqual(
            set(_session_indices(storage.received[s1], 1000))
            & set(_session_indices(storage.received[s2], 1000)),
            set(),
        )
        _contiguous_ranges(self, storage.received[s1], 1000)
        _contiguous_ranges(self, storage.received[s2], 1000)
        print("  S03 ok: short pause captured as pre-roll of the next session")

    def test_s04_quiet_word_end_keeps_the_tail(self):
        # 4. speech 5..14, quiet tail 15..16 (silence after the last word,
        # inside the min_silence window), END at 17 — the tail must be stored
        triton = FakeTritonClient()
        storage, gw, _ = _run_streams(
            triton, [("micA", 18, 1000, frozenset())],
            lambda v: {5: [BEGIN], 17: [END]}.get(v - 1000, []),
        )
        _assert_no_empty_in_storage(self, storage)
        self.assertEqual(len(storage.received), 1)
        sid, chunks = next(iter(storage.received.items()))
        idx = _session_indices(chunks, 1000)
        # pre-roll 0..4 + speech 5..14 + quiet tail 15..16 + boundary 17
        self.assertEqual(idx, list(range(18)), f"tail lost: {idx}")
        self.assertEqual(chunks[-1].is_end, True)
        _contiguous_ranges(self, chunks, 1000)
        print("  S04 ok: quiet word end — post-END silence tail fully stored")

    def test_s05_words_with_short_pauses_one_session(self):
        # 5. short pauses (< min_silence) must NOT close the session
        triton = FakeTritonClient()
        storage, gw, _ = _run_streams(
            triton, [("micA", 26, 1000, frozenset())],
            lambda v: {2: [BEGIN], 25: [END]}.get(v - 1000, []),
        )
        _assert_no_empty_in_storage(self, storage)
        self.assertEqual(len(storage.received), 1, "short pauses split the session")
        sid, chunks = next(iter(storage.received.items()))
        self.assertEqual(_session_indices(chunks, 1000), list(range(26)))
        _contiguous_ranges(self, chunks, 1000)
        print("  S05 ok: short pauses — one continuous session, no false END")


# ---------------------------------------------------------------------------
# S06–S10
# ---------------------------------------------------------------------------
class TestScenario06_10(unittest.TestCase):
    def test_s06_phrases_with_long_pauses(self):
        # 6. three phrases, long pauses between them -> three sessions,
        #    each pause becomes the next session's pre-roll
        plan = {3: [BEGIN], 8: [END], 15: [BEGIN], 22: [END], 30: [BEGIN], 38: [END]}
        triton = FakeTritonClient()
        storage, gw, _ = _run_streams(
            triton, [("micA", 39, 1000, frozenset())],
            lambda v: plan.get(v - 1000, []),
        )
        _assert_no_empty_in_storage(self, storage)
        self.assertEqual(len(storage.received), 3, "expected 3 sessions")
        s1, s2, s3 = list(storage.received)
        i1 = _session_indices(storage.received[s1], 1000)
        i2 = _session_indices(storage.received[s2], 1000)
        i3 = _session_indices(storage.received[s3], 1000)
        # S1 gets its pre-roll (0..2) — no audio before the first BEGIN is
        # ever lost
        self.assertEqual(i1, list(range(0, 9)), f"S1: {i1}")
        self.assertEqual(i2, list(range(9, 23)), f"S2 (pause 9..14 as pre-roll): {i2}")
        self.assertEqual(i3, list(range(23, 39)), f"S3 (pause 23..29 as pre-roll): {i3}")
        # union covers everything, no overlaps
        self.assertEqual(set(i1) | set(i2) | set(i3), set(range(0, 39)))
        self.assertFalse(set(i1) & set(i2))
        self.assertFalse(set(i2) & set(i3))
        for s in (s1, s2, s3):
            _contiguous_ranges(self, storage.received[s], 1000)
        print("  S06 ok: 3 phrases / 3 sessions, pauses preserved, no loss")

    def test_s07_end_and_begin_in_one_response(self):
        # 7. the P0-1 case: [END, BEGIN] in a single Triton response
        triton = FakeTritonClient()
        storage, gw, _ = _run_streams(
            triton, [("micA", 21, 1000, frozenset())],
            lambda v: {0: [BEGIN], 10: [END, BEGIN], 20: [END]}.get(v - 1000, []),
        )
        _assert_no_empty_in_storage(self, storage)
        self.assertEqual(len(storage.received), 2)
        s1, s2 = list(storage.received)
        i1 = _session_indices(storage.received[s1], 1000)
        i2 = _session_indices(storage.received[s2], 1000)
        self.assertEqual(i1, list(range(11)))
        self.assertEqual(i2, list(range(10, 21)))
        self.assertEqual(set(i1) & set(i2), {10}, "only the boundary is shared")
        self.assertEqual(storage.received[s1][-1].is_end, True)
        self.assertEqual(storage.received[s2][0].is_begin, True)
        print("  S07 ok: [END, BEGIN] one response — new session created, no loss")

    def test_s08_forced_end_at_max_duration(self):
        # 8. 30 s speech cap: 30 s = 200 chunks @150 ms; the forced END and
        #    the continuation BEGIN land in the same response
        triton = FakeTritonClient()
        storage, gw, _ = _run_streams(
            triton, [("micA", 401, 1000, frozenset())],
            lambda v: {0: [BEGIN], 200: [END, BEGIN], 400: [END]}
            .get(v - 1000, []),
        )
        _assert_no_empty_in_storage(self, storage)
        self.assertEqual(len(storage.received), 2)
        s1, s2 = list(storage.received)
        i1 = _session_indices(storage.received[s1], 1000)
        i2 = _session_indices(storage.received[s2], 1000)
        self.assertEqual(i1, list(range(201)), "S1 must be exactly 30 s")
        self.assertEqual(i2, list(range(200, 401)), "continuation starts at the split")
        self.assertEqual(set(i1) | set(i2), set(range(401)), "loss at the 30 s split")
        self.assertEqual(set(i1) & set(i2), {200})
        self.assertEqual(len(triton.calls), 401)
        _contiguous_ranges(self, storage.received[s1], 1000)
        _contiguous_ranges(self, storage.received[s2], 1000)
        print("  S08 ok: forced 30 s end — back-to-back continuation, no loss")

    def test_s09_mic_reconnect_fresh_timeline(self):
        # 9. the stream drops and the mic reconnects (same base_session_id):
        #    finally-block cleanup + a fresh sample timeline must not leak
        #    stale state into the new stream
        triton = FakeTritonClient()

        async def run_stream(gw, n_chunks, base_value, plan):
            triton.decide = lambda v: plan.get(v - base_value, [])
            events = []
            async for ev in gw.StreamMic(_mic_chunks("micA", n_chunks, base_value), None):
                events.append(ev)
            return events

        storage = FakeStorage()
        with _gateway_context(triton, storage) as gw:
            asyncio.run(run_stream(gw, 10, 1000, {0: [BEGIN], 5: [END]}))

            # after stream 1 ends, ALL per-mic state must be freed
            for d in (
                gw.triton_seq_map, gw._preroll_buffers, gw._sample_counters,
                gw._last_used_sample_end, gw._empty_chunk_counts, gw.active_sessions,
            ):
                self.assertNotIn("micA", d, f"stale state in {d}")

            asyncio.run(run_stream(gw, 10, 2000, {3: [BEGIN], 8: [END]}))

        _assert_no_empty_in_storage(self, storage)
        self.assertEqual(len(storage.received), 2, "one session per stream")
        sid1, sid2 = list(storage.received)
        # stream 2's pre-roll comes from stream 2's own timeline only
        i2 = _session_indices(storage.received[sid2], 2000)
        self.assertEqual(i2, list(range(9)), f"S2: {i2}")
        # no sample of stream 1 (base 1000) may appear in stream 2's session
        for c in storage.received[sid2]:
            self.assertGreaterEqual(_chunk_index(c, 2000), 0)
        _contiguous_ranges(self, storage.received[sid2], 2000)
        print("  S09 ok: reconnect — state cleaned, fresh timeline, no leakage")

    def test_s10_two_mics_simultaneously(self):
        # 10. per-mic isolation: two mics in parallel, interleaved processing
        triton = FakeTritonClient()
        plan_a = {3: [BEGIN], 10: [END]}   # micA base 1000
        plan_b = {5: [BEGIN], 12: [END]}   # micB base 5000
        storage, gw, _ = _run_streams(
            triton,
            [("micA", 15, 1000, frozenset()), ("micB", 15, 5000, frozenset())],
            lambda v: plan_a.get(v - 1000, []) if v < 3000 else plan_b.get(v - 5000, []),
        )
        _assert_no_empty_in_storage(self, storage)
        self.assertEqual(len(storage.received), 2, "one session per mic")
        for sid, chunks in storage.received.items():
            base = 1000 if sid.split("-")[2].startswith("micA") else 5000
            idx = _session_indices(chunks, base)
            # every sample belongs to this mic's own value range:
            for c in chunks:
                samples = np.frombuffer(c.audio, dtype=np.int16)
                self.assertTrue(
                    (samples >= base).all() and (samples < base + 15).all(),
                    f"cross-mic contamination in {sid}",
                )
            if base == 1000:
                self.assertEqual(idx, list(range(0, 11)), f"micA: {idx}")
            else:
                self.assertEqual(idx, list(range(0, 13)), f"micB: {idx}")
            _contiguous_ranges(self, chunks, base)
        print("  S10 ok: two mics in parallel — zero cross-mic mixing")


# ---------------------------------------------------------------------------
# S11–S15
# ---------------------------------------------------------------------------
class TestScenario11_15(unittest.TestCase):
    def test_s11_preroll_buffer_overflow(self):
        # 11. 15 s of silence before BEGIN: the 5.0 s buffer overflows,
        #     whole-chunk eviction keeps the newest <= 5.0 s
        triton = FakeTritonClient()
        storage, gw, _ = _run_streams(
            triton, [("micA", 111, 1000, frozenset())],
            lambda v: {100: [BEGIN], 110: [END]}.get(v - 1000, []),
        )
        _assert_no_empty_in_storage(self, storage)
        self.assertEqual(len(storage.received), 1)
        sid, chunks = next(iter(storage.received.items()))
        idx = _session_indices(chunks, 1000)
        # 80000-sample buffer holds 33 whole chunks (79200 samples); the
        # boundary chunk (100) occupies the last slot -> pre-roll = 68..99
        # (32 chunks = 4.8 s). Chunks 0..67 are evicted (documented cap).
        self.assertEqual(idx, list(range(68, 111)), f"overflow: {idx[:5]}..{idx[-3:]}")
        self.assertEqual(_expected_start(68), 68 * CHUNK_SAMPLES)
        # total stored audio for the session <= buffer cap + session body
        self.assertLessEqual(32 * CHUNK_SAMPLES, PRE_ROLL_MAX,
                             "pre-roll must respect the 5.0 s buffer")
        _contiguous_ranges(self, chunks, 1000)
        print("  S11 ok: buffer overflow — whole-chunk eviction, <= 5.0 s cap")

    def test_s12_last_chunk_stored_fully(self):
        # 12. byte-identical storage: no chunk is trimmed anywhere, in
        #     particular the final chunk of each session
        triton = FakeTritonClient()
        storage, gw, _ = _run_streams(
            triton, [("micA", 21, 1000, frozenset())],
            lambda v: {0: [BEGIN], 10: [END, BEGIN], 20: [END]}.get(v - 1000, []),
        )
        _assert_no_empty_in_storage(self, storage)
        self.assertEqual(len(storage.received), 2)
        for sid, chunks in storage.received.items():
            for c in chunks:
                idx = _chunk_index(c, 1000)
                expected = np.full(CHUNK_SAMPLES, 1000 + idx, dtype=np.int16).tobytes()
                self.assertEqual(
                    c.audio, expected,
                    f"chunk {idx} of {sid} altered (not byte-identical)",
                )
            self.assertEqual(len(chunks[-1].audio), CHUNK_SAMPLES * 2,
                             "final chunk truncated")
            self.assertEqual(chunks[-1].is_end, True)
        print("  S12 ok: every stored chunk byte-identical, final chunk fully kept")

    def test_s13_no_chunk_loss_across_switches(self):
        # 13. three sessions with two [END, BEGIN] switches: the union of
        #     stored chunks must cover every mic chunk from the first
        #     pre-roll start
        plan = {2: [BEGIN], 8: [END, BEGIN], 14: [END, BEGIN], 20: [END]}
        triton = FakeTritonClient()
        storage, gw, _ = _run_streams(
            triton, [("micA", 21, 1000, frozenset())],
            lambda v: plan.get(v - 1000, []),
        )
        _assert_no_empty_in_storage(self, storage)
        self.assertEqual(len(storage.received), 3)
        s1, s2, s3 = list(storage.received)
        i1 = _session_indices(storage.received[s1], 1000)
        i2 = _session_indices(storage.received[s2], 1000)
        i3 = _session_indices(storage.received[s3], 1000)
        self.assertEqual(i1, list(range(0, 9)), f"{i1}")
        self.assertEqual(i2, list(range(8, 15)), f"{i2}")
        self.assertEqual(i3, list(range(14, 21)), f"{i3}")
        # union: every chunk from the first pre-roll to the last END
        self.assertEqual(set(i1) | set(i2) | set(i3), set(range(0, 21)),
                         "chunk lost at a session switch")
        for s in (s1, s2, s3):
            _contiguous_ranges(self, storage.received[s], 1000)
        print("  S13 ok: switches — no chunk lost, per-session contiguity")

    def test_s14_no_boundary_chunk_duplication(self):
        # 14. exact sample accounting: the only cross-session overlap is the
        #     shared boundary chunk (by design); nothing else is duplicated
        plan = {2: [BEGIN], 8: [END, BEGIN], 14: [END, BEGIN], 20: [END]}
        triton = FakeTritonClient()
        storage, gw, _ = _run_streams(
            triton, [("micA", 21, 1000, frozenset())],
            lambda v: plan.get(v - 1000, []),
        )
        _assert_no_empty_in_storage(self, storage)
        s1, s2, s3 = list(storage.received)
        i1 = _session_indices(storage.received[s1], 1000)
        i2 = _session_indices(storage.received[s2], 1000)
        i3 = _session_indices(storage.received[s3], 1000)
        # no chunk twice within one session
        for i in (i1, i2, i3):
            self.assertEqual(len(set(i)), len(i), "chunk duplicated in a session")
        # only the boundaries are shared, once each side
        self.assertEqual(set(i1) & set(i2), {8})
        self.assertEqual(set(i2) & set(i3), {14})
        self.assertEqual(set(i1) & set(i3), set())
        # sample accounting: delivered - shared boundaries == unique samples
        delivered = (
            sum(len(c.audio) for c in storage.received[s1])
            + sum(len(c.audio) for c in storage.received[s2])
            + sum(len(c.audio) for c in storage.received[s3])
        )
        shared = 2 * CHUNK_SAMPLES * 2  # boundaries 8 and 14, two sides each
        unique_samples = (delivered - shared) // 2
        self.assertEqual(unique_samples, len(range(0, 21)) * CHUNK_SAMPLES,
                         "sample accounting mismatch (duplication?)")
        print("  S14 ok: boundaries shared exactly once per side, no other dups")

    def test_s15_timestamps_match_audio_order(self):
        # 15. sample ranges strictly follow the real audio order: within a
        #     session contiguous and increasing; across sessions the
        #     chronological order of the mic stream is preserved
        plan = {3: [BEGIN], 8: [END], 15: [BEGIN], 22: [END], 30: [BEGIN], 38: [END]}
        triton = FakeTritonClient()
        storage, gw, _ = _run_streams(
            triton, [("micA", 39, 1000, frozenset())],
            lambda v: plan.get(v - 1000, []),
        )
        _assert_no_empty_in_storage(self, storage)
        sessions = list(storage.received.values())
        prev_last = -1
        for n, chunks in enumerate(sessions):
            ranges = _contiguous_ranges(self, chunks, 1000)
            first, last = ranges[0][0], ranges[-1][1]
            # chronological order across sessions: each starts where the
            # previous one ended (or later) in the mic sample timeline
            self.assertGreaterEqual(first, prev_last,
                                    f"session {n} overlaps the previous one")
            prev_last = last
            # sequence numbers == arrival order == sample order, from 1
            self.assertEqual([c.sequence for c in chunks], list(range(1, len(chunks) + 1)))
            # the session's first chunk is flagged is_begin (pre-roll head or
            # boundary chunk) — the downstream "start" marker is present
            self.assertEqual(chunks[0].is_begin, True)
            print(f"  S15 session{n+1}: samples [{first}, {last}) seq 1..{len(chunks)}")
        print("  S15 ok: timestamps/samples match the real audio order")


# ---------------------------------------------------------------------------
# S16 — Stage D: empty-chunk guard (2026-11-21 Triton incident, P0)
# ---------------------------------------------------------------------------
class TestScenario16_EmptyChunkGuard(unittest.TestCase):
    def test_s16_empty_chunks_are_suppressed(self):
        # 3 empty MicChunks (indices 4, 5, 9) inside a normal stream:
        #  * no Triton call for an empty chunk (the instance-killer);
        #  * no 0-byte chunk reaches storage;
        #  * the sample timeline stays contiguous (empty chunks carry no
        #    samples, so the next chunk starts exactly where the timeline
        #    left off);
        #  * the session is built from the non-empty chunks only.
        empties = frozenset({4, 5, 9})
        triton = FakeTritonClient()
        storage, gw, per_stream = _run_streams(
            triton, [("micA", 15, 1000, empties)],
            lambda v: {2: [BEGIN], 11: [END]}.get(v - 1000, []),
        )
        events, snapshots = per_stream[0]
        _assert_no_empty_in_storage(self, storage)

        # exactly the 12 non-empty chunks reached Triton
        self.assertEqual(len(triton.calls), 12,
                         f"empty chunks reached Triton: {len(triton.calls)} calls")
        for n_samples, _, _ in triton.calls:
            self.assertEqual(n_samples, CHUNK_SAMPLES, "Triton got a partial chunk")

        # one session; chunk indices 0,1,2,3,6,7,8,10,11 (empties skipped)
        self.assertEqual(len(storage.received), 1)
        sid, chunks = next(iter(storage.received.items()))
        idx = _session_indices(chunks, 1000)
        self.assertEqual(idx, [0, 1, 2, 3, 6, 7, 8, 10, 11], f"{idx}")
        # contiguous sample timeline across the empty holes: 9 non-empty
        # chunks delivered (0,1,2,3,6,7,8,10,11) -> samples [0, 9*2400)
        ranges = _contiguous_ranges(self, chunks, 1000, empties)
        self.assertEqual(ranges[0][0], 0)
        self.assertEqual(ranges[-1][1], 9 * CHUNK_SAMPLES)
        self.assertEqual(chunks[-1].is_end, True)
        self.assertEqual([c.sequence for c in chunks], list(range(1, 10)))

        # the guard counted all three empty chunks (rate-limited logging
        # must not have interfered with the counter)
        self.assertEqual(snapshots[-1].get("micA"), 3,
                         f"empty-chunk counter: {snapshots[-1]}")
        # state freed after the stream ends
        self.assertNotIn("micA", gw._empty_chunk_counts)
        print("  S16 ok: empty chunks suppressed — no Triton call, no 0-byte "
              "write, timeline contiguous")

    def test_s16b_stream_of_only_empty_chunks(self):
        # a broken client that sends ONLY empty chunks: no crash, no
        # sessions, no Triton calls, no storage writes
        triton = FakeTritonClient()
        storage, gw, per_stream = _run_streams(
            triton, [("micB", 10, 5000, frozenset(range(10)))],
            lambda v: [],
        )
        self.assertEqual(len(triton.calls), 0)
        self.assertEqual(storage.received, {})
        self.assertNotIn("micB", gw._empty_chunk_counts)
        print("  S16b ok: all-empty stream — zero Triton calls, zero writes")


# ---------------------------------------------------------------------------
# S17 — Stage 6 (PART 6): per-session diagnostic metrics
# ---------------------------------------------------------------------------
class TestScenario17_SessionMetrics(unittest.TestCase):
    def test_s17_metrics_lines_and_stream_end_close(self):
        # Stage 6: one [SESSION-BEGIN-METRICS] + one [SESSION-END-METRICS]
        # line per session (O(sessions) log volume, never O(chunks)). A
        # session still open when the mic stream ends closes in the log
        # with end_reason=stream_end and all metric state is freed.
        triton = FakeTritonClient()
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            storage, gw, _ = _run_streams(
                triton, [("micA", 10, 1000, frozenset())],
                lambda v: {2: [BEGIN]}.get(v - 1000, []),
            )
        out = buf.getvalue()
        self.assertIn("[SESSION-BEGIN-METRICS]", out)
        self.assertIn("[SESSION-END-METRICS]", out)
        self.assertIn("end_reason=stream_end", out)
        # first session on a fresh stream: cold start, pre-roll = chunks 0,1
        self.assertIn("pre_roll_reason=cold_start", out)
        self.assertIn("pre_roll_actual_ms=300", out)   # 2 x 150 ms
        self.assertIn("pre_roll_requested_ms=5000", out)
        # pre-roll 2 + live chunks 2..9 = 10 delivered chunks
        self.assertIn("chunk_count=10", out)
        # no END mark was ever emitted -> post-roll unknown, not a guess
        self.assertIn("post_roll_actual_ms=-1", out)
        self.assertIn("at_max_speech_estimate=false", out)
        # all per-session state freed after the stream ends
        self.assertEqual(gw._session_metrics, {})
        self.assertEqual(gw._last_session_end_ts, {})
        # the audio itself: one session with chunks 0..9, nothing lost
        sid, chunks = next(iter(storage.received.items()))
        self.assertEqual(_session_indices(chunks, 1000), list(range(10)))
        print("  S17 ok: per-session metric lines, stream_end close, state freed")


if __name__ == "__main__":
    print("Running AUDIO CONTINUITY Stage 7 tests (15 scenarios + S16 + S17)...")
    unittest.main(verbosity=2)
