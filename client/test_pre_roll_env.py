"""
Tests for the VAD pre-roll env config (VAD_PRE_ROLL_SECONDS) and the
per-mic pre-roll buffer in client/client_vad_service.py.

Part A — env config (subprocess per case; the module reads env at import):
    1. VAD_PRE_ROLL_SECONDS=5.0  -> buffer = 5.0 s (80000 samples @16k)
    2. VAD_PRE_ROLL_SECONDS=3.0  -> old value still usable (48000 samples)
    3. no env                    -> default 5 s
    4. invalid values            -> ValueError at startup (no silent fallback)
Part B — PreRollBuffer mechanics at different sample rates:
    buffer size = int(seconds * sample_rate), eviction and pre-roll cap
    scale correctly for 8k/16k/44.1k.
Part C — StreamMic behavior with fake Triton + fake storage:
    5. pre-roll contains up to 5 s of the MIC'S OWN previous audio
    6. buffers of different stores/mics do not mix (isolation)
    7. pre-roll added once per session, no sample duplication across sessions
    8. empty / partially filled buffer: no errors, no silence padding

Run from the repo root:
    PROTOCOL_BUFFERS_PYTHON_IMPLEMENTATION=python .venv/bin/python client/test_pre_roll_env.py
"""

import asyncio
import importlib
import os
import subprocess
import sys
import types
import unittest
from types import SimpleNamespace
from unittest import mock

import numpy as np

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
VENV_PY = f"{REPO}/.venv/bin/python"
sys.path.insert(0, REPO)

CHUNK_SAMPLES = 2400  # 150 ms @ 16 kHz (production chunk size, must not change)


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
# Part A — env config via subprocess (module reads env at import time)
# ---------------------------------------------------------------------------
CHILD = r'''
import sys, types
for mod_name in ("audio_pb2", "audio_pb2_grpc"):
    try:
        __import__(mod_name)
    except Exception:
        mod = types.ModuleType(mod_name)
        for k in ("AudioChunk", "AudioIngestionStub"):
            setattr(mod, k, object)
        sys.modules[mod_name] = mod
import client.client_vad_service as svc
print("RESULT seconds=%s samples=%d" % (svc.VAD_PRE_ROLL_SECONDS, svc.PRE_ROLL_SAMPLES))
'''

CASES = [
    # (name, env, expect_seconds, expect_samples)  # samples @ SAMPLE_RATE=16000
    ("default (no env)", {}, 5.0, 80000),
    ("explicit 5.0", {"VAD_PRE_ROLL_SECONDS": "5.0"}, 5.0, 80000),
    ("rollback 3.0 (old value)", {"VAD_PRE_ROLL_SECONDS": "3.0"}, 3.0, 48000),
    ("other 7.5", {"VAD_PRE_ROLL_SECONDS": "7.5"}, 7.5, 120000),
]

BAD_CASES = [
    ("bad: not a number", {"VAD_PRE_ROLL_SECONDS": "abc"}),
    ("bad: zero", {"VAD_PRE_ROLL_SECONDS": "0"}),
    ("bad: negative", {"VAD_PRE_ROLL_SECONDS": "-2.5"}),
    ("bad: nan", {"VAD_PRE_ROLL_SECONDS": "nan"}),
    ("bad: inf", {"VAD_PRE_ROLL_SECONDS": "inf"}),
]


def _run_child(env_overrides):
    base_env = {k: v for k, v in os.environ.items() if not k.startswith("VAD_")}
    base_env["PROTOCOL_BUFFERS_PYTHON_IMPLEMENTATION"] = "python"
    base_env["PYTHONPATH"] = REPO
    env = dict(base_env, **env_overrides)
    return subprocess.run(
        [VENV_PY, "-c", CHILD],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=REPO,
    )


def test_a1_default_is_5_seconds():
    name, env, seconds, samples = CASES[0]
    r = _run_child(env)
    assert r.returncode == 0, f"{name}: {r.stderr[-500:]}"
    assert f"RESULT seconds={seconds} samples={samples}" in r.stdout, r.stdout
    assert f"VAD pre-roll: {seconds} seconds" in r.stdout, r.stdout
    assert f"VAD pre-roll samples: {samples}" in r.stdout, r.stdout
    print(f"  A1 ok: {name} -> {seconds}s / {samples} samples")


def test_a2_explicit_5():
    name, env, seconds, samples = CASES[1]
    r = _run_child(env)
    assert r.returncode == 0, f"{name}: {r.stderr[-500:]}"
    assert f"RESULT seconds={seconds} samples={samples}" in r.stdout, r.stdout
    print(f"  A2 ok: {name}")


def test_a3_rollback_3s_still_works():
    name, env, seconds, samples = CASES[2]
    r = _run_child(env)
    assert r.returncode == 0, f"{name}: {r.stderr[-500:]}"
    assert f"RESULT seconds={seconds} samples={samples}" in r.stdout, r.stdout
    assert f"VAD pre-roll samples: {samples}" in r.stdout, r.stdout
    print(f"  A3 ok: {name} -> {samples} samples")


def test_a4_other_value_7_5():
    name, env, seconds, samples = CASES[3]
    r = _run_child(env)
    assert r.returncode == 0, f"{name}: {r.stderr[-500:]}"
    assert f"RESULT seconds={seconds} samples={samples}" in r.stdout, r.stdout
    print(f"  A4 ok: {name} -> {samples} samples")


def test_a5_invalid_values_raise_at_startup():
    for name, env in BAD_CASES:
        r = _run_child(env)
        assert r.returncode != 0, f"{name}: expected startup failure, got rc=0\n{r.stdout}"
        assert "VAD_PRE_ROLL_SECONDS" in r.stderr, f"{name}: {r.stderr[-300:]}"
        assert "Traceback" in r.stderr, f"{name}: expected exception, got: {r.stderr[-300:]}"
    print(f"  A5 ok: {len(BAD_CASES)} invalid values -> startup ValueError")


# ---------------------------------------------------------------------------
# Part B — PreRollBuffer scales with sample rate (size = int(sec * rate))
# ---------------------------------------------------------------------------
def test_b_buffer_size_at_different_sample_rates():
    seconds = 5.0
    for rate in (8000, 16000, 44100):
        max_samples = int(seconds * rate)
        buf = svc.PreRollBuffer(max_samples)
        # feed 8 seconds of 1-sec chunks
        for i in range(8):
            chunk = np.zeros(rate, dtype=np.int16).tobytes()
            buf.add_chunk(i * rate, chunk)
        # buffer capped at max_samples
        assert buf.total_samples <= max_samples, (rate, buf.total_samples)
        assert buf.total_samples > max_samples - rate, (rate, buf.total_samples)
        # pre-roll request at t=8s: at most `seconds` of audio, no error
        preroll = buf.get_preroll(8 * rate, last_used_sample_end=None)
        got = sum(len(a) // 2 for _, a in preroll)
        assert got <= max_samples, (rate, got)
        assert got >= max_samples - rate, (rate, got)
    print("  B ok: buffer size = int(seconds * rate) for 8k/16k/44.1k")


# ---------------------------------------------------------------------------
# Part C — StreamMic with fake Triton + fake storage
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
    """decide(audio_value) -> [mark_type, ...]; audio carries the (mic, chunk) id."""

    def __init__(self):
        self.decide = None

    def infer(self, model, infer_inputs, outputs=None, **kw):
        arr = np.asarray(infer_inputs[0]._np, dtype=np.int16).reshape(-1)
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


async def _mic_chunks(mic_id, n_chunks, base_value):
    # async generator: gRPC client streams provide an async iterator to StreamMic
    for i in range(n_chunks):
        audio = np.full(CHUNK_SAMPLES, base_value + i, dtype=np.int16).tobytes()
        yield SimpleNamespace(session_id=mic_id, audio=audio, sample_rate=svc.SAMPLE_RATE)


def _chunk_index(chunk, base_value):
    return int(np.frombuffer(chunk.audio, dtype=np.int16)[0]) - base_value


def _patched_gateway_context(fake_triton):
    # both patches must stay active while StreamMic runs:
    # InferenceServerClient at gateway construction, InferInput in _run_vad
    return (
        mock.patch.object(svc.grpcclient, "InferenceServerClient", lambda url: fake_triton),
        mock.patch.object(svc.grpcclient, "InferInput", _RecordingInferInput),
    )


class TestStreamMicPreRoll(unittest.TestCase):
    def _run_two_mics(self, n_a, n_b, plan_a, plan_b):
        """Run mics A (values 1000+i) and B (values 2000+i) concurrently."""
        storage = FakeStorage()
        triton = FakeTritonClient()

        def decide(value):
            if value < 1500:
                return plan_a.get(value - 1000, [])
            return plan_b.get(value - 2000, [])

        triton.decide = decide
        patch_client, patch_input = _patched_gateway_context(triton)

        with patch_client, patch_input:
            gw = svc.VADGateway(storage)

            async def drive():
                # StreamMic is an async generator: consume both streams concurrently
                async def consume(gen):
                    events = []
                    async for ev in gen:
                        events.append(ev)
                    return events

                await asyncio.gather(
                    consume(gw.StreamMic(_mic_chunks("micA", n_a, 1000), None)),
                    consume(gw.StreamMic(_mic_chunks("micB", n_b, 2000), None)),
                )

            asyncio.run(drive())
        return storage

    def test_c1_preroll_is_own_mic_only_and_5s_max(self):
        # A (50 chunks): begin at 40, end at 46, begin again at 48.
        # B (44 chunks): begin at 40.
        # 5 s buffer = 80000 samples = 33 full chunks (2400 each); at begin the
        # buffer holds chunks 8..40, so pre-roll = 8..39 (32 chunks = 4.8 s,
        # the "up to 5 s" cap with chunk granularity).
        storage = self._run_two_mics(50, 44, {40: [1], 46: [2], 48: [1]}, {40: [1]})

        a_sessions = [sid for sid in storage.received if "-micA-" in sid]
        b_sessions = [sid for sid in storage.received if "-micB-" in sid]
        self.assertEqual(len(a_sessions), 2, f"A sessions: {storage.received.keys()}")
        self.assertEqual(len(b_sessions), 1)

        a1 = storage.received[a_sessions[0]]
        a2 = storage.received[a_sessions[1]]
        b1 = storage.received[b_sessions[0]]

        # --- A session 1: preroll = A8..A39 (<= 5 s of OWN audio), then A40..A46 ---
        idx_a1 = [_chunk_index(c, 1000) for c in a1]
        self.assertEqual(idx_a1, list(range(8, 47)), f"A1 chunk indices: {idx_a1}")
        preroll_samples = sum(len(c.audio) // 2 for c in a1[:32])
        self.assertEqual(preroll_samples, 32 * CHUNK_SAMPLES)
        self.assertLessEqual(preroll_samples, svc.PRE_ROLL_SAMPLES)  # not more than 5 s
        self.assertGreaterEqual(preroll_samples, svc.PRE_ROLL_SAMPLES - 2 * CHUNK_SAMPLES)
        # no B audio in A session
        for c in a1:
            self.assertGreater(int(np.frombuffer(c.audio, dtype=np.int16)[0]), 999)
            self.assertLess(int(np.frombuffer(c.audio, dtype=np.int16)[0]), 1500)

        # --- A session 2: preroll = A47 only (gap after end at 46), then A48..A49 ---
        idx_a2 = [_chunk_index(c, 1000) for c in a2]
        self.assertEqual(idx_a2, [47, 48, 49], f"A2 chunk indices: {idx_a2}")

        # --- B session 1: preroll = B8..B39 (own audio only), then B40..B43 ---
        idx_b1 = [_chunk_index(c, 2000) for c in b1]
        self.assertEqual(idx_b1, list(range(8, 44)), f"B1 chunk indices: {idx_b1}")
        for c in b1:
            self.assertGreaterEqual(int(np.frombuffer(c.audio, dtype=np.int16)[0]), 2000)
            self.assertLess(int(np.frombuffer(c.audio, dtype=np.int16)[0]), 2044)

        # --- no sample duplication across A sessions ---
        used_a = set(idx_a1) | set(idx_a2)
        self.assertEqual(len(used_a), len(idx_a1) + len(idx_a2), "A: duplicated chunks")
        print("  C1 ok: <=5 s own-mic preroll, store isolation, no duplication")

    def test_c2_begin_on_first_chunk_empty_buffer(self):
        storage = self._run_two_mics(3, 1, {0: [1]}, {})
        a_sessions = [sid for sid in storage.received if "-micA-" in sid]
        self.assertEqual(len(a_sessions), 1)
        chunks = storage.received[a_sessions[0]]
        # no END planned: the open session keeps recording chunks 0..2,
        # but the FIRST chunk must be the begin chunk itself (index 0):
        # no pre-roll from an empty buffer, no padding, no error.
        self.assertEqual([_chunk_index(c, 1000) for c in chunks], [0, 1, 2])
        self.assertTrue(chunks[0].is_begin)
        print("  C2 ok: empty buffer -> 0 preroll chunks, no errors, no padding")

    def test_c3_partial_buffer_no_padding(self):
        # 26 chunks (4.0 s) accumulated, begin at chunk 26:
        # preroll = exactly the 26 real chunks (62400 samples), not padded to 5 s
        storage = self._run_two_mics(27, 1, {26: [1]}, {})
        a_sessions = [sid for sid in storage.received if "-micA-" in sid]
        chunks = storage.received[a_sessions[0]]
        preroll_samples = sum(len(c.audio) // 2 for c in chunks[:-1])
        self.assertEqual(len(chunks), 27)  # 26 preroll + 1 begin chunk
        self.assertEqual(preroll_samples, 26 * CHUNK_SAMPLES)
        self.assertLess(preroll_samples, svc.PRE_ROLL_SAMPLES)
        print("  C3 ok: partial buffer -> only real audio, no silence padding")

    def test_c4_preroll_added_once_per_session(self):
        # begin at chunk 5, end at 9, begin again at 15:
        # session2 preroll must not re-send session1's preroll (chunks 0-4)
        storage = self._run_two_mics(20, 1, {5: [1], 9: [2], 15: [1]}, {})
        # insertion order == creation order (do NOT sort: session ids carry uuids)
        a_sessions = [sid for sid in storage.received if "-micA-" in sid]
        s1 = [_chunk_index(c, 1000) for c in storage.received[a_sessions[0]]]
        s2 = [_chunk_index(c, 1000) for c in storage.received[a_sessions[1]]]
        self.assertEqual(s1, list(range(0, 10)), f"s1: {s1}")  # preroll 0-4 + 5-9
        self.assertEqual(s2[0], 10, f"s2 first chunk: {s2}")  # gap 10-14 -> 10..14
        self.assertFalse(set(range(0, 5)) & set(s2), "session1 preroll re-sent in session2")
        print("  C4 ok: pre-roll sent once per session, no re-send on next session")


if __name__ == "__main__":
    test_a1_default_is_5_seconds()
    test_a2_explicit_5()
    test_a3_rollback_3s_still_works()
    test_a4_other_value_7_5()
    test_a5_invalid_values_raise_at_startup()
    test_b_buffer_size_at_different_sample_rates()
    unittest.main(verbosity=2, argv=[sys.argv[0]])
