"""
P0-1 regression tests: ordered VAD mark handling in
client/client_vad_service.py.

The old code collapsed the marks of one Triton response into two booleans
(is_begin/is_end) and lost their order and offset_ms. In the combined
[END, BEGIN] response (the most common shape — ~60% of all BEGINs in the
11-20/11-21 audit) the gate

    if is_begin and base_session_id not in self.active_sessions:

still saw the OLD session as open (it is only closed at the END of the
chunk handling), so the new session was never created: the old session was
closed and ALL audio after the transition was silently dropped until the
next BEGIN — the customer's next speech (and purchase) was lost.

These tests pin the new semantics (fake Triton + fake storage only, no
real S3/Kafka/VAD):

  * marks are applied one by one, in response order;
  * END closes the current session exactly once; its final chunk carries
    is_end=True;
  * BEGIN creates the new session even right after an END in the same
    response (the P0-1 case);
  * the boundary chunk of an [END, BEGIN] transition is delivered to BOTH
    the closing session (is_end=True) and the new session
    (is_begin=True); every other chunk is delivered to exactly one
    session and no chunk is delivered twice to the same session
    (audio preservation: no loss, no duplication, correct binding,
    contiguous sequence numbers, pre-roll NOT re-attached);
  * a redundant [BEGIN, BEGIN] / [END, END] must not create extra
    sessions or extra sends; an END without an open session is ignored;
  * the handler never crashes on any combination.

Run from the repo root:
    PROTOCOL_BUFFERS_PYTHON_IMPLEMENTATION=python .venv/bin/python client/test_vad_marks.py
"""

import asyncio
import importlib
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

CHUNK_SAMPLES = 2400  # 150 ms @ 16 kHz (production chunk size, must not change)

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
# Fakes: Triton (mark plan) + storage (records what the client "sent")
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


def _chunk_index(chunk, base_value=1000):
    # every sample of chunk i carries value base_value+i, so the first
    # sample identifies the chunk (also for trimmed pre-roll slices)
    return int(np.frombuffer(chunk.audio, dtype=np.int16)[0]) - base_value


def _patched_gateway_context(fake_triton):
    # both patches must stay active while StreamMic runs:
    # InferenceServerClient at gateway construction, InferInput in _run_vad
    return (
        mock.patch.object(svc.grpcclient, "InferenceServerClient", lambda url: fake_triton),
        mock.patch.object(svc.grpcclient, "InferInput", _RecordingInferInput),
    )


def _run_mic(n_chunks, plan, mic_id="micA", base_value=1000):
    """Run one mic through the real VADGateway.

    plan: dict chunk_index -> [mark_type, ...] (marks of ONE response,
    in the order Triton emits them).

    Returns (storage, events, gateway).
    """
    storage = FakeStorage()
    triton = FakeTritonClient()
    triton.decide = lambda value: plan.get(value - base_value, [])

    patch_client, patch_input = _patched_gateway_context(triton)
    with patch_client, patch_input:
        gw = svc.VADGateway(storage)

        async def drive():
            events = []
            async for ev in gw.StreamMic(_mic_chunks(mic_id, n_chunks, base_value), None):
                events.append(ev)
            return events

        events = asyncio.run(drive())
    return storage, events, gw


SESSION_ID_RE = re.compile(
    r"^\d{8}-\d{6}-micA-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
)


# ---------------------------------------------------------------------------
# The P0-1 case: [END, BEGIN] in one response — audio preservation proof
# ---------------------------------------------------------------------------
class TestEndBeginTransition(unittest.TestCase):
    def test_combined_end_begin_creates_new_session_and_keeps_audio(self):
        # S1: BEGIN@0 .. END@10; S2: BEGIN@10 .. END@20 with the transition
        # [END, BEGIN] arriving in ONE response (chunk 10).
        storage, events, gw = _run_mic(21, {0: [BEGIN], 10: [END, BEGIN], 20: [END]})

        # exactly two sessions — no uncontrolled session creation
        sessions = list(storage.received)
        self.assertEqual(len(sessions), 2, f"sessions: {sessions}")
        s1, s2 = sessions  # insertion order: S1 first

        idx1 = [_chunk_index(c) for c in storage.received[s1]]
        idx2 = [_chunk_index(c) for c in storage.received[s2]]

        # --- chunk→session binding ---
        # old session: 0..10 (boundary chunk included, as its final chunk)
        # new session: 10..20 (boundary chunk included, as its first chunk)
        self.assertEqual(idx1, list(range(0, 11)), f"S1: {idx1}")
        self.assertEqual(idx2, list(range(10, 21)), f"S2: {idx2}")

        # --- no loss: union covers every mic chunk ---
        self.assertEqual(set(idx1) | set(idx2), set(range(21)))
        # --- no duplication: only the boundary chunk is shared, and each
        # session contains it exactly once ---
        self.assertEqual(set(idx1) & set(idx2), {10})
        self.assertEqual(len(set(idx1)), len(idx1), "S1: duplicated chunk")
        self.assertEqual(len(set(idx2)), len(idx2), "S2: duplicated chunk")

        # --- flags ---
        flags1 = {i: (c.is_begin, c.is_end) for i, c in zip(idx1, storage.received[s1])}
        flags2 = {i: (c.is_begin, c.is_end) for i, c in zip(idx2, storage.received[s2])}
        self.assertEqual(flags1[0], (True, False), "S1 begin chunk")
        self.assertEqual(flags1[10], (False, True), "S1 final chunk = boundary")
        self.assertEqual(flags2[10], (True, False), "S2 first chunk = boundary")
        self.assertEqual(flags2[20], (False, True), "S2 final chunk")
        for i, (b, e) in flags1.items():
            if i not in (0, 10):
                self.assertEqual((b, e), (False, False), f"S1 chunk {i} flags")
        for i, (b, e) in flags2.items():
            if i not in (10, 20):
                self.assertEqual((b, e), (False, False), f"S2 chunk {i} flags")

        # --- sequence numbers: contiguous from 1 in each session ---
        self.assertEqual([c.sequence for c in storage.received[s1]], list(range(1, 12)))
        self.assertEqual([c.sequence for c in storage.received[s2]], list(range(1, 12)))

        # --- pre-roll NOT re-attached: S2 starts with the boundary chunk
        # itself (its pre-roll is empty: last_used_sample_end was advanced
        # to the end of chunk 10 by the END of the same response) ---
        self.assertEqual(idx2[0], 10)

        # --- ids / timestamps / encoding ---
        for sid in sessions:
            self.assertRegex(sid, SESSION_ID_RE, f"bad session id: {sid}")
        for sid in sessions:
            for c in storage.received[sid]:
                self.assertEqual(c.timestamp_ms, 0)
                self.assertEqual(c.sample_rate, svc.SAMPLE_RATE)
                self.assertEqual(c.encoding, "pcm_s16le")

        # --- events: 21 chunks + 1 extra (the transition yields two) ---
        self.assertEqual(len(events), 22, f"got {len(events)} events")
        boundary = [(ev.session_id, ev.is_begin, ev.is_end) for ev in events if ev.is_begin or ev.is_end]
        self.assertEqual(boundary, [
            (s1, True, False),   # chunk 0: S1 begin
            (s1, False, True),   # chunk 10: S1 END — first in the pair
            (s2, True, False),   # chunk 10: S2 BEGIN — second in the pair
            (s2, False, True),   # chunk 20: S2 end
        ])

        # --- state clean after the final END ---
        self.assertNotIn("micA", gw.active_sessions)
        self.assertNotIn("micA", gw.triton_seq_map)
        for sid in sessions:
            self.assertNotIn(sid, gw.recording)
            self.assertNotIn(sid, gw.seq_map)
        print("  T1 ok: [END, BEGIN] -> new session created, no loss, no dup, seqs ok")

    def test_no_audio_after_transition_is_dropped(self):
        # The old code dropped EVERY chunk after an [END, BEGIN] response
        # until the next BEGIN. Here the second customer speaks for 20 more
        # chunks with no further marks — all of them must reach S2.
        storage, events, gw = _run_mic(
            41, {0: [BEGIN], 10: [END, BEGIN], 30: [END]}
        )
        self.assertEqual(len(storage.received), 2)
        s1, s2 = list(storage.received)
        idx2 = [_chunk_index(c) for c in storage.received[s2]]
        self.assertEqual(idx2, list(range(10, 31)), f"S2: {idx2}")
        self.assertNotIn("micA", gw.active_sessions)
        print("  T2 ok: all 21 post-transition chunks reached the new session")


# ---------------------------------------------------------------------------
# Single-mark and multi-mark combinations (no crash / no extra sessions /
# no duplicate sends)
# ---------------------------------------------------------------------------
class TestMarkCombinations(unittest.TestCase):
    def test_lone_begin_and_end(self):
        storage, events, gw = _run_mic(11, {0: [BEGIN], 10: [END]})
        self.assertEqual(len(storage.received), 1)
        sid, chunks = next(iter(storage.received.items()))
        self.assertEqual([_chunk_index(c) for c in chunks], list(range(11)))
        self.assertEqual((chunks[0].is_begin, chunks[0].is_end), (True, False))
        self.assertEqual((chunks[-1].is_begin, chunks[-1].is_end), (False, True))
        self.assertEqual([c.sequence for c in chunks], list(range(1, 12)))
        self.assertEqual(len(events), 11)
        self.assertNotIn("micA", gw.active_sessions)
        print("  C1 ok: [BEGIN] ... [END] -> one clean session")

    def test_lone_end(self):
        storage, events, gw = _run_mic(10, {0: [BEGIN], 5: [END]})
        sid, chunks = next(iter(storage.received.items()))
        self.assertEqual([_chunk_index(c) for c in chunks], list(range(6)))
        self.assertEqual((chunks[-1].is_begin, chunks[-1].is_end), (False, True))
        # chunks 6..9: no open session -> dropped, "None" events, no crash
        self.assertEqual(len([ev for ev in events if ev.session_id == "None"]), 4)
        self.assertNotIn("micA", gw.active_sessions)
        print("  C2 ok: [END] closes once, later chunks dropped with 'None' events")

    def test_begin_end_in_one_response(self):
        # a whole utterance inside one 150 ms window
        storage, events, gw = _run_mic(10, {5: [BEGIN, END]})
        self.assertEqual(len(storage.received), 1, "one session, not two")
        sid, chunks = next(iter(storage.received.items()))
        idx = [_chunk_index(c) for c in chunks]
        # chunks 0..4 are attached as pre-roll (no previous session excludes
        # them), chunk 5 is the begin+end boundary chunk
        self.assertEqual(idx, list(range(6)), f"idx: {idx}")
        self.assertEqual((chunks[-1].is_begin, chunks[-1].is_end), (True, True))
        self.assertEqual(chunks[-1].sequence, 6)
        self.assertEqual(len(set(idx)), len(idx), "duplicated chunk")
        self.assertNotIn("micA", gw.active_sessions)
        print("  C3 ok: [BEGIN, END] -> one session, boundary chunk carries both flags")

    def test_end_begin_end(self):
        storage, events, gw = _run_mic(10, {0: [BEGIN], 5: [END, BEGIN, END]})
        self.assertEqual(len(storage.received), 2, f"sessions: {list(storage.received)}")
        s1, s2 = list(storage.received)
        idx1 = [_chunk_index(c) for c in storage.received[s1]]
        idx2 = [_chunk_index(c) for c in storage.received[s2]]
        self.assertEqual(idx1, list(range(6)), f"S1: {idx1}")
        self.assertEqual(idx2, [5], f"S2: {idx2}")
        self.assertEqual((storage.received[s1][-1].is_begin, storage.received[s1][-1].is_end), (False, True))
        self.assertEqual((storage.received[s2][0].is_begin, storage.received[s2][0].is_end), (True, True))
        self.assertNotIn("micA", gw.active_sessions)
        print("  C4 ok: [END, BEGIN, END] -> two sessions, second closed in the same response")

    def test_begin_begin_dedup(self):
        storage, events, gw = _run_mic(10, {0: [BEGIN, BEGIN], 5: [END]})
        self.assertEqual(len(storage.received), 1, "no duplicate session")
        sid, chunks = next(iter(storage.received.items()))
        idx = [_chunk_index(c) for c in chunks]
        self.assertEqual(idx, list(range(6)))
        self.assertEqual(sum(1 for i in idx if i == 0), 1, "first chunk sent twice")
        self.assertNotIn("micA", gw.active_sessions)
        print("  C5 ok: [BEGIN, BEGIN] -> one session, no duplicate send")

    def test_end_end_dedup(self):
        storage, events, gw = _run_mic(10, {0: [BEGIN], 5: [END, END]})
        self.assertEqual(len(storage.received), 1)
        sid, chunks = next(iter(storage.received.items()))
        idx = [_chunk_index(c) for c in chunks]
        self.assertEqual(idx, list(range(6)))
        self.assertEqual(sum(1 for i in idx if i == 5), 1, "final chunk sent twice")
        self.assertEqual((chunks[-1].is_begin, chunks[-1].is_end), (False, True))
        self.assertNotIn("micA", gw.active_sessions)
        print("  C6 ok: [END, END] -> closed once, no duplicate send")

    def test_end_without_open_session_ignored(self):
        # e.g. after a reconnect: a stale END must not crash or create state
        storage, events, gw = _run_mic(8, {0: [END], 2: [BEGIN], 6: [END]})
        self.assertEqual(len(storage.received), 1)
        sid, chunks = next(iter(storage.received.items()))
        idx = [_chunk_index(c) for c in chunks]
        # chunk 0 (before the BEGIN) is attached as pre-roll — no loss
        self.assertEqual(idx, list(range(7)), f"idx: {idx}")
        self.assertEqual((chunks[-1].is_begin, chunks[-1].is_end), (False, True))
        # chunks 0 (stale END), 1 (no marks) and 7 (after the close)
        # -> "None" events
        self.assertEqual(len([ev for ev in events if ev.session_id == "None"]), 3)
        self.assertNotIn("micA", gw.active_sessions)
        print("  C7 ok: END without a session is ignored; audio before BEGIN kept as pre-roll")


# ---------------------------------------------------------------------------
# Multi-segment simulations (mandatory post-fix checks)
# ---------------------------------------------------------------------------
class TestMultiSegmentSimulation(unittest.TestCase):
    def test_sim1_begin_audio_end(self):
        storage, events, gw = _run_mic(21, {0: [BEGIN], 20: [END]})
        self.assertEqual(len(storage.received), 1)
        sid, chunks = next(iter(storage.received.items()))
        self.assertEqual([_chunk_index(c) for c in chunks], list(range(21)))
        self.assertEqual([c.sequence for c in chunks], list(range(1, 22)))
        self.assertEqual((chunks[0].is_begin, chunks[-1].is_end), (True, True))
        self.assertNotIn("micA", gw.active_sessions)
        print("  S1 ok: BEGIN -> AUDIO -> END")

    def test_sim2_end_begin_audio_end(self):
        # leading stale END (ignored), then a normal session
        storage, events, gw = _run_mic(21, {0: [END], 1: [BEGIN], 20: [END]})
        self.assertEqual(len(storage.received), 1)
        sid, chunks = next(iter(storage.received.items()))
        # chunk 0 becomes pre-roll of the session started at chunk 1
        self.assertEqual([_chunk_index(c) for c in chunks], list(range(21)))
        self.assertEqual((chunks[0].is_begin, chunks[-1].is_end), (True, True))
        self.assertEqual(len([ev for ev in events if ev.session_id == "None"]), 1)
        self.assertNotIn("micA", gw.active_sessions)
        print("  S2 ok: END -> BEGIN -> AUDIO -> END (stale END ignored)")

    def test_sim3_end_begin_audio_end_begin_audio_end(self):
        # two full customer missions on one mic; the transition between them
        # arrives as the combined [END, BEGIN] response (the P0-1 case) and
        # the stream starts with a stale END.
        storage, events, gw = _run_mic(41, {0: [END], 1: [BEGIN], 20: [END, BEGIN], 40: [END]})
        self.assertEqual(len(storage.received), 2, f"sessions: {list(storage.received)}")
        s1, s2 = list(storage.received)
        idx1 = [_chunk_index(c) for c in storage.received[s1]]
        idx2 = [_chunk_index(c) for c in storage.received[s2]]

        # S1: pre-roll(0) + 1..20; S2: 20..40 (boundary shared)
        self.assertEqual(idx1, list(range(0, 21)), f"S1: {idx1}")
        self.assertEqual(idx2, list(range(20, 41)), f"S2: {idx2}")

        # no loss / no duplication
        self.assertEqual(set(idx1) | set(idx2), set(range(41)))
        self.assertEqual(set(idx1) & set(idx2), {20})
        self.assertEqual(len(set(idx1)), len(idx1))
        self.assertEqual(len(set(idx2)), len(idx2))

        # the second customer's speech (21..39) is fully present in S2 —
        # the old code dropped all of it
        self.assertTrue(all(i in idx2 for i in range(21, 40)),
                        "post-transition audio lost in S2")

        # sequences contiguous; pre-roll not re-attached (S2 starts at 20)
        self.assertEqual([c.sequence for c in storage.received[s1]], list(range(1, 22)))
        self.assertEqual([c.sequence for c in storage.received[s2]], list(range(1, 22)))
        self.assertEqual(idx2[0], 20)

        # flags
        f1 = {i: (c.is_begin, c.is_end) for i, c in zip(idx1, storage.received[s1])}
        f2 = {i: (c.is_begin, c.is_end) for i, c in zip(idx2, storage.received[s2])}
        self.assertEqual(f1[20], (False, True))
        self.assertEqual(f2[20], (True, False))
        self.assertEqual(f2[40], (False, True))

        self.assertNotIn("micA", gw.active_sessions)
        print("  S3 ok: END -> BEGIN -> AUDIO -> [END,BEGIN] -> AUDIO -> END, both missions kept")


if __name__ == "__main__":
    print("Running P0-1 VAD mark tests...")
    unittest.main(verbosity=2)
