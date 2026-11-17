"""
nemotron_diarization — Triton python-backend model for
NVIDIA Nemotron 3 Diarization (streaming Sortformer, max 8 speakers).

Stateful speaker diarization of logical "day streams":

    session_id = "YYYY-MM-DD_STORE_ID"   (e.g. "2026-11-16_123")

The model runs in its official streaming mode (HuggingFace transformers):
each step advances an Arrival-Order Speaker Cache (AOSC) + FIFO of encoder
frames, so speaker identities survive gaps between VAD sessions of one day.
Gaps between chunks of a day stream are zero-padded by this model, which
keeps the model timeline equal to the day timeline.

Inputs (max_batch_size = 1; the gRPC client sends rank-2 tensors with
batch = 1, e.g. pcm as (1, n_samples); all config dims are [-1]):
  pcm          INT16[-1]   mono 16 kHz audio chunk of the day stream
  sample_rate  INT64[-1]   must be 16000
  session_id   STRING[-1]  day-stream id
  mode         STRING[-1]  "streaming" (default) or "offline"
  is_first     BOOL[-1]    first chunk of the day stream
  is_last      BOOL[-1]    last chunk: tail is scored, session closed + freed
  t_start      FP32[-1]    absolute time in seconds of the FIRST sample of
                           `pcm` within the day stream (gaps zero-padded)

Outputs:
  segments     STRING[-1]  JSON list of the cumulative segments:
                           [{"speaker": int, "start": sec, "end": sec,
                             "confidence": 0..1}]
                           NOTE: "confidence" is derived (mean per-frame
                           sigmoid probability of that speaker over the
                           segment); the model itself emits per-frame logits.
  stream_state STRING[-1]  JSON: status, timeline, speakers, cache sizes
  error        STRING[-1]  "" on success, otherwise the error message

Offline mode ("offline"): the whole clip is scored in one call (the model
chunks it internally, 30.4 s buffer); no session state is created or kept.
"""

import json
import logging
import threading
import time
import traceback

import numpy as np
import torch
import triton_python_backend_utils as pb_utils

logging.basicConfig(level=logging.INFO)

SAMPLE_RATE = 16000
FRAME_SEC = 0.01          # one mel frame = 10 ms


class DaySession:
    """One logical day stream (store day). All fields guarded by `lock`."""

    __slots__ = (
        "lock", "pending", "pstart", "t_cursor", "frame_t", "speaker_cache",
        "logits_parts", "segments", "num_chunks", "gap_seconds", "closed",
        "created",
    )

    def __init__(self):
        self.lock = threading.Lock()
        self.pending = np.zeros(0, dtype=np.int16)  # samples [pstart, t_cursor)
        self.pstart = 0.0        # day-stream time (s) of pending[0]
        self.t_cursor = 0.0      # day-stream time (s) of the next sample
        self.frame_t = 0.0       # day-stream time (s) of the next scored frame
        self.speaker_cache = None
        # Per-step streaming logits (CPU tensors), concatenated for
        # extract_speaker_dict — the official model-card usage: for a
        # streaming session the processor scores the CONCATENATED logits of
        # all chunks (one call, no per-step attention mask).
        self.logits_parts = []
        self.segments = []       # (start, end, speaker, confidence)
        self.num_chunks = 0
        self.gap_seconds = 0.0
        self.closed = False
        self.created = time.time()


class TritonPythonModel:
    @staticmethod
    def _param_value(v):
        """Unwrap a ParamValue from the model config JSON."""
        if isinstance(v, dict):
            for key in ("string_value", "int64_value", "bool_value"):
                if key in v:
                    return v[key]
        return v

    def initialize(self, args):
        # Triton python backend: config arrives as args['model_config'] JSON;
        # the config.pbtxt `parameters` live under its "parameters" key.
        cfg = json.loads(args["model_config"])
        raw = cfg.get("parameters", {}) or {}
        params = {k: self._param_value(v) for k, v in raw.items()}
        self.model_dir = params.get(
            "model_dir", "/mnt/models/nemotron_diarization/model_files")
        self.streaming_mode = params.get("streaming_mode", "low_latency")
        self.max_gap_sec = float(params.get("max_gap_sec", 3600))
        self.max_sessions = int(params.get("max_sessions", 256))
        self.threshold = float(params.get("threshold", 0.5))

        from transformers import (
            AutoModelForAudioFrameClassification,
            AutoProcessor,
        )
        t0 = time.time()
        self.processor = AutoProcessor.from_pretrained(self.model_dir)
        self.processor.set_streaming_mode(self.streaming_mode)
        self.model = AutoModelForAudioFrameClassification.from_pretrained(
            self.model_dir, dtype=torch.float32)
        self.model.eval()
        # The stub runs as a KIND_CPU instance (production pattern for this
        # Triton build); the model code itself pins the GPU — GPU0 per the
        # deployment requirement. torch still does the real GPU inference.
        self.device = torch.device("cuda:0" if torch.cuda.is_available()
                                   else "cpu")
        self.model.to(self.device)

        self.infer_lock = threading.Lock()   # one GPU instance: serialize forwards
        self.sessions = {}
        self.sessions_lock = threading.Lock()

        # Streaming geometry (encoder-frame bookkeeping of the processor).
        self.first_chunk_samples = self.processor.num_samples_first_audio_chunk
        self.step_chunk_samples = self.processor.num_samples_per_audio_chunk
        self.step_frames = self.processor.num_mel_frames_per_step  # mel frames/step

        n_params = sum(p.numel() for p in self.model.parameters())
        logging.info(
            f"nemotron_diarization initialized: params={n_params / 1e6:.1f}M "
            f"load_time={time.time() - t0:.2f}s device={self.device} "
            f"streaming_mode={self.streaming_mode} "
            f"latency={self.processor.streaming_latency_ms}ms "
            f"first_chunk={self.first_chunk_samples} samples "
            f"step_chunk={self.step_chunk_samples} samples "
            f"step_frames={self.step_frames} mel frames "
            f"max_sessions={self.max_sessions} max_gap={self.max_gap_sec}s")

    def finalize(self):
        try:
            n_open = sum(1 for s in self.sessions.values() if not s.closed)
            self.sessions.clear()
            del self.model
            if torch.cuda.is_available():
                torch.cuda.empty_cache()
            logging.info(
                f"nemotron_diarization finalized (open sessions dropped: {n_open})")
        except Exception:
            logging.error(
                "nemotron_diarization finalize: " + traceback.format_exc())

    # ------------------------------------------------------------------ utils

    @staticmethod
    def _input(request, name):
        """Read one input as a numpy array (this Triton build's API:
        get_input_tensor_by_name(...).as_numpy(); STRING tensors arrive as
        object arrays of bytes). Returns None when the input is absent."""
        t = pb_utils.get_input_tensor_by_name(request, name)
        if t is None:
            return None
        return t.as_numpy()

    @staticmethod
    def _str_field(arr, default):
        """First element of a STRING tensor (bytes -> str)."""
        if arr is None or not np.asarray(arr).size:
            return default
        v = np.asarray(arr, dtype=object).reshape(-1)[0]
        if isinstance(v, (bytes, bytearray)):
            return v.decode("utf-8", "replace")
        return str(v)

    @staticmethod
    def _bool_field(arr, default):
        if arr is None or not np.asarray(arr).size:
            return default
        return bool(np.asarray(arr).reshape(-1)[0])

    @staticmethod
    def _response(segments_json, state_json, error):
        return pb_utils.InferenceResponse(output_tensors=[
            pb_utils.Tensor("segments", np.array([segments_json], dtype=np.object_)),
            pb_utils.Tensor("stream_state", np.array([state_json], dtype=np.object_)),
            pb_utils.Tensor("error", np.array([error], dtype=np.object_)),
        ])

    def _error(self, message, state_extra=None):
        state = dict(state_extra or {})
        state.setdefault("status", "error")
        return self._response("[]", json.dumps(state), message)

    # ------------------------------------------------------------- day stream

    def _slice_start(self, k):
        """Nominal sample index (day-stream timeline) where slice k begins.

        Mirrors the official streaming loop of the model card:
        slice 0 starts at 0 (centered first chunk), slice k>=1 starts at
        processor.audio_chunk_start(step_frames * k).
        """
        if k == 0:
            return 0
        return self.processor.audio_chunk_start(self.step_frames * k)

    def _rebuild_segments(self, sess):
        """Recompute the session segments from the concatenated streaming
        logits (official usage: extract_speaker_dict over the concatenated
        chunk logits, no per-step mask — the mask only pads batched inputs).
        Frame i of the concatenation is session time i * FRAME_SEC, because
        the streaming steps tile the day-stream timeline (slice 0 starts at
        0, slice k starts at audio_chunk_start(step_frames * k))."""
        if not sess.logits_parts:
            sess.segments = []
            return
        logits = torch.cat(sess.logits_parts, dim=0).unsqueeze(0)
        segs = self.processor.extract_speaker_dict(
            logits, None, threshold=self.threshold)[0]
        prob = logits.sigmoid()[0]
        n = prob.shape[0]
        out = []
        for s in segs:
            i0 = max(0, min(int(round(s["Start"] / FRAME_SEC)), n))
            i1 = max(i0, min(int(round(s["End"] / FRAME_SEC)), n))
            conf = float(prob[i0:i1, s["Speaker"]].mean()) if i1 > i0 else 0.0
            out.append((s["Start"], s["End"], int(s["Speaker"]), conf))
        out.sort(key=lambda x: (x[0], x[2]))
        sess.segments = out

    def _forward_step(self, sess, pcm_chunk, is_first_chunk, is_last):
        """One streaming forward for a slice of the day stream."""
        audio = pcm_chunk.astype(np.float32) / 32768.0
        inputs = self.processor(
            audio,
            sampling_rate=SAMPLE_RATE,
            is_streaming=True,
            is_first_audio_chunk=is_first_chunk,
            is_last_audio_chunk=is_last,
        )
        inputs = inputs.to(self.device, dtype=torch.float32)
        with self.infer_lock, torch.inference_mode():
            out = self.model(**inputs, speaker_cache=sess.speaker_cache)
        sess.speaker_cache = out.speaker_cache
        sess.logits_parts.append(out.logits[0].float().cpu())  # (F, 8)

    def _process_streaming(self, sess, is_last):
        """Consume pending samples as streaming steps.

        Mirrors the official model-card loop: while a full slice is pending
        it is scored as a normal step (look-ahead frames are scored by the
        next step); on session end (is_last) whatever remains (shorter than
        one slice) is scored as the last chunk, whose frames are all scored
        and whose end the model zero-pads. If a client ends the stream with
        more than one slice still pending, those full slices are scored first.
        """
        while True:
            avail = sess.pending.size
            k = sess.num_chunks
            slice_len = (self.first_chunk_samples if k == 0
                         else self.step_chunk_samples)
            if avail < slice_len:
                if not is_last:
                    return  # wait for more audio
                if avail > 0:
                    self._forward_step(sess, sess.pending,
                                       is_first_chunk=(k == 0), is_last=True)
                sess.pending = np.zeros(0, dtype=np.int16)
                sess.closed = True
                return
            chunk = sess.pending[:slice_len]
            old_pstart = sess.pstart
            self._forward_step(sess, chunk, is_first_chunk=(k == 0),
                               is_last=False)
            # Advance the cursor to the next nominal slice start.
            sess.pstart = float(self._slice_start(k + 1))
            trim = int(round(sess.pstart - old_pstart))
            if trim > 0:
                sess.pending = sess.pending[trim:]
            sess.frame_t += self.step_frames * FRAME_SEC
            sess.num_chunks = k + 1

    def _get_session(self, sid, is_first):
        """Returns (session, error). Creates/resets on is_first."""
        with self.sessions_lock:
            sess = self.sessions.get(sid)
            if is_first:
                if len(self.sessions) >= self.max_sessions and sess is None:
                    self._evict()
                self.sessions[sid] = DaySession()
                sess = self.sessions[sid]
                return sess, None
            if sess is None:
                return None, f"session {sid!r} not found; send is_first=true first"
            if sess.closed:
                return None, (f"session {sid!r} is closed; "
                              f"start a new stream with is_first=true")
            return sess, None

    def _evict(self):
        """Drop the oldest session to make room (closed first)."""
        if not self.sessions:
            return
        closed = [s for s in self.sessions.values() if s.closed]
        victims = closed if closed else list(self.sessions.values())
        victim = min(victims, key=lambda s: s.created)
        for key, value in self.sessions.items():
            if value is victim:
                self.sessions.pop(key, None)
                break
        logging.warning(
            "nemotron_diarization: max_sessions reached, evicted an "
            f"{'closed' if closed else 'OPEN'} session")

    def _stream_state(self, sess, t0):
        active = len({k for (_, _, k, _) in sess.segments})
        cache = sess.speaker_cache
        return {
            "status": "closed" if sess.closed else "open",
            "audio_sec": round(sess.t_cursor, 3),
            "scored_sec": round(sess.frame_t, 3),
            "gap_sec": round(sess.gap_seconds, 3),
            "chunks": sess.num_chunks,
            "active_speakers": active,
            "num_segments": len(sess.segments),
            "cache_frames": int(cache.num_cache_frames) if cache is not None else 0,
            "fifo_frames": int(cache.num_fifo_frames) if cache is not None else 0,
            "pending_sec": round(len(sess.pending) / SAMPLE_RATE, 3),
            "latency_ms": round((time.time() - t0) * 1000, 1),
        }

    # ------------------------------------------------------------------ main

    def execute(self, requests):
        responses = []
        for request in requests:
            try:
                responses.append(self._handle(request))
            except Exception:
                # NOTE: pb_utils.Logger does not exist in this Triton build's
                # utils — a raised AttributeError here would kill the stub.
                logging.error(
                    "nemotron_diarization: " + traceback.format_exc())
                responses.append(self._error(
                    "internal error; see server log for the traceback"))
        return responses

    def _handle(self, request):
        t0 = time.time()
        pcm_arr = self._input(request, "pcm")
        if pcm_arr is None:
            return self._error("pcm input is required")
        pcm = np.asarray(pcm_arr, dtype=np.int16).reshape(-1)

        sr_arr = self._input(request, "sample_rate")
        sr = (int(np.asarray(sr_arr).reshape(-1)[0])
              if sr_arr is not None and np.asarray(sr_arr).size
              else SAMPLE_RATE)

        sid = self._str_field(self._input(request, "session_id"), "")
        mode = self._str_field(self._input(request, "mode"), "streaming")
        is_first = self._bool_field(self._input(request, "is_first"), False)
        is_last = self._bool_field(self._input(request, "is_last"), False)

        t_start_arr = self._input(request, "t_start")
        t_start = (float(np.asarray(t_start_arr).reshape(-1)[0])
                   if t_start_arr is not None and np.asarray(t_start_arr).size
                   else None)
        if t_start is None:
            return self._error(
                "t_start is required: absolute day-stream time (sec) of the "
                "first sample of pcm")

        if sr != SAMPLE_RATE:
            return self._error(
                f"only {SAMPLE_RATE} Hz is supported (got {sr}); "
                f"resample mono audio before calling this model")
        if mode == "offline":
            return self._handle_offline(pcm, t0)
        if mode != "streaming":
            return self._error(f"unknown mode {mode!r} (use 'streaming' or 'offline')")
        if not sid:
            return self._error("session_id is required in streaming mode")

        sess, err = self._get_session(sid, is_first)
        if err:
            return self._error(err)

        with sess.lock:
            dt = t_start - sess.t_cursor
            if dt < -0.05:
                return self._error(
                    f"t_start={t_start:.3f} is earlier than the session cursor "
                    f"({sess.t_cursor:.3f} s); chunks must not overlap")
            if dt > 0.05:
                if dt > self.max_gap_sec:
                    return self._error(
                        f"gap of {dt:.1f} s exceeds max_gap_sec="
                        f"{self.max_gap_sec:.0f}; split the day stream")
                gap = int(round(dt * SAMPLE_RATE))
                sess.pending = np.concatenate(
                    [sess.pending, np.zeros(gap, dtype=np.int16), pcm])
                sess.gap_seconds += dt
            else:
                sess.pending = np.concatenate([sess.pending, pcm])
            # Day-stream position after the last received sample. The cursor
            # includes zero-padded gaps (model timeline == day timeline).
            sess.t_cursor = t_start + pcm.size / SAMPLE_RATE

            self._process_streaming(sess, is_last)
            self._rebuild_segments(sess)
            state = self._stream_state(sess, t0)
            segments_json = json.dumps([
                {"speaker": int(k), "start": round(s, 3), "end": round(e, 3),
                 "confidence": round(c, 4)}
                for (s, e, k, c) in sess.segments
            ])
            if sess.closed:
                # Free the state of the finished day stream.
                with self.sessions_lock:
                    if self.sessions.get(sid) is sess and sess.closed:
                        del self.sessions[sid]
                state["freed"] = True
            return self._response(segments_json, json.dumps(state), "")

    def _handle_offline(self, pcm, t0):
        if pcm.size == 0:
            return self._error("empty pcm in offline mode")
        audio = pcm.astype(np.float32) / 32768.0
        inputs = self.processor(audio, sampling_rate=SAMPLE_RATE)
        inputs = inputs.to(self.device, dtype=torch.float32)
        with self.infer_lock, torch.inference_mode():
            out = self.model(**inputs)
        logits = out.logits[0].float().cpu()
        mask = inputs.get("attention_mask")
        segs = self.processor.extract_speaker_dict(
            logits.unsqueeze(0),
            mask.cpu() if mask is not None else None,
            threshold=self.threshold,
        )[0]
        prob = logits.sigmoid()
        F = logits.shape[0]
        result = []
        for s in segs:
            i0 = max(0, min(int(round(s["Start"] / FRAME_SEC)), F))
            i1 = max(i0, min(int(round(s["End"] / FRAME_SEC)), F))
            conf = float(prob[i0:i1, s["Speaker"]].mean()) if i1 > i0 else 0.0
            result.append({
                "speaker": int(s["Speaker"]),
                "start": round(s["Start"], 3),
                "end": round(s["End"], 3),
                "confidence": round(conf, 4),
            })
        state = {
            "status": "offline",
            "audio_sec": round(pcm.size / SAMPLE_RATE, 3),
            "frames": int(F),
            "num_segments": len(result),
            "active_speakers": len({r["speaker"] for r in result}),
            "latency_ms": round((time.time() - t0) * 1000, 1),
        }
        return self._response(json.dumps(result), json.dumps(state), "")
