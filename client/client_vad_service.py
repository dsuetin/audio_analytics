from __future__ import annotations

from typing import Optional, List, Tuple
from collections import deque

import asyncio
import math
import os
from datetime import datetime
import uuid
from zoneinfo import ZoneInfo

import grpc
import numpy as np
import tritonclient.grpc as grpcclient

import bridge_pb2
import bridge_pb2_grpc
import audio_pb2
import audio_pb2_grpc

from vad_pb.output_pb2 import Response


MODEL = "online_vad"
URL = "server_triton-speech-segmentation:8001"

# Pre-roll configuration
SAMPLE_RATE = 16000


def _load_pre_roll_seconds() -> float:
    """Загружает длительность pre-roll из переменных окружения (один раз при старте).

    - VAD_PRE_ROLL_SECONDS — float, должно быть > 0, default 5.0

    Недопустимое значение (не число / <= 0) — ошибка при старте:
    сервис НЕ стартует с молчаливым фолбэком на старое значение.
    Rollback без изменения кода: VAD_PRE_ROLL_SECONDS=3.0 + перезапуск vad-client.
    """
    raw = os.environ.get("VAD_PRE_ROLL_SECONDS", "5.0")
    try:
        seconds = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"VAD_PRE_ROLL_SECONDS={raw!r}: не число") from exc
    if not math.isfinite(seconds) or not (seconds > 0.0):
        raise ValueError(
            f"VAD_PRE_ROLL_SECONDS={raw!r}: должно быть конечное число > 0"
        )
    return seconds


VAD_PRE_ROLL_SECONDS = _load_pre_roll_seconds()
PRE_ROLL_SAMPLES = int(VAD_PRE_ROLL_SECONDS * SAMPLE_RATE)  # 80000 samples = 5.0 sec

print(f"VAD pre-roll: {VAD_PRE_ROLL_SECONDS} seconds", flush=True)
print(f"VAD pre-roll samples: {PRE_ROLL_SAMPLES}", flush=True)


def _load_vad_params() -> tuple:
    """Загружает параметры VAD из переменных окружения (один раз при старте).

    - VAD_THRESHOLD      — float16, диапазон (0.0, 1.0], default 0.05
    - VAD_MIN_SILENCE_MS — int16,  диапазон [1, 32767],  default 5000

    Недопустимое значение (не число / вне диапазона) — ошибка при старте:
    сервис НЕ стартует с молчаливым фолбэком на старые значения.
    Rollback без изменения кода: VAD_THRESHOLD=0.1 VAD_MIN_SILENCE_MS=1500
    + перезапуск vad-client.
    """
    raw_threshold = os.environ.get("VAD_THRESHOLD", "0.05")
    raw_min_silence = os.environ.get("VAD_MIN_SILENCE_MS", "5000")

    try:
        threshold = float(raw_threshold)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"VAD_THRESHOLD={raw_threshold!r}: не число") from exc
    if not (0.0 < threshold <= 1.0):
        raise ValueError(f"VAD_THRESHOLD={raw_threshold!r}: должно быть в (0.0, 1.0]")

    try:
        min_silence = int(raw_min_silence)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"VAD_MIN_SILENCE_MS={raw_min_silence!r}: не целое число") from exc
    if not (1 <= min_silence <= 32767):
        raise ValueError(
            f"VAD_MIN_SILENCE_MS={raw_min_silence!r}: должно быть int в [1, 32767] (int16)"
        )

    print(
        f"🔥 VAD PARAMS APPLIED: VAD_THRESHOLD={float(np.float16(threshold))} "
        f"(fp16) VAD_MIN_SILENCE_MS={int(np.int16(min_silence))} "
        f"| env: VAD_THRESHOLD={raw_threshold!r} VAD_MIN_SILENCE_MS={raw_min_silence!r}",
        flush=True,
    )
    return (
        np.array([[threshold]], dtype=np.float16),
        np.array([[min_silence]], dtype=np.int16),
    )


VAD_THRESHOLD_ARRAY, VAD_MIN_SILENCE_ARRAY = _load_vad_params()


class PreRollBuffer:
    """
    Кольцевой буфер для pre-roll аудио с абсолютной нумерацией сэмплов.
    
    Каждый элемент: (sample_start: int, audio_bytes: bytes)
    sample_start - абсолютный номер первого сэмпла в чанке
    """
    
    def __init__(self, max_samples: int):
        self.max_samples = max_samples
        self.buffer: deque = deque()
        self.total_samples = 0
    
    def add_chunk(self, sample_start: int, audio_bytes: bytes) -> None:
        """Добавить чанк в буфер с абсолютным номером первого сэмпла."""
        self.buffer.append((sample_start, audio_bytes))
        self.total_samples += len(audio_bytes) // 2  # 2 bytes per sample (int16)
        
        # Удаляем старые данные, если буфер переполнен
        while self.total_samples > self.max_samples:
            old_sample_start, old_audio = self.buffer.popleft()
            self.total_samples -= len(old_audio) // 2
    
    def get_preroll(
        self, 
        current_sample_start: int,
        last_used_sample_end: Optional[int] = None,
        debug: bool = False
    ) -> List[Tuple[int, bytes]]:
        """
        Получить pre-roll данные, исключая уже использованные сэмплы.
        
        Args:
            current_sample_start: Абсолютный номер первого сэмпла текущего чанка (is_begin)
            last_used_sample_end: Последний использованный сэмпл в предыдущей сессии (exclusive)
            debug: Включить детальное логирование
            
        Returns:
            Список (sample_start, audio_bytes) для отправки в новую сессию
        """
        result = []
        
        if debug:
            print(f"[DEBUG get_preroll] buffer has {len(self.buffer)} chunks")
            print(f"[DEBUG get_preroll] current_sample_start={current_sample_start}, last_used_sample_end={last_used_sample_end}")
        
        for sample_start, audio_bytes in self.buffer:
            sample_end = sample_start + len(audio_bytes) // 2
            
            if debug:
                print(f"[DEBUG get_preroll] checking chunk [{sample_start}-{sample_end}]")
            
            # Пропускаем чанки, которые полностью до last_used_sample_end
            if last_used_sample_end is not None and sample_end <= last_used_sample_end:
                if debug:
                    print(f"[DEBUG get_preroll] SKIP: chunk ends before last_used_end")
                continue
            
            # Пропускаем чанки, которые начинаются после или в начале текущего чанка
            # (текущий чанк будет отправлен отдельно после обработки is_begin)
            if sample_start >= current_sample_start:
                if debug:
                    print(f"[DEBUG get_preroll] BREAK: chunk starts at or after current")
                break
            
            # Если чанк частично перекрывается с last_used_sample_end, обрезаем
            if last_used_sample_end is not None and sample_start < last_used_sample_end < sample_end:
                # Вычисляем смещение для обрезки
                skip_samples = last_used_sample_end - sample_start
                skip_bytes = skip_samples * 2
                audio_bytes = audio_bytes[skip_bytes:]
                sample_start = last_used_sample_end
                if debug:
                    print(f"[DEBUG get_preroll] TRIM: chunk trimmed to [{sample_start}-{sample_start+len(audio_bytes)//2}]")
            
            if len(audio_bytes) > 0:
                result.append((sample_start, audio_bytes))
                if debug:
                    print(f"[DEBUG get_preroll] ADD: chunk [{sample_start}-{sample_start+len(audio_bytes)//2}]")
        
        return result
    
    def clear(self) -> None:
        """Очистить буфер."""
        self.buffer.clear()
        self.total_samples = 0


class VADGateway(bridge_pb2_grpc.AudioBridgeServicer):
    def __init__(self, storage_stub):
        self.storage = storage_stub

        # 🔥 один клиент как в working script
        self.vad_client = grpcclient.InferenceServerClient(url=URL)

        self.seq_map = {}
        self.triton_seq_map = {}
        self.recording = {}
        self.active_sessions = {}

        # Pre-roll buffers, ISOLATED per mic (base_session_id):
        # a single global buffer mixed chunks of all stores, so audio of one
        # store could leak into the pre-roll (start) of another store's session.
        self._preroll_buffers: dict[str, PreRollBuffer] = {}
        self._last_used_sample_end: dict[str, int] = {}  # Track last used sample end per base_session_id
        self._sample_counters: dict[str, int] = {}  # Per-mic sample counter (per base_session_id)

    # -------------------------
    # CLEAN INFER (как working script)
    # -------------------------
    def _run_vad(
        self,
        audio_np: np.ndarray,
        sequence_id: int,
        sequence_start: bool,
    ) -> Response:
        threshold = VAD_THRESHOLD_ARRAY
        min_silence = VAD_MIN_SILENCE_ARRAY
        mode = np.array([[b"ONLY_SPEECH"]])

        # 🔥 ЖЁСТКО фиксируем форму
        audio_np = np.asarray(audio_np, dtype=np.int16)
        audio_np = audio_np.reshape(1, -1)

        infer_inputs = [
            grpcclient.InferInput("audio", [1, audio_np.shape[1]], "INT16"),
            grpcclient.InferInput("threshold", [1, 1], "FP16"),
            grpcclient.InferInput("min_silence_ms", [1, 1], "INT16"),
            grpcclient.InferInput("mode", [1, 1], "BYTES"),
        ]

        infer_inputs[0].set_data_from_numpy(audio_np)
        infer_inputs[1].set_data_from_numpy(threshold)
        infer_inputs[2].set_data_from_numpy(min_silence)
        infer_inputs[3].set_data_from_numpy(mode)

        outputs = [grpcclient.InferRequestedOutput("Response")]

        result = self.vad_client.infer(
            MODEL,
            infer_inputs,
            outputs=outputs,
            sequence_id=sequence_id,
            sequence_start=sequence_start,
            sequence_end=False,
        )

        output = result.as_numpy("Response").item()
        return Response.FromString(output)

    # -------------------------
    # ENTRYPOINT
    # -------------------------

    async def StreamMic(self, request_iterator, context):
        current_base_session_id = None

        try:
            async for chunk in request_iterator:
                base_session_id = chunk.session_id
                current_base_session_id = base_session_id

                triton_state = self.triton_seq_map.get(base_session_id)
                if triton_state is None:
                    triton_state = {
                        "sequence_id": uuid.uuid4().int & ((1 << 63) - 1),
                        "sequence": 0,
                    }
                    self.triton_seq_map[base_session_id] = triton_state

                sequence_start = triton_state["sequence"] == 0
                triton_state["sequence"] += 1

                # Per-mic pre-roll buffer + sample counter (isolated per base_session_id)
                preroll_buffer = self._preroll_buffers.setdefault(
                    base_session_id, PreRollBuffer(PRE_ROLL_SAMPLES)
                )
                current_sample_start = self._sample_counters.get(base_session_id, 0)
                num_samples = len(chunk.audio) // 2  # 2 bytes per sample (int16)
                
                audio_np = np.frombuffer(chunk.audio, dtype=np.int16).reshape(1, -1)

                vad_response = await asyncio.to_thread(
                    self._run_vad,
                    audio_np,
                    triton_state["sequence_id"],
                    sequence_start,
                )

                # -------------------------
                # P0-1: ORDERED MARK PROCESSING
                # -------------------------
                # Triton emits va_marks in chronological order within one
                # response. The old code collapsed them into two booleans
                # (is_begin/is_end) and lost the order, so in a combined
                # [END, BEGIN] response the gate below still saw the OLD
                # session as open (it is only closed at the end of the
                # chunk handling) and the new session was never created:
                # the old session was closed and ALL audio after the
                # transition was silently dropped until the next BEGIN —
                # the customer's next speech (and purchase) was lost.
                #
                # New semantics (pinned by client/test_vad_marks.py):
                #  * marks are applied one by one, in response order;
                #  * END closes the current session exactly once; its final
                #    chunk (the current one) carries is_end=True;
                #  * BEGIN creates the new session even right after an END
                #    in the same response (with its own pre-roll);
                #  * a BEGIN while a session is already open is ignored
                #    (no uncontrolled session creation); a redundant END
                #    without an open session is ignored;
                #  * the boundary chunk is delivered to BOTH the closing and
                #    the new session: it contains the tail of the old speech
                #    and the head of the new one. No other chunk is delivered
                #    to two sessions, and no chunk is delivered twice to the
                #    same session.
                cur_session_id = self.active_sessions.get(base_session_id)
                # [vad_session_id, is_begin, is_end] for the current chunk,
                # in delivery order; is_end is set when the session is closed
                # by this response.
                deliveries = []
                if cur_session_id is not None:
                    deliveries.append([cur_session_id, False, False])

                # Add current chunk to this mic's pre-roll buffer BEFORE VAD processing
                # This ensures pre-roll contains current chunk when is_begin is detected
                preroll_buffer.add_chunk(current_sample_start, chunk.audio)

                # Debug: log buffer state (every 10 chunks to avoid spam)
                if current_sample_start % 24000 == 0:  # Every 10 chunks
                    buffer_info = f"buffer_size={len(preroll_buffer.buffer)}"
                    if len(preroll_buffer.buffer) > 0:
                        first_ss, _ = preroll_buffer.buffer[0]
                        last_ss, _ = preroll_buffer.buffer[-1]
                        buffer_info += f" range=[{first_ss}-{last_ss+len(preroll_buffer.buffer[-1][1])//2}]"
                        print(f"[BUFFER DEBUG] {buffer_info}")
                    else:
                        print(f"[BUFFER DEBUG] buffer is empty")
                
                for mark in vad_response.va_marks:
                    if mark.mark_type == 1:  # BEGIN
                        if cur_session_id is None:
                            cur_session_id = (
                                f"{datetime.now(ZoneInfo('Europe/Moscow')):%Y%m%d-%H%M%S}-"
                                f"{base_session_id}-"
                                f"{uuid.uuid4()}"
                            )

                            self.active_sessions[base_session_id] = cur_session_id
                            self.seq_map[cur_session_id] = 0
                            self.recording[cur_session_id] = True

                            # 🔥 PRE-ROLL LOGIC: Extract pre-roll data for new session
                            # (same per-mic buffer logic as before; unchanged).
                            # In a combined [END, BEGIN] response the END branch
                            # has just set last_used_sample_end to the end of
                            # this boundary chunk, so the pre-roll here is empty:
                            # the boundary chunk itself becomes the new session's
                            # first chunk (is_begin=True) and nothing is
                            # re-attached from the previous session's audio.
                            last_used_end = self._last_used_sample_end.get(base_session_id)

                            # Debug: show buffer state before get_preroll
                            print(f"[PRE-ROLL] Session: {cur_session_id}")
                            print(f"[PRE-ROLL] buffer_size={len(preroll_buffer.buffer)}")
                            if len(preroll_buffer.buffer) > 0:
                                chunks_info = ", ".join(f"[{s}-{s+len(a)//2}]" for s, a in list(preroll_buffer.buffer)[-5:])
                                print(f"[PRE-ROLL] buffer chunks: {chunks_info}")
                            print(f"[PRE-ROLL] Current sample start: {current_sample_start}")
                            print(f"[PRE-ROLL] Last used sample end (exclusive): {last_used_end}")

                            preroll_chunks = preroll_buffer.get_preroll(
                                current_sample_start, last_used_end, debug=True
                            )

                            # Log diagnostic info
                            total_preroll_samples = sum(len(c[1]) // 2 for c in preroll_chunks)
                            excluded_samples = 0
                            if last_used_end is not None and current_sample_start > last_used_end:
                                excluded_samples = current_sample_start - last_used_end

                            print(f"[PRE-ROLL] Pre-roll chunks: {len(preroll_chunks)}")
                            print(f"[PRE-ROLL] Pre-roll samples: {total_preroll_samples}")
                            print(f"[PRE-ROLL] Excluded samples (already used): {excluded_samples}")

                            # Send pre-roll chunks first
                            for preroll_sample_start, preroll_audio in preroll_chunks:
                                self.seq_map[cur_session_id] += 1
                                preroll_chunk = audio_pb2.AudioChunk(
                                    session_id=cur_session_id,
                                    sequence=self.seq_map[cur_session_id],
                                    audio=preroll_audio,
                                    sample_rate=chunk.sample_rate,
                                    is_begin=True,
                                    is_end=False,
                                    timestamp_ms=0,
                                    encoding="pcm_s16le",
                                )
                                await self.storage.StreamAudio(iter([preroll_chunk]))

                            # Mark pre-roll chunks as sent (update last_used_sample_end)
                            if preroll_chunks:
                                last_preroll_sample_end = preroll_chunks[-1][0] + len(preroll_chunks[-1][1]) // 2
                                self._last_used_sample_end[base_session_id] = last_preroll_sample_end
                                print(f"[PRE-ROLL] Updated last_used_sample_end to: {last_preroll_sample_end}")

                            deliveries.append([cur_session_id, True, False])
                        # A BEGIN while a session is already open is ignored:
                        # the VAD normally emits END before BEGIN, and a second
                        # BEGIN in the same response must not spawn a duplicate
                        # session for this mic.
                    elif mark.mark_type == 2:  # END
                        if cur_session_id is not None:
                            deliveries[-1][2] = True
                            # The current chunk is the final chunk of the
                            # closing session; exclude its samples from the
                            # next session's pre-roll.
                            current_sample_end = current_sample_start + num_samples
                            self._last_used_sample_end[base_session_id] = current_sample_end
                            print(
                                f"[SESSION END] {cur_session_id} closed, "
                                f"last_used_sample_end={current_sample_end}"
                            )
                            cur_session_id = None
                        # An END without an open session is ignored.

                # -------------------------
                # WRITE DELIVERIES: one send per affected session, in order
                # (a closing session first, then the new one for [END, BEGIN])
                # -------------------------
                closed_vad_session_id = None
                closed_vad_seq_id = 0
                sent_seq = {}
                for vad_session_id, is_begin, is_end in deliveries:
                    if self.recording.get(vad_session_id, None) is not None:
                        print("vad_session_id", vad_session_id, "is_begin", is_begin, "is_end", is_end)
                        self.seq_map[vad_session_id] += 1
                        sent_seq[vad_session_id] = self.seq_map[vad_session_id]

                        enriched_chunk = audio_pb2.AudioChunk(
                            session_id=vad_session_id,
                            sequence=self.seq_map[vad_session_id],
                            audio=chunk.audio,
                            sample_rate=chunk.sample_rate,
                            is_begin=is_begin,
                            is_end=is_end,
                            timestamp_ms=0,
                            encoding="pcm_s16le",
                        )

                        await self.storage.StreamAudio(iter([enriched_chunk]))

                    if is_end:
                        closed_vad_session_id = vad_session_id
                        closed_vad_seq_id = sent_seq.get(vad_session_id, 0)

                        self.recording.pop(vad_session_id, None)
                        self.seq_map.pop(vad_session_id, None)
                        # Only unmap if the base still points at the closed
                        # session: in a combined [END, BEGIN] response the
                        # new session has already replaced the mapping and
                        # must stay registered.
                        if self.active_sessions.get(base_session_id) == vad_session_id:
                            self.active_sessions.pop(base_session_id, None)
                
                # Update per-mic sample counter
                self._sample_counters[base_session_id] = current_sample_start + num_samples
                
                # -------------------------
                # CLIENT EVENT: one per affected session, in delivery order
                # ([END, BEGIN] yields the END event first, then the BEGIN)
                # -------------------------
                if deliveries:
                    for vad_session_id, is_begin, is_end in deliveries:
                        yield bridge_pb2.VadEvent(
                            session_id=vad_session_id,
                            sequence=sent_seq.get(vad_session_id, 0),
                            is_begin=is_begin,
                            is_end=is_end,
                        )
                else:
                    # No session is affected by this chunk (no open session
                    # and no effective marks) — keep the historical "None"
                    # event.
                    yield bridge_pb2.VadEvent(
                        session_id="None",
                        sequence=0,
                        is_begin=False,
                        is_end=False,
                    )
        finally:
            if current_base_session_id is not None:
                self.triton_seq_map.pop(current_base_session_id, None)
                # Free per-mic pre-roll state: a reconnect (same session_id)
                # starts a fresh sample timeline, so stale counters/last_used
                # values must not suppress the new timeline's pre-roll.
                self._preroll_buffers.pop(current_base_session_id, None)
                self._sample_counters.pop(current_base_session_id, None)
                self._last_used_sample_end.pop(current_base_session_id, None)

async def serve():
    channel = grpc.aio.insecure_channel("worker:50051")
    storage_stub = audio_pb2_grpc.AudioIngestionStub(channel)

    server = grpc.aio.server()

    bridge_pb2_grpc.add_AudioBridgeServicer_to_server(
        VADGateway(storage_stub),
        server,
    )

    server.add_insecure_port("[::]:6000")

    await server.start()
    print("🔥 VAD CLIENT STARTED", flush=True)
    await server.wait_for_termination()


if __name__ == "__main__":
    asyncio.run(serve())
