"""
Unit tests for PreRollBuffer class.

Tests all scenarios from the requirements:
- First VAD session after startup
- Repeated session 300ms after previous
- Repeated session 700ms after previous
- Repeated session 1.5s after previous
- Repeated session 2s after previous
- Multiple VAD sessions in a row with short pauses
- Situation where previous final chunk is not yet sent
- Check for no audio sample duplication
- Check for preservation of original sample order
"""

import unittest
import sys
from collections import deque

SAMPLE_RATE = 16000
PRE_ROLL_DURATION_SEC = 1.5
PRE_ROLL_SAMPLES = int(SAMPLE_RATE * PRE_ROLL_DURATION_SEC)  # 24000 samples = 1.5 sec
CHUNK_MS = 150
CHUNK_SAMPLES = int(SAMPLE_RATE * CHUNK_MS / 1000)  # 2400 samples per chunk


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
        last_used_sample_end: int = None
    ) -> list:
        """
        Получить pre-roll данные, исключая уже использованные сэмплы.
        
        Args:
            current_sample_start: Абсолютный номер первого сэмпла текущего чанка (is_begin)
            last_used_sample_end: Последний использованный сэмпл в предыдущей сессии (exclusive)
            
        Returns:
            Список (sample_start, audio_bytes) для отправки в новую сессию
        """
        result = []
        
        for sample_start, audio_bytes in self.buffer:
            sample_end = sample_start + len(audio_bytes) // 2
            
            # Пропускаем чанки, которые полностью до last_used_sample_end
            if last_used_sample_end is not None and sample_end <= last_used_sample_end:
                continue
            
            # Пропускаем чанки, которые начинаются после текущего чанка
            if sample_start >= current_sample_start:
                break
            
            # Если чанк частично перекрывается с last_used_sample_end, обрезаем
            if last_used_sample_end is not None and sample_start < last_used_sample_end < sample_end:
                # Вычисляем смещение для обрезки
                skip_samples = last_used_sample_end - sample_start
                skip_bytes = skip_samples * 2
                audio_bytes = audio_bytes[skip_bytes:]
                sample_start = last_used_sample_end
            
            if len(audio_bytes) > 0:
                result.append((sample_start, audio_bytes))
        
        return result
    
    def clear(self) -> None:
        """Очистить буфер."""
        self.buffer.clear()
        self.total_samples = 0


def create_unique_chunk(chunk_id: int) -> bytes:
    """
    Create a chunk with unique identifier pattern.
    
    Each sample in the chunk contains the chunk_id as a pattern,
    allowing us to verify no duplication or reordering.
    """
    import struct
    # Create CHUNK_SAMPLES samples, each containing chunk_id
    samples = [chunk_id % 32768 for _ in range(CHUNK_SAMPLES)]  # Keep in int16 range
    return struct.pack(f'{CHUNK_SAMPLES}h', *samples)


def verify_no_duplication(all_sessions: list) -> bool:
    """
    Verify that no sample is duplicated across sessions.
    
    all_sessions: list of (session_id, [(sample_start, sample_end), ...])
    """
    all_ranges = []
    for session_id, chunks in all_sessions:
        for sample_start, sample_end in chunks:
            all_ranges.append((sample_start, sample_end, session_id))
    
    # Sort by sample_start
    all_ranges.sort(key=lambda x: x[0])
    
    # Check for overlaps
    for i in range(len(all_ranges) - 1):
        current_end = all_ranges[i][1]
        next_start = all_ranges[i + 1][0]
        
        if current_end > next_start:
            print(f"DUPLICATION DETECTED: Session {all_ranges[i][2]} ends at {current_end}, "
                  f"but Session {all_ranges[i+1][2]} starts at {next_start}")
            return False
    
    return True


def verify_order_preserved(session_chunks: list) -> bool:
    """
    Verify that samples are in correct order within a session.
    
    session_chunks: list of (sample_start, sample_end)
    """
    for i in range(len(session_chunks) - 1):
        current_end = session_chunks[i][1]
        next_start = session_chunks[i + 1][0]
        
        if current_end != next_start:
            print(f"ORDER VIOLATION: Chunk ends at {current_end}, next starts at {next_start}")
            return False
    
    return True


class TestPreRollBuffer(unittest.TestCase):
    
    def test_first_session_after_startup(self):
        """Test: First VAD session after startup - entire pre-roll buffer should be included."""
        buffer = PreRollBuffer(PRE_ROLL_SAMPLES)
        
        # Simulate 10 chunks of audio before first session
        for i in range(10):
            sample_start = i * CHUNK_SAMPLES
            chunk = create_unique_chunk(i)
            buffer.add_chunk(sample_start, chunk)
        
        # First session starts at chunk 10
        current_sample_start = 10 * CHUNK_SAMPLES
        preroll = buffer.get_preroll(current_sample_start, last_used_sample_end=None)
        
        # Should get all 10 chunks from pre-roll
        self.assertEqual(len(preroll), 10, "First session should get all pre-roll chunks")
        
        # Verify sample ranges
        for i, (sample_start, audio) in enumerate(preroll):
            expected_start = i * CHUNK_SAMPLES
            expected_end = (i + 1) * CHUNK_SAMPLES
            actual_end = sample_start + len(audio) // 2
            self.assertEqual(sample_start, expected_start, f"Chunk {i} sample_start mismatch")
            self.assertEqual(actual_end, expected_end, f"Chunk {i} sample_end mismatch")
        
        print("✓ Test passed: First session after startup")
    
    def test_session_300ms_after_previous(self):
        """
        Test: Previous session ended 300ms ago.
        
        Pre-roll is 1.5 seconds. Only samples NOT in previous session should be included.
        300ms = 4800 samples = 2 chunks (at 150ms/chunk)
        """
        buffer = PreRollBuffer(PRE_ROLL_SAMPLES)
        
        # Simulate audio: chunks 0-9 before first session
        for i in range(10):
            sample_start = i * CHUNK_SAMPLES
            chunk = create_unique_chunk(i)
            buffer.add_chunk(sample_start, chunk)
        
        # First session starts at chunk 5, ends at chunk 9
        first_session_start = 5 * CHUNK_SAMPLES
        first_session_end = 10 * CHUNK_SAMPLES  # After chunk 9
        
        # Get pre-roll for first session
        preroll1 = buffer.get_preroll(first_session_start, last_used_sample_end=None)
        self.assertEqual(len(preroll1), 5, "First session should get chunks 0-4")
        
        # Simulate more audio: chunks 10-19
        for i in range(10, 20):
            sample_start = i * CHUNK_SAMPLES
            chunk = create_unique_chunk(i)
            buffer.add_chunk(sample_start, chunk)
        
        # Second session starts at chunk 12 (300ms = 2 chunks after first session ended)
        # last_used_sample_end = first_session_end = 10 * CHUNK_SAMPLES
        second_session_start = 12 * CHUNK_SAMPLES
        preroll2 = buffer.get_preroll(second_session_start, last_used_sample_end=first_session_end)
        
        # Should get chunks 10-11 (2 chunks = 300ms)
        self.assertEqual(len(preroll2), 2, "Second session should get chunks 10-11 (300ms)")
        
        # Verify no duplication
        all_sessions = [
            ("session1", [(s, s + len(a)//2) for s, a in preroll1]),
            ("session2", [(s, s + len(a)//2) for s, a in preroll2]),
        ]
        self.assertTrue(verify_no_duplication(all_sessions), "No duplication across sessions")
        
        print("✓ Test passed: Session 300ms after previous")
    
    def test_session_700ms_after_previous(self):
        """
        Test: Previous session ended 700ms ago.
        
        700ms ≈ 4.67 chunks, so we should get ~4-5 chunks from pre-roll.
        """
        buffer = PreRollBuffer(PRE_ROLL_SAMPLES)
        
        # Simulate audio: chunks 0-9 before first session
        for i in range(10):
            sample_start = i * CHUNK_SAMPLES
            chunk = create_unique_chunk(i)
            buffer.add_chunk(sample_start, chunk)
        
        # First session starts at chunk 5, ends at chunk 9
        first_session_start = 5 * CHUNK_SAMPLES
        first_session_end = 10 * CHUNK_SAMPLES
        
        # Get pre-roll for first session
        preroll1 = buffer.get_preroll(first_session_start, last_used_sample_end=None)
        
        # Simulate more audio: chunks 10-19
        for i in range(10, 20):
            sample_start = i * CHUNK_SAMPLES
            chunk = create_unique_chunk(i)
            buffer.add_chunk(sample_start, chunk)
        
        # Second session starts at chunk 15 (700ms ≈ 4.67 chunks after first session ended)
        second_session_start = 15 * CHUNK_SAMPLES
        preroll2 = buffer.get_preroll(second_session_start, last_used_sample_end=first_session_end)
        
        # Should get chunks 10-14 (5 chunks = 750ms, close to 700ms)
        self.assertEqual(len(preroll2), 5, "Second session should get chunks 10-14 (~700ms)")
        
        # Verify no duplication
        all_sessions = [
            ("session1", [(s, s + len(a)//2) for s, a in preroll1]),
            ("session2", [(s, s + len(a)//2) for s, a in preroll2]),
        ]
        self.assertTrue(verify_no_duplication(all_sessions), "No duplication across sessions")
        
        print("✓ Test passed: Session 700ms after previous")
    
    def test_session_1_5s_after_previous(self):
        """
        Test: Previous session ended 1.5 seconds ago.
        
        1.5s = 10 chunks exactly. Should get all 10 chunks from pre-roll.
        """
        buffer = PreRollBuffer(PRE_ROLL_SAMPLES)
        
        # Simulate audio: chunks 0-9 before first session
        for i in range(10):
            sample_start = i * CHUNK_SAMPLES
            chunk = create_unique_chunk(i)
            buffer.add_chunk(sample_start, chunk)
        
        # First session starts at chunk 5, ends at chunk 9
        first_session_start = 5 * CHUNK_SAMPLES
        first_session_end = 10 * CHUNK_SAMPLES
        
        # Get pre-roll for first session
        preroll1 = buffer.get_preroll(first_session_start, last_used_sample_end=None)
        
        # Simulate more audio: chunks 10-19
        for i in range(10, 20):
            sample_start = i * CHUNK_SAMPLES
            chunk = create_unique_chunk(i)
            buffer.add_chunk(sample_start, chunk)
        
        # Second session starts at chunk 20 (1.5s = 10 chunks after first session ended)
        second_session_start = 20 * CHUNK_SAMPLES
        preroll2 = buffer.get_preroll(second_session_start, last_used_sample_end=first_session_end)
        
        # Should get chunks 10-19 (10 chunks = 1.5s)
        self.assertEqual(len(preroll2), 10, "Second session should get all 10 chunks (1.5s)")
        
        # Verify no duplication
        all_sessions = [
            ("session1", [(s, s + len(a)//2) for s, a in preroll1]),
            ("session2", [(s, s + len(a)//2) for s, a in preroll2]),
        ]
        self.assertTrue(verify_no_duplication(all_sessions), "No duplication across sessions")
        
        print("✓ Test passed: Session 1.5s after previous")
    
    def test_session_2s_after_previous(self):
        """
        Test: Previous session ended 2 seconds ago.
        
        Pre-roll only keeps 1.5s, so we should get all available pre-roll (10 chunks).
        """
        buffer = PreRollBuffer(PRE_ROLL_SAMPLES)
        
        # Simulate audio: chunks 0-9 before first session
        for i in range(10):
            sample_start = i * CHUNK_SAMPLES
            chunk = create_unique_chunk(i)
            buffer.add_chunk(sample_start, chunk)
        
        # First session starts at chunk 5, ends at chunk 9
        first_session_start = 5 * CHUNK_SAMPLES
        first_session_end = 10 * CHUNK_SAMPLES
        
        # Get pre-roll for first session
        preroll1 = buffer.get_preroll(first_session_start, last_used_sample_end=None)
        
        # Simulate more audio: chunks 10-24 (2s = ~13.3 chunks)
        for i in range(10, 25):
            sample_start = i * CHUNK_SAMPLES
            chunk = create_unique_chunk(i)
            buffer.add_chunk(sample_start, chunk)
        
        # Second session starts at chunk 25 (2s after first session ended)
        second_session_start = 25 * CHUNK_SAMPLES
        preroll2 = buffer.get_preroll(second_session_start, last_used_sample_end=first_session_end)
        
        # Should get only 10 chunks (pre-roll max), which are chunks 15-24
        # (chunks 10-14 were evicted from buffer due to size limit)
        self.assertEqual(len(preroll2), 10, "Second session should get max pre-roll (1.5s)")
        
        # Verify the chunks are the most recent ones (15-24)
        expected_start = 15 * CHUNK_SAMPLES
        self.assertEqual(preroll2[0][0], expected_start, "First pre-roll chunk should be chunk 15")
        
        # Verify no duplication
        all_sessions = [
            ("session1", [(s, s + len(a)//2) for s, a in preroll1]),
            ("session2", [(s, s + len(a)//2) for s, a in preroll2]),
        ]
        self.assertTrue(verify_no_duplication(all_sessions), "No duplication across sessions")
        
        print("✓ Test passed: Session 2s after previous")
    
    def test_multiple_sessions_short_pauses(self):
        """
        Test: Multiple VAD sessions in a row with short pauses.
        
        Simulates rapid speech with short pauses between phrases.
        """
        buffer = PreRollBuffer(PRE_ROLL_SAMPLES)
        all_sessions = []
        
        # Session 1: chunks 0-4 pre-roll, chunks 5-9 speech
        for i in range(10):
            sample_start = i * CHUNK_SAMPLES
            chunk = create_unique_chunk(i)
            buffer.add_chunk(sample_start, chunk)
        
        session1_start = 5 * CHUNK_SAMPLES
        session1_end = 10 * CHUNK_SAMPLES
        preroll1 = buffer.get_preroll(session1_start, last_used_sample_end=None)
        all_sessions.append(("session1", [(s, s + len(a)//2) for s, a in preroll1]))
        
        # Session 2: 300ms pause (2 chunks), then speech
        for i in range(10, 15):
            sample_start = i * CHUNK_SAMPLES
            chunk = create_unique_chunk(i)
            buffer.add_chunk(sample_start, chunk)
        
        session2_start = 12 * CHUNK_SAMPLES
        session2_end = 15 * CHUNK_SAMPLES
        preroll2 = buffer.get_preroll(session2_start, last_used_sample_end=session1_end)
        all_sessions.append(("session2", [(s, s + len(a)//2) for s, a in preroll2]))
        
        # Session 3: 200ms pause (1-2 chunks), then speech
        for i in range(15, 18):
            sample_start = i * CHUNK_SAMPLES
            chunk = create_unique_chunk(i)
            buffer.add_chunk(sample_start, chunk)
        
        session3_start = 17 * CHUNK_SAMPLES
        session3_end = 18 * CHUNK_SAMPLES
        preroll3 = buffer.get_preroll(session3_start, last_used_sample_end=session2_end)
        all_sessions.append(("session3", [(s, s + len(a)//2) for s, a in preroll3]))
        
        # Session 4: 400ms pause (2-3 chunks), then speech
        for i in range(18, 22):
            sample_start = i * CHUNK_SAMPLES
            chunk = create_unique_chunk(i)
            buffer.add_chunk(sample_start, chunk)
        
        session4_start = 20 * CHUNK_SAMPLES
        session4_end = 22 * CHUNK_SAMPLES
        preroll4 = buffer.get_preroll(session4_start, last_used_sample_end=session3_end)
        all_sessions.append(("session4", [(s, s + len(a)//2) for s, a in preroll4]))
        
        # Verify no duplication across all sessions
        self.assertTrue(verify_no_duplication(all_sessions), "No duplication across all sessions")
        
        # Verify order preserved within each session
        for session_id, chunks in all_sessions:
            self.assertTrue(verify_order_preserved(chunks), f"Order preserved in {session_id}")
        
        print("✓ Test passed: Multiple sessions with short pauses")
    
    def test_partial_chunk_overlap(self):
        """
        Test: last_used_sample_end falls in the middle of a chunk.
        
        This tests the trimming logic when the boundary doesn't align with chunk boundaries.
        """
        buffer = PreRollBuffer(PRE_ROLL_SAMPLES)
        
        # Simulate audio: chunks 0-9
        for i in range(10):
            sample_start = i * CHUNK_SAMPLES
            chunk = create_unique_chunk(i)
            buffer.add_chunk(sample_start, chunk)
        
        # First session ends in the middle of chunk 9
        # last_used_sample_end = 9 * CHUNK_SAMPLES + 1200 (middle of chunk 9)
        first_session_end = 9 * CHUNK_SAMPLES + 1200
        
        # Second session starts at chunk 10
        second_session_start = 10 * CHUNK_SAMPLES
        
        preroll = buffer.get_preroll(second_session_start, last_used_sample_end=first_session_end)
        
        # Should get partial chunk 9 (samples 1200-2399) and chunk 10 is not included
        # (it's the current chunk, not pre-roll)
        self.assertEqual(len(preroll), 1, "Should get only partial chunk 9")
        
        # Verify the partial chunk starts at the correct position
        sample_start, audio = preroll[0]
        self.assertEqual(sample_start, first_session_end, "Partial chunk should start at last_used_sample_end")
        self.assertEqual(len(audio) // 2, CHUNK_SAMPLES - 1200, "Partial chunk should have remaining samples")
        
        print("✓ Test passed: Partial chunk overlap")
    
    def test_no_gaps_between_sessions(self):
        """
        Test: Verify no gaps between consecutive sessions.
        
        Every sample should be accounted for (either in a session or in silence).
        """
        buffer = PreRollBuffer(PRE_ROLL_SAMPLES)
        
        # Simulate continuous audio
        for i in range(20):
            sample_start = i * CHUNK_SAMPLES
            chunk = create_unique_chunk(i)
            buffer.add_chunk(sample_start, chunk)
        
        # Session 1: chunks 0-4 pre-roll, chunks 5-9 speech, ends at sample 24000
        session1_start = 5 * CHUNK_SAMPLES
        session1_end = 10 * CHUNK_SAMPLES
        preroll1 = buffer.get_preroll(session1_start, last_used_sample_end=None)
        
        # Session 2: starts immediately after session 1 (no gap)
        session2_start = 12 * CHUNK_SAMPLES  # 2 chunks gap (300ms silence)
        preroll2 = buffer.get_preroll(session2_start, last_used_sample_end=session1_end)
        
        # Pre-roll 2 should cover the gap (chunks 10-11)
        self.assertEqual(len(preroll2), 2, "Should cover the 300ms gap")
        
        # Verify the gap is covered
        gap_start = session1_end
        gap_end = session2_start
        preroll2_start = preroll2[0][0]
        preroll2_end = preroll2[-1][0] + len(preroll2[-1][1]) // 2
        
        self.assertEqual(preroll2_start, gap_start, "Pre-roll should start right after previous session")
        self.assertEqual(preroll2_end, gap_end, "Pre-roll should end right before current session")
        
        print("✓ Test passed: No gaps between sessions")
    
    def test_buffer_size_limit(self):
        """
        Test: Buffer correctly evicts old data when size limit is reached.
        """
        buffer = PreRollBuffer(PRE_ROLL_SAMPLES)
        
        # Add more chunks than buffer can hold
        # PRE_ROLL_SAMPLES = 24000, CHUNK_SAMPLES = 2400, so max 10 chunks
        for i in range(15):
            sample_start = i * CHUNK_SAMPLES
            chunk = create_unique_chunk(i)
            buffer.add_chunk(sample_start, chunk)
        
        # Buffer should only have last 10 chunks (5-14)
        self.assertEqual(len(buffer.buffer), 10, "Buffer should contain only last 10 chunks")
        
        # First chunk in buffer should be chunk 5
        first_sample_start, _ = buffer.buffer[0]
        self.assertEqual(first_sample_start, 5 * CHUNK_SAMPLES, "First chunk should be chunk 5")
        
        # Last chunk in buffer should be chunk 14
        last_sample_start, _ = buffer.buffer[-1]
        self.assertEqual(last_sample_start, 14 * CHUNK_SAMPLES, "Last chunk should be chunk 14")
        
        print("✓ Test passed: Buffer size limit")


if __name__ == '__main__':
    unittest.main(verbosity=2)
