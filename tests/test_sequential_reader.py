"""Unit tests for the experimental sequential CD reader."""

import asyncio
import importlib.util
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

# Load the standalone module directly. Importing audio_cd.sequential_reader
# would first execute audio_cd/__init__.py, which depends on the full Music
# Assistant runtime. These tests intentionally exercise only the reader module.
MODULE_PATH = Path(__file__).resolve().parents[1] / "audio_cd" / "sequential_reader.py"
SPEC = importlib.util.spec_from_file_location("audio_cd_sequential_reader_test", MODULE_PATH)
if SPEC is None or SPEC.loader is None:
    raise ImportError(f"Cannot load sequential reader module from {MODULE_PATH}")
sequential_reader = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = sequential_reader
SPEC.loader.exec_module(sequential_reader)

PCM_BYTES_PER_SECTOR = sequential_reader.PCM_BYTES_PER_SECTOR
SequentialReaderError = sequential_reader.SequentialReaderError
SequentialCDReader = sequential_reader.SequentialCDReader
split_pcm_chunks = sequential_reader.split_pcm_chunks


class SplitPCMChunksTests(unittest.TestCase):
    def test_splits_at_track_boundary_across_arbitrary_chunks(self) -> None:
        first = b"a" * PCM_BYTES_PER_SECTOR
        second = b"b" * PCM_BYTES_PER_SECTOR
        chunks = [first[:1000], first[1000:] + second[:700], second[700:]]
        result = list(split_pcm_chunks(chunks, [(1, 1), (2, 1)]))
        self.assertEqual(
            [(chunk.track_number, len(chunk.pcm)) for chunk in result],
            [(1, 1000), (1, PCM_BYTES_PER_SECTOR - 1000), (2, 700),
             (2, PCM_BYTES_PER_SECTOR - 700)],
        )
        self.assertEqual(b"".join(c.pcm for c in result if c.track_number == 1), first)
        self.assertEqual(b"".join(c.pcm for c in result if c.track_number == 2), second)

    def test_rejects_short_read(self) -> None:
        with self.assertRaisesRegex(SequentialReaderError, "ended before"):
            list(split_pcm_chunks([b"x" * 100], [(1, 1)]))

    def test_rejects_extra_audio(self) -> None:
        with self.assertRaisesRegex(SequentialReaderError, "more PCM"):
            list(split_pcm_chunks([b"x" * (PCM_BYTES_PER_SECTOR + 1)], [(1, 1)]))

    def test_rejects_non_increasing_track_numbers(self) -> None:
        with self.assertRaisesRegex(ValueError, "strictly increasing"):
            list(split_pcm_chunks([], [(2, 1), (2, 1)]))


class _FakeStdout:
    def __init__(self, pcm: bytes, chunk_size: int) -> None:
        self._pcm = pcm
        self._chunk_size = chunk_size
        self._offset = 0

    async def read(self, requested: int) -> bytes:
        size = min(requested, self._chunk_size, len(self._pcm) - self._offset)
        if size <= 0:
            return b""
        chunk = self._pcm[self._offset : self._offset + size]
        self._offset += size
        return chunk


class _FakeProcess:
    def __init__(self, pcm: bytes, chunk_size: int) -> None:
        self.stdout = _FakeStdout(pcm, chunk_size)
        self.returncode = None
        self.terminated = False

    async def wait(self) -> int:
        self.returncode = 0
        return 0

    def terminate(self) -> None:
        self.terminated = True
        self.returncode = 0

    def kill(self) -> None:
        self.terminated = True
        self.returncode = -9


class SequentialCDReaderTests(unittest.IsolatedAsyncioTestCase):
    async def test_active_reader_rejects_offset_without_disruption(self):
        first = b"a" * (2 * PCM_BYTES_PER_SECTOR)
        second = b"b" * (2 * PCM_BYTES_PER_SECTOR)
        reader = SequentialCDReader("/dev/test", [(1, 2), (2, 2)])
        process = _FakeProcess(first + second, 777)
        try:
            with patch.object(
                asyncio, "create_subprocess_exec", return_value=process
            ) as spawn:
                self.assertEqual(
                    b"".join([c async for c in reader.stream_track(1)]),
                    first,
                )
                producer = reader._producer
                with self.assertRaisesRegex(
                    SequentialReaderError, "Offset requires a new reader"
                ):
                    await anext(reader.stream_track(2, offset_sectors=1))
                self.assertIs(reader._producer, producer)
                self.assertNotIn(2, reader._requested)
                self.assertEqual(
                    b"".join([c async for c in reader.stream_track(2)]),
                    second,
                )
                spawn.assert_called_once()
        finally:
            await reader.close()

    async def test_offset_extraction_failures(self):
        sector = b"a" * PCM_BYTES_PER_SECTOR
        cases = (
            ("short", sector, 0, "before the final track boundary"),
            ("excess", sector * 3, 0, "beyond the final track"),
            ("exit", sector * 2, 1, "exited with status 1"),
        )
        for name, pcm, status, message in cases:
            with self.subTest(case=name):
                failures = []
                reader = SequentialCDReader(
                    "/dev/test", [(1, 3)],
                    on_failure=failures.append,
                )
                process = _FakeProcess(pcm, 777)

                async def wait():
                    process.returncode = status
                    return status

                process.wait = wait
                try:
                    with patch.object(
                        asyncio, "create_subprocess_exec",
                        return_value=process,
                    ) as spawn:
                        try:
                            async for chunk in reader.stream_track(
                                1, offset_sectors=1
                            ):
                                pass
                        except SequentialReaderError:
                            pass

                        await asyncio.wait_for(reader._producer, 2)
                        self.assertEqual(len(failures), 1)
                        self.assertIn(message, str(failures[0]))
                        spawn.assert_called_once()
                        self.assertIn(
                            "1[0:00.01]-1", spawn.call_args.args
                        )
                        self.assertIsNotNone(process.returncode)
                finally:
                    await reader.close()

    async def test_direct_offsets_and_boundaries(self):
        for offset, span in ((1, "1[0:00.01]-2"), (4576, "1[1:01.01]-2")):
            with self.subTest(offset=offset):
                first = b"a" * PCM_BYTES_PER_SECTOR
                second = b"b" * PCM_BYTES_PER_SECTOR
                reader = SequentialCDReader("/dev/test", [(1, offset + 1), (2, 1)])
                try:
                    with patch.object(asyncio, "create_subprocess_exec", return_value=_FakeProcess(first + second, 777)) as spawn:
                        for invalid in (-1, offset + 1, 0.5, True):
                            with self.assertRaises(ValueError):
                                await anext(reader.stream_track(1, offset_sectors=invalid))
                        spawn.assert_not_called()
                        self.assertEqual(b"".join([c async for c in reader.stream_track(1, offset_sectors=offset)]), first)
                        self.assertEqual(b"".join([c async for c in reader.stream_track(2)]), second)
                        spawn.assert_called_once()
                        self.assertIn(span, spawn.call_args.args)
                finally:
                    await reader.close()

    async def test_reads_tracks_from_one_process_and_routes_exact_pcm(self) -> None:
        track1 = b"1" * PCM_BYTES_PER_SECTOR
        track2 = b"2" * PCM_BYTES_PER_SECTOR
        process = _FakeProcess(track1 + track2, chunk_size=777)
        command_calls = []

        async def fake_create_subprocess_exec(*args, **kwargs):
            command_calls.append((args, kwargs))
            return process

        reader = SequentialCDReader(
            "/dev/test", [(1, 1), (2, 1)], buffer_bytes=2048, chunk_size=1024
        )
        try:
            with patch.object(asyncio, "create_subprocess_exec", fake_create_subprocess_exec):
                actual1 = b"".join([chunk async for chunk in reader.stream_track(1)])
                actual2 = b"".join([chunk async for chunk in reader.stream_track(2)])
            self.assertEqual(actual1, track1)
            self.assertEqual(actual2, track2)
            self.assertEqual(len(command_calls), 1)
            self.assertIn("1-2", command_calls[0][0])
        finally:
            await reader.close()

    async def test_can_start_read_at_requested_track(self) -> None:
        track2 = b"2" * PCM_BYTES_PER_SECTOR
        process = _FakeProcess(track2, chunk_size=1024)
        command_calls = []

        async def fake_create_subprocess_exec(*args, **kwargs):
            command_calls.append(args)
            return process

        reader = SequentialCDReader(
            "/dev/test", [(1, 1), (2, 1)], buffer_bytes=2048, chunk_size=1024
        )
        try:
            with patch.object(asyncio, "create_subprocess_exec", fake_create_subprocess_exec):
                actual = b"".join([chunk async for chunk in reader.stream_track(2)])
            self.assertEqual(actual, track2)
            self.assertIn("2-2", command_calls[0])
        finally:
            await reader.close()


    async def test_close_wakes_blocked_consumers(self) -> None:
        reading = asyncio.Event()

        class BlockingStdout:
            async def read(self, requested: int) -> bytes:
                reading.set()
                await asyncio.Future()
                return b""

        process = _FakeProcess(b"", chunk_size=1024)
        process.stdout = BlockingStdout()
        reader = SequentialCDReader("/dev/test", [(1, 1), (2, 1)])
        streams = [reader.stream_track(number) for number in (1, 2)]
        tasks = []
        try:
            with patch.object(asyncio, "create_subprocess_exec", return_value=process):
                tasks = [asyncio.create_task(anext(stream)) for stream in streams]
                await asyncio.wait_for(reading.wait(), timeout=2)
                self.assertEqual(reader._consumers, {1, 2})
                await asyncio.wait_for(reader.close(), timeout=2)
                for task in tasks:
                    with self.assertRaisesRegex(SequentialReaderError, "Reader is closed"):
                        await asyncio.wait_for(task, timeout=2)
                self.assertTrue(process.terminated)
        finally:
            await reader.close()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            for stream in streams:
                await stream.aclose()

    async def test_close_with_full_queue(self) -> None:
        process = _FakeProcess(b"x" * PCM_BYTES_PER_SECTOR, chunk_size=512)
        reader = SequentialCDReader(
            "/dev/test", [(1, 1)], buffer_bytes=512, chunk_size=512
        )
        stream = reader.stream_track(1)
        try:
            with patch.object(asyncio, "create_subprocess_exec", return_value=process):
                self.assertEqual(await asyncio.wait_for(anext(stream), timeout=2), b"x" * 512)
                # The producer needs a turn to refill the bounded queue.
                for _ in range(100):
                    if reader._queues[1].full():
                        break
                    await asyncio.sleep(0.001)
                self.assertTrue(reader._queues[1].full())
                await asyncio.wait_for(reader.close(), timeout=2)
                with self.assertRaisesRegex(SequentialReaderError, "Reader is closed"):
                    await asyncio.wait_for(anext(stream), timeout=2)
                self.assertTrue(process.terminated)
                self.assertTrue(reader._producer.done())
        finally:
            await reader.close()
            await stream.aclose()


    async def test_concurrent_close_during_startup(self) -> None:
        started = asyncio.Event()
        release = asyncio.Event()
        process = _FakeProcess(b"", chunk_size=1024)

        async def startup(*args, **kwargs):
            started.set()
            await release.wait()
            return process

        reader = SequentialCDReader("/dev/test", [(1, 1)])
        stream = reader.stream_track(1)
        consumer = asyncio.create_task(anext(stream))
        callers = []
        try:
            with patch.object(asyncio, "create_subprocess_exec", startup):
                await asyncio.wait_for(started.wait(), 2)
                callers.append(asyncio.create_task(reader.close()))
                callers.append(asyncio.create_task(reader.close()))
                with self.assertRaisesRegex(SequentialReaderError, "Reader is closed"):
                    await asyncio.wait_for(consumer, 2)
                self.assertFalse(callers[0].done())
                self.assertFalse(callers[1].done())
                release.set()
                await asyncio.wait_for(asyncio.gather(*callers), 2)
                self.assertTrue(process.terminated)
                self.assertTrue(reader._producer.done())
        finally:
            release.set()
            await reader.close()
            await asyncio.gather(consumer, *callers, return_exceptions=True)
            await stream.aclose()

    async def test_cancelled_close_caller_does_not_cancel_cleanup(self) -> None:
        started = asyncio.Event()
        release = asyncio.Event()
        process = _FakeProcess(b"", chunk_size=1024)

        async def startup(*args, **kwargs):
            started.set()
            await release.wait()
            return process

        reader = SequentialCDReader("/dev/test", [(1, 1)])
        stream = reader.stream_track(1)
        consumer = asyncio.create_task(anext(stream))
        caller = None
        try:
            with patch.object(asyncio, "create_subprocess_exec", startup):
                await asyncio.wait_for(started.wait(), 2)
                caller = asyncio.create_task(reader.close())
                with self.assertRaisesRegex(SequentialReaderError, "Reader is closed"):
                    await asyncio.wait_for(consumer, 2)
                caller.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await caller
                self.assertFalse(reader._close_task.done())
                release.set()
                await asyncio.wait_for(reader.close(), 2)
                self.assertTrue(process.terminated)
                self.assertTrue(reader._producer.done())
        finally:
            release.set()
            await reader.close()
            await asyncio.gather(consumer, return_exceptions=True)
            if caller is not None:
                await asyncio.gather(caller, return_exceptions=True)
            await stream.aclose()



class FailureNotificationTests(unittest.IsolatedAsyncioTestCase):
    async def _run_case(self, process=None, startup_error=None):
        failures = []
        reader = SequentialCDReader("/dev/test", [(1, 1)], on_failure=failures.append)

        async def startup(*args, **kwargs):
            if startup_error is not None:
                raise startup_error
            return process

        async def consume():
            return b"".join([chunk async for chunk in reader.stream_track(1)])

        try:
            with patch.object(asyncio, "create_subprocess_exec", startup):
                consumer = asyncio.create_task(consume())
                result = (await asyncio.wait_for(
                    asyncio.gather(consumer, return_exceptions=True), 2
                ))[0]
                await asyncio.wait_for(asyncio.shield(reader._producer), 2)
            return failures, result
        finally:
            await asyncio.wait_for(reader.close(), 2)

    async def test_startup_failure_notified_once(self):
        error = OSError("startup failed")
        failures, result = await self._run_case(startup_error=error)
        self.assertEqual(failures, [error])
        self.assertIsInstance(result, SequentialReaderError)

    async def test_short_pcm_notified_once(self):
        failures, _ = await self._run_case(_FakeProcess(b"x", 1024))
        self.assertEqual(len(failures), 1)
        self.assertRegex(str(failures[0]), "ended before")

    async def test_excess_pcm_notified_once(self):
        failures, _ = await self._run_case(
            _FakeProcess(b"x" * (PCM_BYTES_PER_SECTOR + 1), 4096)
        )
        self.assertEqual(len(failures), 1)
        self.assertRegex(str(failures[0]), "beyond")

    async def test_nonzero_exit_notified_once(self):
        class FailedProcess(_FakeProcess):
            async def wait(self):
                self.returncode = 1
                return 1

        failures, _ = await self._run_case(
            FailedProcess(b"x" * PCM_BYTES_PER_SECTOR, 1024)
        )
        self.assertEqual(len(failures), 1)
        self.assertRegex(str(failures[0]), "status 1")

    async def test_unexpected_read_exception_notified_once(self):
        error = OSError("read failed")

        class FailedStdout:
            async def read(self, requested):
                raise error

        process = _FakeProcess(b"", 1024)
        process.stdout = FailedStdout()
        failures, result = await self._run_case(process)
        self.assertEqual(failures, [error])
        self.assertIsInstance(result, SequentialReaderError)

    async def test_normal_completion_not_notified(self):
        pcm = b"x" * PCM_BYTES_PER_SECTOR
        failures, result = await self._run_case(_FakeProcess(pcm, 1024))
        self.assertEqual(result, pcm)
        self.assertEqual(failures, [])

    async def test_intentional_close_not_notified(self):
        reading = asyncio.Event()
        failures = []

        class BlockingStdout:
            async def read(self, requested):
                reading.set()
                await asyncio.Future()

        process = _FakeProcess(b"", 1024)
        process.stdout = BlockingStdout()
        reader = SequentialCDReader("/dev/test", [(1, 1)], on_failure=failures.append)
        stream = reader.stream_track(1)
        with patch.object(asyncio, "create_subprocess_exec", return_value=process):
            consumer = asyncio.create_task(anext(stream))
            try:
                await asyncio.wait_for(reading.wait(), 2)
                await asyncio.wait_for(reader.close(), 2)
                with self.assertRaisesRegex(SequentialReaderError, "Reader is closed"):
                    await asyncio.wait_for(consumer, 2)
                self.assertEqual(failures, [])
                self.assertTrue(reader._producer.cancelled())
            finally:
                await reader.close()
                await asyncio.gather(consumer, return_exceptions=True)
                await stream.aclose()



class CleanupFailureTests(unittest.IsolatedAsyncioTestCase):
    async def test_completed_producer_failure_retains_unterminated_process(self):
        reader = SequentialCDReader("/dev/test", [(1, 1)])
        process = _FakeProcess(b"", 1024)
        error = RuntimeError("termination failed")
        calls = []

        def fail():
            calls.append(True)
            raise error

        process.terminate = fail
        reader._process = process

        async def producer():
            raise error

        reader._producer = asyncio.create_task(producer())
        await asyncio.wait({reader._producer}, timeout=2)
        self.assertTrue(reader._producer.done())
        with self.assertRaisesRegex(RuntimeError, "termination failed"):
            await asyncio.wait_for(reader.close(), 2)
        self.assertIs(reader._process, process)
        self.assertIsNone(process.returncode)
        self.assertEqual(calls, [True])

    async def test_completed_producer_failure_propagates_after_fallback(self):
        reader = SequentialCDReader("/dev/test", [(1, 1)])
        process = _FakeProcess(b"", 1024)
        reader._process = process
        error = RuntimeError("producer cleanup failed")

        async def producer():
            raise error

        reader._producer = asyncio.create_task(producer())
        await asyncio.wait({reader._producer}, timeout=2)
        self.assertTrue(reader._producer.done())
        with self.assertRaises(RuntimeError) as caught:
            await asyncio.wait_for(reader.close(), 2)
        self.assertIs(caught.exception, error)
        self.assertTrue(process.terminated)
        self.assertIsNotNone(process.returncode)
        self.assertIsNone(reader._process)

    async def test_unconfirmed_termination_retains_process(self):
        reader = SequentialCDReader("/dev/test", [(1, 1)])
        process = _FakeProcess(b"", 1024)

        def terminate():
            pass

        async def wait():
            return 0

        process.terminate = terminate
        process.wait = wait
        reader._process = process
        with self.assertRaisesRegex(RuntimeError, "termination was not confirmed"):
            await asyncio.wait_for(reader.close(), 2)
        self.assertIs(reader._process, process)



class TerminationRaceTests(unittest.IsolatedAsyncioTestCase):
    async def check_race(self, *, producer=False, fallback=False, confirmed=True):
        process = _FakeProcess(b"", 1024)
        reading = asyncio.Event()
        calls = []

        async def read(size):
            reading.set()
            await asyncio.Future()

        def terminate():
            calls.append("terminate")
            if not fallback:
                raise ProcessLookupError("already exited")

        def kill():
            calls.append("kill")
            raise ProcessLookupError("already exited")

        async def wait():
            calls.append("wait")
            if fallback and "kill" not in calls:
                raise TimeoutError("simulated timeout")
            if confirmed:
                process.returncode = 0
            return 0

        process.stdout.read = read
        process.terminate = terminate
        process.kill = kill
        process.wait = wait
        reader = SequentialCDReader("/dev/test", [(1, 1)])
        if producer:
            with patch.object(asyncio, "create_subprocess_exec", return_value=process):
                task = asyncio.create_task(reader._read_sequentially(1))
                try:
                    await asyncio.wait_for(reading.wait(), 2)
                    task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await asyncio.wait_for(task, 2)
                finally:
                    if not task.done():
                        task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
        else:
            reader._process = process
            if confirmed:
                await asyncio.wait_for(reader.close(), 2)
            else:
                with self.assertRaisesRegex(RuntimeError, "termination was not confirmed"):
                    await asyncio.wait_for(reader.close(), 2)
        self.assertEqual(calls, ["terminate", "wait", "kill", "wait"]
                         if fallback else ["terminate", "wait"])
        if confirmed:
            self.assertEqual(process.returncode, 0)
            self.assertIsNone(reader._process)
        else:
            self.assertIsNone(process.returncode)
            self.assertIs(reader._process, process)

    async def test_producer_terminate_exit_race(self):
        await self.check_race(producer=True)

    async def test_producer_kill_exit_race(self):
        await self.check_race(producer=True, fallback=True)

    async def test_close_terminate_exit_race(self):
        await self.check_race()

    async def test_close_kill_exit_race(self):
        await self.check_race(fallback=True)

    async def test_signal_race_without_confirmed_exit(self):
        await self.check_race(confirmed=False)


if __name__ == "__main__":
    unittest.main()
