"""Standalone manager tests with a controlled reader."""

import asyncio
import importlib
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import patch

package = types.ModuleType("cd_manager_test")
package.__path__ = [str(Path(__file__).resolve().parents[1] / "audio_cd")]
sys.modules[package.__name__] = package
module = importlib.import_module("cd_manager_test.reader_manager")


class FakeReader:
    instances = []

    def __init__(self, device, tracks):
        assert all(r.closed for r in self.instances)
        self.instances.append(self)
        self.closed = False
        self.fail = False
        self.tracks = dict(tracks)
        self.requests = []

    async def stream_track(self, number, *, offset_sectors=0):
        if self.fail:
            raise module.SequentialReaderError("read failed")
        self.requests.append((number, offset_sectors))
        yield bytes([number]) * ((self.tracks[number] - offset_sectors) * 2352)

    async def close(self):
        await asyncio.sleep(0)
        self.closed = True


class ManagerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        FakeReader.instances = []
        self.patcher = patch.object(module, "SequentialCDReader", FakeReader)
        self.patcher.start()
        self.addCleanup(self.patcher.stop)
        self.manager = module.CDReaderManager("/dev/test", [(n, 100) for n in range(1, 5)])
        self.addAsyncCleanup(self.manager.close)

    async def read(self, number, seek=0):
        return b"".join([c async for c in self.manager.stream_track(number, seek)])

    async def test_consecutive_reuse(self):
        await self.read(1)
        await self.read(2)
        await self.read(3)
        self.assertEqual(len(FakeReader.instances), 1)

    async def test_skip_backward_repeat(self):
        for number in (1, 3, 2, 2):
            await self.read(number)
        self.assertEqual(len(FakeReader.instances), 4)
        self.assertTrue(all(r.closed for r in FakeReader.instances[:-1]))

    async def test_seek_restarts_at_offset(self):
        await self.read(1)
        self.assertEqual(await self.read(2, 1), bytes([2]) * 58800)
        self.assertEqual(len(FakeReader.instances), 2)
        self.assertTrue(FakeReader.instances[0].closed)
        self.assertEqual(FakeReader.instances[1].requests, [(2, 75)])
        self.assertEqual(await self.read(3), bytes([3]) * 235200)
        self.assertEqual(FakeReader.instances[1].requests, [(2, 75), (3, 0)])

    async def test_failure_invalidates(self):
        await self.read(1)
        FakeReader.instances[0].fail = True
        with self.assertRaisesRegex(module.SequentialReaderError, "read failed"):
            await self.read(2)
        self.assertTrue(FakeReader.instances[0].closed)
        await self.read(3)
        self.assertEqual(len(FakeReader.instances), 2)

    async def test_concurrent_consecutive_requests(self):
        first, second = await asyncio.gather(self.read(1), self.read(2))
        self.assertEqual(first, bytes([1]) * 235200)
        self.assertEqual(second, bytes([2]) * 235200)
        self.assertEqual(len(FakeReader.instances), 1)

    async def test_close_prevents_new_requests(self):
        await self.read(1)
        await self.manager.close()
        self.assertTrue(FakeReader.instances[0].closed)
        with self.assertRaisesRegex(module.SequentialReaderError, "manager is closed"):
            await self.read(2)

    async def read_validated(self, number, callback, seek=0):
        return b"".join([
            c async for c in self.manager.stream_track(
                number, seek, before_start=callback
            )
        ])

    async def test_hook_first_and_consecutive(self):
        calls = []

        async def validate(new_reader):
            calls.append(new_reader)
            self.assertEqual(len(FakeReader.instances), 0 if new_reader else 1)

        await self.read_validated(1, validate)
        await self.read_validated(2, validate)
        self.assertEqual(calls, [True, False])
        self.assertEqual(len(FakeReader.instances), 1)

    async def test_hook_after_replacement_cleanup(self):
        await self.read(1)
        calls = []

        async def validate(new_reader):
            self.assertTrue(new_reader)
            self.assertTrue(all(r.closed for r in FakeReader.instances))
            calls.append(len(FakeReader.instances))

        for number, seek in ((3, 0), (2, 0), (2, 0), (3, 1)):
            await self.read_validated(number, validate, seek)
        self.assertEqual(calls, [1, 2, 3, 4])
        self.assertEqual(len(FakeReader.instances), 5)

    async def test_hook_failure_prevents_new_reader(self):
        await self.read(1)

        async def reject(new_reader):
            raise RuntimeError("validation failed")

        with self.assertRaisesRegex(RuntimeError, "validation failed"):
            await self.read_validated(3, reject)
        self.assertEqual(len(FakeReader.instances), 1)
        self.assertTrue(FakeReader.instances[0].closed)
        await self.read(3)
        self.assertEqual(len(FakeReader.instances), 2)

    async def test_hook_failure_prevents_reuse(self):
        await self.read(1)

        async def reject(new_reader):
            self.assertFalse(new_reader)
            raise RuntimeError("validation failed")

        with self.assertRaisesRegex(RuntimeError, "validation failed"):
            await self.read_validated(2, reject)
        self.assertEqual(self.manager._last_index, 0)
        self.assertEqual(len(FakeReader.instances), 1)
        await self.read(2)
        self.assertEqual(len(FakeReader.instances), 1)

    async def test_hook_cancellation_prevents_start(self):
        entered = asyncio.Event()

        async def validate(new_reader):
            entered.set()
            await asyncio.Event().wait()

        task = asyncio.create_task(self.read_validated(1, validate))
        try:
            await asyncio.wait_for(entered.wait(), 1)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        self.assertTrue(task.cancelled())
        self.assertEqual(FakeReader.instances, [])
        await self.read(1)
        self.assertEqual(len(FakeReader.instances), 1)

    async def test_cleanup_failure_prevents_hook(self):
        await self.read(1)
        reader = FakeReader.instances[0]
        calls = []

        async def fail():
            raise RuntimeError("cleanup failed")

        async def validate(new_reader):
            calls.append(new_reader)

        with patch.object(reader, "close", fail):
            with self.assertRaisesRegex(RuntimeError, "cleanup failed"):
                await self.read_validated(3, validate)
        self.assertEqual(calls, [])
        self.assertEqual(len(FakeReader.instances), 1)
        self.assertIs(self.manager._reader, reader)

    async def test_hook_serializes_competing_requests(self):
        entered = asyncio.Event()
        proceed = asyncio.Event()
        calls = []

        async def first(new_reader):
            calls.append(new_reader)
            entered.set()
            await proceed.wait()

        async def second(new_reader):
            calls.append(new_reader)

        a = asyncio.create_task(self.read_validated(1, first))
        b = None
        try:
            await asyncio.wait_for(entered.wait(), 1)
            b = asyncio.create_task(self.read_validated(2, second))
            await asyncio.sleep(0)
            self.assertEqual(calls, [True])
            self.assertEqual(FakeReader.instances, [])
            self.assertFalse(b.done())
            proceed.set()
            await asyncio.wait_for(asyncio.gather(a, b), 1)
            self.assertEqual(calls, [True, False])
            self.assertEqual(len(FakeReader.instances), 1)
        finally:
            proceed.set()
            tasks = [t for t in (a, b) if t is not None]
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def test_prepared_before_pcm(self):
        registered = asyncio.Event()
        prepared = asyncio.Event()
        pcm = asyncio.Event()

        async def blocked_stream(reader, number):
            registered.set()
            await pcm.wait()
            yield b"pcm"

        def signal():
            self.assertTrue(registered.is_set())
            prepared.set()

        with patch.object(FakeReader, "stream_track", blocked_stream):
            stream = self.manager.stream_track(1, on_prepared=signal)
            task = asyncio.create_task(anext(stream))
            try:
                await asyncio.wait_for(prepared.wait(), 1)
                self.assertFalse(task.done())
                pcm.set()
                self.assertEqual(await asyncio.wait_for(task, 1), b"pcm")
            finally:
                pcm.set()
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                await stream.aclose()

    async def test_prepared_not_signalled_on_validation_failure(self):
        calls = []

        async def reject(new_reader):
            raise RuntimeError("validation failed")

        with self.assertRaisesRegex(RuntimeError, "validation failed"):
            async for _ in self.manager.stream_track(
                1, before_start=reject, on_prepared=lambda: calls.append(True)
            ):
                pass
        self.assertEqual(calls, [])

    async def test_prepared_not_signalled_on_registration_failure(self):
        calls = []

        async def fail(reader, number):
            raise module.SequentialReaderError("registration failed")
            yield b""

        with patch.object(FakeReader, "stream_track", fail):
            with self.assertRaisesRegex(module.SequentialReaderError, "registration failed"):
                async for _ in self.manager.stream_track(
                    1, on_prepared=lambda: calls.append(True)
                ):
                    pass
        self.assertEqual(calls, [])


class FailureIdentityTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        FakeReader.instances = []
        self.notifications = []

        class ReportingReader(FakeReader):
            def __init__(self, device, tracks, *, on_failure=None):
                super().__init__(device, tracks)
                self.on_failure = on_failure

        patcher = patch.object(module, "SequentialCDReader", ReportingReader)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.manager = module.CDReaderManager(
            "/dev/test", [(n, 100) for n in range(1, 5)],
            on_failure=lambda reader, error: self.notifications.append((reader, error)),
        )
        self.addAsyncCleanup(self.manager.close)

    async def read(self, number, seek=0):
        async def consume():
            return b"".join([
                chunk async for chunk in self.manager.stream_track(number, seek)
            ])
        return await asyncio.wait_for(consume(), 2)

    async def test_current_reader_failure_forwarded_with_identity(self):
        await self.read(1)
        reader = FakeReader.instances[0]
        error = RuntimeError("extraction failed")
        reader.on_failure(error)
        self.assertEqual(self.notifications, [(reader, error)])

    async def test_consecutive_requests_preserve_failure_identity(self):
        await self.read(1)
        reader = FakeReader.instances[0]
        await self.read(2)
        self.assertEqual(len(FakeReader.instances), 1)
        self.assertIs(self.manager._reader, reader)
        error = RuntimeError("second track failed")
        reader.on_failure(error)
        self.assertEqual(self.notifications, [(reader, error)])

    async def test_replaced_reader_notifications_ignored(self):
        await self.read(1)
        old = FakeReader.instances[0]
        await self.read(3)
        current = FakeReader.instances[1]
        self.assertTrue(old.closed)
        old.on_failure(RuntimeError("obsolete failure"))
        self.assertEqual(self.notifications, [])
        error = RuntimeError("current failure")
        current.on_failure(error)
        self.assertEqual(self.notifications, [(current, error)])

    async def test_closed_manager_ignores_notifications(self):
        await self.read(1)
        reader = FakeReader.instances[0]
        original_close = reader.close

        async def close_with_notification():
            reader.on_failure(RuntimeError("notification during shutdown"))
            await original_close()

        with patch.object(reader, "close", close_with_notification):
            await asyncio.wait_for(self.manager.close(), 2)
        reader.on_failure(RuntimeError("late notification"))
        self.assertTrue(reader.closed)
        self.assertEqual(self.notifications, [])

    async def test_ordinary_replacement_and_shutdown_do_not_notify(self):
        for number, seek in ((1, 0), (3, 0), (2, 0), (2, 0), (3, 1)):
            await self.read(number, seek)
        self.assertEqual(len(FakeReader.instances), 5)
        self.assertTrue(all(reader.closed for reader in FakeReader.instances[:-1]))
        await asyncio.wait_for(self.manager.close(), 2)
        self.assertTrue(all(reader.closed for reader in FakeReader.instances))
        self.assertEqual(self.notifications, [])
