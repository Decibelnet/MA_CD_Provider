"""Tests for standalone CD lifecycle coordination."""
import asyncio
import importlib
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import patch

package = types.ModuleType("cd_lifecycle_test")
package.__path__ = [str(Path(__file__).resolve().parents[1] / "audio_cd")]
sys.modules[package.__name__] = package
module = importlib.import_module("cd_lifecycle_test.lifecycle")
CDLifecycle = module.CDLifecycle


class FakeManager:
    def __init__(self, device, tracks):
        self.closed = False
        self.last = None

    async def stream_track(self, number, seek_position=0, *, before_start=None, on_prepared=None):
        new_reader = self.last is None or number != self.last + 1 or bool(seek_position)
        if before_start is not None:
            await before_start(new_reader)
        self.last = number
        if on_prepared is not None:
            on_prepared()
        yield b"pcm"

    async def close(self):
        self.closed = True


class LifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.patcher = patch.object(module, "CDReaderManager", FakeManager)
        self.patcher.start()
        self.addCleanup(self.patcher.stop)
        self.lifecycle = CDLifecycle("fake", [(1, 1), (2, 1)], idle_timeout=0.03)
        self.addAsyncCleanup(self.lifecycle.close)

    async def consume(self, number):
        return [chunk async for chunk in self.lifecycle.stream_track(number)]

    async def test_normal_completion_retains_then_expires(self):
        await self.consume(1)
        manager = self.lifecycle._manager
        self.assertFalse(manager.closed)
        await asyncio.wait_for(self.lifecycle._timer, 1)
        self.assertTrue(manager.closed)
        self.assertIsNone(self.lifecycle._manager)

    async def test_new_request_cancels_timer(self):
        await self.consume(1)
        manager = self.lifecycle._manager
        timer = self.lifecycle._timer
        stream = self.lifecycle.stream_track(2)
        await anext(stream)
        await asyncio.gather(timer, return_exceptions=True)
        self.assertIs(self.lifecycle._manager, manager)
        self.assertFalse(manager.closed)
        await stream.aclose()
        self.assertTrue(manager.closed)

    async def test_premature_exit_releases(self):
        stream = self.lifecycle.stream_track(1)
        await anext(stream)
        manager = self.lifecycle._manager
        await stream.aclose()
        self.assertTrue(manager.closed)
        self.assertIsNone(self.lifecycle._manager)

    async def test_other_consumer_prevents_release(self):
        first = self.lifecycle.stream_track(1)
        second = self.lifecycle.stream_track(2)
        await anext(first)
        await anext(second)
        manager = self.lifecycle._manager
        await first.aclose()
        self.assertFalse(manager.closed)
        self.assertIsNone(self.lifecycle._timer)
        await second.aclose()
        self.assertTrue(manager.closed)

    async def test_close_cancels_idle_timer(self):
        await self.consume(1)
        manager = self.lifecycle._manager
        timer = self.lifecycle._timer
        await self.lifecycle.close()
        await asyncio.gather(timer, return_exceptions=True)
        self.assertTrue(manager.closed)
        self.assertIsNone(self.lifecycle._manager)

    async def test_request_waits_for_expiry_cleanup(self):
        await self.consume(1)
        manager = self.lifecycle._manager
        entered = asyncio.Event()
        release = asyncio.Event()

        async def slow_close():
            entered.set()
            await release.wait()
            manager.closed = True

        manager.close = slow_close
        await asyncio.wait_for(entered.wait(), 1)
        request = asyncio.create_task(self.consume(2))
        try:
            await asyncio.sleep(0)
            self.assertFalse(request.done())
            self.assertIs(self.lifecycle._manager, manager)
        finally:
            release.set()
            await asyncio.wait_for(request, 1)
        self.assertTrue(manager.closed)
        self.assertIsNot(self.lifecycle._manager, manager)


class OwnershipTests(LifecycleTests):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.gate = module.DriveAccessCoordinator()
        self.lifecycle = CDLifecycle(
            "fake", [(1, 1), (2, 1)], idle_timeout=0.03,
            coordinator=self.gate,
        )
        self.addAsyncCleanup(self.lifecycle.close)

    async def assert_available(self):
        token = await self.gate.acquire_query()
        self.assertIsNotNone(token)
        self.gate.release(token)

    async def test_ownership_retained_across_tracks_and_idle(self):
        await self.consume(1)
        token = self.lifecycle._ownership
        self.assertIsNotNone(token)
        self.assertIsNone(await self.gate.acquire_query())
        await self.consume(2)
        self.assertIs(self.lifecycle._ownership, token)
        self.assertIsNone(await self.gate.acquire_query())
        await asyncio.wait_for(self.lifecycle._timer, 1)
        await self.assert_available()

    async def test_premature_close_releases_ownership(self):
        stream = self.lifecycle.stream_track(1)
        await anext(stream)
        self.assertIsNone(await self.gate.acquire_query())
        await stream.aclose()
        await self.assert_available()

    async def test_shutdown_releases_ownership(self):
        await self.consume(1)
        await self.lifecycle.close()
        await self.assert_available()

    async def wait_for_acquisition(self):
        async with asyncio.timeout(1):
            while self.lifecycle._acquiring is None:
                await asyncio.sleep(0)

    async def test_reader_waits_for_query(self):
        token = await self.gate.acquire_query()
        request = asyncio.create_task(self.consume(1))
        await self.wait_for_acquisition()
        self.assertFalse(request.done())
        self.assertIsNone(self.lifecycle._manager)
        self.gate.release(token)
        self.assertEqual(await asyncio.wait_for(request, 1), [b"pcm"])
        self.assertIsNone(await self.gate.acquire_query())

    async def test_cancelled_waiter(self):
        token = await self.gate.acquire_query()
        request = asyncio.create_task(self.consume(1))
        await self.wait_for_acquisition()
        request.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await request
        self.assertIsNone(self.lifecycle._manager)
        self.gate.release(token)
        await self.assert_available()

    async def test_manager_creation_failure(self):
        with patch.object(module, "CDReaderManager", side_effect=RuntimeError("creation")):
            with self.assertRaisesRegex(RuntimeError, "creation"):
                await self.consume(1)
        await self.assert_available()

    async def test_cleanup_failure_retains_ownership(self):
        stream = self.lifecycle.stream_track(1)
        await anext(stream)
        manager = self.lifecycle._manager
        original_close = manager.close

        async def fail():
            raise RuntimeError("cleanup")

        manager.close = fail
        try:
            with self.assertRaisesRegex(RuntimeError, "cleanup"):
                await stream.aclose()
            self.assertIs(self.lifecycle._manager, manager)
            self.assertIsNone(await self.gate.acquire_query())
        finally:
            manager.close = original_close
        await self.lifecycle.close()
        await self.assert_available()

    async def test_shutdown_while_waiting(self):
        token = await self.gate.acquire_query()
        request = asyncio.create_task(self.consume(1))
        await self.wait_for_acquisition()
        await asyncio.wait_for(self.lifecycle.close(), 1)
        with self.assertRaisesRegex(module.SequentialReaderError, "Lifecycle is closed"):
            await request
        self.assertIsNone(self.lifecycle._manager)
        self.gate.release(token)
        await self.assert_available()


class SimulatedReader:
    def __init__(self, device, tracks):
        self.closed = False
        self.pcm = asyncio.Event()
        self.pcm.set()

    async def stream_track(self, number):
        await self.pcm.wait()
        if self.closed:
            raise module.SequentialReaderError("Reader is closed")
        yield b"pcm"

    async def close(self):
        self.closed = True
        self.pcm.set()


class ReservationLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        manager_module = importlib.import_module("cd_lifecycle_test.reader_manager")
        patcher = patch.object(manager_module, "SequentialCDReader", SimulatedReader)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.gate = module.DriveAccessCoordinator()
        self.lifecycle = CDLifecycle(
            "fake", [(1, 1), (2, 1), (3, 1)], idle_timeout=0.03,
            coordinator=self.gate,
        )
        self.addAsyncCleanup(self.lifecycle.close)
        self.calls = []

    async def validate(self, new, token):
        self.calls.append((new, token))
        if new:
            self.gate.validate_reservation(token)
        else:
            self.assertIsNone(token)
        self.assertIsNone(await self.gate.acquire_query())

    def stream(self, number=1, seek=0, validate=None):
        return self.lifecycle.stream_track(
            number, seek, validate=validate or self.validate
        )

    async def consume(self, number=1, validate=None):
        return [chunk async for chunk in self.stream(number, validate=validate)]

    async def available(self):
        token = await asyncio.wait_for(self.gate.acquire_query(), 1)
        self.assertIsNotNone(token)
        self.gate.release(token)

    async def test_first_reservation_promoted(self):
        self.assertEqual(await self.consume(), [b"pcm"])
        token = self.lifecycle._ownership
        self.assertEqual(self.calls, [(True, token)])
        with self.assertRaises(RuntimeError):
            self.gate.validate_reservation(token)

    async def test_consecutive_retains_epoch_and_token(self):
        await self.consume()
        epoch = self.lifecycle._epoch
        token = self.lifecycle._ownership
        reader = self.lifecycle._manager._reader
        await self.consume(2)
        self.assertEqual(self.calls, [(True, token), (False, None)])
        self.assertEqual(self.lifecycle._epoch, epoch)
        self.assertIs(self.lifecycle._manager._reader, reader)

    async def test_replacement_closes_before_validation(self):
        await self.consume()
        reader = self.lifecycle._manager._reader
        token = self.lifecycle._ownership

        async def check(new, reservation):
            self.assertTrue(reader.closed)
            self.assertIs(reservation, token)
            await self.validate(new, reservation)

        await self.consume(3, validate=check)
        self.assertIs(self.lifecycle._ownership, token)
        self.assertIsNot(self.lifecycle._manager._reader, reader)

    async def test_idle_expiry_reacquires_reservation(self):
        await self.consume()
        token = self.lifecycle._ownership
        await asyncio.wait_for(self.lifecycle._timer, 1)
        await self.available()
        await self.consume()
        self.assertIsNot(self.lifecycle._ownership, token)
        self.assertTrue(self.calls[-1][0])

    async def test_slow_validation_protects_idle_reader(self):
        await self.consume()
        reader = self.lifecycle._manager._reader
        entered = asyncio.Event()
        release = asyncio.Event()

        async def slow(new, token):
            await self.validate(new, token)
            entered.set()
            await release.wait()

        task = asyncio.create_task(self.consume(2, validate=slow))
        try:
            await asyncio.wait_for(entered.wait(), 1)
            await asyncio.sleep(0.06)
            self.assertFalse(reader.closed)
            self.assertIsNone(self.lifecycle._timer)
        finally:
            release.set()
            await asyncio.wait_for(task, 1)

    async def test_concurrent_preparation_without_pcm(self):
        manager_module = importlib.import_module("cd_lifecycle_test.reader_manager")
        entered = asyncio.Event()
        release = asyncio.Event()
        pcm = asyncio.Event()

        class BlockedReader(SimulatedReader):
            def __init__(self, device, tracks):
                super().__init__(device, tracks)
                self.pcm = pcm

        async def slow(new, token):
            await self.validate(new, token)
            entered.set()
            await release.wait()

        with patch.object(manager_module, "SequentialCDReader", BlockedReader):
            first = asyncio.create_task(self.consume(1, validate=slow))
            second = None
            try:
                await asyncio.wait_for(entered.wait(), 1)
                second = asyncio.create_task(self.consume(2))
                await asyncio.sleep(0)
                self.assertEqual(len(self.calls), 1)
                release.set()
                async with asyncio.timeout(1):
                    while len(self.calls) < 2:
                        await asyncio.sleep(0)
                self.assertFalse(first.done())
                self.assertFalse(second.done())
            finally:
                release.set()
                pcm.set()
                await asyncio.wait_for(asyncio.gather(
                    first, *([second] if second is not None else [])
                ), 1)

    async def test_obsolete_consumer_cannot_release_replacement(self):
        first = self.stream()
        second = self.stream(3)
        try:
            await anext(first)
            await anext(second)
            token = self.lifecycle._ownership
            reader = self.lifecycle._manager._reader
            await first.aclose()
            self.assertEqual(self.lifecycle._active, 1)
            self.assertIs(self.lifecycle._ownership, token)
            self.assertFalse(reader.closed)
        finally:
            await first.aclose()
            await second.aclose()
        await self.available()

    async def test_failed_validation_releases(self):
        async def reject(new, token):
            await self.validate(new, token)
            raise RuntimeError("rejected")

        with self.assertRaisesRegex(RuntimeError, "rejected"):
            await self.consume(validate=reject)
        self.assertIsNone(self.lifecycle._manager)
        await self.available()

    async def test_cancelled_validation_releases(self):
        entered = asyncio.Event()

        async def slow(new, token):
            await self.validate(new, token)
            entered.set()
            await asyncio.Event().wait()

        task = asyncio.create_task(self.consume(validate=slow))
        await asyncio.wait_for(entered.wait(), 1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(task, 1)
        self.assertIsNone(self.lifecycle._manager)
        await self.available()

    async def test_cleanup_failure_blocks_playback(self):
        stream = self.stream()
        await anext(stream)
        reader = self.lifecycle._manager._reader
        original = reader.close

        async def fail():
            raise RuntimeError("cleanup failed")

        reader.close = fail
        try:
            with self.assertRaisesRegex(RuntimeError, "cleanup failed"):
                await stream.aclose()
            self.assertIsNone(await self.gate.acquire_query())
            with self.assertRaisesRegex(module.SequentialReaderError, "cleanup failed"):
                await self.consume(2)
        finally:
            reader.close = original
        await self.lifecycle.close()
        await self.available()

    async def test_shutdown_during_validation(self):
        entered = asyncio.Event()
        release = asyncio.Event()

        async def slow(new, token):
            await self.validate(new, token)
            entered.set()
            await release.wait()

        task = asyncio.create_task(self.consume(validate=slow))
        await asyncio.wait_for(entered.wait(), 1)
        closing = asyncio.create_task(self.lifecycle.close())
        await asyncio.sleep(0)
        release.set()
        with self.assertRaisesRegex(module.SequentialReaderError, "Lifecycle is closed"):
            await asyncio.wait_for(task, 1)
        await asyncio.wait_for(closing, 1)
        self.assertIsNone(self.lifecycle._manager)
        await self.available()


class FailureEpochTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        manager_module = importlib.import_module("cd_lifecycle_test.reader_manager")

        class ReportingReader(SimulatedReader):
            def __init__(self, device, tracks, *, on_failure=None):
                super().__init__(device, tracks)
                self.on_failure = on_failure

        patcher = patch.object(manager_module, "SequentialCDReader", ReportingReader)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.notifications = []
        self.gate = module.DriveAccessCoordinator()
        self.lifecycle = CDLifecycle(
            "fake", [(1, 1), (2, 1), (3, 1)], idle_timeout=90,
            coordinator=self.gate,
            on_failure=lambda epoch, error: self.notifications.append((epoch, error)),
        )
        self.addAsyncCleanup(self.lifecycle.close)

    async def consume(self, number=1):
        async def validate(new, token):
            if new:
                self.gate.validate_reservation(token)
            else:
                self.assertIsNone(token)

        async def read():
            return [chunk async for chunk in self.lifecycle.stream_track(
                number, validate=validate
            )]

        self.assertEqual(await asyncio.wait_for(read(), 2), [b"pcm"])

    async def test_current_failure_carries_epoch_and_error(self):
        await self.consume()
        error = RuntimeError("extraction failed")
        self.lifecycle._manager._reader.on_failure(error)
        self.assertEqual(self.notifications, [(self.lifecycle._epoch, error)])

    async def test_consecutive_failure_preserves_epoch(self):
        await self.consume()
        epoch = self.lifecycle._epoch
        reader = self.lifecycle._manager._reader
        await self.consume(2)
        self.assertIs(self.lifecycle._manager._reader, reader)
        self.assertEqual(self.lifecycle._epoch, epoch)
        error = RuntimeError("consecutive failure")
        reader.on_failure(error)
        self.assertEqual(self.notifications, [(epoch, error)])

    async def test_replacement_failure_uses_new_epoch(self):
        await self.consume()
        old = self.lifecycle._manager._reader
        epoch = self.lifecycle._epoch
        await self.consume(3)
        current = self.lifecycle._manager._reader
        self.assertTrue(old.closed)
        self.assertGreater(self.lifecycle._epoch, epoch)
        old.on_failure(RuntimeError("obsolete"))
        self.assertEqual(self.notifications, [])
        error = RuntimeError("replacement failure")
        current.on_failure(error)
        self.assertEqual(self.notifications, [(self.lifecycle._epoch, error)])

    async def test_expired_manager_notification_ignored(self):
        self.lifecycle.idle_timeout = 0.01
        await self.consume()
        old = self.lifecycle._manager
        reader = old._reader
        await asyncio.wait_for(self.lifecycle._timer, 2)
        self.assertIsNone(self.lifecycle._manager)
        self.lifecycle.idle_timeout = 90
        await self.consume()
        self.assertIsNot(self.lifecycle._manager, old)
        # Invoke the lifecycle-facing callback directly to isolate its guard
        # from the already-tested reader manager identity guard.
        old._on_failure(reader, RuntimeError("obsolete manager"))
        self.assertEqual(self.notifications, [])
        error = RuntimeError("current manager")
        self.lifecycle._manager._reader.on_failure(error)
        self.assertEqual(self.notifications, [(self.lifecycle._epoch, error)])

    async def test_normal_idle_expiry_and_shutdown_do_not_notify(self):
        self.lifecycle.idle_timeout = 0.01
        await self.consume()
        await asyncio.wait_for(self.lifecycle._timer, 2)
        self.assertIsNone(self.lifecycle._manager)
        token = await asyncio.wait_for(self.gate.acquire_query(), 2)
        self.assertIsNotNone(token)
        self.gate.release(token)
        self.lifecycle.idle_timeout = 90
        await self.consume()
        await asyncio.wait_for(self.lifecycle.close(), 2)
        self.assertEqual(self.notifications, [])
        self.assertIsNone(self.lifecycle._ownership)

    async def test_closed_lifecycle_ignores_manager_notification(self):
        await self.consume()
        manager = self.lifecycle._manager
        reader = manager._reader
        original_close = manager.close

        async def close_with_notification():
            manager._on_failure(reader, RuntimeError("during shutdown"))
            await original_close()

        with patch.object(manager, "close", close_with_notification):
            await asyncio.wait_for(self.lifecycle.close(), 2)
        manager._on_failure(reader, RuntimeError("after shutdown"))
        self.assertEqual(self.notifications, [])


class IdleCleanupFailureTests(unittest.IsolatedAsyncioTestCase):
    async def test_idle_failure_logged_and_ownership_retained(self):
        manager_module = importlib.import_module("cd_lifecycle_test.reader_manager")
        gate = module.DriveAccessCoordinator()
        lifecycle = CDLifecycle("fake", [(1, 1), (2, 1)],
                                idle_timeout=0.01, coordinator=gate)
        with patch.object(manager_module, "SequentialCDReader", SimulatedReader):
            try:
                async def consume(number):
                    return [chunk async for chunk in lifecycle.stream_track(number)]

                await asyncio.wait_for(consume(1), 2)
                manager = lifecycle._manager
                reader = manager._reader
                original = reader.close
                token = lifecycle._ownership

                async def fail():
                    raise RuntimeError("idle termination failed")

                reader.close = fail
                try:
                    timer = lifecycle._timer
                    with self.assertLogs(module.LOGGER, level="ERROR") as logs:
                        # asyncio.wait does not retrieve the task exception.
                        await asyncio.wait({timer}, timeout=2)
                        self.assertTrue(timer.done())
                        await asyncio.sleep(0)
                    self.assertIn("CD idle cleanup failed", logs.output[0])
                    self.assertIn("idle termination failed", logs.output[0])
                    self.assertTrue(lifecycle._cleanup_failed)
                    self.assertIs(lifecycle._manager, manager)
                    self.assertIs(manager._reader, reader)
                    self.assertIs(lifecycle._ownership, token)
                    self.assertIsNone(await gate.acquire_query())
                    with self.assertRaisesRegex(module.SequentialReaderError, "cleanup failed"):
                        await asyncio.wait_for(consume(2), 2)
                finally:
                    reader.close = original
            finally:
                await asyncio.wait_for(lifecycle.close(), 2)
            token = await asyncio.wait_for(gate.acquire_query(), 2)
            self.assertIsNotNone(token)
            gate.release(token)
