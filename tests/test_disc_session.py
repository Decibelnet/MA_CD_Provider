"""Standalone disc session regression tests."""
import asyncio
import hashlib
import importlib
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

package = types.ModuleType("cd_session_test")
package.__path__ = [str(Path(__file__).resolve().parents[1] / "audio_cd")]
sys.modules[package.__name__] = package
session = importlib.import_module("cd_session_test.disc_session")
media = importlib.import_module("cd_session_test.media_status")

TOC = "  1. 4504 [01:00.04] 0 [00:00.00]\n"
PRESENT = media.MediaObservation(media.DriveStatus.DISC_PRESENT, False)
CHANGED = media.MediaObservation(media.DriveStatus.DISC_PRESENT, True)
EMPTY = media.MediaObservation(media.DriveStatus.NO_DISC, False)


class DiscSessionTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.manager = session.DiscSessionManager()
        self.manager.media.check = AsyncMock(return_value=PRESENT)
        self.manager.drive.query = AsyncMock(return_value=TOC)

    async def test_creation_and_cache(self):
        first = await self.manager.refresh()
        self.assertEqual(first.disc_id, hashlib.sha256(TOC.encode()).hexdigest()[:12])
        self.assertEqual(first.generation, 1)
        self.assertEqual(first.track_sectors, ((1, 4504),))
        self.assertEqual(first.tracks, ((1, 60),))
        self.assertIs(await self.manager.refresh(), first)
        self.manager.drive.query.assert_awaited_once()
        await self.manager.close()

    async def test_forced_refresh_keeps_generation(self):
        first = await self.manager.refresh()
        second = await self.manager.refresh(force=True)
        self.assertEqual(first.generation, second.generation)
        self.assertIs(first.lifecycle, second.lifecycle)
        self.assertGreaterEqual(second.checked_at, first.checked_at)
        self.assertEqual(self.manager.drive.query.await_count, 2)
        await self.manager.close()

    async def test_same_disc_reinsertion(self):
        first = await self.manager.refresh()
        self.manager.media.check.side_effect = [CHANGED, PRESENT, PRESENT]
        second = await self.manager.refresh()
        self.assertEqual(first.disc_id, second.disc_id)
        self.assertGreater(second.generation, first.generation)
        self.assertIsNot(first.lifecycle, second.lifecycle)
        self.assertTrue(first.lifecycle._closed)
        await self.manager.close()

    async def test_retained_present_cannot_authorize(self):
        first = await self.manager.refresh()
        retained = media.MediaObservation(media.DriveStatus.DISC_PRESENT, False,
                                          retained=True)
        self.manager.media.check.side_effect = [retained, EMPTY, EMPTY]
        with self.assertRaises(session.DriveError):
            await self.manager.refresh()
        self.assertIsNone(self.manager.current)
        self.assertTrue(first.lifecycle._closed)
        self.manager.drive.query.assert_awaited_once()

    async def test_retained_change_invalidates(self):
        first = await self.manager.refresh()
        retained = media.MediaObservation(media.DriveStatus.DISC_PRESENT, True,
                                          retained=True)
        self.manager.media.check.side_effect = [retained, PRESENT, PRESENT, PRESENT]
        second = await self.manager.refresh()
        self.assertGreater(second.generation, first.generation)
        self.assertTrue(first.lifecycle._closed)
        await self.manager.close()

    async def test_obsolete_request_rejected(self):
        first = await self.manager.refresh()
        self.manager.media.check.side_effect = [CHANGED, PRESENT]
        with self.assertRaisesRegex(session.DriveError, "Obsolete"):
            await self.manager.refresh(expected_generation=first.generation)
        self.assertIsNone(self.manager.current)
        self.manager.drive.query.assert_awaited_once()

    async def test_old_failure_does_not_invalidate_replacement(self):
        first = await self.manager.refresh()
        await self.manager.invalidate(first.generation)
        second = await self.manager.refresh()
        await self.manager.invalidate(first.generation)
        self.assertIs(self.manager.current, second)
        await self.manager.close()

    async def test_skipped_metadata_query_preserves_timestamp(self):
        first = await self.manager.refresh()
        self.manager.drive.query.return_value = None
        self.assertIs(await self.manager.refresh(force=True), first)
        await self.manager.close()

    async def test_media_change_during_query(self):
        self.manager.media.check.side_effect = [PRESENT, CHANGED]
        with self.assertRaises(session.DriveError):
            await self.manager.refresh()
        self.assertIsNone(self.manager.current)

    async def test_query_failure_invalidates(self):
        first = await self.manager.refresh()
        self.manager.drive.query.side_effect = session.DriveError("query failed")
        with self.assertRaises(session.DriveError):
            await self.manager.refresh(force=True)
        self.assertIsNone(self.manager.current)
        self.assertTrue(first.lifecycle._closed)

    async def test_cancelled_invalidation_retains_cleanup(self):
        first = await self.manager.refresh()
        entered = asyncio.Event()
        release = asyncio.Event()
        original_close = first.lifecycle.close

        async def delayed_close():
            entered.set()
            await release.wait()
            await original_close()

        first.lifecycle.close = delayed_close
        invalidation = asyncio.create_task(self.manager.invalidate(first.generation))
        replacement = None
        try:
            await asyncio.wait_for(entered.wait(), 5)
            self.assertIsNone(self.manager.current)
            invalidation.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await invalidation
            replacement = asyncio.create_task(self.manager.refresh())
            await asyncio.sleep(0)
            self.assertFalse(replacement.done())
            self.manager.drive.query.assert_awaited_once()
            release.set()
            second = await asyncio.wait_for(replacement, 5)
            self.assertTrue(first.lifecycle._closed)
            self.assertGreater(second.generation, first.generation)
        finally:
            release.set()
            await asyncio.gather(*[t for t in (invalidation, replacement)
                                   if t is not None], return_exceptions=True)
            await self.manager.close()

    async def test_cleanup_failure_blocks_replacement(self):
        first = await self.manager.refresh()
        first.lifecycle.close = AsyncMock(side_effect=RuntimeError("cleanup failed"))
        with self.assertRaisesRegex(RuntimeError, "cleanup failed"):
            await self.manager.invalidate(first.generation)
        self.assertIsNone(self.manager.current)
        with self.assertRaisesRegex(RuntimeError, "cleanup failed"):
            await self.manager.refresh()
        self.manager.drive.query.assert_awaited_once()

    async def test_close_rejects_future_requests(self):
        first = await self.manager.refresh()
        await self.manager.close()
        await self.manager.close()
        self.assertIsNone(self.manager.current)
        self.assertTrue(first.lifecycle._closed)
        with self.assertRaisesRegex(session.DriveError, "closed"):
            await self.manager.refresh()


class PlaybackTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.manager = session.DiscSessionManager(idle_timeout=0.05)
        self.addAsyncCleanup(self.manager.close)
        self.manager.media.check = AsyncMock(return_value=PRESENT)
        self.toc = TOC + "  2. 4504 [01:00.04] 4504 [01:00.04]\n" + "  3. 4504 [01:00.04] 9008 [02:00.08]\n"
        self.tokens = []
        self.readers = []
        self.pcm = asyncio.Event()
        self.pcm.set()
        owner = self

        class Reader:
            def __init__(self, device, tracks, *, on_failure=None):
                self.on_failure = on_failure
                self.tracks = dict(tracks)
                self.closed = False
                owner.readers.append(self)

            async def stream_track(self, number, *, offset_sectors=0):
                await owner.pcm.wait()
                if self.closed:
                    raise RuntimeError("reader closed")
                yield b"x" * ((self.tracks[number] - offset_sectors) * 2352)

            async def close(self):
                self.closed = True
                owner.pcm.set()

        p = patch.object(importlib.import_module("cd_session_test.reader_manager"),
                         "SequentialCDReader", Reader)
        p.start()
        self.addCleanup(p.stop)

        async def query(*, reservation=None):
            if reservation is not None:
                self.manager.coordinator.validate_reservation(reservation)
                self.assertIsNone(await self.manager.coordinator.acquire_query())
            self.tokens.append(reservation)
            return self.toc

        self.manager.drive.query = AsyncMock(side_effect=query)
        self.first = await self.manager.refresh()

    def stream(self, number=1, seek=0, **kwargs):
        return self.manager.stream_track(self.first.disc_id, number, seek, **kwargs)

    async def play(self, number=1, seek=0, **kwargs):
        return b"".join([chunk async for chunk in self.stream(number, seek, **kwargs)])

    async def available(self):
        token = await asyncio.wait_for(self.manager.coordinator.acquire_query(), 1)
        self.assertIsNotNone(token)
        self.manager.coordinator.release(token)

    async def test_first_playback(self):
        self.assertEqual(len(await self.play()), 10593408)
        self.assertEqual(len(self.tokens), 2)
        self.assertIs(self.tokens[-1], self.first.lifecycle._ownership)
        self.assertEqual(self.manager.current.generation, self.first.generation)

    async def test_consecutive(self):
        await self.play()
        await self.play(2)
        self.assertEqual(len(self.tokens), 2)
        self.assertEqual(len(self.readers), 1)

    async def replacement(self, first, second, seek=0):
        await self.play(first)
        token = self.tokens[-1]
        result = await self.play(second, seek)
        self.assertEqual(len(result), 10593408 - seek * 176400)
        self.assertEqual(len(self.readers), 2)
        self.assertTrue(self.readers[0].closed)
        self.assertEqual(len(self.tokens), 3)
        self.assertIs(self.tokens[-1], token)

    async def test_forward_skip(self):
        await self.replacement(1, 3)

    async def test_backward_skip(self):
        await self.replacement(2, 1)

    async def test_repeat(self):
        await self.replacement(1, 1)

    async def test_seek(self):
        await self.replacement(1, 2, 1)

    async def test_idle_expiry(self):
        await self.play()
        token = self.tokens[-1]
        await asyncio.wait_for(self.first.lifecycle._timer, 1)
        await self.available()
        await self.play()
        self.assertIsNot(self.tokens[-1], token)
        self.assertTrue(self.readers[0].closed)

    async def test_wrong_identity(self):
        with self.assertRaises(session.DriveError):
            await anext(self.manager.stream_track("wrong", 1))
        self.assertIs(self.manager.current, self.first)
        self.assertEqual(len(self.tokens), 1)

    async def test_obsolete_generation(self):
        with self.assertRaisesRegex(session.DriveError, "Obsolete"):
            await self.play(expected_generation=0)
        self.assertIs(self.manager.current, self.first)
        self.assertEqual(len(self.tokens), 1)

    async def rejected(self):
        with self.assertRaises(session.DriveError):
            await self.play()
        self.assertIsNone(self.manager.current)
        self.assertTrue(self.first.lifecycle._closed)
        self.assertEqual(self.readers, [])
        await self.available()

    async def test_change_before_extraction(self):
        self.manager.media.check.return_value = CHANGED
        await self.rejected()
        self.assertEqual(len(self.tokens), 1)

    async def test_change_during_toc(self):
        self.manager.media.check.side_effect = [PRESENT, CHANGED]
        await self.rejected()
        self.assertEqual(len(self.tokens), 2)

    async def test_toc_mismatch(self):
        self.toc = TOC
        await self.rejected()

    async def test_retained_adverse_playback(self):
        self.manager.media.check.side_effect = [
            media.MediaObservation(media.DriveStatus.DISC_PRESENT, True, retained=True),
            PRESENT,
        ]
        await self.rejected()

    async def wait_prepared(self):
        async with asyncio.timeout(1):
            while not self.first.lifecycle._active:
                await asyncio.sleep(0)

    async def test_session_lock_released_before_pcm(self):
        self.pcm.clear()
        task = asyncio.create_task(self.play())
        try:
            await self.wait_prepared()
            self.assertFalse(task.done())
            self.assertFalse(self.manager._lock.locked())
            await asyncio.wait_for(self.manager.refresh(), 1)
        finally:
            self.pcm.set()
            await asyncio.wait_for(task, 1)

    async def test_concurrent_preparation(self):
        self.pcm.clear()
        first = asyncio.create_task(self.play())
        second = None
        try:
            await self.wait_prepared()
            second = asyncio.create_task(self.play(2))
            async with asyncio.timeout(1):
                while self.first.lifecycle._active != 2:
                    await asyncio.sleep(0)
            self.assertEqual(len(self.tokens), 2)
            self.assertEqual(len(self.readers), 1)
        finally:
            self.pcm.set()
            await asyncio.wait_for(asyncio.gather(
                first, *([second] if second is not None else [])
            ), 1)

    async def test_cancelled_validation_preserves_identity(self):
        entered = asyncio.Event()

        async def observe():
            entered.set()
            await asyncio.Event().wait()

        self.manager.media.check.side_effect = observe
        task = asyncio.create_task(self.play())
        await asyncio.wait_for(entered.wait(), 1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(task, 1)
        self.assertIs(self.manager.current, self.first)
        await self.available()

    async def delayed_failure(self):
        await self.play()
        entered = asyncio.Event()
        release = asyncio.Event()
        reader = self.readers[0]
        original = reader.close

        async def close():
            entered.set()
            await release.wait()
            await original()

        reader.close = close
        self.manager.media.check.return_value = CHANGED
        task = asyncio.create_task(self.play(2))
        try:
            await asyncio.wait_for(entered.wait(), 1)
        except BaseException:
            release.set()
            await asyncio.gather(task, return_exceptions=True)
            raise
        return task, release

    async def test_immediate_detachment(self):
        task, release = await self.delayed_failure()
        try:
            self.assertIsNone(self.manager.current)
            self.assertFalse(self.first.lifecycle._closed)
            self.assertIsNone(await self.manager.coordinator.acquire_query())
        finally:
            release.set()
            with self.assertRaises(session.DriveError):
                await asyncio.wait_for(task, 1)
        self.assertTrue(self.first.lifecycle._closed)
        await self.available()

    async def test_cancelled_deferred_cleanup(self):
        entered = asyncio.Event()
        release = asyncio.Event()
        original = self.first.lifecycle.close

        async def close():
            entered.set()
            await release.wait()
            await original()

        self.first.lifecycle.close = close
        self.manager.media.check.return_value = CHANGED
        task = asyncio.create_task(self.play())
        replacement = None
        try:
            await asyncio.wait_for(entered.wait(), 1)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertIsNotNone(self.manager._cleanup)
            self.manager.media.check.return_value = PRESENT
            replacement = asyncio.create_task(self.manager.refresh())
            await asyncio.sleep(0)
            self.assertFalse(replacement.done())
            release.set()
            second = await asyncio.wait_for(replacement, 1)
            self.assertGreater(second.generation, self.first.generation)
        finally:
            release.set()
            await asyncio.gather(task, *([replacement] if replacement else []),
                                 return_exceptions=True)

    async def test_cleanup_failure_blocks_replacement(self):
        original = self.first.lifecycle.close
        self.first.lifecycle.close = AsyncMock(side_effect=RuntimeError("cleanup failed"))
        self.manager.media.check.return_value = CHANGED
        try:
            with self.assertRaisesRegex(RuntimeError, "cleanup failed"):
                await self.play()
            self.assertIsNone(self.manager.current)
            with self.assertRaisesRegex(RuntimeError, "cleanup failed"):
                await self.manager.refresh()
        finally:
            # Restore only the deliberately injected test failure.
            self.manager._cleanup = None
            self.first.lifecycle.close = original
            await original()

    async def test_required_toc_skipped(self):
        await self.play()
        current = self.manager.current
        self.manager.drive.query.side_effect = None
        self.manager.drive.query.return_value = None
        with self.assertRaisesRegex(session.DriveError, "Fresh CD TOC"):
            await self.manager.refresh(require_toc=True)
        self.assertIs(self.manager.current, current)
        self.assertFalse(self.readers[0].closed)

    async def test_retained_change_after_metadata_query(self):
        self.manager.media.check.side_effect = [
            PRESENT,
            media.MediaObservation(media.DriveStatus.DISC_PRESENT, True, retained=True),
            PRESENT,
        ]
        with self.assertRaises(session.DriveError):
            await self.manager.refresh(force=True)
        self.assertIsNone(self.manager.current)
        self.assertTrue(self.first.lifecycle._closed)


class AutomaticFailureTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        # Reuse the playback fixture, not its test methods.
        await PlaybackTests.asyncSetUp(self)
        self.first.lifecycle.idle_timeout = 90

    stream = PlaybackTests.stream
    play = PlaybackTests.play
    available = PlaybackTests.available

    async def start(self, number=1):
        await asyncio.wait_for(self.play(number), 2)
        return self.readers[-1]

    def report(self, reader):
        reader.on_failure(RuntimeError("extraction failed"))
        return self.manager._failures[self.first.generation]

    async def test_automatic_invalidation_and_recovery(self):
        reader = await self.start()
        handler = self.report(reader)
        self.assertIsNone(self.manager.current)
        await asyncio.wait_for(asyncio.shield(handler), 2)
        self.assertTrue(reader.closed)
        self.assertTrue(self.first.lifecycle._closed)
        await self.available()
        second = await asyncio.wait_for(self.manager.refresh(), 2)
        self.assertEqual(second.disc_id, self.first.disc_id)
        self.assertGreater(second.generation, self.first.generation)
        self.assertIsNot(second.lifecycle, self.first.lifecycle)

    async def test_immediate_unavailability_and_ownership_until_cleanup(self):
        reader = await self.start()
        entered = asyncio.Event()
        release = asyncio.Event()
        original = reader.close

        async def delayed_close():
            entered.set()
            await release.wait()
            await original()

        reader.close = delayed_close
        handler = self.report(reader)
        try:
            self.assertIsNone(self.manager.current)
            await asyncio.wait_for(entered.wait(), 2)
            self.assertFalse(reader.closed)
            self.assertIsNone(await self.manager.coordinator.acquire_query())
            self.assertFalse(handler.done())
        finally:
            release.set()
            await asyncio.wait_for(asyncio.shield(handler), 2)
        self.assertTrue(reader.closed)
        await self.available()

    async def test_duplicate_failure_schedules_only_one_handler(self):
        reader = await self.start()
        handler = self.report(reader)
        reader.on_failure(RuntimeError("duplicate"))
        self.assertIs(self.manager._failures[self.first.generation], handler)
        self.assertEqual(len(self.manager._failures), 1)
        await asyncio.wait_for(asyncio.shield(handler), 2)
        self.assertIsNone(self.manager.current)

    async def test_obsolete_generation_notification_ignored(self):
        reader = await self.start()
        await asyncio.wait_for(asyncio.shield(self.report(reader)), 2)
        second = await asyncio.wait_for(self.manager.refresh(), 2)
        # Bypass upstream guards to isolate the session generation guard.
        self.first.lifecycle._on_failure(1, RuntimeError("obsolete generation"))
        self.assertIs(self.manager.current, second)
        self.assertNotIn(self.first.generation, self.manager._failures)

    async def test_normal_completion_and_replacement_preserve_generation(self):
        old = await self.start()
        await self.start(2)
        self.assertIs(self.readers[-1], old)
        current = await self.start(1)
        self.assertIsNot(current, old)
        self.assertTrue(old.closed)
        old.on_failure(RuntimeError("obsolete reader"))
        self.assertEqual(self.manager.current.generation, self.first.generation)
        self.assertEqual(self.manager._failures, {})
        self.assertEqual(self.manager._failed_generations, set())

    async def test_idle_expiry_preserves_session(self):
        self.first.lifecycle.idle_timeout = 0.01
        reader = await self.start()
        await asyncio.wait_for(self.first.lifecycle._timer, 2)
        self.assertTrue(reader.closed)
        await self.available()
        self.assertEqual(self.manager.current.generation, self.first.generation)
        self.assertEqual(self.manager._failed_generations, set())


class FailureConcurrencyTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await AutomaticFailureTests.asyncSetUp(self)

    stream = PlaybackTests.stream
    play = PlaybackTests.play
    available = PlaybackTests.available
    start = AutomaticFailureTests.start
    report = AutomaticFailureTests.report

    async def cancel_pending_handler(self):
        reader = await self.start()
        async with self.manager._lock:
            handler = self.report(reader)
            await asyncio.sleep(0)
            handler.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await asyncio.wait_for(handler, 2)
        self.assertIsNone(self.manager.current)
        self.assertIn(self.first.generation, self.manager._failed_generations)
        self.assertNotIn(self.first.generation, self.manager._failures)
        return reader

    async def test_cancelled_handler_failure_consumed_by_refresh(self):
        reader = await self.cancel_pending_handler()
        second = await asyncio.wait_for(self.manager.refresh(), 2)
        self.assertTrue(reader.closed)
        self.assertGreater(second.generation, self.first.generation)
        await self.available()

    async def test_cancelled_handler_failure_consumed_by_playback(self):
        reader = await self.cancel_pending_handler()
        with self.assertRaises(session.DriveError):
            await asyncio.wait_for(self.play(expected_generation=self.first.generation), 2)
        self.assertTrue(reader.closed)
        self.assertIsNone(self.manager.current)
        await self.available()

    async def delayed_cleanup(self):
        reader = await self.start()
        entered = asyncio.Event()
        release = asyncio.Event()
        original = reader.close

        async def close():
            entered.set()
            await release.wait()
            await original()

        reader.close = close
        handler = self.report(reader)
        try:
            await asyncio.wait_for(entered.wait(), 2)
        except BaseException:
            release.set()
            await asyncio.gather(handler, return_exceptions=True)
            raise
        return reader, handler, release

    async def test_cancelled_handler_cleanup_blocks_concurrent_refresh(self):
        reader, handler, release = await self.delayed_cleanup()
        requests = []
        try:
            handler.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await asyncio.wait_for(handler, 2)
            self.assertIsNotNone(self.manager._cleanup)
            self.assertFalse(self.manager._cleanup.done())
            requests = [asyncio.create_task(self.manager.refresh()) for _ in range(2)]
            await asyncio.sleep(0)
            self.assertTrue(all(not task.done() for task in requests))
            self.assertFalse(reader.closed)
            self.assertIsNone(await self.manager.coordinator.acquire_query())
            self.assertEqual(len(self.tokens), 2)
        finally:
            release.set()
            if requests:
                results = await asyncio.wait_for(asyncio.gather(*requests), 2)
        self.assertIs(results[0], results[1])
        self.assertGreater(results[0].generation, self.first.generation)
        self.assertTrue(reader.closed)
        await self.available()

    async def test_shutdown_waits_for_failure_cleanup_despite_caller_cancellation(self):
        reader, handler, release = await self.delayed_cleanup()
        closing = asyncio.create_task(self.manager.close())
        try:
            await asyncio.sleep(0)
            self.assertTrue(self.manager._closed)
            self.assertFalse(closing.done())
            closing.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await asyncio.wait_for(closing, 2)
            self.assertFalse(self.manager._close_task.done())
            self.assertFalse(handler.done())
            self.assertIsNone(self.manager.current)
            self.assertIsNone(await self.manager.coordinator.acquire_query())
        finally:
            release.set()
            await asyncio.wait_for(self.manager.close(), 2)
        self.assertTrue(handler.done())
        self.assertTrue(reader.closed)
        self.assertEqual(self.manager._failures, {})
        await self.available()

    async def test_refresh_cannot_return_session_after_shutdown_starts(self):
        entered = asyncio.Event()
        release = asyncio.Event()

        async def query():
            entered.set()
            await release.wait()
            return None

        self.manager.drive.query.side_effect = query
        refreshing = asyncio.create_task(self.manager.refresh(force=True))
        closing = None
        try:
            await asyncio.wait_for(entered.wait(), 2)
            closing = asyncio.create_task(self.manager.close())
            await asyncio.sleep(0)
            self.assertIsNone(self.manager.current)
            self.assertFalse(closing.done())
        finally:
            release.set()
            results = await asyncio.wait_for(asyncio.gather(
                refreshing, *([closing] if closing is not None else []),
                return_exceptions=True), 2)
        self.assertIsInstance(results[0], session.DriveError)
        self.assertIn("closed", str(results[0]))
        self.assertIsNone(results[1])
        self.assertIsNone(self.manager.current)

    async def test_active_playback_cannot_yield_pcm_after_shutdown_starts(self):
        self.pcm.clear()
        playing = asyncio.create_task(self.play())
        closing = None
        try:
            async with asyncio.timeout(2):
                while not self.first.lifecycle._active:
                    await asyncio.sleep(0)
            # Hold the session lock so shutdown is marked before reader cleanup.
            async with self.manager._lock:
                closing = asyncio.create_task(self.manager.close())
                await asyncio.sleep(0)
                self.assertTrue(self.manager._closed)
                self.pcm.set()
                with self.assertRaisesRegex(session.DriveError, "closed"):
                    await asyncio.wait_for(playing, 2)
        finally:
            self.pcm.set()
            await asyncio.wait_for(asyncio.gather(
                playing, *([closing] if closing is not None else []),
                return_exceptions=True), 2)
        self.assertIsNone(self.manager.current)
        self.assertTrue(self.readers[0].closed)
        await self.available()


class CombinedExtractionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.manager = session.DiscSessionManager(idle_timeout=90)
        self.addAsyncCleanup(self.manager.close)
        self.manager.media.check = AsyncMock(return_value=PRESENT)
        self.manager.drive.query = AsyncMock(return_value=(
            "  1. 75 [00:01.00] 0 [00:00.00]\n"
            "  2. 75 [00:01.00] 75 [00:01.00]\n"
        ))
        self.first = await self.manager.refresh()
        self.processes = []
        self.commands = []
        self.pcm = b"a" * 176400 + b"b" * 176400

    def process(self, pcm, *, blocked=False, status=0):
        class Process:
            def __init__(self):
                self.stdout = self
                self.returncode = None
                self.offset = 0
                self.reading = asyncio.Event()
                self.terminated = asyncio.Event()

            async def read(self, size):
                self.reading.set()
                if blocked:
                    await asyncio.Future()
                chunk = pcm[self.offset:self.offset + min(size, 7777)]
                self.offset += len(chunk)
                return chunk

            async def wait(self):
                if self.returncode is None:
                    self.returncode = status
                return self.returncode

            def terminate(self):
                self.returncode = -15
                self.terminated.set()

            def kill(self):
                self.returncode = -9
                self.terminated.set()

        return Process()

    def install(self, *outcomes):
        pending = iter(outcomes)

        async def spawn(*args, **kwargs):
            self.commands.append(args)
            outcome = next(pending)
            if isinstance(outcome, BaseException):
                raise outcome
            self.processes.append(outcome)
            return outcome

        patcher = patch.object(asyncio, "create_subprocess_exec", spawn)
        patcher.start()
        self.addCleanup(patcher.stop)

    async def play(self, number=1, generation=None):
        async def consume():
            return b"".join([chunk async for chunk in self.manager.stream_track(
                self.first.disc_id, number, expected_generation=generation
            )])
        return await asyncio.wait_for(consume(), 3)

    async def settled(self):
        async with asyncio.timeout(3):
            while self.manager.current is not None or self.manager._failures:
                await asyncio.sleep(0)
        self.assertTrue(self.first.lifecycle._closed)
        token = await asyncio.wait_for(self.manager.coordinator.acquire_query(), 2)
        self.assertIsNotNone(token)
        self.manager.coordinator.release(token)

    async def test_short_extraction_invalidates_and_recovers(self):
        failed = self.process(b"x")
        good = self.process(self.pcm)
        self.install(failed, good)
        with self.assertRaises(RuntimeError):
            await self.play()
        await self.settled()
        self.assertIsNotNone(failed.returncode)
        second = await self.manager.refresh()
        self.assertGreater(second.generation, self.first.generation)
        with self.assertRaisesRegex(session.DriveError, "Obsolete"):
            await self.play(generation=self.first.generation)
        self.assertEqual(await self.play(generation=second.generation), self.pcm[:176400])
        self.assertEqual(await self.play(2, second.generation), self.pcm[176400:])
        self.assertEqual(len(self.commands), 2)

    async def test_startup_failure_invalidates(self):
        self.install(OSError("startup failed"))
        with self.assertRaises(RuntimeError):
            await self.play()
        await self.settled()
        self.assertEqual(len(self.commands), 1)

    async def test_nonzero_exit_invalidates_even_after_complete_pcm(self):
        failed = self.process(self.pcm, status=1)
        self.install(failed)
        # The first track may already be delivered when exit status arrives.
        try:
            await self.play()
        except RuntimeError:
            pass
        await self.settled()
        self.assertEqual(failed.returncode, 1)

    async def test_normal_sequential_playback_preserves_generation(self):
        process = self.process(self.pcm)
        self.install(process)
        self.assertEqual(await self.play(), self.pcm[:176400])
        self.assertEqual(await self.play(2), self.pcm[176400:])
        self.assertEqual(len(self.commands), 1)
        self.assertEqual(self.manager.current.generation, self.first.generation)
        self.assertEqual(self.manager._failed_generations, set())
        await self.manager.close()
        self.assertEqual(process.returncode, 0)

    async def test_cancelled_playback_terminates_without_invalidation(self):
        process = self.process(b"", blocked=True)
        self.install(process)
        playing = asyncio.create_task(self.play())
        try:
            await asyncio.wait_for(process.reading.wait(), 2)
            playing.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await playing
            self.assertTrue(process.terminated.is_set())
            self.assertEqual(self.manager.current.generation, self.first.generation)
            self.assertEqual(self.manager._failed_generations, set())
            token = await self.manager.coordinator.acquire_query()
            self.assertIsNotNone(token)
            self.manager.coordinator.release(token)
        finally:
            playing.cancel()
            await asyncio.gather(playing, return_exceptions=True)

    async def test_shutdown_terminates_without_failure_notification(self):
        process = self.process(b"", blocked=True)
        self.install(process)
        playing = asyncio.create_task(self.play())
        try:
            await asyncio.wait_for(process.reading.wait(), 2)
            await asyncio.wait_for(self.manager.close(), 3)
            self.assertTrue(process.terminated.is_set())
            self.assertIsNone(self.manager.current)
            self.assertEqual(self.manager._failures, {})
            self.assertEqual(self.manager._failed_generations, set())
        finally:
            playing.cancel()
            await asyncio.gather(playing, return_exceptions=True)


class CombinedMediaCancellationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await PlaybackTests.asyncSetUp(self)
        self.first.lifecycle.idle_timeout = 90
        self.manager.media = media.MediaStatus()
        self.manager.cache_seconds = 120

    stream = PlaybackTests.stream
    play = PlaybackTests.play
    available = PlaybackTests.available

    async def cancel_observation(self, operation, observation, *, playback=False):
        import threading

        entered = asyncio.Event()
        release = threading.Event()
        loop = asyncio.get_running_loop()
        calls = []

        def read(device):
            calls.append(device)
            if len(calls) == 1:
                loop.call_soon_threadsafe(entered.set)
                if not release.wait(5):
                    raise RuntimeError("media worker timed out")
                return observation
            return PRESENT

        with patch.object(media, "_read_media", side_effect=read):
            task = asyncio.create_task(operation())
            try:
                await asyncio.wait_for(entered.wait(), 5)
                if playback:
                    self.assertIsNotNone(self.first.lifecycle._ownership)
                    self.assertIsNone(await self.manager.coordinator.acquire_query())
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(task, 5)
                self.assertIs(self.manager.current, self.first)
                self.assertEqual(len(calls), 1)
                self.assertEqual(len(self.tokens), 1)
                self.assertEqual(self.readers, [])
                self.assertIsNone(self.first.lifecycle._manager)
                self.assertIsNone(self.first.lifecycle._ownership)
                self.assertFalse(self.manager._failed_generations)
                await self.available()
            finally:
                release.set()
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            # Keep the worker patch installed until the retained result and
            # subsequent fresh observations have been consumed.
            if observation == CHANGED and playback:
                with self.assertRaises(session.DriveError):
                    await asyncio.wait_for(self.play(
                        expected_generation=self.first.generation), 5)
                self.assertIsNone(self.manager.current)
                self.assertEqual(self.readers, [])
                self.assertEqual(len(self.tokens), 1)
                await self.available()
            if observation == CHANGED:
                second = await asyncio.wait_for(self.manager.refresh(), 5)
                self.assertEqual(second.generation, self.first.generation + 1)
                self.assertEqual(second.disc_id, self.first.disc_id)
                self.assertTrue(self.first.lifecycle._closed)
                self.assertIsNot(second.lifecycle, self.first.lifecycle)
                self.assertEqual(len(self.tokens), 2)
            else:
                result = await asyncio.wait_for(self.play(
                    expected_generation=self.first.generation), 5)
                self.assertEqual(len(result), 10593408)
                self.assertEqual(self.manager.current.generation,
                                 self.first.generation)
                self.assertIs(self.manager.current.lifecycle, self.first.lifecycle)
                self.assertEqual(len(self.readers), 1)
                self.assertEqual(len(self.tokens), 2)
            self.assertGreaterEqual(len(calls), 2)
            self.assertFalse(self.manager._failures)
            self.assertFalse(self.manager._failed_generations)

    async def test_cancelled_refresh_retains_media_change(self):
        await self.cancel_observation(self.manager.refresh, CHANGED)

    async def test_cancelled_playback_retains_unchanged_observation(self):
        await self.cancel_observation(self.play, PRESENT, playback=True)

    async def test_cancelled_playback_retains_media_change(self):
        await self.cancel_observation(self.play, CHANGED, playback=True)


class CombinedTOCCancellationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await CombinedExtractionTests.asyncSetUp(self)
        self.toc = self.manager.drive.query.return_value
        self.manager.drive.query = session.CDDrive.query.__get__(self.manager.drive)

    process = CombinedExtractionTests.process
    play = CombinedExtractionTests.play

    def toc_process(self, *, blocked=False, defer_exit=False):
        toc = self.toc.encode()

        class Process:
            def __init__(self):
                self.returncode = None
                self.entered = asyncio.Event()
                self.terminated = asyncio.Event()
                self.ready = asyncio.Event()
                if not blocked:
                    self.ready.set()

            async def communicate(self):
                self.entered.set()
                await self.ready.wait()
                if self.returncode is None:
                    self.returncode = 0
                return toc, None

            def terminate(self):
                self.terminated.set()
                if not defer_exit:
                    self.returncode = -15
                    self.ready.set()

            def kill(self):
                self.returncode = -9
                self.ready.set()

            async def wait(self):
                await self.ready.wait()
                return self.returncode

        return Process()

    async def check_cancellation(self, *, startup=False, repeated=False):
        failed = self.toc_process(blocked=True, defer_exit=repeated)
        metadata = self.toc_process()
        validation = self.toc_process()
        extraction = self.process(self.pcm)
        entered = asyncio.Event()
        proceed = asyncio.Event()
        commands = []
        pending = iter((failed, metadata, validation, extraction))

        async def spawn(*args, **kwargs):
            commands.append(args)
            proc = next(pending)
            if proc is failed:
                entered.set()
                if startup:
                    await proceed.wait()
            return proc

        async def consume():
            return b"".join([chunk async for chunk in self.manager.stream_track(
                self.first.disc_id, 1,
                expected_generation=self.first.generation)])

        with patch.object(asyncio, "create_subprocess_exec", spawn):
            task = asyncio.create_task(consume())
            try:
                await asyncio.wait_for(
                    entered.wait() if startup else failed.entered.wait(), 1)
                token = self.first.lifecycle._ownership
                self.assertIsNotNone(token)
                self.assertIsNone(await self.manager.coordinator.acquire_query())
                task.cancel()
                if startup:
                    await asyncio.sleep(0)
                    self.assertFalse(task.done())
                    self.assertIs(self.first.lifecycle._ownership, token)
                    with self.assertRaises(RuntimeError):
                        self.manager.coordinator.release(token)
                    proceed.set()
                if repeated:
                    await asyncio.wait_for(failed.terminated.wait(), 1)
                    task.cancel()
                    await asyncio.sleep(0)
                    self.assertFalse(task.done())
                    self.assertIs(self.first.lifecycle._ownership, token)
                    self.assertIsNone(await self.manager.coordinator.acquire_query())
                    with self.assertRaises(RuntimeError):
                        self.manager.coordinator.release(token)
                    with self.assertRaises(RuntimeError):
                        self.manager.coordinator.promote_reservation(token)
                    failed.returncode = -15
                    failed.ready.set()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(task, 3)
                self.assertTrue(failed.terminated.is_set())
                self.assertEqual(failed.returncode, -15)
                self.assertEqual(len(commands), 1)
                self.assertIn("-Q", commands[0])
                self.assertIs(self.manager.current, self.first)
                self.assertIsNone(self.first.lifecycle._manager)
                self.assertIsNone(self.first.lifecycle._ownership)
                self.assertIsNone(self.first.lifecycle._timer)
                self.assertFalse(self.manager._failures)
                self.assertFalse(self.manager._failed_generations)
                token = await asyncio.wait_for(
                    self.manager.coordinator.acquire_query(), 1)
                self.assertIsNotNone(token)
                self.manager.coordinator.release(token)

                refreshed = await asyncio.wait_for(
                    self.manager.refresh(force=True, require_toc=True), 3)
                self.assertEqual(refreshed.generation, self.first.generation)
                self.assertIs(refreshed.lifecycle, self.first.lifecycle)
                self.assertEqual(await self.play(generation=refreshed.generation),
                                 self.pcm[:176400])
                self.assertEqual(await self.play(2, refreshed.generation),
                                 self.pcm[176400:])
                self.assertEqual(len(commands), 4)
                self.assertTrue(all("-Q" in cmd for cmd in commands[:3]))
                self.assertIn("-r", commands[3])
                self.assertEqual(self.manager.current.generation,
                                 self.first.generation)
                self.assertFalse(self.manager._failures)
                self.assertFalse(self.manager._failed_generations)
                await self.manager.close()
                self.assertIsNotNone(extraction.returncode)
                self.assertIsNone(self.first.lifecycle._ownership)
            finally:
                proceed.set()
                failed.ready.set()
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    async def test_cancelled_active_reserved_toc(self):
        await self.check_cancellation()

    async def test_cancelled_reserved_toc_startup(self):
        await self.check_cancellation(startup=True)

    async def test_repeated_cancellation_during_reserved_toc_cleanup(self):
        await self.check_cancellation(repeated=True)


class CombinedStartupCancellationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await CombinedTOCCancellationTests.asyncSetUp(self)

    process = CombinedExtractionTests.process
    play = CombinedExtractionTests.play
    toc_process = CombinedTOCCancellationTests.toc_process

    async def check_startup(self, *, repeated=False, competing=False):
        failed = self.process(b"", blocked=True)
        good = self.process(self.pcm)
        entered = asyncio.Event()
        proceed = asyncio.Event()
        commands = []
        pending = iter((self.toc_process(), failed, self.toc_process(), good))

        async def spawn(*args, **kwargs):
            commands.append(args)
            proc = next(pending)
            if proc is failed:
                entered.set()
                await proceed.wait()
            if proc is good:
                self.assertEqual(failed.returncode, -15)
            return proc

        async def consume(number=1):
            return b"".join([chunk async for chunk in self.manager.stream_track(
                self.first.disc_id, number,
                expected_generation=self.first.generation)])

        lifecycle = self.first.lifecycle
        replacement = None
        with patch.object(asyncio, "create_subprocess_exec", spawn):
            task = asyncio.create_task(consume())
            try:
                await asyncio.wait_for(entered.wait(), 2)
                manager = lifecycle._manager
                reader = manager._reader
                producer = reader._producer
                token = lifecycle._ownership
                self.assertIsNotNone(token)
                self.assertFalse(lifecycle._reserved)
                self.assertIsNone(reader._process)
                self.assertEqual(len(commands), 2)
                task.cancel()
                async with asyncio.timeout(2):
                    while reader._close_task is None or not producer.cancelling():
                        await asyncio.sleep(0)
                self.assertFalse(task.done())
                self.assertFalse(producer.done())
                self.assertIs(lifecycle._ownership, token)
                self.assertIsNone(await self.manager.coordinator.acquire_query())
                if repeated:
                    task.cancel()
                    await asyncio.sleep(0)
                    self.assertFalse(task.done())
                    self.assertIs(lifecycle._ownership, token)
                if competing:
                    replacement = asyncio.create_task(consume())
                    await asyncio.sleep(0)
                    self.assertFalse(replacement.done())
                    self.assertEqual(len(commands), 2)
                    self.assertIs(lifecycle._ownership, token)
                proceed.set()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(task, 3)
                self.assertEqual(failed.returncode, -15)
                self.assertTrue(failed.terminated.is_set())
                self.assertTrue(producer.done())
                self.assertIsNone(reader._process)
                self.assertIsNone(manager._reader)
                self.assertEqual(self.manager.current.generation,
                                 self.first.generation)
                self.assertFalse(self.manager._failures)
                self.assertFalse(self.manager._failed_generations)
                if replacement is None:
                    self.assertIsNone(lifecycle._manager)
                    self.assertIsNone(lifecycle._ownership)
                    self.assertIsNone(lifecycle._timer)
                    token2 = await asyncio.wait_for(
                        self.manager.coordinator.acquire_query(), 1)
                    self.assertIsNotNone(token2)
                    self.manager.coordinator.release(token2)
                    replacement = asyncio.create_task(consume())
                self.assertEqual(await asyncio.wait_for(replacement, 3),
                                 self.pcm[:176400])
                self.assertEqual(await asyncio.wait_for(consume(2), 3),
                                 self.pcm[176400:])
                self.assertEqual(len(commands), 4)
                self.assertTrue(all("-Q" in commands[i] for i in (0, 2)))
                self.assertTrue(all("-r" in commands[i] for i in (1, 3)))
                self.assertIsNot(lifecycle._manager, manager)
                self.assertIsNot(lifecycle._ownership, token)
                self.assertEqual(self.manager.current.generation,
                                 self.first.generation)
                self.assertIs(self.manager.current.lifecycle, lifecycle)
                self.assertFalse(self.manager._failures)
                self.assertFalse(self.manager._failed_generations)
                await self.manager.close()
                self.assertIsNotNone(good.returncode)
                self.assertIsNone(lifecycle._ownership)
                self.assertIsNone(lifecycle._manager)
            finally:
                proceed.set()
                tasks = [task] + ([replacement] if replacement is not None else [])
                for pending_task in tasks:
                    if not pending_task.done():
                        pending_task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

    async def test_cancelled_extraction_startup(self):
        await self.check_startup()

    async def test_repeated_cancellation_during_extraction_startup(self):
        await self.check_startup(repeated=True)

    async def test_competing_playback_during_cancelled_startup(self):
        await self.check_startup(competing=True)


class CombinedReplacementCancellationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await CombinedTOCCancellationTests.asyncSetUp(self)

    process = CombinedExtractionTests.process
    toc_process = CombinedTOCCancellationTests.toc_process

    async def check_replacement(self, *, initial=1, target=1, seek=0,
                                competing=False):
        old = self.process(b"", blocked=True)
        good = self.process(self.pcm)
        exited = asyncio.Event()
        commands = []
        pending = iter((self.toc_process(), old, self.toc_process(), good))

        def terminate():
            old.terminated.set()

        async def wait():
            await exited.wait()
            return old.returncode

        old.terminate = terminate
        old.wait = wait

        async def spawn(*args, **kwargs):
            commands.append(args)
            proc = next(pending)
            if proc is good:
                self.assertEqual(old.returncode, -15)
            return proc

        def stream(number, position=0):
            return self.manager.stream_track(
                self.first.disc_id, number, position,
                expected_generation=self.first.generation)

        async def consume(number=1, position=0):
            return b"".join([chunk async for chunk in stream(number, position)])

        lifecycle = self.first.lifecycle
        tasks = []
        original = stream(initial)
        # Hold the old consumer after its first PCM chunk so its finalizer
        # can be exercised after the recovered reader has been installed.
        original_read = old.read
        first_chunk = True

        async def read(size):
            nonlocal first_chunk
            if first_chunk:
                first_chunk = False
                return b"x" * min(size, 2352)
            return await original_read(size)

        old.read = read
        with patch.object(asyncio, "create_subprocess_exec", spawn):
            try:
                self.assertEqual(await asyncio.wait_for(anext(original), 2),
                                 b"x" * 2352)
                await asyncio.wait_for(old.reading.wait(), 2)
                manager = lifecycle._manager
                reader = manager._reader
                producer = reader._producer
                token = lifecycle._ownership
                self.assertIsNotNone(token)
                replacing = asyncio.create_task(consume(target, seek))
                tasks.append(replacing)
                await asyncio.wait_for(old.terminated.wait(), 1)
                self.assertIsNone(manager._last_index)
                self.assertIs(manager._reader, reader)
                self.assertIs(lifecycle._ownership, token)
                self.assertIsNone(old.returncode)
                self.assertEqual(len(commands), 2)
                replacing.cancel()
                await asyncio.sleep(0)
                self.assertFalse(replacing.done())
                self.assertIsNone(await self.manager.coordinator.acquire_query())
                recovery = None
                if competing:
                    recovery = asyncio.create_task(consume())
                    tasks.append(recovery)
                    await asyncio.sleep(0)
                    self.assertFalse(recovery.done())
                    self.assertEqual(len(commands), 2)
                old.returncode = -15
                exited.set()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(replacing, 3)
                self.assertTrue(producer.done())
                self.assertIsNone(reader._process)
                self.assertIsNone(manager._reader)
                self.assertEqual(self.manager.current.generation,
                                 self.first.generation)
                self.assertFalse(self.manager._failed_generations)
                if recovery is None:
                    self.assertIsNone(lifecycle._manager)
                    self.assertIsNone(lifecycle._ownership)
                    self.assertEqual(len(commands), 2)
                    available = await self.manager.coordinator.acquire_query()
                    self.assertIsNotNone(available)
                    self.manager.coordinator.release(available)
                    await original.aclose()
                    recovery = asyncio.create_task(consume())
                    tasks.append(recovery)
                self.assertEqual(await asyncio.wait_for(recovery, 3),
                                 self.pcm[:176400])
                new_manager = lifecycle._manager
                new_token = lifecycle._ownership
                self.assertIsNot(new_manager, manager)
                self.assertIsNot(new_token, token)
                if competing:
                    await original.aclose()
                    self.assertIs(lifecycle._manager, new_manager)
                    self.assertIs(lifecycle._ownership, new_token)
                self.assertEqual(await asyncio.wait_for(consume(2), 3),
                                 self.pcm[176400:])
                self.assertEqual(len(commands), 4)
                self.assertTrue(all("-Q" in commands[i] for i in (0, 2)))
                self.assertTrue(all("-r" in commands[i] for i in (1, 3)))
                self.assertEqual(self.manager.current.generation,
                                 self.first.generation)
                self.assertIs(self.manager.current.lifecycle, lifecycle)
                self.assertFalse(self.manager._failures)
                self.assertFalse(self.manager._failed_generations)
                await self.manager.close()
                self.assertIsNotNone(good.returncode)
                self.assertIsNone(lifecycle._ownership)
                self.assertIsNone(lifecycle._manager)
            finally:
                old.returncode = -15
                exited.set()
                for task in tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                await original.aclose()

    async def test_cancelled_repeat_replacement(self):
        await self.check_replacement()

    async def test_cancelled_seek_replacement(self):
        await self.check_replacement(target=2, seek=1)

    async def test_cancelled_in_track_seek_replacement(self):
        self.toc = self.toc.replace(
            "2. 75 [00:01.00]",
            "2. 150 [00:02.00]",
        )
        self.pcm += b"b" * 176400
        self.manager.drive.query = AsyncMock(return_value=self.toc)
        self.first = await self.manager.refresh(force=True)
        self.manager.drive.query = session.CDDrive.query.__get__(
            self.manager.drive
        )
        self.assertEqual(self.first.track_sectors, ((1, 75), (2, 150)))
        await self.check_replacement(target=2, seek=1)

    async def test_cancelled_backward_skip_replacement(self):
        await self.check_replacement(initial=2, target=1)

    async def test_competing_playback_during_cancelled_replacement(self):
        await self.check_replacement(competing=True)


class CombinedCleanupCancellationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await CombinedTOCCancellationTests.asyncSetUp(self)

    process = CombinedExtractionTests.process
    play = CombinedExtractionTests.play
    toc_process = CombinedTOCCancellationTests.toc_process

    async def check_cleanup(self, *, fallback=False, unconfirmed=False):
        old = self.process(b"", blocked=True)
        good = self.process(self.pcm)
        exited = asyncio.Event()
        killed = asyncio.Event()
        waiting = asyncio.Event()
        commands = []
        pending = iter((self.toc_process(), old, self.toc_process(), good))

        def terminate():
            old.terminated.set()

        def kill():
            killed.set()

        async def wait():
            if fallback and not killed.is_set():
                raise TimeoutError("simulated termination timeout")
            waiting.set()
            await exited.wait()
            if not unconfirmed:
                old.returncode = -9 if fallback else -15
            return old.returncode

        old.terminate = terminate
        old.kill = kill
        old.wait = wait

        async def spawn(*args, **kwargs):
            commands.append(args)
            return next(pending)

        async def consume():
            return b"".join([chunk async for chunk in self.manager.stream_track(
                self.first.disc_id, 1,
                expected_generation=self.first.generation)])

        lifecycle = self.first.lifecycle
        with patch.object(asyncio, "create_subprocess_exec", spawn):
            task = asyncio.create_task(consume())
            try:
                await asyncio.wait_for(old.reading.wait(), 2)
                manager = lifecycle._manager
                reader = manager._reader
                producer = reader._producer
                token = lifecycle._ownership
                self.assertIsNotNone(token)
                task.cancel()
                await asyncio.wait_for(waiting.wait(), 1)
                cleanup = reader._close_task
                self.assertIsNotNone(cleanup)
                self.assertTrue(old.terminated.is_set())
                self.assertEqual(killed.is_set(), fallback)
                for _ in range(3):
                    task.cancel()
                    await asyncio.sleep(0)
                    self.assertFalse(task.done())
                    self.assertFalse(cleanup.done())
                    self.assertIs(reader._close_task, cleanup)
                    self.assertIs(reader._process, old)
                    self.assertIs(lifecycle._ownership, token)
                    self.assertIsNone(old.returncode)
                    self.assertIsNone(await self.manager.coordinator.acquire_query())
                    self.assertEqual(len(commands), 2)
                exited.set()
                if unconfirmed:
                    with self.assertRaisesRegex(RuntimeError, "termination was not confirmed"):
                        await asyncio.wait_for(task, 3)
                    self.assertTrue(lifecycle._cleanup_failed)
                    self.assertIs(reader._process, old)
                    self.assertIs(manager._reader, reader)
                    self.assertIs(lifecycle._manager, manager)
                    self.assertIs(lifecycle._ownership, token)
                    self.assertIsNone(await self.manager.coordinator.acquire_query())
                    with self.assertRaisesRegex(Exception, "cleanup failed"):
                        await asyncio.wait_for(consume(), 3)
                    self.assertEqual(len(commands), 2)
                    self.assertFalse(self.manager._failures)
                    self.assertFalse(self.manager._failed_generations)
                    # Shutdown must also fail closed. The registered fixture
                    # cleanup is replaced below only for this simulated failure.
                    with self.assertRaisesRegex(RuntimeError, "termination was not confirmed"):
                        await self.manager.close()
                    self.assertIs(lifecycle._ownership, token)
                else:
                    with self.assertRaises(asyncio.CancelledError):
                        await asyncio.wait_for(task, 3)
                    self.assertEqual(old.returncode, -9 if fallback else -15)
                    self.assertIsNone(reader._process)
                    self.assertIsNone(manager._reader)
                    self.assertIsNone(lifecycle._manager)
                    self.assertIsNone(lifecycle._ownership)
                    self.assertFalse(lifecycle._cleanup_failed)
                    self.assertEqual(self.manager.current.generation,
                                     self.first.generation)
                    available = await self.manager.coordinator.acquire_query()
                    self.assertIsNotNone(available)
                    self.manager.coordinator.release(available)
                    self.assertEqual(await self.play(), self.pcm[:176400])
                    self.assertEqual(await self.play(2), self.pcm[176400:])
                    self.assertEqual(len(commands), 4)
                    self.assertEqual(self.manager.current.generation,
                                     self.first.generation)
                    await self.manager.close()
                    self.assertIsNone(lifecycle._ownership)
                self.assertTrue(producer.done())
                self.assertTrue(cleanup.done())
                self.assertFalse(self.manager._failures)
                self.assertFalse(self.manager._failed_generations)
            finally:
                exited.set()
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    async def test_repeated_cancellation_during_active_termination(self):
        await self.check_cleanup()

    async def test_repeated_cancellation_during_kill_fallback(self):
        await self.check_cleanup(fallback=True)

    async def test_repeated_cancellation_with_unconfirmed_termination(self):
        # The fixture registers close as an async cleanup. An intentionally
        # failed close must be observed rather than reported as a test error.
        async def observe_close():
            try:
                await self.manager.close()
            except RuntimeError as err:
                self.assertIn("termination was not confirmed", str(err))

        self._cleanups = [
            (observe_close, args, kwargs)
            if function == self.manager.close else (function, args, kwargs)
            for function, args, kwargs in self._cleanups
        ]
        await self.check_cleanup(unconfirmed=True)


class CombinedShutdownCancellationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await CombinedTOCCancellationTests.asyncSetUp(self)

    process = CombinedExtractionTests.process
    toc_process = CombinedTOCCancellationTests.toc_process

    async def consume(self):
        return b"".join([chunk async for chunk in self.manager.stream_track(
            self.first.disc_id, 1,
            expected_generation=self.first.generation)])

    async def assert_closed(self):
        self.assertIsNone(self.manager.current)
        lifecycle = self.first.lifecycle
        self.assertTrue(lifecycle._closed)
        self.assertIsNone(lifecycle._manager)
        self.assertIsNone(lifecycle._ownership)
        self.assertIsNone(lifecycle._timer)
        self.assertFalse(self.manager._failures)
        self.assertFalse(self.manager._failed_generations)
        with self.assertRaisesRegex(session.DriveError, "closed"):
            await self.manager.refresh(force=True)
        with self.assertRaisesRegex(session.DriveError, "closed"):
            await self.consume()
        await self.manager.close()
        token = await self.manager.coordinator.acquire_query()
        self.assertIsNotNone(token)
        self.manager.coordinator.release(token)

    async def test_shutdown_after_cancelled_media_observation(self):
        import threading

        self.manager.media = media.MediaStatus()
        entered = asyncio.Event()
        release = threading.Event()
        loop = asyncio.get_running_loop()

        def read(device):
            loop.call_soon_threadsafe(entered.set)
            if not release.wait(5):
                raise RuntimeError("media worker timed out")
            return PRESENT

        with patch.object(media, "_read_media", side_effect=read), patch.object(
            asyncio, "create_subprocess_exec", new_callable=AsyncMock
        ) as spawn:
            playback = asyncio.create_task(self.consume())
            closing = None
            worker = None
            try:
                await asyncio.wait_for(entered.wait(), 2)
                worker = self.manager.media._pending
                playback.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(playback, 3)
                self.assertIsNotNone(worker)
                self.assertFalse(worker.done())
                closing = asyncio.create_task(self.manager.close())
                await asyncio.sleep(0)
                self.assertIsNone(self.manager.current)
                # Shutdown must settle the retained physical observation,
                # not merely detach the session and release its reservation.
                async with asyncio.timeout(2):
                    while not closing.done() and not self.first.lifecycle._closed:
                        await asyncio.sleep(0)
                await asyncio.sleep(0)
                self.assertFalse(closing.done())
                release.set()
                await asyncio.wait_for(closing, 3)
                self.assertTrue(worker.done())
                self.assertIsNone(self.manager.media._pending)
                spawn.assert_not_awaited()
                await self.assert_closed()
            finally:
                release.set()
                if not playback.done():
                    playback.cancel()
                await asyncio.gather(playback, return_exceptions=True)
                if worker is not None:
                    await asyncio.gather(worker, return_exceptions=True)
                if closing is not None:
                    await asyncio.gather(closing, return_exceptions=True)

    async def check_shutdown(self, phase):
        entered = asyncio.Event()
        release = asyncio.Event()
        commands = []
        query = self.toc_process(blocked=phase == "toc",
                                 defer_exit=phase == "toc")
        extraction = self.process(b"", blocked=True)
        if phase == "replacement":
            def terminate():
                extraction.terminated.set()

            async def wait():
                await release.wait()
                return extraction.returncode

            extraction.terminate = terminate
            extraction.wait = wait
        pending = iter((query, extraction))

        async def spawn(*args, **kwargs):
            commands.append(args)
            proc = next(pending)
            if proc is extraction and phase == "startup":
                entered.set()
                await release.wait()
            return proc

        tasks = []
        lifecycle = self.first.lifecycle
        with patch.object(asyncio, "create_subprocess_exec", spawn):
            try:
                original = asyncio.create_task(self.consume())
                tasks.append(original)
                if phase == "toc":
                    await asyncio.wait_for(query.entered.wait(), 2)
                    interrupted = original
                elif phase == "startup":
                    await asyncio.wait_for(entered.wait(), 2)
                    interrupted = original
                else:
                    await asyncio.wait_for(extraction.reading.wait(), 2)
                    interrupted = asyncio.create_task(self.consume())
                    tasks.append(interrupted)
                    await asyncio.wait_for(extraction.terminated.wait(), 2)
                token = lifecycle._ownership
                self.assertIsNotNone(token)
                interrupted.cancel()
                if phase == "toc":
                    await asyncio.wait_for(query.terminated.wait(), 1)
                elif phase == "startup":
                    reader = lifecycle._manager._reader
                    async with asyncio.timeout(2):
                        while reader._close_task is None or not reader._producer.cancelling():
                            await asyncio.sleep(0)
                first_close = asyncio.create_task(self.manager.close())
                tasks.append(first_close)
                await asyncio.sleep(0)
                shutdown = self.manager._close_task
                self.assertIsNotNone(shutdown)
                self.assertIsNone(self.manager.current)
                self.assertFalse(shutdown.done())
                first_close.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await first_close
                second_close = asyncio.create_task(self.manager.close())
                tasks.append(second_close)
                await asyncio.sleep(0)
                self.assertIs(self.manager._close_task, shutdown)
                self.assertFalse(second_close.done())
                self.assertIs(lifecycle._ownership, token)
                self.assertIsNone(await self.manager.coordinator.acquire_query())
                self.assertEqual(len(commands), 1 if phase == "toc" else 2)
                if phase == "toc":
                    query.returncode = -15
                    query.ready.set()
                elif phase == "replacement":
                    extraction.returncode = -15
                release.set()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(interrupted, 3)
                await asyncio.wait_for(second_close, 3)
                if phase == "replacement":
                    with self.assertRaisesRegex(Exception, "Reader is closed"):
                        await asyncio.wait_for(original, 3)
                self.assertTrue(shutdown.done())
                self.assertEqual(
                    query.returncode if phase == "toc" else extraction.returncode,
                    -15)
                await self.assert_closed()
                self.assertEqual(len(commands), 1 if phase == "toc" else 2)
            finally:
                query.ready.set()
                if phase == "replacement":
                    extraction.returncode = -15
                release.set()
                for task in tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

    async def test_shutdown_during_cancelled_toc(self):
        await self.check_shutdown("toc")

    async def test_shutdown_during_cancelled_extraction_startup(self):
        await self.check_shutdown("startup")

    async def test_shutdown_during_cancelled_reader_replacement(self):
        await self.check_shutdown("replacement")


class CombinedRecoveryCancellationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await CombinedTOCCancellationTests.asyncSetUp(self)

    process = CombinedExtractionTests.process
    toc_process = CombinedTOCCancellationTests.toc_process

    async def consume(self, manager, disc, number=1):
        return b"".join([chunk async for chunk in manager.stream_track(
            disc.disc_id, number, expected_generation=disc.generation)])

    async def available(self, manager):
        token = await manager.coordinator.acquire_query()
        self.assertIsNotNone(token)
        manager.coordinator.release(token)

    async def clean(self, manager, disc):
        self.assertIsNone(disc.lifecycle._manager)
        self.assertIsNone(disc.lifecycle._ownership)
        self.assertFalse(manager._failures)
        self.assertFalse(manager._failed_generations)
        await self.available(manager)

    async def recover(self, manager, disc):
        before = len(self.commands)
        self.assertEqual(await asyncio.wait_for(
            self.consume(manager, disc), 3), self.pcm[:176400])
        reader = disc.lifecycle._manager._reader
        token = disc.lifecycle._ownership
        self.assertEqual(await asyncio.wait_for(
            self.consume(manager, disc, 2), 3), self.pcm[176400:])
        self.assertIs(disc.lifecycle._manager._reader, reader)
        self.assertIs(disc.lifecycle._ownership, token)
        self.assertEqual(len(self.commands), before + 2)
        self.assertEqual(manager.current.generation, disc.generation)
        self.assertIs(manager.current.lifecycle, disc.lifecycle)
        await manager.close()
        self.assertTrue(disc.lifecycle._closed)
        await self.clean(manager, disc)

    async def test_successive_independent_cancellations(self):
        blocked_query = self.toc_process(blocked=True)
        delayed = self.process(b"", blocked=True)
        active = self.process(b"", blocked=True)
        good = self.process(self.pcm)
        entered = asyncio.Event()
        release = asyncio.Event()
        pending = iter((blocked_query, self.toc_process(), delayed,
                        self.toc_process(), active, self.toc_process(), good))

        async def spawn(*args, **kwargs):
            self.commands.append(args)
            proc = next(pending)
            if proc is delayed:
                entered.set()
                await release.wait()
            return proc

        tasks = []
        with patch.object(asyncio, "create_subprocess_exec", spawn):
            try:
                for phase, event, proc in (
                    ("toc", blocked_query.entered, blocked_query),
                    ("startup", entered, delayed),
                    ("active", active.reading, active),
                ):
                    task = asyncio.create_task(self.consume(self.manager, self.first))
                    tasks.append(task)
                    await asyncio.wait_for(event.wait(), 2)
                    self.assertIsNone(await self.manager.coordinator.acquire_query())
                    task.cancel()
                    if phase == "startup":
                        reader = self.first.lifecycle._manager._reader
                        async with asyncio.timeout(2):
                            while not reader._producer.cancelling():
                                await asyncio.sleep(0)
                        self.assertFalse(task.done())
                        release.set()
                    with self.assertRaises(asyncio.CancelledError):
                        await asyncio.wait_for(task, 3)
                    self.assertEqual(proc.returncode, -15)
                    self.assertEqual(self.manager.current.generation,
                                     self.first.generation)
                    self.assertIs(self.manager.current.lifecycle, self.first.lifecycle)
                    await self.clean(self.manager, self.first)
                self.assertEqual(len(self.commands), 5)
                await self.recover(self.manager, self.first)
                self.assertEqual(len(self.commands), 7)
                self.assertIsNotNone(good.returncode)
            finally:
                release.set()
                blocked_query.ready.set()
                for task in tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

    async def test_same_disc_reinsertion_after_cancelled_extraction(self):
        active = self.process(b"", blocked=True)
        good = self.process(self.pcm)
        pending = iter((self.toc_process(), active, self.toc_process(),
                        self.toc_process(), good))

        async def spawn(*args, **kwargs):
            self.commands.append(args)
            return next(pending)

        with patch.object(asyncio, "create_subprocess_exec", spawn):
            task = asyncio.create_task(self.consume(self.manager, self.first))
            try:
                await asyncio.wait_for(active.reading.wait(), 2)
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(task, 3)
                self.assertEqual(active.returncode, -15)
                await self.clean(self.manager, self.first)
                self.manager.media.check.side_effect = [CHANGED, PRESENT, PRESENT]
                second = await asyncio.wait_for(self.manager.refresh(force=True), 3)
                self.manager.media.check.side_effect = None
                self.assertEqual(second.disc_id, self.first.disc_id)
                self.assertEqual(second.generation, self.first.generation + 1)
                self.assertIsNot(second.lifecycle, self.first.lifecycle)
                self.assertTrue(self.first.lifecycle._closed)
                with self.assertRaisesRegex(session.DriveError, "Obsolete"):
                    await self.consume(self.manager, self.first)
                self.assertEqual(len(self.commands), 3)
                await self.recover(self.manager, second)
                self.assertEqual(len(self.commands), 5)
                self.assertIsNotNone(good.returncode)
            finally:
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    async def test_replacement_manager_after_interrupted_shutdown(self):
        query = self.toc_process(blocked=True, defer_exit=True)
        good = self.process(self.pcm)
        pending = iter((query, self.toc_process(), self.toc_process(), good))

        async def spawn(*args, **kwargs):
            self.commands.append(args)
            return next(pending)

        tasks = []
        with patch.object(asyncio, "create_subprocess_exec", spawn):
            try:
                playback = asyncio.create_task(self.consume(self.manager, self.first))
                tasks.append(playback)
                await asyncio.wait_for(query.entered.wait(), 2)
                playback.cancel()
                await asyncio.wait_for(query.terminated.wait(), 2)
                closing = asyncio.create_task(self.manager.close())
                tasks.append(closing)
                await asyncio.sleep(0)
                shutdown = self.manager._close_task
                self.assertIsNone(self.manager.current)
                self.assertFalse(shutdown.done())
                closing.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await closing
                self.assertFalse(shutdown.done())
                self.assertIsNone(await self.manager.coordinator.acquire_query())
                query.returncode = -15
                query.ready.set()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(playback, 3)
                await asyncio.wait_for(self.manager.close(), 3)
                self.assertTrue(shutdown.done())
                self.assertTrue(self.first.lifecycle._closed)
                await self.clean(self.manager, self.first)
                replacement = session.DiscSessionManager(idle_timeout=90)
                self.addAsyncCleanup(replacement.close)
                replacement.media.check = AsyncMock(return_value=PRESENT)
                second = await asyncio.wait_for(replacement.refresh(), 3)
                self.assertEqual(second.disc_id, self.first.disc_id)
                self.assertEqual(second.generation, 1)
                self.assertIsNot(second.lifecycle, self.first.lifecycle)
                with self.assertRaisesRegex(session.DriveError, "closed"):
                    await self.manager.refresh()
                with self.assertRaisesRegex(session.DriveError, "closed"):
                    await self.consume(self.manager, self.first)
                await self.recover(replacement, second)
                self.assertEqual(len(self.commands), 4)
                self.assertIsNotNone(good.returncode)
                await self.clean(self.manager, self.first)
            finally:
                query.returncode = -15
                query.ready.set()
                for task in tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)


class CombinedMetadataShutdownTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await CombinedTOCCancellationTests.asyncSetUp(self)

    toc_process = CombinedTOCCancellationTests.toc_process

    async def test_shutdown_during_repeatedly_cancelled_metadata_query(self):
        proc = self.toc_process(blocked=True, defer_exit=True)
        tasks = []
        with patch.object(asyncio, "create_subprocess_exec",
                          new_callable=AsyncMock, return_value=proc) as spawn:
            try:
                refresh = asyncio.create_task(self.manager.refresh(force=True))
                tasks.append(refresh)
                await asyncio.wait_for(proc.entered.wait(), 1)
                refresh.cancel()
                await asyncio.wait_for(proc.terminated.wait(), 1)
                refresh.cancel()
                await asyncio.sleep(0)
                closing = asyncio.create_task(self.manager.close())
                tasks.append(closing)
                await asyncio.sleep(0)
                shutdown = self.manager._close_task
                self.assertIsNone(self.manager.current)
                closing.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await closing
                joining = asyncio.create_task(self.manager.close())
                tasks.append(joining)
                await asyncio.sleep(0)
                self.assertIs(self.manager._close_task, shutdown)
                self.assertFalse(refresh.done())
                self.assertFalse(shutdown.done())
                self.assertFalse(joining.done())
                self.assertIsNone(proc.returncode)
                self.assertIsNotNone(self.manager.coordinator._owner)
                proc.returncode = -15
                proc.ready.set()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(refresh, 3)
                await asyncio.wait_for(joining, 3)
                self.assertTrue(shutdown.done())
                self.assertTrue(self.first.lifecycle._closed)
                self.assertIsNone(self.manager.current)
                self.assertIsNone(self.first.lifecycle._manager)
                self.assertIsNone(self.first.lifecycle._ownership)
                self.assertFalse(self.manager._failures)
                self.assertFalse(self.manager._failed_generations)
                token = await asyncio.wait_for(
                    self.manager.coordinator.acquire_query(), 1)
                self.assertIsNotNone(token)
                self.manager.coordinator.release(token)
                with self.assertRaisesRegex(session.DriveError, "closed"):
                    await self.manager.refresh(force=True)
                await self.manager.close()
                spawn.assert_awaited_once()
            finally:
                proc.returncode = -15
                proc.ready.set()
                await asyncio.gather(*tasks, return_exceptions=True)
                await asyncio.wait_for(self.manager.close(), 3)
                token = await asyncio.wait_for(
                    self.manager.coordinator.acquire_query(), 1)
                if token is not None:
                    self.manager.coordinator.release(token)



class CombinedObsoletePCMTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await PlaybackTests.asyncSetUp(self)
        self.first.lifecycle.idle_timeout = 90

    async def check_pcm(self, state, *, explicit=True):
        entered = asyncio.Event()
        release = asyncio.Event()
        lifecycle = self.first.lifecycle

        async def downstream(number, seek, *, validate, on_prepared):
            on_prepared()
            entered.set()
            await release.wait()
            yield b"pending PCM"

        kwargs = {"expected_generation": self.first.generation} if explicit else {}

        async def consume():
            return b"".join([
                chunk async for chunk in self.manager.stream_track(
                    self.first.disc_id, 1, **kwargs)
            ])

        with patch.object(lifecycle, "stream_track", side_effect=downstream):
            task = asyncio.create_task(consume())
            try:
                await asyncio.wait_for(entered.wait(), 2)
                if state == "failed":
                    async with self.manager._lock:
                        self.manager._failed_generations.add(self.first.generation)
                    self.assertIsNone(self.manager.current)
                elif state == "detached":
                    await asyncio.wait_for(
                        self.manager.invalidate(self.first.generation), 2)
                    self.assertIsNone(self.manager.current)
                elif state == "replacement":
                    await asyncio.wait_for(
                        self.manager.invalidate(self.first.generation), 2)
                    replacement = await asyncio.wait_for(self.manager.refresh(), 2)
                    self.assertEqual(replacement.disc_id, self.first.disc_id)
                    self.assertGreater(replacement.generation, self.first.generation)
                else:
                    refreshed = await asyncio.wait_for(
                        self.manager.refresh(force=True), 2)
                    self.assertIsNot(refreshed, self.first)
                    self.assertEqual(refreshed.generation, self.first.generation)
                    self.assertIs(refreshed.lifecycle, lifecycle)
                release.set()
                if state == "healthy":
                    self.assertEqual(await asyncio.wait_for(task, 2), b"pending PCM")
                    self.assertIs(self.manager.current, refreshed)
                else:
                    with self.assertRaisesRegex(session.DriveError, "Obsolete"):
                        await asyncio.wait_for(task, 2)
                    if state == "replacement":
                        self.assertIs(self.manager.current, replacement)
            finally:
                release.set()
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    async def test_pcm_rejected_after_generation_marked_failed(self):
        await self.check_pcm("failed")

    async def test_pcm_rejected_after_detachment(self):
        await self.check_pcm("detached")

    async def test_healthy_generation_survives_metadata_refresh(self):
        await self.check_pcm("healthy")

    async def test_implicit_generation_binding_rejects_obsolete_pcm(self):
        await self.check_pcm("replacement", explicit=False)


class CombinedOwnershipShutdownTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await PlaybackTests.asyncSetUp(self)
        self.first.lifecycle.idle_timeout = 90

    play = PlaybackTests.play
    stream = PlaybackTests.stream

    async def check_shutdown(self, *, cancel_caller=False, release_on_close=False):
        gate = self.manager.coordinator
        lifecycle = self.first.lifecycle
        token = await gate.acquire_query()
        self.assertIsNotNone(token)
        entered = asyncio.Event()
        original = gate.acquire_reservation
        tasks = []
        released = False

        async def acquire():
            entered.set()
            return await original()

        async def consume():
            chunks = []
            try:
                async for chunk in self.stream():
                    chunks.append(chunk)
            except Exception as error:
                return chunks, error
            return chunks, None

        async def close():
            await self.manager.close()

        with patch.object(gate, "acquire_reservation", side_effect=acquire):
            playback = asyncio.create_task(consume())
            tasks.append(playback)
            try:
                await asyncio.wait_for(entered.wait(), 2)
                self.assertIsNotNone(lifecycle._acquiring)
                self.assertFalse(playback.done())
                shutdown = asyncio.create_task(close())
                tasks.append(shutdown)
                async with asyncio.timeout(2):
                    while not self.manager._closed:
                        await asyncio.sleep(0)
                retained = self.manager._close_task
                self.assertIsNotNone(retained)
                if cancel_caller:
                    shutdown.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await shutdown
                    shutdown = asyncio.create_task(close())
                    tasks.append(shutdown)
                if release_on_close:
                    gate.release(token)
                    released = True
                done, pending = await asyncio.wait(
                    {playback, shutdown}, timeout=0.2)
                self.assertFalse(pending, "Shutdown or playback remains blocked")
                shutdown.result()
                chunks, error = playback.result()
                self.assertEqual(chunks, [])
                self.assertIsNotNone(error)
                self.assertRegex(str(error), "[Cc]losed")
                self.assertIs(self.manager._close_task, retained)
                self.assertIsNone(self.manager.current)
                self.assertIsNone(lifecycle._acquiring)
                self.assertIsNone(lifecycle._manager)
                self.assertIsNone(lifecycle._ownership)
                self.assertEqual(self.readers, [])
                if not released:
                    self.assertIs(gate._owner, token)
                else:
                    self.assertIsNone(gate._owner)
            finally:
                if not released:
                    gate.release(token)
                await asyncio.gather(*tasks, return_exceptions=True)
                await self.manager.close()
        available = await asyncio.wait_for(gate.acquire_query(), 2)
        self.assertIsNotNone(available)
        gate.release(available)

    async def test_shutdown_during_blocked_reservation(self):
        await self.check_shutdown()

    async def test_cancelled_shutdown_caller_during_blocked_reservation(self):
        await self.check_shutdown(cancel_caller=True)

    async def test_ownership_release_as_shutdown_begins(self):
        await self.check_shutdown(release_on_close=True)


class CombinedTerminationRaceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await CombinedTOCCancellationTests.asyncSetUp(self)

    process = CombinedExtractionTests.process
    play = CombinedExtractionTests.play
    toc_process = CombinedTOCCancellationTests.toc_process

    async def test_cancelled_extraction_exit_race_recovers(self):
        old = self.process(b"", blocked=True)
        good = self.process(self.pcm)
        calls = []
        pending = iter((self.toc_process(), old, self.toc_process(), good))

        def terminate():
            calls.append("terminate")
            raise ProcessLookupError("already exited")

        async def wait():
            calls.append("wait")
            old.returncode = 0
            return 0

        old.terminate = terminate
        old.wait = wait

        async def spawn(*args, **kwargs):
            return next(pending)

        async def observe_close():
            # Observe the expected pre-fix cleanup failure without adding
            # a duplicate teardown error to the primary regression failure.
            try:
                await self.manager.close()
            except ProcessLookupError:
                if old.returncode is not None:
                    raise

        self._cleanups = [
            (observe_close, args, kwargs)
            if function == self.manager.close else (function, args, kwargs)
            for function, args, kwargs in self._cleanups
        ]
        lifecycle = self.first.lifecycle
        with patch.object(asyncio, "create_subprocess_exec", spawn):
            task = asyncio.create_task(self.play())
            try:
                await asyncio.wait_for(old.reading.wait(), 2)
                reader = lifecycle._manager._reader
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(task, 3)
                self.assertEqual(calls, ["terminate", "wait"])
                self.assertEqual(old.returncode, 0)
                self.assertIsNone(reader._process)
                self.assertIsNone(lifecycle._manager)
                self.assertIsNone(lifecycle._ownership)
                self.assertFalse(lifecycle._cleanup_failed)
                self.assertEqual(self.manager.current.generation, self.first.generation)
                token = await asyncio.wait_for(self.manager.coordinator.acquire_query(), 2)
                self.assertIsNotNone(token)
                self.manager.coordinator.release(token)
                self.assertEqual(await self.play(), self.pcm[:176400])
                self.assertEqual(await self.play(2), self.pcm[176400:])
                self.assertFalse(self.manager._failed_generations)
                await self.manager.close()
                self.assertIsNone(lifecycle._ownership)
            finally:
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)
