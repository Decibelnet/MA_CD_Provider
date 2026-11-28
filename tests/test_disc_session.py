"""Standalone disc session regression tests."""
import asyncio
import hashlib
import importlib
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import AsyncMock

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
