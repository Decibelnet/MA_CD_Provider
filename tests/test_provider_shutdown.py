"""Provider lifetime shutdown and replacement safety regressions."""
import asyncio
import unittest
from unittest.mock import AsyncMock, patch

import test_provider_streaming as streaming


class ProviderShutdownTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = streaming.ProviderStreamingTests.asyncSetUp
    process = streaming.ProviderStreamingTests.process
    install = streaming.ProviderStreamingTests.install
    details = streaming.ProviderStreamingTests.details
    play = streaming.ProviderStreamingTests.play
    async def new_provider(self):
        from types import SimpleNamespace
        provider = await self.module.setup(
            object(), SimpleNamespace(domain="audio_cd"),
            SimpleNamespace(instance_id="replacement"))
        self.addAsyncCleanup(provider.unload)
        manager = provider._session_manager
        manager.media.check = AsyncMock(return_value=self.manager.media.check.return_value)
        manager.drive.query = AsyncMock(return_value=streaming.TOC)
        return provider

    async def test_unused_shutdown(self):
        await self.provider.unload()
        self.manager.drive.query.assert_not_awaited()
        self.manager.media.check.assert_not_awaited()
        self.assertIsNone(self.provider._ownership_token)
        with self.assertRaises(self.module.DriveError):
            await self.provider.browse("")
        replacement = await self.new_provider()
        self.assertTrue(await replacement.browse(""))

    async def test_competing_provider_and_replacement(self):
        await self.details()
        replacement = await self.new_provider()
        with self.assertRaises(self.module.DriveError):
            await replacement.browse("")
        replacement._session_manager.media.check.assert_not_awaited()
        replacement._session_manager.drive.query.assert_not_awaited()
        await self.provider.unload()
        self.assertTrue(await replacement.browse(""))

    async def test_empty_drive_retains_ownership(self):
        self.manager.drive.query.side_effect = self.module.DriveError("empty")
        self.assertEqual(await self.provider.browse(""), [])
        replacement = await self.new_provider()
        with self.assertRaises(self.module.DriveError):
            await replacement.browse("")
        await self.provider.unload()
        self.assertTrue(await replacement.browse(""))

    async def test_repeated_unload_cancellation(self):
        await self.details()
        replacement = await self.new_provider()
        entered, release = asyncio.Event(), asyncio.Event()
        original = self.manager.close
        async def close():
            entered.set()
            await release.wait()
            await original()
        with patch.object(self.manager, "close", side_effect=close) as closing:
            caller = asyncio.create_task(self.provider.unload())
            joined = None
            try:
                await asyncio.wait_for(entered.wait(), 3)
                token = self.provider._ownership_token
                for _ in range(3):
                    caller.cancel()
                    await asyncio.sleep(0)
                    self.assertFalse(caller.done())
                    self.assertIs(self.provider._ownership_token, token)
                with self.assertRaises(self.module.DriveError):
                    await replacement.browse("")
                with self.assertRaises(self.module.DriveError):
                    await self.provider.browse("")
                joined = asyncio.create_task(self.provider.unload())
                release.set()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(caller, 3)
                await asyncio.wait_for(joined, 3)
                await self.provider.unload()
                closing.assert_awaited_once()
                self.assertIsNone(self.provider._ownership_token)
                self.assertTrue(await replacement.browse(""))
            finally:
                release.set()
                await asyncio.gather(caller, *([joined] if joined else []),
                                     return_exceptions=True)

    async def test_failed_cleanup_retains_guard(self):
        await self.details()
        replacement = await self.new_provider()
        token = self.provider._ownership_token
        # The failed retained task must remain failed. Isolate this intentional
        # failure from the normal fixture cleanup by checking it explicitly.
        with patch.object(self.manager, "close", side_effect=RuntimeError("cleanup failed")):
            with self.assertRaisesRegex(RuntimeError, "cleanup failed"):
                await self.provider.unload()
            with self.assertRaisesRegex(RuntimeError, "cleanup failed"):
                await self.provider.unload()
            self.assertIs(self.provider._ownership_token, token)
            with self.assertRaises(self.module.DriveError):
                await replacement.browse("")
        # Test-only recovery after verifying the failed lifetime remains blocked.
        await self.manager.close()
        self.module.PROVIDER_DRIVE_GUARD.release("/dev/sr0", token)
        self.provider._ownership_token = None
        self.provider._shutdown_task = None

    async def test_unresolved_coordinator_retains_guard(self):
        await self.details()
        replacement = await self.new_provider()
        token = await self.manager.coordinator.acquire_query()
        lifetime = self.provider._ownership_token
        try:
            with self.assertRaisesRegex(self.module.DriveError, "unresolved"):
                await self.provider.unload()
            self.assertIs(self.provider._ownership_token, lifetime)
            with self.assertRaises(self.module.DriveError):
                await replacement.browse("")
        finally:
            self.manager.coordinator.release(token)
            # Test-only recovery after the independently held token is released.
            self.module.PROVIDER_DRIVE_GUARD.release("/dev/sr0", lifetime)
            self.provider._ownership_token = None
            self.provider._shutdown_task = None

    async def test_active_shutdown(self):
        process = self.process(b"", blocked=True)
        self.install(process)
        details = await self.details()
        playing = asyncio.create_task(self.play(details=details))
        try:
            await asyncio.wait_for(process.reading.wait(), 3)
            await asyncio.wait_for(self.provider.unload(), 3)
            self.assertTrue(process.terminated.is_set())
            self.assertIsNone(self.manager.coordinator._owner)
            self.assertIsNone(self.provider._ownership_token)
            self.assertIsNone(self.manager.current)
            with self.assertRaises(self.module.DriveError):
                await self.play(details=details)
            replacement = await self.new_provider()
            self.assertTrue(await replacement.browse(""))
        finally:
            playing.cancel()
            await asyncio.gather(playing, return_exceptions=True)

    async def test_repeated_playback_cancellation(self):
        process = self.process(b"", blocked=True)
        self.install(process, self.process(streaming.PCM))
        details = await self.details()
        entered, release = asyncio.Event(), asyncio.Event()
        original = process.wait
        async def wait():
            entered.set()
            await release.wait()
            return await original()
        process.wait = wait
        playing = asyncio.create_task(self.play(details=details))
        try:
            await asyncio.wait_for(process.reading.wait(), 3)
            playing.cancel()
            await asyncio.wait_for(entered.wait(), 3)
            owner = self.manager.coordinator._owner
            self.assertIsNotNone(owner)
            for _ in range(3):
                playing.cancel()
                await asyncio.sleep(0)
                self.assertFalse(playing.done())
                self.assertIs(self.manager.coordinator._owner, owner)
            release.set()
            with self.assertRaises(asyncio.CancelledError):
                await asyncio.wait_for(playing, 3)
            self.assertIsNone(self.manager.coordinator._owner)
            self.assertEqual(await self.play(details=details), streaming.PCM[:2 * streaming.SECOND])
        finally:
            release.set()
            playing.cancel()
            await asyncio.gather(playing, return_exceptions=True)
