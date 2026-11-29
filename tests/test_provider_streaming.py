"""Exercise provider streaming through the real session and reader stack."""
import asyncio
import hashlib
import unittest
from contextlib import aclosing
from importlib import import_module
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from provider_fixtures import MediaType, load_provider
from test_disc_session import CombinedExtractionTests


TOC = ("  1. 150 [00:02.00] 0 [00:00.00]\n"
       "  2. 75 [00:01.00] 150 [00:02.00]\n")
DISC = hashlib.sha256(TOC.encode()).hexdigest()[:12]
SECOND = 176400
PCM = b"a" * SECOND + b"b" * SECOND + b"c" * SECOND


class ProviderStreamingTests(unittest.IsolatedAsyncioTestCase):
    process = CombinedExtractionTests.process

    async def asyncSetUp(self):
        self.module = self.enterContext(load_provider())
        self.provider = await self.module.setup(
            object(), SimpleNamespace(domain="audio_cd"),
            SimpleNamespace(instance_id="audio_cd_test"))
        self.addAsyncCleanup(self.provider.unload)
        self.manager = self.provider._session_manager
        media = import_module(self.module.__name__ + ".media_status")
        self.manager.media.check = AsyncMock(return_value=SimpleNamespace(
            status=media.DriveStatus.DISC_PRESENT, error=None,
            changed=False, retained=False))
        self.manager.drive.query = AsyncMock(return_value=TOC)
        self.commands = []

    def install(self, *processes):
        pending = iter(processes)
        async def spawn(*args, **kwargs):
            self.commands.append(args)
            return next(pending)
        self.enterContext(patch.object(asyncio, "create_subprocess_exec", spawn))

    async def details(self, number=1):
        return await self.provider.get_stream_details(f"{DISC}:{number}", MediaType.TRACK)

    async def play(self, number=1, seek=0, details=None):
        if details is None:
            details = await self.details(number)
        async def consume():
            async with aclosing(self.provider.get_audio_stream(details, seek)) as stream:
                return b"".join([chunk async for chunk in stream])
        return await asyncio.wait_for(consume(), 3)

    async def test_consecutive_tracks_reuse_reader(self):
        process = self.process(PCM)
        self.install(process)
        self.assertEqual(await self.play(), PCM[:2 * SECOND])
        session = self.manager.current
        reader_manager = session.lifecycle._manager
        reader = reader_manager._reader
        token = session.lifecycle._ownership
        self.assertIsNotNone(reader)
        self.assertIsNotNone(token)
        self.assertEqual(await self.play(2), PCM[2 * SECOND:])
        self.assertIs(self.manager.current.lifecycle, session.lifecycle)
        self.assertIs(session.lifecycle._manager, reader_manager)
        self.assertIs(reader_manager._reader, reader)
        self.assertIs(session.lifecycle._ownership, token)
        self.assertEqual(len(self.commands), 1)
        await self.provider.unload()
        self.assertEqual(process.returncode, 0)
        self.assertIsNone(self.manager.coordinator._owner)

    async def test_seek_once(self):
        self.install(self.process(PCM))
        self.assertEqual(await self.play(seek=1), PCM[SECOND:2 * SECOND])
        self.assertEqual(await self.play(2), PCM[2 * SECOND:])
        self.assertEqual(len(self.commands), 1)

    async def test_negative_seek_normalized(self):
        self.install(self.process(PCM))
        self.assertEqual(await self.play(seek=-1), PCM[:2 * SECOND])

    async def test_no_extra_provider_refresh(self):
        self.install(self.process(PCM))
        details = await self.details()
        with patch.object(self.manager, "refresh", side_effect=AssertionError("unexpected refresh")):
            self.assertEqual(await self.play(details=details), PCM[:2 * SECOND])

    async def test_metadata_during_active_stream(self):
        self.install(self.process(PCM))
        details = await self.details()
        async with aclosing(self.provider.get_audio_stream(details)) as stream:
            first = await asyncio.wait_for(anext(stream), 3)
            session = self.manager.current
            owner = self.manager.coordinator._owner
            self.assertIsNotNone(owner)
            with patch.object(self.manager.drive, "query",
                              wraps=type(self.manager.drive).query.__get__(self.manager.drive)):
                albums = await self.provider.browse("")
            self.assertEqual([a.item_id for a in albums], [DISC])
            self.assertIs(self.manager.current, session)
            self.assertIs(self.manager.coordinator._owner, owner)
            rest = b"".join([chunk async for chunk in stream])
            self.assertEqual(first + rest, PCM[:2 * SECOND])
        self.assertEqual(await self.play(2), PCM[2 * SECOND:])
        self.assertEqual(len(self.commands), 1)

    async def test_early_close_and_recovery(self):
        first = self.process(PCM)
        second = self.process(PCM)
        self.install(first, second)
        details = await self.details()
        async with aclosing(self.provider.get_audio_stream(details)) as stream:
            self.assertTrue(await asyncio.wait_for(anext(stream), 3))
        self.assertIsNotNone(first.returncode)
        self.assertIsNone(self.manager.coordinator._owner)
        self.assertEqual(self.manager.current.generation, details.data["generation"])
        self.assertEqual(await self.play(details=details), PCM[:2 * SECOND])
        self.assertEqual(len(self.commands), 2)

    async def test_cancel_before_pcm_and_recover(self):
        blocked = self.process(b"", blocked=True)
        self.install(blocked, self.process(PCM))
        details = await self.details()
        task = asyncio.create_task(self.play(details=details))
        try:
            await asyncio.wait_for(blocked.reading.wait(), 3)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertTrue(blocked.terminated.is_set())
            self.assertIsNone(self.manager.coordinator._owner)
            self.assertEqual(self.manager.current.generation, details.data["generation"])
            self.assertEqual(await self.play(details=details), PCM[:2 * SECOND])
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
