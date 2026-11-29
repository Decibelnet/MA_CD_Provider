"""Provider metadata and playback identity integration regressions."""
import unittest
from dataclasses import replace
from importlib import import_module
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from provider_fixtures import EXPECTED_DISC_ID, MediaType, TOC, load_provider


class ProviderIdentityTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.module = self.enterContext(load_provider())
        self.media = import_module(self.module.__name__ + ".media_status")
        self.provider = await self.new_provider()
        self.manager = self.provider._session_manager
        self.item = f"{EXPECTED_DISC_ID}:10"

    def observation(self, changed=False):
        return SimpleNamespace(status=self.media.DriveStatus.DISC_PRESENT,
                               error=None, changed=changed, retained=False)

    async def new_provider(self):
        provider = await self.module.setup(
            object(), SimpleNamespace(domain="audio_cd"),
            SimpleNamespace(instance_id="audio_cd_test"))
        self.addAsyncCleanup(provider.unload)
        manager = provider._session_manager
        manager.media.check = AsyncMock(return_value=self.observation())
        manager.drive.query = AsyncMock(return_value=TOC)
        return provider

    async def details(self):
        return await self.provider.get_stream_details(self.item, MediaType.TRACK)

    async def consume(self, details, provider=None):
        return [chunk async for chunk in
                (provider or self.provider).get_audio_stream(details)]

    async def reject(self, details, provider=None):
        with patch("asyncio.create_subprocess_exec") as spawn:
            with self.assertRaises(self.module.DriveError):
                await self.consume(details, provider)
            spawn.assert_not_called()

    async def test_generation_and_epoch(self):
        first = await self.details()
        second = await self.details()
        self.assertEqual(first.data["generation"], self.manager.current.generation)
        self.assertEqual(first.data["provider_epoch"], self.provider._provider_epoch)
        self.assertEqual(first.data, second.data)
        self.assertTrue(first.data["provider_epoch"])

    async def test_same_disc_reinsertion(self):
        old = await self.details()
        self.manager.media.check.side_effect = [
            self.observation(True), self.observation(), self.observation()]
        fresh = await self.details()
        self.manager.media.check.side_effect = None
        self.assertEqual(old.item_id, fresh.item_id)
        self.assertEqual(old.data["disc_id"], fresh.data["disc_id"])
        self.assertEqual(fresh.data["generation"], old.data["generation"] + 1)
        self.assertEqual(old.data["provider_epoch"], fresh.data["provider_epoch"])
        await self.reject(old)
        self.assertEqual(self.manager.current.generation, fresh.data["generation"])

    async def test_replacement_epoch(self):
        old = await self.details()
        await self.provider.unload()
        replacement = await self.new_provider()
        fresh = await replacement.get_stream_details(self.item, MediaType.TRACK)
        self.assertEqual(old.item_id, fresh.item_id)
        self.assertEqual(old.data["generation"], fresh.data["generation"])
        self.assertNotEqual(old.data["provider_epoch"], fresh.data["provider_epoch"])
        await self.reject(old, replacement)

    async def test_missing_identity_fields(self):
        details = await self.details()
        for key in details.data:
            with self.subTest(key=key):
                data = dict(details.data)
                del data[key]
                await self.reject(replace(details, data=data))

    async def test_malformed_data_container(self):
        details = await self.details()
        for data in (None, [], "invalid", 1):
            with self.subTest(data=data):
                await self.reject(replace(details, data=data))

    async def test_invalid_numeric_fields(self):
        details = await self.details()
        for key in ("generation", "track_number"):
            for value in (True, False, 0, -1, 1.0, "1", None):
                with self.subTest(key=key, value=value):
                    await self.reject(replace(details, data={**details.data, key: value}))

    async def test_invalid_disc_and_epoch(self):
        details = await self.details()
        for key in ("disc_id", "provider_epoch"):
            for value in ("", None, 1, "wrong"):
                with self.subTest(key=key, value=value):
                    await self.reject(replace(details, data={**details.data, key: value}))

    async def test_wrong_provider(self):
        details = await self.details()
        await self.reject(replace(details, provider="other"))

    async def test_wrong_item_identity(self):
        details = await self.details()
        for item in ("wrong:10", f"{EXPECTED_DISC_ID}:11", "invalid", None):
            with self.subTest(item=item):
                await self.reject(replace(details, item_id=item))

    async def test_noncanonical_identity_delegates(self):
        details = await self.provider.get_stream_details(
            f"{EXPECTED_DISC_ID}:010", MediaType.TRACK)
        async def stream(disc, number, *, seek_position, expected_generation):
            self.assertEqual((disc, number, seek_position, expected_generation),
                             (EXPECTED_DISC_ID, 10, 0, details.data["generation"]))
            yield b"pcm"
        with patch.object(self.manager, "stream_track", stream):
            self.assertEqual(await self.consume(details), [b"pcm"])

    async def test_metadata_while_extraction_owns_drive(self):
        await self.details()
        snapshot = self.manager.current
        token = await self.manager.coordinator.acquire_reader()
        try:
            # A real coordinator blocks TOC queries during extraction.
            with patch.object(self.manager.drive, "query",
                              wraps=type(self.manager.drive).query.__get__(self.manager.drive)):
                albums = await self.provider.browse("")
            self.assertEqual([a.item_id for a in albums], [EXPECTED_DISC_ID])
            self.assertIs(self.manager.current, snapshot)
            tracks = await self.provider.get_album_tracks(EXPECTED_DISC_ID)
            self.assertEqual([t.track_number for t in tracks], [10, 11, 12])
        finally:
            self.manager.coordinator.release(token)

    async def test_snapshot_metadata_consistency(self):
        await self.details()
        snapshot = self.manager.current
        self.manager.drive.query.return_value = TOC + "\n"
        await self.provider.browse("")
        self.assertNotEqual(snapshot.disc_id, self.manager.current.disc_id)
        album = self.provider._make_album(snapshot)
        tracks = [self.provider._make_track(snapshot, n, d, album)
                  for n, d in snapshot.tracks]
        self.assertEqual(album.item_id, EXPECTED_DISC_ID)
        self.assertEqual([t.item_id for t in tracks],
                         [f"{EXPECTED_DISC_ID}:{n}" for n in (10, 11, 12)])
