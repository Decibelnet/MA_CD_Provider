"""Public compatibility baseline for the actual Audio CD provider."""
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock
from importlib import import_module

from provider_fixtures import (
    AudioFormat, ContentType, EXPECTED_DISC_ID, MediaType, ProviderFeature,
    StreamType, TOC, load_provider,
)


class ProviderTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.module = self.enterContext(load_provider())
        self.mass = object()
        self.manifest = SimpleNamespace(domain="audio_cd")
        self.config = SimpleNamespace(instance_id="audio_cd_test")
        self.provider = await self.setup_provider()
        self.manager = self.provider._session_manager
        self.drive = self.manager.drive
        self.drive.query = AsyncMock(return_value=TOC)
        media = import_module(self.module.__name__ + ".media_status")
        self.manager.media.check = AsyncMock(return_value=SimpleNamespace(
            status=media.DriveStatus.DISC_PRESENT, error=None,
            changed=False, retained=False,
        ))
        self.addAsyncCleanup(self.provider.unload)
        self.track_id = f"{EXPECTED_DISC_ID}:10"

    async def setup_provider(self):
        return await self.module.setup(self.mass, self.manifest, self.config)

    def assert_pcm(self, audio):
        self.assertEqual(audio, AudioFormat(
            content_type=ContentType.PCM_S16LE,
            codec_type=ContentType.PCM_S16LE,
            sample_rate=44100, bit_depth=16, channels=2,
        ))

    async def details(self):
        return await self.provider.get_stream_details(self.track_id, MediaType.TRACK)

    async def test_provider_identity(self):
        self.assertEqual(self.provider.instance_id, "audio_cd_test")
        self.assertEqual(self.provider.domain, "audio_cd")
        self.assertEqual(self.provider.supported_features, {ProviderFeature.BROWSE})

    async def test_streaming_provider(self):
        self.assertTrue(self.provider.is_streaming_provider)

    async def test_default_drive(self):
        self.assertEqual(self.manager.device, "/dev/sr0")
        self.assertEqual(self.manager.cache_seconds, 5.0)
        self.assertEqual(self.manager.idle_timeout, 90.0)

    async def test_setup_inserted_disc(self):
        self.drive.query.assert_not_awaited()
        self.manager.media.check.assert_not_awaited()
        self.assertIsNone(self.provider._ownership_token)
        album = await self.provider.get_album(EXPECTED_DISC_ID)
        self.assertEqual(album.item_id, EXPECTED_DISC_ID)

    async def test_setup_empty_drive(self):
        self.drive.query.side_effect = self.module.DriveError("No disc")
        provider = self.provider
        self.assertEqual(await provider.browse(""), [])

    async def test_later_insertion(self):
        self.drive.query.side_effect = self.module.DriveError("No disc")
        provider = self.provider
        self.assertEqual(await provider.browse(""), [])
        self.drive.query.side_effect = None
        albums = await provider.browse("")
        self.assertEqual([a.item_id for a in albums], [EXPECTED_DISC_ID])

    async def test_album_identity(self):
        album = await self.provider.get_album(EXPECTED_DISC_ID)
        self.assertEqual((album.item_id, album.name, album.provider),
                         (EXPECTED_DISC_ID, "Audio CD", "audio_cd_test"))

    async def test_album_mapping(self):
        album = await self.provider.get_album(EXPECTED_DISC_ID)
        self.assertEqual(len(album.provider_mappings), 1)
        mapping = next(iter(album.provider_mappings))
        self.assertEqual((mapping.item_id, mapping.provider_domain,
                          mapping.provider_instance, mapping.available),
                         (EXPECTED_DISC_ID, "audio_cd", "audio_cd_test", True))

    async def test_track_identity(self):
        track = await self.provider.get_track(self.track_id)
        self.assertEqual((track.item_id, track.name, track.provider),
                         (self.track_id, "Track 10", "audio_cd_test"))

    async def test_track_order_and_duration(self):
        tracks = await self.provider.get_album_tracks(EXPECTED_DISC_ID)
        self.assertEqual([(t.track_number, t.duration) for t in tracks],
                         [(10, 60), (11, 158), (12, 71)])

    async def test_track_album(self):
        track = await self.provider.get_track(self.track_id)
        self.assertEqual(track.album.item_id, EXPECTED_DISC_ID)
        self.assertEqual(track.disc_number, 1)

    async def test_track_mapping(self):
        track = await self.provider.get_track(self.track_id)
        self.assertEqual(len(track.provider_mappings), 1)
        mapping = next(iter(track.provider_mappings))
        self.assertEqual((mapping.item_id, mapping.provider_domain,
                          mapping.provider_instance, mapping.available),
                         (self.track_id, "audio_cd", "audio_cd_test", True))
        self.assert_pcm(mapping.audio_format)

    async def test_invalid_track_id(self):
        for value in ("invalid", f"{EXPECTED_DISC_ID}:abc", None):
            with self.subTest(value=value):
                with self.assertRaises(self.module.DriveError):
                    await self.provider.get_track(value)
                with self.assertRaises(self.module.DriveError):
                    await self.provider.get_stream_details(value, MediaType.TRACK)

    async def test_wrong_disc(self):
        with self.assertRaises(self.module.DriveError):
            await self.provider.get_album("wrong")
        with self.assertRaises(self.module.DriveError):
            await self.provider.get_album_tracks("wrong")
        with self.assertRaises(self.module.DriveError):
            await self.provider.get_track("wrong:10")
        with self.assertRaises(self.module.DriveError):
            await self.provider.get_stream_details("wrong:10", MediaType.TRACK)

    async def test_missing_track(self):
        with self.assertRaises(self.module.DriveError):
            await self.provider.get_track(f"{EXPECTED_DISC_ID}:99")
        with self.assertRaises(self.module.DriveError):
            await self.provider.get_stream_details(
                f"{EXPECTED_DISC_ID}:99", MediaType.TRACK)

    async def test_noncanonical_track_id(self):
        alias = f"{EXPECTED_DISC_ID}:010"
        track = await self.provider.get_track(alias)
        self.assertEqual(track.item_id, self.track_id)
        details = await self.provider.get_stream_details(alias, MediaType.TRACK)
        self.assertEqual(details.item_id, alias)
        self.assertEqual(details.data["track_number"], 10)

    async def test_browse(self):
        albums = await self.provider.browse("")
        self.assertEqual([a.item_id for a in albums], [EXPECTED_DISC_ID])

    async def test_empty_browse(self):
        self.drive.query.side_effect = self.module.DriveError("No disc")
        self.assertEqual(await self.provider.browse(""), [])

    async def test_browse_forces_query(self):
        self.drive.query.reset_mock()
        await self.provider.browse("")
        await self.provider.browse("")
        self.assertEqual(self.drive.query.await_count, 2)

    async def test_recent_metadata_cache(self):
        await self.provider.browse("")
        self.drive.query.reset_mock()
        await self.provider.get_album(EXPECTED_DISC_ID)
        await self.provider.get_album_tracks(EXPECTED_DISC_ID)
        await self.provider.get_track(self.track_id)
        self.drive.query.assert_not_awaited()

    async def test_stream_details_identity(self):
        details = await self.details()
        self.assertEqual((details.provider, details.item_id, details.duration),
                         ("audio_cd_test", self.track_id, 60))
        self.assertEqual(details.data["disc_id"], EXPECTED_DISC_ID)
        self.assertEqual(details.data["track_number"], 10)

    async def test_stream_format(self):
        details = await self.details()
        self.assert_pcm(details.audio_format)
        self.assertEqual(details.media_type, MediaType.TRACK)
        self.assertEqual(details.stream_type, StreamType.CUSTOM)

    async def test_seek_flags(self):
        details = await self.details()
        self.assertTrue(details.allow_seek)
        self.assertTrue(details.can_seek)

    async def test_pcm_forwarding(self):
        chunks = [b"abcd", b"efgh", b"ijkl"]

        async def stream(disc_id, number, seek_position=0, *, expected_generation=None):
            self.assertEqual(number, 10)
            self.assertEqual(disc_id, EXPECTED_DISC_ID)
            self.assertEqual(expected_generation, 1)
            for chunk in chunks:
                yield chunk

        self.manager.stream_track = stream
        details = await self.details()
        result = [chunk async for chunk in self.provider.get_audio_stream(details)]
        self.assertEqual(result, chunks)

    async def test_seek_offset(self):
        chunks = [b"a" * 100000, b"b" * 100000, b"c" * 4]

        async def stream(disc_id, number, seek_position=0, *, expected_generation=None):
            self.assertEqual(number, 10)
            self.assertEqual(disc_id, EXPECTED_DISC_ID)
            self.assertEqual(expected_generation, 1)
            self.assertEqual(seek_position, 1)
            yield b"".join(chunks)[176400:]

        self.manager.stream_track = stream
        details = await self.details()
        result = b"".join([chunk async for chunk in
                           self.provider.get_audio_stream(details, seek_position=1)])
        self.assertEqual(result, b"".join(chunks)[176400:])
