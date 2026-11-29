"""Music Assistant provider for an audio CD in a local Linux optical drive."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Sequence
from contextlib import aclosing
from uuid import uuid4

from music_assistant_models.enums import (
    ContentType,
    MediaType,
    ProviderFeature,
    StreamType,
)
from music_assistant_models.media_items import (
    AudioFormat,
    Album,
    BrowseFolder,
    ProviderMapping,
    Track,
)
from music_assistant_models.streamdetails import StreamDetails
from music_assistant.models.music_provider import MusicProvider

from .drive import DriveError
from .disc_session import DiscSession, DiscSessionManager
from .provider_ownership import PROVIDER_DRIVE_GUARD

SUPPORTED_FEATURES = {ProviderFeature.BROWSE}
_DEVICE = "/dev/sr0"


async def setup(mass, manifest, config):
    """Set up the audio CD provider."""
    return AudioCDProvider(mass, manifest, config, SUPPORTED_FEATURES)


class AudioCDProvider(MusicProvider):
    """Expose the currently inserted audio CD as temporary browseable tracks."""

    def __init__(self, mass, manifest, config, supported_features):
        super().__init__(mass, manifest, config, supported_features)
        self._session_manager = DiscSessionManager(device=_DEVICE, cache_seconds=5.0, idle_timeout=90.0)
        self._provider_epoch = uuid4().hex
        self._ownership_token: object | None = None
        self._shutdown_task: asyncio.Task[None] | None = None

    @property
    def is_streaming_provider(self) -> bool:
        """CD tracks are transient and must never be cached as a local library."""
        return True

    def _ensure_open(self) -> None:
        if self._shutdown_task is not None:
            raise DriveError("Audio CD provider is closed")

    def _ensure_ownership(self) -> None:
        self._ensure_open()
        if self._ownership_token is None:
            self._ownership_token = PROVIDER_DRIVE_GUARD.acquire(_DEVICE)

    async def _refresh_disc(self, *, force: bool = False) -> DiscSession:
        self._ensure_ownership()
        session = await self._session_manager.refresh(force=force)
        self._ensure_open()
        return session

    def _make_album(self, session: DiscSession) -> Album:
        """Represent the currently inserted disc as a single album item."""
        return Album(
            item_id=session.disc_id,
            provider=self.instance_id,
            name="Audio CD",
            provider_mappings={
                ProviderMapping(
                    item_id=session.disc_id,
                    provider_domain=self.domain,
                    provider_instance=self.instance_id,
                    available=True,
                )
            },
        )

    def _make_track(self, session: DiscSession, number: int, duration: int, album: Album) -> Track:
        """Create one ordered track item associated with the current disc album."""
        track_id = f"{session.disc_id}:{number}"
        return Track(
            item_id=track_id,
            provider=self.instance_id,
            name=f"Track {number:02d}",
            duration=duration,
            track_number=number,
            disc_number=1,
            album=album,
            provider_mappings={
                ProviderMapping(
                    item_id=track_id,
                    provider_domain=self.domain,
                    provider_instance=self.instance_id,
                    available=True,
                    audio_format=AudioFormat(
                        content_type=ContentType.PCM_S16LE,
                        codec_type=ContentType.PCM_S16LE,
                        sample_rate=44100,
                        bit_depth=16,
                        channels=2,
                    ),
                )
            },
        )

    async def get_album(self, prov_album_id: str) -> Album:
        """Return album metadata for the currently inserted CD."""
        session = await self._refresh_disc()
        if prov_album_id != session.disc_id:
            raise DriveError("The disc has changed since this album was browsed")
        return self._make_album(session)

    async def get_album_tracks(self, prov_album_id: str) -> list[Track]:
        """Return all tracks from the current CD in physical TOC order."""
        session = await self._refresh_disc()
        if prov_album_id != session.disc_id:
            raise DriveError("The disc has changed since this album was browsed")
        album = self._make_album(session)
        return [self._make_track(session, number, duration, album) for number, duration in session.tracks]

    @staticmethod
    def _parse_track_id(item_id: str) -> tuple[str, int]:
        try:
            disc_id, track_text = item_id.rsplit(":", 1)
            return disc_id, int(track_text)
        except (ValueError, AttributeError, TypeError) as err:
            raise DriveError(f"Invalid CD track id: {item_id}") from err

    async def _resolve_track(self, item_id: str) -> tuple[DiscSession, int, int]:
        disc_id, track_number = self._parse_track_id(item_id)
        session = await self._refresh_disc()
        if disc_id != session.disc_id:
            raise DriveError("The disc has changed since this track was added to the queue")
        duration = dict(session.tracks).get(track_number)
        if duration is None:
            raise DriveError(f"Track {track_number} is not present on the current disc")
        return session, track_number, duration

    async def get_track(self, prov_track_id: str) -> Track:
        session, number, duration = await self._resolve_track(prov_track_id)
        return self._make_track(session, number, duration, self._make_album(session))

    async def browse(self, path: str) -> Sequence[Track | Album | BrowseFolder]:
        """Show the inserted disc as a single album, with all tracks under it."""
        self._ensure_ownership()
        try:
            # Browsing explicitly checks the drive so inserted/removed discs show promptly.
            session = await self._refresh_disc(force=True)
        except DriveError:
            self._ensure_open()
            return []
        return [self._make_album(session)]

    async def get_stream_details(
        self, item_id: str, media_type: MediaType
    ) -> StreamDetails:
        """Describe the raw PCM stream for one CD track."""
        session, track_number, duration = await self._resolve_track(item_id)

        return StreamDetails(
            provider=self.instance_id,
            item_id=item_id,
            audio_format=AudioFormat(
                content_type=ContentType.PCM_S16LE,
                codec_type=ContentType.PCM_S16LE,
                sample_rate=44100,
                bit_depth=16,
                channels=2,
            ),
            media_type=MediaType.TRACK,
            stream_type=StreamType.CUSTOM,
            duration=duration,
            allow_seek=True,
            can_seek=True,
            data={
                "disc_id": session.disc_id,
                "track_number": track_number,
                "generation": session.generation,
                "provider_epoch": self._provider_epoch,
            },
        )

    def _validate_stream_details(self, streamdetails: StreamDetails) -> tuple[str, int, int]:
        self._ensure_open()
        data = streamdetails.data
        if not isinstance(data, dict):
            raise DriveError("Invalid CD stream data")
        disc_id = data.get("disc_id")
        number = data.get("track_number")
        generation = data.get("generation")
        if (
            not isinstance(disc_id, str) or not disc_id
            or type(number) is not int or number < 1
            or type(generation) is not int or generation < 1
            or data.get("provider_epoch") != self._provider_epoch
            or streamdetails.provider != self.instance_id
            or self._ownership_token is None
        ):
            raise DriveError("Invalid or obsolete CD stream details")
        if self._parse_track_id(streamdetails.item_id) != (disc_id, number):
            raise DriveError("CD stream identity mismatch")
        return disc_id, number, generation

    async def get_audio_stream(
        self, streamdetails: StreamDetails, seek_position: int = 0
    ) -> AsyncGenerator[bytes]:
        """Delegate PCM extraction and seeking to the validated session."""
        disc_id, number, generation = self._validate_stream_details(streamdetails)
        async with aclosing(self._session_manager.stream_track(
            disc_id, number, seek_position=max(0, seek_position),
            expected_generation=generation,
        )) as stream:
            async for chunk in stream:
                yield chunk

    async def _shutdown(self) -> None:
        await self._session_manager.close()
        if self._session_manager.coordinator._owner is not None:
            raise DriveError("CD drive ownership remains unresolved after shutdown")
        if self._ownership_token is not None:
            PROVIDER_DRIVE_GUARD.release(_DEVICE, self._ownership_token)
            self._ownership_token = None

    async def unload(self, is_removed: bool = False) -> None:
        """Join one shutdown task even if the caller is repeatedly cancelled."""
        if self._shutdown_task is None:
            self._shutdown_task = asyncio.create_task(self._shutdown())
        task = self._shutdown_task
        cancelled = False
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                cancelled = True
        task.result()
        if cancelled:
            raise asyncio.CancelledError
