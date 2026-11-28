"""Manage validated CD identities independently of Music Assistant."""
from __future__ import annotations

import asyncio
import hashlib
import time
from collections.abc import AsyncGenerator
from contextlib import aclosing
from dataclasses import dataclass, replace

from .drive import CDDrive, DriveError
from .drive_access import DriveAccessCoordinator
from .lifecycle import CDLifecycle
from .media_status import DriveStatus, MediaStatus
from .toc import CDTrack, parse_toc


@dataclass(frozen=True)
class DiscSession:
    disc_id: str
    generation: int
    toc: tuple[CDTrack, ...]
    checked_at: float
    lifecycle: CDLifecycle

    @property
    def tracks(self) -> tuple[tuple[int, int], ...]:
        return tuple((t.number, t.duration) for t in self.toc if t.duration)

    @property
    def track_sectors(self) -> tuple[tuple[int, int], ...]:
        return tuple((t.number, t.sectors) for t in self.toc)


class DiscSessionManager:
    """One manager per drive; validation alone does not reserve extraction."""

    def __init__(self, device: str = "/dev/sr0", *,
                 cache_seconds: float = 5, idle_timeout: float = 90) -> None:
        if cache_seconds < 0 or idle_timeout <= 0:
            raise ValueError("Invalid session timeout")
        self.device = device
        self.cache_seconds = cache_seconds
        self.idle_timeout = idle_timeout
        self.coordinator = DriveAccessCoordinator()
        self.drive = CDDrive(device, coordinator=self.coordinator)
        self.media = MediaStatus(device)
        self._lock = asyncio.Lock()
        self._session: DiscSession | None = None
        self._generation = 0
        self._cleanup: asyncio.Task[None] | None = None
        self._closed = False
        self._close_task: asyncio.Task[None] | None = None
        self._failures: dict[int, asyncio.Task[None]] = {}
        self._failed_generations: set[int] = set()

    @property
    def current(self) -> DiscSession | None:
        """Last validated session, not a fresh physical observation."""
        if self._closed:
            return None
        if self._session is not None and self._session.generation in self._failed_generations:
            return None
        return self._session

    def _report_failure(self, generation: int, epoch: int, error: BaseException) -> None:
        # A genuine failure accepted by the reader/lifecycle remains relevant
        # for this generation even if normal cleanup advances the epoch.
        if self._closed or self._session is None or self._session.generation != generation:
            return
        if generation in self._failed_generations:
            return
        self._failed_generations.add(generation)
        task = asyncio.create_task(self.invalidate(generation))
        self._failures[generation] = task

        def finished(done: asyncio.Task[None]) -> None:
            self._observe_cleanup(done)
            self._failures.pop(generation, None)

        task.add_done_callback(finished)

    async def _consume_failure(self) -> None:
        # Called under the session lock; never await the handler that needs it.
        if self._session is not None and self._session.generation in self._failed_generations:
            await self._invalidate()

    @staticmethod
    def _observe_cleanup(task: asyncio.Task[None]) -> None:
        # Retrieve failures even if the initiating caller was cancelled.
        # The retained task still raises on subsequent awaits.
        if not task.cancelled():
            task.exception()

    async def _await_cleanup(self) -> None:
        if self._cleanup is not None:
            await asyncio.shield(self._cleanup)
            self._cleanup = None

    def _detach(self) -> DiscSession | None:
        """Detach identity synchronously while holding the session lock."""
        old = self._session
        self._session = None
        if old is not None:
            self._failed_generations.discard(old.generation)
        return old

    def _schedule_cleanup(self, old: DiscSession | None) -> None:
        if old is not None:
            assert self._cleanup is None
            self._cleanup = asyncio.create_task(old.lifecycle.close())
            self._cleanup.add_done_callback(self._observe_cleanup)

    async def _invalidate(self) -> None:
        self._schedule_cleanup(self._detach())
        await self._await_cleanup()

    async def _observe(self) -> bool:
        """Require a fresh observation without forgetting adverse retained events."""
        unchanged = True
        while True:
            observation = await self.media.check()
            verified = (
                observation.status == DriveStatus.DISC_PRESENT
                and observation.error is None
                and observation.changed is not None
            )
            if not verified or observation.changed:
                unchanged = False
                await self._invalidate()
            if not observation.retained:
                return unchanged

    async def refresh(self, *, force: bool = False,
                      require_toc: bool = False,
                      expected_generation: int | None = None) -> DiscSession:
        """Validate media and refresh metadata when permitted.

        A skipped query may reuse a validated session for metadata only.
        require_toc rejects skipped queries. Extraction startup coordination
        is deliberately outside this method.
        """
        async with self._lock:
            if self._closed:
                raise DriveError("Disc session manager is closed")
            await self._await_cleanup()
            await self._consume_failure()
            # A fresh change event invalidates the old session but may still
            # describe a present disc. Reobserve before reading its TOC.
            unchanged = await self._observe()
            if not unchanged:
                if not await self._observe():
                    raise DriveError("CD media is unavailable or unverified")
            self._require_generation(expected_generation)
            await self._consume_failure()
            self._require_generation(expected_generation)
            old = self._session
            if (old is not None and not force and not require_toc
                    and time.monotonic() - old.checked_at < self.cache_seconds):
                return old
            try:
                output = await self.drive.query()
            except DriveError:
                await self._invalidate()
                raise
            if old is not None and old.generation in self._failed_generations:
                await self._consume_failure()
                raise DriveError("CD extraction failed during refresh")
            self._require_generation(expected_generation)
            if output is None:
                if old is not None and not require_toc:
                    return old
                raise DriveError("Fresh CD TOC is unavailable during extraction")
            try:
                toc = tuple(parse_toc(output))
                if not any(t.duration for t in toc):
                    raise DriveError("No audio tracks were found on the inserted disc")
            except ValueError as err:
                await self._invalidate()
                raise DriveError(str(err)) from err
            except DriveError:
                await self._invalidate()
                raise
            if not await self._observe():
                raise DriveError("CD media changed or became unverified during TOC query")
            if old is not None and old.generation in self._failed_generations:
                await self._consume_failure()
                raise DriveError("CD extraction failed during refresh")
            disc_id = hashlib.sha256(output.encode()).hexdigest()[:12]
            if old is not None and (old.disc_id != disc_id or old.toc != toc):
                await self._invalidate()
            self._require_generation(expected_generation)
            if self._session is None:
                generation = self._generation + 1
                lifecycle = CDLifecycle(
                    self.device, [(t.number, t.sectors) for t in toc],
                    idle_timeout=self.idle_timeout, coordinator=self.coordinator,
                    on_failure=lambda epoch, error: self._report_failure(generation, epoch, error),
                )
                self._generation += 1
            else:
                lifecycle = self._session.lifecycle
            self._session = DiscSession(
                disc_id, self._generation, toc, time.monotonic(), lifecycle
            )
            return self._session

    async def _validate_playback(
        self, session: DiscSession, new_reader: bool, reservation: object | None,
    ) -> None:
        """Validate without acquiring locks or closing the active lifecycle."""
        async def observe() -> None:
            while True:
                observation = await self.media.check()
                if (
                    observation.status != DriveStatus.DISC_PRESENT
                    or observation.error is not None
                    or observation.changed is not False
                ):
                    raise DriveError("CD media changed or became unverified")
                if not observation.retained:
                    return

        self._require_generation(session.generation)
        await observe()
        self._require_generation(session.generation)
        if new_reader:
            if reservation is None:
                raise DriveError("Missing CD playback reservation")
            output = await self.drive.query(reservation=reservation)
            if output is None:
                raise DriveError("Fresh CD TOC is unavailable")
            try:
                toc = tuple(parse_toc(output))
            except ValueError as err:
                raise DriveError(str(err)) from err
            await observe()
            self._require_generation(session.generation)
            disc_id = hashlib.sha256(output.encode()).hexdigest()[:12]
            if disc_id != session.disc_id or toc != session.toc:
                raise DriveError("CD identity changed before playback")
            self._session = replace(session, checked_at=time.monotonic())

    async def stream_track(
        self, disc_id: str, track_number: int, seek_position: int = 0,
        *, expected_generation: int | None = None,
    ) -> AsyncGenerator[bytes]:
        """Bind playback to a current session and validate before extraction."""
        await self._lock.acquire()
        locked = True
        detached: DiscSession | None = None

        def prepared() -> None:
            nonlocal locked
            locked = False
            self._lock.release()

        try:
            if self._closed:
                raise DriveError("Disc session manager is closed")
            await self._await_cleanup()
            await self._consume_failure()
            self._require_generation(expected_generation)
            session = self._session
            if session is None or session.disc_id != disc_id:
                raise DriveError("Requested CD session is unavailable")

            async def validate(new_reader: bool, reservation: object | None) -> None:
                nonlocal detached
                try:
                    await self._validate_playback(session, new_reader, reservation)
                except asyncio.CancelledError:
                    # Cancellation alone is not evidence of a media change.
                    # MediaStatus retains any unfinished physical observation.
                    raise
                except Exception:
                    detached = self._detach()
                    raise

            async with aclosing(session.lifecycle.stream_track(
                track_number, seek_position, validate=validate, on_prepared=prepared,
            )) as stream:
                async for chunk in stream:
                    self._require_generation(session.generation)
                    yield chunk
        finally:
            if locked:
                try:
                    # The downstream generator has unwound before cleanup.
                    self._schedule_cleanup(detached)
                    await self._await_cleanup()
                finally:
                    self._lock.release()

    def _require_generation(self, generation: int | None) -> None:
        if self._closed:
            raise DriveError("Disc session manager is closed")
        if generation is not None and (
            self._session is None or self._session.generation != generation
            or generation in self._failed_generations
        ):
            raise DriveError("Obsolete CD session")

    async def invalidate(self, generation: int) -> None:
        """Invalidate only the session associated with a reported failure."""
        async with self._lock:
            if self._session is not None and self._session.generation == generation:
                await self._invalidate()

    async def _close(self) -> None:
        # No new handlers can be registered after close marks us closed.
        handlers = tuple(self._failures.values())
        try:
            async with self._lock:
                try:
                    await self._invalidate()
                finally:
                    await self.media.settle()
        finally:
            # Handlers acquire the session lock themselves. Never join them
            # while holding it, including when lifecycle cleanup raises.
            if handlers:
                await asyncio.gather(*handlers, return_exceptions=True)

    async def close(self) -> None:
        """Permanently close the manager, sharing shutdown among callers."""
        self._closed = True
        if self._close_task is None:
            if self._session is not None:
                self._session.lifecycle.begin_close()
            self._close_task = asyncio.create_task(self._close())
            self._close_task.add_done_callback(self._observe_cleanup)
        await asyncio.shield(self._close_task)
