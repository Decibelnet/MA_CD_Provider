"""Standalone lifetime coordination for a fixed CD disc session."""
from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import aclosing

from .drive_access import DriveAccessCoordinator
from .reader_manager import CDReaderManager
from .sequential_reader import SequentialCDReader, SequentialReaderError


LOGGER = logging.getLogger(__name__)


class CDLifecycle:
    """Retain a manager across normal track boundaries, with bounded idle time."""

    def __init__(
        self, device: str, track_sectors: Sequence[tuple[int, int]],
        idle_timeout: float = 90,
        coordinator: DriveAccessCoordinator | None = None,
        *, on_failure: Callable[[int, BaseException], None] | None = None,
    ) -> None:
        if idle_timeout <= 0:
            raise ValueError("Idle timeout must be positive")
        self.device = device
        self.track_sectors = tuple(track_sectors)
        self.idle_timeout = idle_timeout
        self._lock = asyncio.Lock()
        self._coordinator = coordinator
        self._on_failure = on_failure
        self._ownership: object | None = None
        self._acquiring: asyncio.Task[object] | None = None
        self._manager: CDReaderManager | None = None
        self._active = 0
        self._epoch = 0
        self._reserved = False
        self._cleanup_failed = False
        self._timer: asyncio.Task[None] | None = None
        self._closed = False
        self._close_task: asyncio.Task[None] | None = None

    def _cancel_timer(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None

    async def _release(self) -> None:
        # Keep ownership until shutdown actually completes.
        try:
            if self._manager is not None:
                await self._manager.close()
                self._manager = None
            self._release_ownership()
        except BaseException:
            self._cleanup_failed = True
            raise
        self._active = 0
        self._epoch += 1

    def _release_ownership(self) -> None:
        if self._ownership is not None:
            assert self._coordinator is not None
            self._coordinator.release(self._ownership)
            self._ownership = None
            self._reserved = False

    async def _acquire_ownership(self, *, reserve: bool = False) -> None:
        if self._coordinator is None:
            return
        task = asyncio.create_task(
            self._coordinator.acquire_reservation() if reserve
            else self._coordinator.acquire_reader()
        )
        self._acquiring = task
        try:
            self._ownership = await task
            self._reserved = reserve
        except asyncio.CancelledError:
            # A completed acquisition can race with cancellation of its caller.
            if task.done() and not task.cancelled():
                self._ownership = task.result()
                self._release_ownership()
            if self._closed:
                raise SequentialReaderError("Lifecycle is closed") from None
            raise
        finally:
            self._acquiring = None

    @staticmethod
    def _observe_idle_cleanup(task: asyncio.Task[None]) -> None:
        if task.cancelled():
            return
        error = task.exception()
        if error is not None:
            LOGGER.error("CD idle cleanup failed", exc_info=(type(error), error, error.__traceback__))

    async def _expire(self, manager: CDReaderManager) -> None:
        try:
            await asyncio.sleep(self.idle_timeout)
            async with self._lock:
                if self._timer is not asyncio.current_task():
                    return
                self._timer = None
                if self._manager is manager and not self._active:
                    await self._release()
        finally:
            if self._timer is asyncio.current_task():
                self._timer = None

    async def _finish(self, manager: CDReaderManager, completed: bool, epoch: int) -> None:
        async with self._lock:
            if self._manager is not manager or epoch != self._epoch:
                return
            self._active -= 1
            if self._active or self._closed:
                return
            if completed:
                self._timer = asyncio.create_task(self._expire(manager))
                self._timer.add_done_callback(self._observe_idle_cleanup)
            else:
                await self._release()

    async def stream_track(
        self, track_number: int, seek_position: int = 0,
        *, validate: Callable[[bool, object | None], Awaitable[None]] | None = None,
        on_prepared: Callable[[], None] | None = None,
    ) -> AsyncGenerator[bytes]:
        """Serialize preparation, then stream without the lifecycle lock.

        on_prepared runs synchronously after consumer registration and after
        releasing the lifecycle lock. It must not raise or reenter the reader
        manager, whose preparation callback is still on the stack.
        """
        if seek_position < 0:
            raise ValueError("Seek position must not be negative")
        if not any(number == track_number for number, _ in self.track_sectors):
            raise SequentialReaderError("Track is not on this disc")
        if validate is not None and self._coordinator is None:
            raise ValueError("Validation requires a drive coordinator")

        await self._lock.acquire()
        locked = True
        manager = None
        epoch = None
        completed = False

        async def before_start(new_reader: bool) -> None:
            if new_reader:
                self._epoch += 1
                self._active = 0
                if validate is not None and not self._reserved:
                    self._coordinator.reserve_reader(self._ownership)
                    self._reserved = True
            if validate is not None:
                await validate(new_reader, self._ownership if new_reader else None)
            if self._closed:
                raise SequentialReaderError("Lifecycle is closed")
            if self._reserved:
                self._coordinator.promote_reservation(self._ownership)
                self._reserved = False

        def prepared() -> None:
            nonlocal locked, epoch
            epoch = self._epoch
            self._active += 1
            locked = False
            self._lock.release()
            if on_prepared is not None:
                on_prepared()

        try:
            if self._closed or self._cleanup_failed:
                raise SequentialReaderError("Lifecycle is closed or cleanup failed")
            self._cancel_timer()
            if self._manager is None:
                await self._acquire_ownership(reserve=validate is not None)
                try:
                    if self._closed:
                        raise SequentialReaderError("Lifecycle is closed")
                    if self._on_failure is None:
                        self._manager = CDReaderManager(self.device, self.track_sectors)
                    else:
                        created_manager: CDReaderManager

                        def report_failure(
                            reader: SequentialCDReader, error: BaseException,
                        ) -> None:
                            # The manager has already verified reader identity.
                            # Capture the epoch now, before cleanup advances it.
                            if not self._closed and self._manager is created_manager:
                                self._on_failure(self._epoch, error)

                        created_manager = CDReaderManager(
                            self.device, self.track_sectors, on_failure=report_failure,
                        )
                        self._manager = created_manager
                except BaseException:
                    self._release_ownership()
                    raise
            manager = self._manager
            async with aclosing(manager.stream_track(
                track_number, seek_position,
                before_start=before_start, on_prepared=prepared,
            )) as stream:
                async for chunk in stream:
                    yield chunk
            completed = True
        finally:
            if locked:
                # Preparation failed before registration. Close under the
                # existing lock, even if older consumers have not finished.
                try:
                    if manager is not None:
                        task = asyncio.create_task(self._release())
                        await self._await_cleanup(task)
                except BaseException:
                    if self._ownership is not None or self._manager is not None:
                        self._cleanup_failed = True
                    raise
                finally:
                    self._lock.release()
            elif epoch is not None:
                task = asyncio.create_task(self._finish(manager, completed, epoch))
                await self._await_cleanup(task)

    @staticmethod
    async def _await_cleanup(task: asyncio.Task[None]) -> None:
        cancelled = False
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                cancelled = True
        task.result()
        if cancelled:
            raise asyncio.CancelledError

    async def _close(self) -> None:
        async with self._lock:
            self._cancel_timer()
            await self._release()

    def begin_close(self) -> None:
        """Prevent new preparation and interrupt pending ownership acquisition."""
        self._closed = True
        if self._acquiring is not None:
            self._acquiring.cancel()

    async def close(self) -> None:
        """Permanently close this lifecycle, sharing shutdown among callers."""
        self.begin_close()
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._close())
        await asyncio.shield(self._close_task)
