"""Manage exclusive ownership of a sequential CD reader."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import aclosing

from .sequential_reader import SequentialCDReader, SequentialReaderError


class CDReaderManager:
    """Manage one reader for a fixed disc TOC.

    Consecutive requests share a reader. Other requests replace it only
    after cleanup. The owner must close this manager when the disc changes
    or the playback session ends.
    """

    def __init__(
        self, device: str, track_sectors: Sequence[tuple[int, int]], *,
        on_failure: Callable[[SequentialCDReader, BaseException], None] | None = None,
    ) -> None:
        self.device = device
        self.track_sectors = tuple(track_sectors)
        self._numbers = tuple(number for number, _ in self.track_sectors)
        if not self._numbers or any(
            n < 1 or s < 1 for n, s in self.track_sectors
        ) or any(a >= b for a, b in zip(self._numbers, self._numbers[1:])):
            raise ValueError("Expected positive, strictly ordered CD tracks")
        self._lock = asyncio.Lock()
        self._reader: SequentialCDReader | None = None
        self._last_index: int | None = None
        self._closed = False
        self._on_failure = on_failure

    async def _release(self) -> None:
        """Release under the ownership lock; retain ownership if cancelled."""
        if self._reader is not None:
            await self._reader.close()
            self._reader = None
        self._last_index = None

    async def close(self) -> None:
        """Permanently close this disc session."""
        async with self._lock:
            self._closed = True
            await self._release()

    async def stream_track(
        self, track_number: int, seek_position: int = 0,
        *, before_start: Callable[[bool], Awaitable[None]] | None = None,
        on_prepared: Callable[[], None] | None = None,
    ) -> AsyncGenerator[bytes]:
        """Stream a track, restarting for nonconsecutive requests or seeks.

        The optional hook runs under the manager lock after any replacement
        cleanup. It must not acquire upstream locks or reenter this manager.
        on_prepared signals scheduled consumer registration, not PCM readiness.
        It runs synchronously under the manager lock.
        """
        if seek_position < 0:
            raise ValueError("Seek position must not be negative")
        try:
            index = self._numbers.index(track_number)
        except ValueError as err:
            raise SequentialReaderError("Track is not on this disc") from err

        offset_sectors = seek_position * 75
        track_length = self.track_sectors[index][1]
        reader = None
        stream = None
        first = None
        try:
            async with self._lock:
                if self._closed:
                    raise SequentialReaderError("Reader manager is closed")
                new_reader = bool(
                    self._reader is None
                    or self._last_index is None
                    or index != self._last_index + 1
                    or seek_position
                )
                if new_reader:
                    # Invalidate before awaiting so a cancelled replacement
                    # cannot accidentally reuse a reader that is closing.
                    self._last_index = None
                    await self._release()
                if before_start is not None:
                    await before_start(new_reader)
                if offset_sectors >= track_length:
                    if on_prepared is not None:
                        on_prepared()
                    return
                if new_reader:
                    if self._on_failure is None:
                        self._reader = SequentialCDReader(self.device, self.track_sectors)
                    else:
                        # Capture this particular reader, not the mutable current slot.
                        created_reader: SequentialCDReader

                        def report_failure(error: BaseException) -> None:
                            if not self._closed and self._reader is created_reader:
                                self._on_failure(created_reader, error)

                        created_reader = SequentialCDReader(
                            self.device, self.track_sectors, on_failure=report_failure,
                        )
                        self._reader = created_reader
                reader = self._reader
                self._last_index = index
                stream = (
                    reader.stream_track(track_number, offset_sectors=offset_sectors)
                    if offset_sectors else reader.stream_track(track_number)
                )
                # Schedule registration in request order, without holding the
                # lock while waiting for audio (which may need another consumer).
                first = asyncio.create_task(anext(stream))
                await asyncio.sleep(0)
                if on_prepared is not None:
                    # The sequential reader registers before its first await.
                    # Surface immediate registration failures before signalling.
                    if first.done() and not first.cancelled():
                        error = first.exception()
                        if error is not None and not isinstance(error, StopAsyncIteration):
                            raise error
                    if first.cancelled():
                        raise asyncio.CancelledError
                    on_prepared()

            async with aclosing(stream):
                try:
                    chunk = await first
                except StopAsyncIteration:
                    return
                while True:
                    if chunk:
                        yield chunk
                    try:
                        chunk = await anext(stream)
                    except StopAsyncIteration:
                        break
        except SequentialReaderError:
            async with self._lock:
                if reader is not None and self._reader is reader:
                    self._last_index = None
                    await self._release()
            raise
        finally:
            if first is not None:
                if not first.done():
                    first.cancel()
                await asyncio.gather(first, return_exceptions=True)
            if stream is not None:
                await stream.aclose()
