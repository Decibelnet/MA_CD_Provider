"""Coordinate metadata and extraction access to one optical drive."""
from __future__ import annotations

import asyncio


class DriveAccessCoordinator:
    """Event-loop-local ownership gate; callers release after physical cleanup.

    Metadata waits for other metadata queries, but skips reserved and extraction ownership.
    Extraction waits for ownership to become available. Each acquisition uses
    a unique token, preventing stale releases from affecting a newer owner.
    """

    def __init__(self) -> None:
        self._owner: object | None = None
        self._reading = False
        self._reserved = False
        self._reservation_query = False
        self._changed = asyncio.Event()

    async def acquire_query(self) -> object | None:
        """Acquire query ownership, or return None while reserved or extracting."""
        while self._owner is not None:
            if self._reading or self._reserved:
                return None
            await self._changed.wait()
        return self._claim(reading=False)

    async def acquire_reader(self) -> object:
        """Wait for exclusive extraction ownership."""
        while self._owner is not None:
            await self._changed.wait()
        return self._claim(reading=True)

    async def acquire_reservation(self) -> object:
        """Wait for exclusive ownership spanning validation and extraction."""
        while self._owner is not None:
            await self._changed.wait()
        token = self._claim(reading=False)
        self._reserved = True
        return token

    def promote_reservation(self, token: object) -> None:
        """Convert a reservation to extraction without releasing ownership."""
        self.validate_reservation(token)
        if self._reservation_query:
            raise RuntimeError("Reservation query still owns the drive")
        self._reserved = False
        self._reading = True

    def reserve_reader(self, token: object) -> None:
        """Return extraction ownership to reservation after reader cleanup.

        The caller must first stop and await the extraction subprocess.
        This transition does not release ownership or wake waiting callers.
        """
        if self._owner is not token or not self._reading:
            raise RuntimeError("Invalid drive extraction token")
        self._reading = False
        self._reserved = True

    def validate_reservation(self, token: object) -> None:
        """Reject tokens that do not identify the current reservation."""
        if self._owner is not token or not self._reserved:
            raise RuntimeError("Invalid drive reservation token")

    def begin_reservation_query(self, token: object) -> None:
        self.validate_reservation(token)
        if self._reservation_query:
            raise RuntimeError("Reservation query already running")
        self._reservation_query = True

    def finish_reservation_query(self, token: object) -> None:
        self.validate_reservation(token)
        if not self._reservation_query:
            raise RuntimeError("No reservation query running")
        self._reservation_query = False

    def _claim(self, *, reading: bool) -> object:
        # No suspension between checking availability and assigning ownership.
        token = object()
        self._owner = token
        self._reading = reading
        self._reserved = False
        self._changed = asyncio.Event()
        return token

    def release(self, token: object) -> None:
        """Release only the matching acquisition, after subprocess cleanup."""
        if self._owner is None or self._owner is not token:
            raise RuntimeError("Invalid drive ownership token")
        if self._reservation_query:
            raise RuntimeError("Reservation query still owns the drive")
        self._owner = None
        self._reading = False
        self._reserved = False
        self._changed.set()
