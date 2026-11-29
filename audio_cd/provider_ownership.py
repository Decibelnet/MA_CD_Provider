"""Process-local drive ownership across provider lifetimes.

Operations are synchronous and intended for the same event loop.
Ownership is keyed by device path and persists until explicitly released.
"""

from .drive import DriveError


class ProviderDriveGuard:
    """Prevent overlapping provider lifetimes from owning a device."""

    def __init__(self) -> None:
        self._owners: dict[str, object] = {}

    def acquire(self, device: str) -> object:
        """Acquire exclusive ownership and return a unique lifetime token."""
        if device in self._owners:
            raise DriveError(
                f"CD drive {device} is already owned by another provider lifetime"
            )
        token = object()
        self._owners[device] = token
        return token

    def release(self, device: str, token: object) -> None:
        """Release ownership only with the current token after confirmed cleanup."""
        if device not in self._owners or self._owners[device] is not token:
            raise DriveError(f"Invalid ownership token for CD drive {device}")
        del self._owners[device]


PROVIDER_DRIVE_GUARD = ProviderDriveGuard()
