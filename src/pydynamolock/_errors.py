"""Exceptions raised by the lock client."""

from __future__ import annotations

__all__ = [
    "LockClientError",
    "LockNotGrantedError",
    "LockCurrentlyUnavailableError",
    "LockTableDoesNotExistError",
    "SessionMonitorNotSetError",
]


class LockClientError(Exception):
    """Base class for the errors of this package."""


class LockNotGrantedError(LockClientError):
    """The lock could not be acquired (or kept) in time."""


class LockCurrentlyUnavailableError(LockNotGrantedError):
    """The lock is held by someone else and ``skip_blocking_wait`` was set."""


class LockTableDoesNotExistError(LockClientError):
    """The lock table does not exist or is not active."""


class SessionMonitorNotSetError(LockClientError):
    """A session monitor was used on a lock that was acquired without one."""
