"""LockItem: a lock as seen by this client."""

from __future__ import annotations

import threading
import time
from typing import TYPE_CHECKING, Any, Callable, Dict, Optional

from ._errors import LockNotGrantedError, SessionMonitorNotSetError

if TYPE_CHECKING:  # pragma: no cover
    from ._client import DynamoDBLockClient

__all__ = ["LockItem", "millisecond_time"]

AttributeValue = Dict[str, Any]


def millisecond_time() -> int:
    """A monotonic clock in milliseconds, like the Java client's ``System.nanoTime() / 1000000``."""
    return time.monotonic_ns() // 1_000_000


def unique_identifier(partition_key: str, sort_key: Optional[str]) -> str:
    sk = f"{len(sort_key)}:{sort_key}" if sort_key is not None else "null"
    return f"pk:{len(partition_key)}:{partition_key}|sk:{sk}"


class _SessionMonitor:
    __slots__ = ("safe_time_ms", "callback")

    def __init__(self, safe_time_ms: int, callback: Optional[Callable[[], Any]]) -> None:
        self.safe_time_ms = safe_time_ms
        self.callback = callback

    def ms_until_danger_zone(self, last_update_ms: int) -> int:
        return last_update_ms + self.safe_time_ms - millisecond_time()

    def run_callback(self) -> None:
        if self.callback is not None:
            threading.Thread(target=self.callback, daemon=True, name="dynamodb-lock-session-callback").start()


class LockItem:
    """A lock: the record this client read from or wrote to the lock table.

    Use it as a context manager to release it when the block ends::

        with client.acquire_lock("orders") as lock:
            ...
    """

    def __init__(
        self,
        client: DynamoDBLockClient,
        partition_key: str,
        sort_key: Optional[str],
        data: Optional[bytes],
        delete_lock_on_release: bool,
        owner_name: str,
        lease_duration_ms: int,
        lookup_time_ms: int,
        record_version_number: str,
        is_released: bool,
        session_monitor: Optional[_SessionMonitor],
        additional_attributes: Dict[str, AttributeValue],
    ) -> None:
        self._client = client
        self.partition_key = partition_key
        self.sort_key = sort_key
        self._data = data
        self.delete_lock_on_release = delete_lock_on_release
        self.owner_name = owner_name
        self._lease_duration_ms = lease_duration_ms
        self._lookup_time_ms = lookup_time_ms
        self._record_version_number = record_version_number
        self._is_released = is_released
        self._session_monitor = session_monitor
        self.additional_attributes = dict(additional_attributes)
        self._mutex = threading.RLock()

    # -- properties ------------------------------------------------------------

    @property
    def data(self) -> Optional[bytes]:
        """The binary data stored with the lock, or ``None``."""
        return self._data

    @property
    def lease_duration(self) -> float:
        """The lease duration in seconds."""
        return self._lease_duration_ms / 1000

    @property
    def lease_duration_ms(self) -> int:
        """The lease duration in milliseconds, as stored in the table."""
        return self._lease_duration_ms

    @property
    def lookup_time_ms(self) -> int:
        """When the lock was last read or refreshed, on this process's monotonic clock (ms)."""
        return self._lookup_time_ms

    @property
    def record_version_number(self) -> str:
        """The version that changes every time the lock is acquired or heartbeated."""
        return self._record_version_number

    @property
    def unique_identifier(self) -> str:
        return unique_identifier(self.partition_key, self.sort_key)

    # -- state ---------------------------------------------------------------

    def is_released(self) -> bool:
        """``True`` if the lock was released (or marked released in the table when it was read)."""
        return self._is_released

    def is_expired(self) -> bool:
        """``True`` if the lease ran out since the last heartbeat (or the lock was released)."""
        if self._is_released:
            return True
        return millisecond_time() - self._lookup_time_ms > self._lease_duration_ms

    def ensure(self, lease_duration: float) -> None:
        """Make sure the lock stays held for at least ``lease_duration`` more seconds, heartbeating if needed."""
        if self._is_released:
            raise LockNotGrantedError("Lock is released")
        needed_ms = int(lease_duration * 1000)
        if self._lease_duration_ms - (millisecond_time() - self._lookup_time_ms) <= needed_ms:
            self._client.send_heartbeat(self, lease_duration_to_ensure=lease_duration)

    def am_i_about_to_expire(self) -> bool:
        """``True`` once the session monitor's safe time without a heartbeat has passed."""
        return self.ms_until_danger_zone() <= 0

    def ms_until_danger_zone(self) -> int:
        if self._session_monitor is None:
            raise SessionMonitorNotSetError("SessionMonitor is not set")
        if self._is_released:
            raise RuntimeError("Lock is already released")
        return self._session_monitor.ms_until_danger_zone(self._lookup_time_ms)

    def release(self, **options: Any) -> bool:
        """Release the lock (see :meth:`DynamoDBLockClient.release_lock`)."""
        return self._client.release_lock(self, **options)

    close = release

    def __enter__(self) -> LockItem:
        return self

    def __exit__(self, *exc: object) -> None:
        self._client.release_lock(self)

    # -- updates from the client ---------------------------------------------------

    def _update_record_version_number(self, rvn: str, lookup_time_ms: int, lease_duration_ms: int) -> None:
        self._record_version_number = rvn
        self._lookup_time_ms = lookup_time_ms
        self._lease_duration_ms = lease_duration_ms

    def _update_lookup_time(self, lookup_time_ms: int) -> None:
        self._lookup_time_ms = lookup_time_ms

    def _update_data(self, data: Optional[bytes]) -> None:
        self._data = data

    def _mark_released(self) -> None:
        self._is_released = True

    def __repr__(self) -> str:
        return (
            f"LockItem(partition_key={self.partition_key!r}, sort_key={self.sort_key!r},"
            f" owner_name={self.owner_name!r},"
            f" lease_duration_ms={self._lease_duration_ms}, record_version_number={self._record_version_number!r},"
            f" released={self._is_released})"
        )
