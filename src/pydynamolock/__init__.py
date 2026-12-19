"""Distributed locks on DynamoDB, compatible with AWS's Java DynamoDB lock client.

Python and Java services can lock the same items in the same table: the
attribute names, lease and heartbeat protocol are the Java client's.
"""

from __future__ import annotations

from ._client import DynamoDBLockClient
from ._errors import (
    LockClientError,
    LockCurrentlyUnavailableError,
    LockNotGrantedError,
    LockTableDoesNotExistError,
    SessionMonitorNotSetError,
)
from ._item import LockItem

__all__ = [
    "DynamoDBLockClient",
    "LockClientError",
    "LockCurrentlyUnavailableError",
    "LockItem",
    "LockNotGrantedError",
    "LockTableDoesNotExistError",
    "SessionMonitorNotSetError",
]

__version__ = "0.1.0"
