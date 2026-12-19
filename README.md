# pydynamolock

Distributed locks on Amazon DynamoDB for Python, **compatible with AWS's Java
[DynamoDB Lock Client](https://github.com/awslabs/amazon-dynamodb-lock-client)**.

Python and Java services can lock the same items in the same table. pydynamolock
writes the same attributes (`key`, `ownerName`, `leaseDuration`,
`recordVersionNumber`, `data`, `isReleased`) and follows the same lease and
heartbeat rules, so a lock taken by one side blocks the other, and either side
takes over a lock whose owner crashed. The test suite checks this by running the
real Java client next to this one.

It is a port of version 1.3.0 of the Java client, with all of its options.
It is not an official AWS library and is not affiliated with Amazon.

## Install

```bash
pip install pydynamolock
```

It needs Python 3.9+ and boto3.

## Quick start

```python
import boto3
from pydynamolock import DynamoDBLockClient

ddb = boto3.client("dynamodb")
DynamoDBLockClient.create_lock_table(ddb, "locks")   # once; on-demand billing

with DynamoDBLockClient(ddb, "locks", lease_duration=20, heartbeat_period=5) as locks:
    with locks.acquire_lock("invoice-42", data=b"worker-7") as lock:
        ...  # only one process in the world runs this at a time
```

`acquire_lock` waits while someone else holds the lock. A background thread
sends a heartbeat every `heartbeat_period` seconds, so you keep the lock for as
long as your process is alive. If it dies, the lock is free once its lease
(`lease_duration`) has passed without a heartbeat.

## How it works

Each lock is one item, keyed by the partition key (and sort key if your table
has one). Acquiring writes the item with a new random `recordVersionNumber`,
using a condition so that only one writer wins. A waiting client reads the
item, and if its `recordVersionNumber` has not changed for a full lease, the
owner has stopped sending heartbeats and the lock can be taken. Every heartbeat
writes a new version number, again conditionally, so a client that lost its
lock finds out the next time it tries.

This is the Java client's protocol, field for field. `leaseDuration` is stored
in milliseconds, as Java does.

## Common tasks

```python
# Don't wait: get None at once if someone else holds it
lock = locks.try_acquire_lock("job", skip_blocking_wait=True)

# Wait for it: one lease (to see whether the owner is still alive) plus 30 seconds
lock = locks.acquire_lock("job", additional_time_to_wait_for_lock=30, refresh_period=1)

# Who holds it, and what data did they leave?
current = locks.get_lock("job")
print(current.owner_name, current.data, current.is_released)

# Keep the item (and its data) on release instead of deleting it
lock = locks.acquire_lock("job", delete_lock_on_release=False)
locks.release_lock(lock, data=b"last run finished at 03:00")

# Tables with a sort key
locks = DynamoDBLockClient(ddb, "locks", partition_key_name="key", sort_key_name="sortKey")
lock = locks.acquire_lock("tenant-1", sort_key="report")

# Run something if the heartbeats stop getting through
lock = locks.acquire_lock(
    "job",
    safe_time_without_heartbeat=15,
    session_monitor_callback=lambda: print("lock may be lost, stop writing"),
)
if lock.am_i_about_to_expire():
    ...
```

Without the background thread (`create_heartbeat_background_thread=False`) you
call `locks.send_heartbeat(lock)` yourself. `send_heartbeat` can also change the
lock's data or extend its lease for one call.

## Options

| Java option | pydynamolock |
| --- | --- |
| `withPartitionKeyName`, `withSortKeyName` | `partition_key_name`, `sort_key_name` |
| `withOwnerName` | `owner_name` |
| `withLeaseDuration`, `withHeartbeatPeriod` (with time unit) | `lease_duration`, `heartbeat_period` (seconds) |
| `withCreateHeartbeatBackgroundThread` | `create_heartbeat_background_thread` |
| `withHoldLockOnServiceUnavailable` | `hold_lock_on_service_unavailable` |
| `AcquireLockOptions` builder | keyword arguments of `acquire_lock` |
| `ReleaseLockOptions` | keyword arguments of `release_lock` |
| `SendHeartbeatOptions` | keyword arguments of `send_heartbeat` |
| `getLock`, `getAllLocksFromDynamoDB`, `getLocksByPartitionKey` | `get_lock`, `get_all_locks_from_dynamodb`, `get_locks_by_partition_key` |
| `LockNotGrantedException`, `LockCurrentlyUnavailableException` | `LockNotGrantedError`, `LockCurrentlyUnavailableError` |

`acquire_lock` accepts `data`, `replace_data`, `delete_lock_on_release`,
`acquire_only_if_lock_already_exists`, `refresh_period`,
`additional_time_to_wait_for_lock`, `additional_attributes`,
`update_existing_lock_record`, `acquire_released_locks_consistently`,
`skip_blocking_wait`, `reentrant`, `safe_time_without_heartbeat` and
`session_monitor_callback`, with the same meaning as in Java.

## Things to know

- A lock is a lease, not a guarantee. If your process pauses for longer than the
  lease (a long GC pause, a frozen VM), another process can take the lock. Keep
  `heartbeat_period` well under `lease_duration`, and use a session monitor or
  fencing (for example the record version number) where double work would hurt.
- Clocks are not compared across machines. Each client measures time since it
  last saw the item change, like the Java client.
- Use the same `lease_duration` on every client that shares a table.

## Development

```bash
pip install -e ".[dev]"
pytest              # uses moto; no AWS account needed
ruff check . && ruff format --check . && mypy
```

The Java compatibility tests in `tests/test_java_interop.py` run when Java 11+
and Maven are installed; they are skipped otherwise. Set
`PYDYNAMOLOCK_REQUIRE_JAVA=1` to make them required, as CI does.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
Copyright 2026 Abdul Moueed Alvi. Port of the DynamoDB Lock Client,
Copyright 2013 - 2017 Amazon.com, Inc. or its affiliates.
