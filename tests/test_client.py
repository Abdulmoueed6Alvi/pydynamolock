"""Behaviour of the lock client against moto's DynamoDB mock."""

from __future__ import annotations

import threading
import time
from typing import Any, Iterator, List

import pytest
from botocore.exceptions import ClientError
from botocore.stub import Stubber

from pydynamolock import (
    DynamoDBLockClient,
    LockCurrentlyUnavailableError,
    LockItem,
    LockNotGrantedError,
    LockTableDoesNotExistError,
    SessionMonitorNotSetError,
)

TABLE = "locks"


@pytest.fixture
def table(ddb: Any) -> Any:
    DynamoDBLockClient.create_lock_table(ddb, TABLE, wait=True)
    return ddb


@pytest.fixture
def clients(table: Any) -> Iterator[List[DynamoDBLockClient]]:
    made: List[DynamoDBLockClient] = []

    def make(owner: str, **kw: Any) -> DynamoDBLockClient:
        kw.setdefault("lease_duration", 1.0)
        kw.setdefault("heartbeat_period", 0.2)
        c = DynamoDBLockClient(table, TABLE, owner_name=owner, **kw)
        made.append(c)
        return c

    yield make  # type: ignore[misc]
    for c in made:
        c.close()


def item(ddb: Any, key: str) -> Any:
    return ddb.get_item(TableName=TABLE, Key={"key": {"S": key}}).get("Item")


def test_table_helpers(ddb: Any) -> None:
    client = DynamoDBLockClient(ddb, TABLE, create_heartbeat_background_thread=False)
    assert not client.lock_table_exists()
    with pytest.raises(LockTableDoesNotExistError):
        client.assert_lock_table_exists()
    DynamoDBLockClient.create_lock_table(ddb, TABLE, read_capacity=1, write_capacity=1)
    assert client.lock_table_exists()
    client.assert_lock_table_exists()
    desc = ddb.describe_table(TableName=TABLE)["Table"]
    assert desc["KeySchema"] == [{"AttributeName": "key", "KeyType": "HASH"}]
    with pytest.raises(ValueError):
        DynamoDBLockClient.create_lock_table(ddb, "x", read_capacity=1)


def test_item_layout_matches_the_java_client(clients: Any, table: Any) -> None:
    a = clients("owner-a")
    lock = a.acquire_lock("job", data=b"\x00\x01", additional_attributes={"extra": {"N": "7"}})
    stored = item(table, "job")
    assert stored == {
        "key": {"S": "job"},
        "ownerName": {"S": "owner-a"},
        "leaseDuration": {"S": "1000"},
        "recordVersionNumber": {"S": lock.record_version_number},
        "data": {"B": b"\x00\x01"},
        "extra": {"N": "7"},
    }


def test_acquire_release_and_reacquire(clients: Any, table: Any) -> None:
    a, b = clients("a"), clients("b")
    lock = a.acquire_lock("job")
    assert a.has_lock("job") and not b.has_lock("job")
    assert b.try_acquire_lock("job", additional_time_to_wait_for_lock=0.1, refresh_period=0.05) is None
    assert a.release_lock(lock)
    assert lock.is_released() and lock.is_expired()
    assert item(table, "job") is None  # deleted on release by default
    assert b.acquire_lock("job").owner_name == "b"


def test_lock_is_kept_by_heartbeats(clients: Any) -> None:
    a = clients("a", lease_duration=0.6, heartbeat_period=0.1)
    b = clients("b", lease_duration=0.6, heartbeat_period=0.1)
    a.acquire_lock("job")
    start = time.monotonic()
    with pytest.raises(LockNotGrantedError):
        b.acquire_lock("job", additional_time_to_wait_for_lock=0.6, refresh_period=0.05)
    # b waited a lease period plus the extra time, and a kept heartbeating throughout.
    assert time.monotonic() - start >= 1.1
    assert a.has_lock("job")


def test_expired_lock_is_taken_over(clients: Any) -> None:
    crashed = clients("crashed", lease_duration=0.4, heartbeat_period=0.1, create_heartbeat_background_thread=False)
    b = clients("b")
    old = crashed.acquire_lock("job")
    start = time.monotonic()
    lock = b.acquire_lock("job", refresh_period=0.05)
    assert lock.owner_name == "b"
    assert time.monotonic() - start >= 0.4
    # The crashed owner can no longer heartbeat or release it.
    with pytest.raises(LockNotGrantedError):
        crashed.send_heartbeat(old)
    assert not crashed.release_lock(old)
    assert b.has_lock("job")


def test_release_by_someone_else_is_refused(clients: Any) -> None:
    a, b = clients("a"), clients("b")
    lock = a.acquire_lock("job")
    assert not b.release_lock(lock)
    assert a.has_lock("job")


def test_released_lock_keeps_data(clients: Any, table: Any) -> None:
    a, b = clients("a"), clients("b")
    lock = a.acquire_lock("job", data=b"v1", delete_lock_on_release=False)
    assert a.release_lock(lock, data=b"v2")
    assert item(table, "job")["isReleased"] == {"S": "1"}
    assert a.get_lock("job") is None  # released locks read as free
    lock_b = b.acquire_lock("job", replace_data=False, delete_lock_on_release=False)
    assert lock_b.data == b"v2"
    assert "isReleased" not in item(table, "job")


def test_acquire_released_locks_consistently(clients: Any, table: Any) -> None:
    a, b = clients("a"), clients("b")
    a.release_lock(a.acquire_lock("job", delete_lock_on_release=False))
    lock = b.acquire_lock("job", acquire_released_locks_consistently=True)
    assert lock.owner_name == "b"


def test_update_existing_lock_record_keeps_other_attributes(clients: Any, table: Any) -> None:
    a, b = clients("a"), clients("b")
    a.release_lock(a.acquire_lock("job", delete_lock_on_release=False))
    table.update_item(
        TableName=TABLE,
        Key={"key": {"S": "job"}},
        UpdateExpression="SET mine = :m",
        ExpressionAttributeValues={":m": {"S": "keep me"}},
    )
    b.acquire_lock("job", update_existing_lock_record=True)
    stored = item(table, "job")
    assert stored["mine"] == {"S": "keep me"} and stored["ownerName"] == {"S": "b"} and "isReleased" not in stored
    # a brand new lock through UpdateItem
    b.acquire_lock("new", update_existing_lock_record=True)
    assert item(table, "new")["ownerName"] == {"S": "b"}


def test_acquire_only_if_lock_already_exists(clients: Any) -> None:
    a = clients("a")
    with pytest.raises(LockNotGrantedError):
        a.acquire_lock("missing", acquire_only_if_lock_already_exists=True, additional_time_to_wait_for_lock=0)


def test_skip_blocking_wait(clients: Any) -> None:
    a = clients("a", lease_duration=0.4, heartbeat_period=0.1, create_heartbeat_background_thread=False)
    b = clients("b")
    a.acquire_lock("job")
    with pytest.raises(LockCurrentlyUnavailableError):
        b.acquire_lock("job", skip_blocking_wait=True)
    time.sleep(0.5)
    # b saw the same version a lease ago, so it knows the lock expired.
    assert b.acquire_lock("job", skip_blocking_wait=True).owner_name == "b"


def test_reentrant(clients: Any) -> None:
    a = clients("a")
    lock = a.acquire_lock("job")
    assert a.acquire_lock("job", reentrant=True) is lock
    with pytest.raises(LockNotGrantedError):
        a.acquire_lock("job", additional_time_to_wait_for_lock=0, refresh_period=0.05)


def test_send_heartbeat_with_data_and_lease(clients: Any, table: Any) -> None:
    a = clients("a", create_heartbeat_background_thread=False)
    lock = a.acquire_lock("job", data=b"x")
    rvn = lock.record_version_number
    a.send_heartbeat(lock, data=b"y", lease_duration_to_ensure=5)
    assert lock.record_version_number != rvn and lock.data == b"y" and lock.lease_duration == 5
    assert item(table, "job")["leaseDuration"] == {"S": "5000"}
    a.send_heartbeat(lock, delete_data=True)
    assert lock.data is None and "data" not in item(table, "job")
    with pytest.raises(ValueError):
        a.send_heartbeat(lock, data=b"z", delete_data=True)
    lock.ensure(0.1)  # plenty of lease left: no heartbeat
    a.release_lock(lock)
    with pytest.raises(LockNotGrantedError):
        a.send_heartbeat(lock)
    with pytest.raises(LockNotGrantedError):
        lock.ensure(1)


def test_hold_lock_on_service_unavailable(clients: Any) -> None:
    a = clients("a", create_heartbeat_background_thread=False, hold_lock_on_service_unavailable=True)
    lock = a.acquire_lock("job")
    before = lock.lookup_time_ms
    with Stubber(a.dynamodb) as stub:
        stub.add_client_error("update_item", service_error_code="ServiceUnavailable", http_status_code=503)
        time.sleep(0.01)
        a.send_heartbeat(lock)
    assert lock.lookup_time_ms >= before and a.has_lock("job")
    b = clients("b", create_heartbeat_background_thread=False)
    lock_b = b.acquire_lock("other")
    with Stubber(b.dynamodb) as stub:
        stub.add_client_error("update_item", service_error_code="ServiceUnavailable", http_status_code=503)
        with pytest.raises(ClientError):
            b.send_heartbeat(lock_b)


def test_sort_key_tables(ddb: Any) -> None:
    DynamoDBLockClient.create_lock_table(ddb, "sk", partition_key_name="pk", sort_key_name="sk")
    a = DynamoDBLockClient(
        ddb, "sk", partition_key_name="pk", sort_key_name="sk", owner_name="a", lease_duration=1, heartbeat_period=0.2
    )
    b = DynamoDBLockClient(
        ddb, "sk", partition_key_name="pk", sort_key_name="sk", owner_name="b", lease_duration=1, heartbeat_period=0.2
    )
    try:
        l1 = a.acquire_lock("tenant", sort_key="r1")
        a.acquire_lock("tenant", sort_key="r2", data=b"d")
        assert b.try_acquire_lock("tenant", sort_key="r1", additional_time_to_wait_for_lock=0) is None
        assert b.acquire_lock("tenant", sort_key="r3").owner_name == "b"
        locks = {lk.sort_key: lk.owner_name for lk in a.get_locks_by_partition_key("tenant")}
        assert locks == {"r1": "a", "r2": "a", "r3": "b"}
        assert a.release_lock(l1)
        assert b.acquire_lock("tenant", sort_key="r1").owner_name == "b"
        with pytest.raises(ValueError):
            a.acquire_lock("tenant")
    finally:
        a.close()
        b.close()


def test_get_all_locks_pages_through_the_table(clients: Any, table: Any) -> None:
    a = clients("a", create_heartbeat_background_thread=False, lease_duration=60)
    for i in range(30):
        a.acquire_lock(f"k{i}", data=b"x" * 50_000)  # big items force several scan pages
    found = sorted(lk.partition_key for lk in a.get_all_locks_from_dynamodb())
    assert found == sorted(f"k{i}" for i in range(30))


def test_session_monitor(clients: Any) -> None:
    fired = threading.Event()
    a = clients("a", lease_duration=1.0, heartbeat_period=0.1, create_heartbeat_background_thread=False)
    lock = a.acquire_lock("job", safe_time_without_heartbeat=0.3, session_monitor_callback=fired.set)
    assert not lock.am_i_about_to_expire()
    assert fired.wait(2)
    assert lock.am_i_about_to_expire()
    with pytest.raises(ValueError):
        a.acquire_lock("x", safe_time_without_heartbeat=0.05, session_monitor_callback=fired.set)
    with pytest.raises(ValueError):
        a.acquire_lock("x", safe_time_without_heartbeat=2, session_monitor_callback=fired.set)
    plain = a.acquire_lock("plain")
    with pytest.raises(SessionMonitorNotSetError):
        plain.am_i_about_to_expire()


def test_session_monitor_stops_on_release(clients: Any) -> None:
    fired = threading.Event()
    a = clients("a", lease_duration=1.0, heartbeat_period=0.1, create_heartbeat_background_thread=False)
    lock = a.acquire_lock("job", safe_time_without_heartbeat=0.3, session_monitor_callback=fired.set)
    a.release_lock(lock)
    assert not fired.wait(0.5)


def test_context_managers(table: Any) -> None:
    with DynamoDBLockClient(table, TABLE, owner_name="a", lease_duration=1, heartbeat_period=0.2) as client:
        with client.acquire_lock("job") as lock:
            assert isinstance(lock, LockItem) and client.has_lock("job")
        assert lock.is_released() and item(table, "job") is None
        client.acquire_lock("left-open")
    assert item(table, "left-open") is None  # close() released it


def test_invalid_arguments(table: Any) -> None:
    with pytest.raises(ValueError):
        DynamoDBLockClient(table, TABLE, lease_duration=1, heartbeat_period=0.6)
    client = DynamoDBLockClient(table, TABLE, create_heartbeat_background_thread=False)
    with pytest.raises(ValueError):
        client.acquire_lock("job", additional_attributes={"ownerName": {"S": "me"}})
    with pytest.raises(ValueError):
        client.acquire_lock("job", sort_key="x")
    assert client.owner_name  # default owner name: host name + UUID


def test_many_threads_one_winner(clients: Any) -> None:
    winners = []
    lock = threading.Lock()
    owners = [clients(f"c{i}") for i in range(8)]

    def race(c: DynamoDBLockClient) -> None:
        got = c.try_acquire_lock("race", additional_time_to_wait_for_lock=0, refresh_period=0.05)
        if got is not None:
            with lock:
                winners.append(c.owner_name)

    threads = [threading.Thread(target=race, args=(c,)) for c in owners]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(winners) == 1
