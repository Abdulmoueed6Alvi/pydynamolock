"""DynamoDBLockClient: distributed locks on DynamoDB, compatible with AWS's Java lock client."""

from __future__ import annotations

import itertools
import logging
import socket
import threading
import time
import uuid
from typing import Any, Callable, Dict, Iterator, Mapping, Optional, Tuple

from botocore.exceptions import BotoCoreError, ClientError

from ._errors import LockCurrentlyUnavailableError, LockNotGrantedError, LockTableDoesNotExistError
from ._item import AttributeValue, LockItem, _SessionMonitor, millisecond_time, unique_identifier

__all__ = ["DynamoDBLockClient"]

logger = logging.getLogger("pydynamolock")

# Attribute names, the same as the Java client's, so both can share a table.
DATA = "data"
OWNER_NAME = "ownerName"
LEASE_DURATION = "leaseDuration"
RECORD_VERSION_NUMBER = "recordVersionNumber"
IS_RELEASED = "isReleased"
IS_RELEASED_VALUE: AttributeValue = {"S": "1"}

_PK, _SK, _RVN, _ON, _LD, _D, _IR = "#pk", "#sk", "#rvn", "#on", "#ld", "#d", "#ir"

ACQUIRE_NEW_PK = f"attribute_not_exists({_PK})"
ACQUIRE_NEW_PK_SK = f"attribute_not_exists({_PK}) AND attribute_not_exists({_SK})"
PK_EXISTS_AND_IS_RELEASED = f"attribute_exists({_PK}) AND {_IR} = :ir"
PK_SK_EXISTS_AND_IS_RELEASED = f"attribute_exists({_PK}) AND attribute_exists({_SK}) AND {_IR} = :ir"
PK_SK_EXISTS_RVN_SAME_AND_IS_RELEASED = (
    f"attribute_exists({_PK}) AND attribute_exists({_SK}) AND {_RVN} = :rvn AND {_IR} = :ir"
)
PK_SK_EXISTS_RVN_SAME = f"attribute_exists({_PK}) AND attribute_exists({_SK}) AND {_RVN} = :rvn"
PK_SK_EXISTS_OWNER_SAME_RVN_SAME = f"{PK_SK_EXISTS_RVN_SAME} AND {_ON} = :on "
PK_EXISTS_RVN_SAME_AND_IS_RELEASED = f"(attribute_exists({_PK}) AND {_RVN} = :rvn AND {_IR} = :ir)"
PK_EXISTS_RVN_SAME = f"attribute_exists({_PK}) AND {_RVN} = :rvn"
PK_EXISTS_OWNER_SAME_RVN_SAME = f"{PK_EXISTS_RVN_SAME} AND {_ON} = :on"
UPDATE_IS_RELEASED = f"SET {_IR} = :ir"
UPDATE_IS_RELEASED_AND_DATA = f"{UPDATE_IS_RELEASED}, {_D} = :d"
UPDATE_LEASE_AND_RVN = f"SET {_LD} = :ld, {_RVN} = :newRvn"
UPDATE_LEASE_AND_RVN_REMOVE_DATA = f"{UPDATE_LEASE_AND_RVN} REMOVE {_D}"
UPDATE_LEASE_AND_RVN_AND_DATA = f"{UPDATE_LEASE_AND_RVN}, {_D} = :d"
REMOVE_IS_RELEASED = f" REMOVE {_IR} "

DEFAULT_BUFFER_MS = 1000
_client_ids = itertools.count(1)


def _error_code(error: BaseException) -> str:
    if isinstance(error, ClientError):
        return str(error.response.get("Error", {}).get("Code", ""))
    return ""


def _is_service_unavailable(error: BaseException) -> bool:
    if not isinstance(error, ClientError):
        return False
    status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return status == 503 or _error_code(error) == "ServiceUnavailable"


def _default_owner_name() -> str:
    try:
        return socket.gethostname() + str(uuid.uuid4())
    except OSError:  # pragma: no cover
        return str(uuid.uuid4())


def _ms(seconds: float) -> int:
    return int(round(seconds * 1000))


class _LockObservation:
    __slots__ = ("rvn", "lookup_time_ms", "lease_duration_ms")

    def __init__(self, item: LockItem) -> None:
        self.rvn = item.record_version_number
        self.lookup_time_ms = item.lookup_time_ms
        self.lease_duration_ms = item.lease_duration_ms

    def is_expired(self) -> bool:
        return millisecond_time() - self.lookup_time_ms > self.lease_duration_ms

    def is_older_than(self, now: int, age_ms: int) -> bool:
        return now - self.lookup_time_ms > age_ms


class DynamoDBLockClient:
    """Distributed locks stored in a DynamoDB table.

    The table layout, attribute names and locking protocol are those of AWS's
    Java lock client (``com.amazonaws:dynamodb-lock-client``), so Python and
    Java processes can lock the same items in the same table.

    Args:
        dynamodb_client: A boto3 DynamoDB client (``boto3.client("dynamodb")``).
        table_name: The lock table.
        partition_key_name: Name of the table's partition key. Default ``"key"``.
        sort_key_name: Name of the sort key, if the table has one.
        owner_name: Identifies this client in the table. Default: host name + random UUID.
        lease_duration: Seconds a lock stays held without a heartbeat. Default 20.
        heartbeat_period: Seconds between heartbeats of the background thread. Default 5.
        create_heartbeat_background_thread: Start a thread that heartbeats every
            held lock. Default ``True``. Without it, call :meth:`send_heartbeat`.
        hold_lock_on_service_unavailable: Keep locks when a heartbeat fails
            with HTTP 503 (DynamoDB unavailable). Default ``False``.
        max_lock_observation_cache_size: Locks of other owners remembered for
            ``skip_blocking_wait``. Default 10000.
    """

    def __init__(
        self,
        dynamodb_client: Any,
        table_name: str,
        *,
        partition_key_name: str = "key",
        sort_key_name: Optional[str] = None,
        owner_name: Optional[str] = None,
        lease_duration: float = 20.0,
        heartbeat_period: float = 5.0,
        create_heartbeat_background_thread: bool = True,
        hold_lock_on_service_unavailable: bool = False,
        max_lock_observation_cache_size: int = 10000,
    ) -> None:
        if dynamodb_client is None:
            raise ValueError("DynamoDB client object cannot be None")
        if not table_name:
            raise ValueError("Table name cannot be empty")
        self.dynamodb = dynamodb_client
        self.table_name = table_name
        self.partition_key_name = partition_key_name
        self.sort_key_name = sort_key_name
        self.owner_name = owner_name if owner_name is not None else _default_owner_name()
        self.lease_duration_ms = _ms(lease_duration)
        self.heartbeat_period_ms = _ms(heartbeat_period)
        self.hold_lock_on_service_unavailable = hold_lock_on_service_unavailable
        self.max_lock_observation_cache_size = max_lock_observation_cache_size
        self._locks: Dict[str, LockItem] = {}
        self._not_my_locks: Dict[str, _LockObservation] = {}
        self._session_monitors: Dict[str, Tuple[threading.Thread, threading.Event]] = {}
        self._state = threading.RLock()
        self._shutting_down = threading.Event()
        self._background: Optional[threading.Thread] = None
        if create_heartbeat_background_thread:
            if self.lease_duration_ms < 2 * self.heartbeat_period_ms:
                raise ValueError(
                    "Heartbeat period must be no more than half the length of the lease duration, or locks might"
                    " expire due to the heartbeat thread taking too long to update them (4+ times shorter is better)"
                )
            self._background = threading.Thread(
                target=self._run, name=f"dynamodb-lock-client-{next(_client_ids)}", daemon=True
            )
            self._background.start()

    def __repr__(self) -> str:
        return f"<DynamoDBLockClient table={self.table_name!r} owner={self.owner_name!r}>"

    # -- the table -------------------------------------------------------------

    def lock_table_exists(self) -> bool:
        """``True`` if the lock table exists and is ACTIVE or UPDATING."""
        try:
            result = self.dynamodb.describe_table(TableName=self.table_name)
        except ClientError as e:
            if _error_code(e) == "ResourceNotFoundException":
                return False
            raise
        return result["Table"]["TableStatus"] in ("ACTIVE", "UPDATING")

    def assert_lock_table_exists(self) -> None:
        """Raise :class:`LockTableDoesNotExistError` unless the lock table exists."""
        try:
            exists = self.lock_table_exists()
        except Exception as e:
            raise LockTableDoesNotExistError(f"Lock table {self.table_name} does not exist") from e
        if not exists:
            raise LockTableDoesNotExistError(f"Lock table {self.table_name} does not exist")

    @staticmethod
    def create_lock_table(
        dynamodb_client: Any,
        table_name: str,
        *,
        partition_key_name: str = "key",
        sort_key_name: Optional[str] = None,
        read_capacity: Optional[int] = None,
        write_capacity: Optional[int] = None,
        wait: bool = False,
    ) -> Dict[str, Any]:
        """Create a lock table with string keys.

        Uses on-demand billing unless ``read_capacity`` and ``write_capacity``
        are given. With ``wait=True``, returns once the table is active.
        """
        key_schema = [{"AttributeName": partition_key_name, "KeyType": "HASH"}]
        definitions = [{"AttributeName": partition_key_name, "AttributeType": "S"}]
        if sort_key_name is not None:
            key_schema.append({"AttributeName": sort_key_name, "KeyType": "RANGE"})
            definitions.append({"AttributeName": sort_key_name, "AttributeType": "S"})
        request: Dict[str, Any] = {
            "TableName": table_name,
            "KeySchema": key_schema,
            "AttributeDefinitions": definitions,
        }
        if read_capacity is not None or write_capacity is not None:
            if read_capacity is None or write_capacity is None:
                raise ValueError("give both read_capacity and write_capacity, or neither")
            request["ProvisionedThroughput"] = {
                "ReadCapacityUnits": read_capacity,
                "WriteCapacityUnits": write_capacity,
            }
        else:
            request["BillingMode"] = "PAY_PER_REQUEST"
        response: Dict[str, Any] = dynamodb_client.create_table(**request)
        if wait:
            dynamodb_client.get_waiter("table_exists").wait(TableName=table_name)
        return response

    # -- acquiring ---------------------------------------------------------------

    def acquire_lock(
        self,
        partition_key: str,
        *,
        sort_key: Optional[str] = None,
        data: Optional[bytes] = None,
        replace_data: bool = True,
        delete_lock_on_release: bool = True,
        acquire_only_if_lock_already_exists: bool = False,
        refresh_period: Optional[float] = None,
        additional_time_to_wait_for_lock: Optional[float] = None,
        additional_attributes: Optional[Mapping[str, AttributeValue]] = None,
        update_existing_lock_record: bool = False,
        acquire_released_locks_consistently: bool = False,
        skip_blocking_wait: bool = False,
        reentrant: bool = False,
        safe_time_without_heartbeat: Optional[float] = None,
        session_monitor_callback: Optional[Callable[[], Any]] = None,
    ) -> LockItem:
        """Acquire a lock, waiting for it if someone else holds it.

        If the lock is held, the client watches it: when its record version
        number has not changed for a whole lease duration, the owner is
        considered gone and the lock is taken over. The call gives up (raising
        :class:`LockNotGrantedError`) after that lease duration plus
        ``additional_time_to_wait_for_lock`` (default 1 second).

        Args:
            partition_key: The lock's name (partition key value).
            sort_key: Sort key value, required when the table has a sort key.
            data: Bytes to store with the lock.
            replace_data: Write ``data`` even if the lock already had data. Default ``True``.
            delete_lock_on_release: Delete the item on release instead of
                marking it released. Default ``True``.
            acquire_only_if_lock_already_exists: Fail if there is no item for this lock.
            refresh_period: Seconds between checks while waiting. Default 1.
            additional_time_to_wait_for_lock: Extra seconds to wait. Default 1.
            additional_attributes: Extra attributes to store, as DynamoDB
                attribute values (``{"S": "..."}``).
            update_existing_lock_record: Update the item instead of replacing
                it, keeping attributes this client does not know about.
            acquire_released_locks_consistently: Only take a released lock if
                its record version number has not changed since it was read.
            skip_blocking_wait: Raise :class:`LockCurrentlyUnavailableError` at
                once if someone holds the lock, instead of waiting for it to expire.
            reentrant: Return the lock this client already holds instead of failing.
            safe_time_without_heartbeat: With a callback, seconds after the
                last heartbeat when the lock is considered about to expire.
            session_monitor_callback: Called (in a new thread) when that time
                passes without a heartbeat.
        """
        if partition_key is None:
            raise ValueError("Cannot acquire lock when key is None")
        self._check_sort_key(sort_key)
        if reentrant and self.has_lock(partition_key, sort_key):
            held = self.get_lock(partition_key, sort_key)
            if held is not None and not held.is_expired():
                return held
        extra = dict(additional_attributes or {})
        reserved = {self.partition_key_name, OWNER_NAME, LEASE_DURATION, RECORD_VERSION_NUMBER, DATA}
        if self.sort_key_name is not None:
            reserved.add(self.sort_key_name)
        if reserved & set(extra):
            raise ValueError(
                "Additional attribute cannot be one of the following types: "
                f"{self.partition_key_name}, {OWNER_NAME}, {LEASE_DURATION}, {RECORD_VERSION_NUMBER}, {DATA}"
            )
        ms_to_wait = (
            DEFAULT_BUFFER_MS if additional_time_to_wait_for_lock is None else _ms(additional_time_to_wait_for_lock)
        )
        refresh_ms = DEFAULT_BUFFER_MS if refresh_period is None else _ms(refresh_period)
        monitor: Optional[_SessionMonitor] = None
        if safe_time_without_heartbeat is not None:
            safe_ms = _ms(safe_time_without_heartbeat)
            if safe_ms <= self.heartbeat_period_ms:
                raise ValueError("safe_time_without_heartbeat must be greater than the heartbeat period")
            if safe_ms >= self.lease_duration_ms:
                raise ValueError("safe_time_without_heartbeat must be less than the lock's lease duration")
            monitor = _SessionMonitor(safe_ms, session_monitor_callback)

        start = millisecond_time()
        trying: Optional[LockItem] = None
        slept_one_lease = False
        while True:
            try:
                try:
                    existing = self.get_lock_from_dynamodb(
                        partition_key, sort_key, delete_lock_on_release=delete_lock_on_release
                    )
                    if acquire_only_if_lock_already_exists and existing is None:
                        raise LockNotGrantedError("Lock does not exist.")
                    known_expired = False
                    if skip_blocking_wait and existing is not None and not existing.is_expired():
                        known_expired = self._observed_lock_is_expired(existing)
                        if not known_expired:
                            raise LockCurrentlyUnavailableError(
                                "The lock being requested is being held by another client."
                            )
                        trying = existing

                    new_data: Optional[bytes] = None
                    if replace_data:
                        new_data = data
                    elif existing is not None:
                        new_data = existing.data
                    if new_data is None:
                        new_data = data

                    item: Dict[str, AttributeValue] = dict(extra)
                    item[self.partition_key_name] = {"S": partition_key}
                    item[OWNER_NAME] = {"S": self.owner_name}
                    item[LEASE_DURATION] = {"S": str(self.lease_duration_ms)}
                    rvn = str(uuid.uuid4())
                    item[RECORD_VERSION_NUMBER] = {"S": rvn}
                    if self.sort_key_name is not None:
                        item[self.sort_key_name] = {"S": sort_key}
                    if new_data is not None:
                        item[DATA] = {"B": bytes(new_data)}

                    opts = _Acquire(
                        partition_key, sort_key, delete_lock_on_release, monitor, new_data, item, rvn, extra
                    )
                    if existing is None and not acquire_only_if_lock_already_exists:
                        return self._upsert_new_lock(opts, update_existing_lock_record)
                    if existing is not None and existing.is_released():
                        return self._upsert_released_lock(
                            opts, existing, update_existing_lock_record, acquire_released_locks_consistently
                        )
                    assert existing is not None
                    if trying is None:
                        # Someone holds the lock: watch it for a lease period.
                        trying = existing
                        if not slept_one_lease:
                            slept_one_lease = True
                            ms_to_wait += existing.lease_duration_ms
                    elif trying.record_version_number == existing.record_version_number:
                        if known_expired or trying.is_expired():
                            return self._upsert_expired_lock(opts, existing, update_existing_lock_record)
                    else:
                        # The owner heartbeated (or someone else took it): start over.
                        trying = existing
                except ClientError as e:
                    code = _error_code(e)
                    if code == "ConditionalCheckFailedException":
                        logger.debug("Someone else acquired the lock", exc_info=True)
                        if skip_blocking_wait:
                            raise LockCurrentlyUnavailableError(
                                "Could not acquire lock because someone else acquired it"
                            ) from e
                        raise LockNotGrantedError("Could not acquire lock because someone else acquired it") from e
                    if code == "ProvisionedThroughputExceededException":
                        raise LockNotGrantedError(
                            "Could not acquire lock because provisioned throughput for the table exceeded"
                        ) from e
                    raise
                except BotoCoreError:
                    # Network trouble talking to DynamoDB: keep trying until the time runs out.
                    logger.warning(
                        "Could not acquire lock because of a client side failure talking to DynamoDB", exc_info=True
                    )
            except LockCurrentlyUnavailableError:
                raise  # skip_blocking_wait: never wait
            except LockNotGrantedError:
                if millisecond_time() - start > ms_to_wait:
                    raise
            if millisecond_time() - start > ms_to_wait:
                raise LockNotGrantedError(
                    f"Didn't acquire lock after sleeping for {millisecond_time() - start} milliseconds"
                )
            time.sleep(refresh_ms / 1000)

    def try_acquire_lock(self, partition_key: str, **options: Any) -> Optional[LockItem]:
        """Like :meth:`acquire_lock`, but return ``None`` instead of raising when the lock is not granted."""
        try:
            return self.acquire_lock(partition_key, **options)
        except LockNotGrantedError:
            return None

    def has_lock(self, partition_key: str, sort_key: Optional[str] = None) -> bool:
        """``True`` if this client holds that lock and it has not expired."""
        with self._state:
            lock = self._locks.get(unique_identifier(partition_key, sort_key))
        return lock is not None and not lock.is_expired()

    def _observed_lock_is_expired(self, lock: LockItem) -> bool:
        with self._state:
            ident = lock.unique_identifier
            cached = self._not_my_locks.get(ident)
            if cached is not None and cached.rvn == lock.record_version_number:
                return cached.is_expired()
            if len(self._not_my_locks) >= self.max_lock_observation_cache_size:
                self._evict_not_my_locks()
            self._not_my_locks[ident] = _LockObservation(lock)
            return False

    def _evict_not_my_locks(self) -> None:
        now = millisecond_time()
        for key, obs in list(self._not_my_locks.items()):
            if obs.is_older_than(now, obs.lease_duration_ms * 2):
                del self._not_my_locks[key]
        remaining = len(self._not_my_locks) - self.max_lock_observation_cache_size + 1
        for key in list(self._not_my_locks)[: max(remaining, 0)]:
            del self._not_my_locks[key]

    def _keys(self, partition_key: str, sort_key: Optional[str]) -> Dict[str, AttributeValue]:
        key: Dict[str, AttributeValue] = {self.partition_key_name: {"S": partition_key}}
        if self.sort_key_name is not None and sort_key is not None:
            key[self.sort_key_name] = {"S": sort_key}
        return key

    @staticmethod
    def _update_expression(
        item: Dict[str, AttributeValue], names: Dict[str, str], values: Dict[str, AttributeValue]
    ) -> str:
        parts = []
        for i, (name, value) in enumerate(item.items()):
            names[f"#k{i}"] = name
            values[f":v{i}"] = value
            parts.append(f"#k{i}=:v{i}")
        return "SET " + ",".join(parts)

    def _without_keys(self, item: Dict[str, AttributeValue]) -> Dict[str, AttributeValue]:
        item = dict(item)
        item.pop(self.partition_key_name, None)
        if self.sort_key_name is not None:
            item.pop(self.sort_key_name, None)
        return item

    def _upsert_new_lock(self, o: _Acquire, update_existing: bool) -> LockItem:
        names = {_PK: self.partition_key_name}
        if self.sort_key_name is not None:
            condition = ACQUIRE_NEW_PK_SK
            names[_SK] = self.sort_key_name
        else:
            condition = ACQUIRE_NEW_PK
        if update_existing:
            values: Dict[str, AttributeValue] = {}
            expression = self._update_expression(self._without_keys(o.item), names, values)
            request = {
                "TableName": self.table_name,
                "Key": self._keys(o.partition_key, o.sort_key),
                "UpdateExpression": expression,
                "ExpressionAttributeNames": names,
                "ExpressionAttributeValues": values,
                "ConditionExpression": condition,
            }
            return self._write_and_monitor(o, "update_item", request)
        request = {
            "TableName": self.table_name,
            "Item": o.item,
            "ConditionExpression": condition,
            "ExpressionAttributeNames": names,
        }
        return self._write_and_monitor(o, "put_item", request)

    def _upsert_released_lock(
        self, o: _Acquire, existing: LockItem, update_existing: bool, consistent: bool
    ) -> LockItem:
        names: Dict[str, str] = {}
        values: Dict[str, AttributeValue] = {}
        if consistent:
            values[":rvn"] = {"S": existing.record_version_number}
            names[_RVN] = RECORD_VERSION_NUMBER
        names[_PK] = self.partition_key_name
        names[_IR] = IS_RELEASED
        if self.sort_key_name is not None:
            condition = PK_SK_EXISTS_RVN_SAME_AND_IS_RELEASED if consistent else PK_SK_EXISTS_AND_IS_RELEASED
            names[_SK] = self.sort_key_name
        else:
            condition = PK_EXISTS_RVN_SAME_AND_IS_RELEASED if consistent else PK_EXISTS_AND_IS_RELEASED
        values[":ir"] = IS_RELEASED_VALUE
        return self._replace_existing(o, existing, update_existing, condition, names, values)

    def _upsert_expired_lock(self, o: _Acquire, existing: LockItem, update_existing: bool) -> LockItem:
        values: Dict[str, AttributeValue] = {":rvn": {"S": existing.record_version_number}}
        names = {_PK: self.partition_key_name, _RVN: RECORD_VERSION_NUMBER}
        if self.sort_key_name is not None:
            condition = PK_SK_EXISTS_RVN_SAME
            names[_SK] = self.sort_key_name
        else:
            condition = PK_EXISTS_RVN_SAME
        if update_existing:
            names[_IR] = IS_RELEASED
        return self._replace_existing(o, existing, update_existing, condition, names, values)

    def _replace_existing(
        self,
        o: _Acquire,
        existing: LockItem,
        update_existing: bool,
        condition: str,
        names: Dict[str, str],
        values: Dict[str, AttributeValue],
    ) -> LockItem:
        if update_existing:
            names[_IR] = IS_RELEASED
            expression = self._update_expression(self._without_keys(o.item), names, values) + REMOVE_IS_RELEASED
            request = {
                "TableName": self.table_name,
                "Key": self._keys(existing.partition_key, existing.sort_key),
                "UpdateExpression": expression,
                "ExpressionAttributeNames": names,
                "ExpressionAttributeValues": values,
                "ConditionExpression": condition,
            }
            return self._write_and_monitor(o, "update_item", request)
        request = {
            "TableName": self.table_name,
            "Item": o.item,
            "ConditionExpression": condition,
            "ExpressionAttributeNames": names,
            "ExpressionAttributeValues": values,
        }
        return self._write_and_monitor(o, "put_item", request)

    def _write_and_monitor(self, o: _Acquire, operation: str, request: Dict[str, Any]) -> LockItem:
        last_updated = millisecond_time()
        getattr(self.dynamodb, operation)(**request)
        lock = LockItem(
            self,
            o.partition_key,
            o.sort_key,
            o.data,
            o.delete_lock_on_release,
            self.owner_name,
            self.lease_duration_ms,
            last_updated,
            o.rvn,
            False,
            o.monitor,
            o.additional_attributes,
        )
        with self._state:
            self._locks[lock.unique_identifier] = lock
            self._not_my_locks.pop(lock.unique_identifier, None)
        self._try_add_session_monitor(lock.unique_identifier, lock)
        return lock

    # -- releasing ------------------------------------------------------------------

    def release_lock(
        self,
        lock: LockItem,
        *,
        delete_lock: Optional[bool] = None,
        best_effort: bool = False,
        data: Optional[bytes] = None,
    ) -> bool:
        """Release a lock this client holds.

        Args:
            lock: The lock to release.
            delete_lock: Delete the item (default: the lock's ``delete_lock_on_release``),
                or only mark it released, keeping its data.
            best_effort: Clean up locally even if DynamoDB cannot be reached.
            data: New data to leave in the item when it is not deleted.

        Returns:
            ``False`` if the lock is not this client's or someone else took it in the meantime.
        """
        if lock is None:
            raise ValueError("Cannot release None lock")
        if lock.owner_name != self.owner_name:
            return False
        delete = lock.delete_lock_on_release if delete_lock is None else delete_lock
        with lock._mutex:
            try:
                with self._state:
                    self._locks.pop(lock.unique_identifier, None)
                values: Dict[str, AttributeValue] = {
                    ":rvn": {"S": lock.record_version_number},
                    ":on": {"S": lock.owner_name},
                }
                names = {_PK: self.partition_key_name, _ON: OWNER_NAME, _RVN: RECORD_VERSION_NUMBER}
                if self.sort_key_name is not None:
                    condition = PK_SK_EXISTS_OWNER_SAME_RVN_SAME
                    names[_SK] = self.sort_key_name
                else:
                    condition = PK_EXISTS_OWNER_SAME_RVN_SAME
                key = self._keys(lock.partition_key, lock.sort_key)
                if delete:
                    self.dynamodb.delete_item(
                        TableName=self.table_name,
                        Key=key,
                        ConditionExpression=condition,
                        ExpressionAttributeNames=names,
                        ExpressionAttributeValues=values,
                    )
                else:
                    names[_IR] = IS_RELEASED
                    values[":ir"] = IS_RELEASED_VALUE
                    if data is not None:
                        expression = UPDATE_IS_RELEASED_AND_DATA
                        names[_D] = DATA
                        values[":d"] = {"B": bytes(data)}
                    else:
                        expression = UPDATE_IS_RELEASED
                    self.dynamodb.update_item(
                        TableName=self.table_name,
                        Key=key,
                        UpdateExpression=expression,
                        ConditionExpression=condition,
                        ExpressionAttributeNames=names,
                        ExpressionAttributeValues=values,
                    )
            except ClientError as e:
                if _error_code(e) == "ConditionalCheckFailedException":
                    logger.debug("Someone else acquired the lock before it was released")
                    return False
                if not best_effort:
                    raise
                logger.warning("Ignoring an error and continuing to clean up", exc_info=True)
            except BotoCoreError:
                if not best_effort:
                    raise
                logger.warning("Ignoring an error and continuing to clean up", exc_info=True)
            lock._mark_released()
            self._remove_session_monitor(lock.unique_identifier)
        return True

    def release_all_locks(self) -> None:
        """Release every lock this client holds."""
        with self._state:
            held = list(self._locks.values())
        for lock in held:
            try:
                self.release_lock(lock)
            except Exception:
                logger.warning("Failed to release lock %s, continuing", lock.unique_identifier, exc_info=True)

    # -- reading ----------------------------------------------------------------------

    def get_lock(self, partition_key: str, sort_key: Optional[str] = None) -> Optional[LockItem]:
        """The lock if this client holds it, else what the table says (``None`` if free or released).

        A lock read from the table that someone else holds is returned with an
        empty record version number and zero lookup time, as the Java client
        does, so it reads as expired.
        """
        self._check_sort_key(sort_key)
        with self._state:
            local = self._locks.get(unique_identifier(partition_key, sort_key))
        if local is not None:
            return local
        lock = self.get_lock_from_dynamodb(partition_key, sort_key)
        if lock is None:
            return None
        if lock.is_released():
            return None
        lock._update_record_version_number("", 0, lock.lease_duration_ms)
        return lock

    def get_lock_from_dynamodb(
        self, partition_key: str, sort_key: Optional[str] = None, *, delete_lock_on_release: bool = False
    ) -> Optional[LockItem]:
        """Read the lock item from the table (consistent read), or ``None`` if there is none."""
        self._check_sort_key(sort_key)
        result = self.dynamodb.get_item(
            TableName=self.table_name, Key=self._keys(partition_key, sort_key), ConsistentRead=True
        )
        item = result.get("Item")
        if not item:
            return None
        return self._lock_from_item(partition_key, sort_key, delete_lock_on_release, item)

    def get_all_locks_from_dynamodb(self, *, delete_on_release: bool = False) -> Iterator[LockItem]:
        """Every lock item in the table (a scan; pages are fetched as you iterate)."""
        kwargs: Dict[str, Any] = {"TableName": self.table_name}
        while True:
            page = self.dynamodb.scan(**kwargs)
            for item in page.get("Items", []):
                yield self._lock_from_scanned(item[self.partition_key_name]["S"], delete_on_release, item)
            if "LastEvaluatedKey" not in page:
                return
            kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]

    def get_locks_by_partition_key(self, partition_key: str, *, delete_on_release: bool = False) -> Iterator[LockItem]:
        """Every lock item with this partition key (useful with a sort key)."""
        kwargs: Dict[str, Any] = {
            "TableName": self.table_name,
            "KeyConditionExpression": f"{_PK} = :pk",
            "ExpressionAttributeNames": {_PK: self.partition_key_name},
            "ExpressionAttributeValues": {":pk": {"S": partition_key}},
        }
        while True:
            page = self.dynamodb.query(**kwargs)
            for item in page.get("Items", []):
                yield self._lock_from_scanned(partition_key, delete_on_release, item)
            if "LastEvaluatedKey" not in page:
                return
            kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]

    def _lock_from_scanned(
        self, partition_key: str, delete_on_release: bool, item: Dict[str, AttributeValue]
    ) -> LockItem:
        sort_key = None
        if self.sort_key_name is not None and self.sort_key_name in item:
            sort_key = item[self.sort_key_name].get("S")
        return self._lock_from_item(partition_key, sort_key, delete_on_release, item)

    def _lock_from_item(
        self, partition_key: str, sort_key: Optional[str], delete_lock_on_release: bool, raw: Dict[str, AttributeValue]
    ) -> LockItem:
        item = dict(raw)
        data_attr = item.pop(DATA, None)
        data = bytes(data_attr["B"]) if data_attr is not None and "B" in data_attr else None
        owner = item.pop(OWNER_NAME, {}).get("S", "")
        lease = int(item.pop(LEASE_DURATION, {}).get("S", "0"))
        rvn = item.pop(RECORD_VERSION_NUMBER, {}).get("S", "")
        released = IS_RELEASED in item
        item.pop(IS_RELEASED, None)
        item.pop(self.partition_key_name, None)
        # Like the Java client, the sort key stays among the additional attributes.
        return LockItem(
            self,
            partition_key,
            sort_key,
            data,
            delete_lock_on_release,
            owner,
            lease,
            millisecond_time(),
            rvn,
            released,
            None,
            item,
        )

    def _check_sort_key(self, sort_key: Optional[str]) -> None:
        if self.sort_key_name is not None and sort_key is None:
            raise ValueError(f"The lock table has a sort key ({self.sort_key_name}); pass sort_key")
        if self.sort_key_name is None and sort_key is not None:
            raise ValueError("The lock table has no sort key; do not pass sort_key")

    # -- heartbeats ----------------------------------------------------------------------

    def send_heartbeat(
        self,
        lock: LockItem,
        *,
        lease_duration_to_ensure: Optional[float] = None,
        data: Optional[bytes] = None,
        delete_data: bool = False,
    ) -> None:
        """Renew a lock's lease (and optionally change or remove its data).

        Raises :class:`LockNotGrantedError` if the lock expired, was released or
        was taken by someone else.
        """
        if lock is None:
            raise ValueError("Cannot send heartbeat for None lock")
        if delete_data and data is not None:
            raise ValueError("data must not be given if delete_data is true")
        lease_ms = self.lease_duration_ms if lease_duration_to_ensure is None else _ms(lease_duration_to_ensure)

        def drop(message: str, cause: Optional[BaseException] = None) -> None:
            with self._state:
                self._locks.pop(lock.unique_identifier, None)
            self._remove_session_monitor(lock.unique_identifier)
            raise LockNotGrantedError(message) from cause

        if lock.is_expired() or lock.owner_name != self.owner_name or lock.is_released():
            drop("Cannot send heartbeat because lock is not granted")
        with lock._mutex:
            if lock.is_expired() or lock.owner_name != self.owner_name or lock.is_released():
                drop("Cannot send heartbeat because lock is not granted")
            values: Dict[str, AttributeValue] = {
                ":rvn": {"S": lock.record_version_number},
                ":on": {"S": lock.owner_name},
            }
            names = {
                _PK: self.partition_key_name,
                _LD: LEASE_DURATION,
                _RVN: RECORD_VERSION_NUMBER,
                _ON: OWNER_NAME,
            }
            if self.sort_key_name is not None:
                condition = PK_SK_EXISTS_OWNER_SAME_RVN_SAME
                names[_SK] = self.sort_key_name
            else:
                condition = PK_EXISTS_OWNER_SAME_RVN_SAME
            rvn = str(uuid.uuid4())
            values[":newRvn"] = {"S": rvn}
            values[":ld"] = {"S": str(lease_ms)}
            if delete_data:
                names[_D] = DATA
                expression = UPDATE_LEASE_AND_RVN_REMOVE_DATA
            elif data is not None:
                names[_D] = DATA
                values[":d"] = {"B": bytes(data)}
                expression = UPDATE_LEASE_AND_RVN_AND_DATA
            else:
                expression = UPDATE_LEASE_AND_RVN
            try:
                last_update = millisecond_time()
                self.dynamodb.update_item(
                    TableName=self.table_name,
                    Key=self._keys(lock.partition_key, lock.sort_key),
                    ConditionExpression=condition,
                    UpdateExpression=expression,
                    ExpressionAttributeNames=names,
                    ExpressionAttributeValues=values,
                )
                lock._update_record_version_number(rvn, last_update, lease_ms)
                if delete_data:
                    lock._update_data(None)
                elif data is not None:
                    lock._update_data(bytes(data))
            except ClientError as e:
                if _error_code(e) == "ConditionalCheckFailedException":
                    drop("Someone else acquired the lock, so we will stop heartbeating it", e)
                if self.hold_lock_on_service_unavailable and _is_service_unavailable(e):
                    logger.info("DynamoDB Service Unavailable. Holding the lock.")
                    lock._update_lookup_time(millisecond_time())
                else:
                    raise

    def _run(self) -> None:
        while not self._shutting_down.is_set():
            begin = millisecond_time()
            with self._state:
                working = list(self._locks.values())
            for lock in working:
                try:
                    self.send_heartbeat(lock)
                except LockNotGrantedError:
                    logger.debug("Heartbeat failed for %s", lock.unique_identifier, exc_info=True)
                except Exception:
                    logger.warning("Exception sending heartbeat for %s", lock.unique_identifier, exc_info=True)
            elapsed = millisecond_time() - begin
            if self._shutting_down.wait(max(self.heartbeat_period_ms - elapsed, 0) / 1000):
                return

    # -- session monitors ----------------------------------------------------------------

    def _try_add_session_monitor(self, name: str, lock: LockItem) -> None:
        self._remove_session_monitor(name)
        monitor = lock._session_monitor
        if monitor is None or monitor.callback is None:
            return
        stop = threading.Event()

        def watch() -> None:
            while True:
                try:
                    wait_ms = lock.ms_until_danger_zone()
                except RuntimeError:
                    return
                if wait_ms > 0:
                    if stop.wait(wait_ms / 1000):
                        return
                    continue
                monitor.run_callback()
                with self._state:
                    current = self._session_monitors.get(name)
                    if current is not None and current[0] is threading.current_thread():
                        del self._session_monitors[name]
                return

        thread = threading.Thread(target=watch, name=f"{name}-sessionMonitor", daemon=True)
        with self._state:
            self._session_monitors[name] = (thread, stop)
        thread.start()

    def _remove_session_monitor(self, name: str) -> None:
        with self._state:
            entry = self._session_monitors.pop(name, None)
        if entry is not None:
            thread, stop = entry
            stop.set()
            if thread is not threading.current_thread():
                thread.join()

    # -- lifecycle ----------------------------------------------------------------------

    def close(self) -> None:
        """Release every held lock and stop the heartbeat thread."""
        try:
            self.release_all_locks()
        finally:
            if self._background is not None:
                self._shutting_down.set()
                self._background.join()

    def __enter__(self) -> DynamoDBLockClient:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


class _Acquire:
    """What an acquisition needs once it decides how to write."""

    __slots__ = (
        "partition_key",
        "sort_key",
        "delete_lock_on_release",
        "monitor",
        "data",
        "item",
        "rvn",
        "additional_attributes",
    )

    def __init__(
        self,
        partition_key: str,
        sort_key: Optional[str],
        delete_lock_on_release: bool,
        monitor: Optional[_SessionMonitor],
        data: Optional[bytes],
        item: Dict[str, AttributeValue],
        rvn: str,
        additional_attributes: Dict[str, AttributeValue],
    ) -> None:
        self.partition_key = partition_key
        self.sort_key = sort_key
        self.delete_lock_on_release = delete_lock_on_release
        self.monitor = monitor
        self.data = data
        self.item = item
        self.rvn = rvn
        self.additional_attributes = additional_attributes
