# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/).

## [0.1.0] - 2026-12-19

### Added

- `DynamoDBLockClient`: a Python port of AWS's Java `AmazonDynamoDBLockClient` 1.3.0,
  using the same table layout, attribute names, leases and heartbeats, so Python and
  Java services can lock the same items in one table.
- Acquiring with every Java option: blocking wait and refresh period, sort keys,
  lock data, `replace_data`, `acquire_only_if_lock_already_exists`,
  `update_existing_lock_record`, `acquire_released_locks_consistently`,
  `skip_blocking_wait`, `reentrant`, additional attributes and session monitors.
- `try_acquire_lock`, `has_lock`, `release_lock` (delete or keep the item, best effort,
  new data), `release_all_locks`, `get_lock`, `get_all_locks_from_dynamodb`,
  `get_locks_by_partition_key`, `send_heartbeat`, `create_lock_table`,
  `lock_table_exists`.
- A background heartbeat thread, `hold_lock_on_service_unavailable`, and context
  managers for the client and for locks.
- Tests against moto, and tests that run the real Java client side by side with
  this one.
