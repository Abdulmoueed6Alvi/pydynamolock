"""Run a nightly job on many machines, but let only one of them do it at a time.

    python examples/single_runner.py

Every machine runs this script. The first one to lock "nightly-report" does the
work while its heartbeats keep the lock; the others see the lock is held and
exit. If the worker crashes, its lock expires after the lease and the next run
on any machine can take over.

Set AWS credentials and region as usual for boto3. To try it without AWS, run
`moto_server` and set AWS_ENDPOINT_URL=http://127.0.0.1:5000.
"""

from __future__ import annotations

import os
import socket
import time

import boto3

from pydynamolock import DynamoDBLockClient


def do_the_work() -> None:
    for step in range(3):
        print(f"working, step {step + 1} of 3")
        time.sleep(2)


def main() -> None:
    ddb = boto3.client("dynamodb", endpoint_url=os.environ.get("AWS_ENDPOINT_URL"))
    if not DynamoDBLockClient(ddb, "locks").lock_table_exists():
        DynamoDBLockClient.create_lock_table(ddb, "locks")

    with DynamoDBLockClient(ddb, "locks", owner_name=socket.gethostname(), lease_duration=10) as locks:
        lock = locks.try_acquire_lock("nightly-report", skip_blocking_wait=True)
        if lock is None:
            holder = locks.get_lock("nightly-report")
            print(f"another machine ({holder.owner_name if holder else 'unknown'}) is running the job")
            return
        with lock:
            do_the_work()
        print("done, lock released")


if __name__ == "__main__":
    main()
