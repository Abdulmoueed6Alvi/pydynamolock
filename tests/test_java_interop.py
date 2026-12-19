"""Python and AWS's Java lock client share locks in the same table.

These tests run tests/java/LockTool.java (built around com.amazonaws:dynamodb-lock-client
1.3.0) against a moto DynamoDB server. They need Java and Maven, and are skipped
otherwise; set PYDYNAMOLOCK_REQUIRE_JAVA=1 to make a missing setup a failure (CI does).
The first run downloads the Java dependencies with Maven.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import time
from pathlib import Path
from typing import Any, Dict, Iterator

import pytest

from pydynamolock import DynamoDBLockClient

JAVA_DIR = Path(__file__).parent / "java"
JAVA = shutil.which("java")
JAVAC = shutil.which("javac")
MVN = shutil.which("mvn")
REQUIRED = bool(os.environ.get("PYDYNAMOLOCK_REQUIRE_JAVA"))

try:
    from moto.server import ThreadedMotoServer
except ImportError:  # pragma: no cover
    ThreadedMotoServer = None

if not (JAVA and JAVAC and MVN and ThreadedMotoServer):
    if REQUIRED:
        raise RuntimeError("Java, javac, Maven and moto[server] are required for the Java interop tests")
    pytestmark = pytest.mark.skip(reason="Java, javac, Maven or moto[server] is not installed")

LEASE_MS = 2000
HEARTBEAT_MS = 500


def build_java() -> str:
    """Compile LockTool once and return the classpath to run it."""
    classpath_file = JAVA_DIR / "classpath.txt"
    build = JAVA_DIR / "build"
    if not classpath_file.exists():
        subprocess.run(
            [str(MVN), "-q", "-B", "dependency:build-classpath", "-Dmdep.outputFile=classpath.txt"],
            cwd=JAVA_DIR,
            check=True,
        )
    classpath = classpath_file.read_text().strip()
    if not (build / "LockTool.class").exists():
        build.mkdir(exist_ok=True)
        subprocess.run(
            [str(JAVAC), "-d", str(build), "-cp", classpath, str(JAVA_DIR / "src/main/java/LockTool.java")],
            check=True,
        )
    return classpath + os.pathsep + str(build)


class JavaClient:
    def __init__(self, classpath: str, endpoint: str, owner: str) -> None:
        self.proc = subprocess.Popen(
            [str(JAVA), "-cp", classpath, "LockTool", endpoint, "locks", owner, str(LEASE_MS), str(HEARTBEAT_MS)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
        )

    def __call__(self, command: str) -> Dict[str, Any]:
        assert self.proc.stdin is not None and self.proc.stdout is not None
        self.proc.stdin.write(command + "\n")
        self.proc.stdin.flush()
        line = self.proc.stdout.readline()
        assert line, "the Java lock tool exited"
        return json.loads(line)  # type: ignore[no-any-return]

    def kill(self) -> None:
        self.proc.kill()
        self.proc.wait()

    def close(self) -> None:
        if self.proc.poll() is None:
            try:
                self("quit")
            finally:
                self.proc.wait(timeout=30)


@pytest.fixture(scope="module")
def classpath() -> str:
    return build_java()


@pytest.fixture
def server() -> Iterator[Any]:
    srv = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    srv.start()
    host, port = srv.get_host_and_port()
    endpoint = f"http://{host}:{port}"
    import urllib.request

    import boto3

    # moto keeps its state per process, so start every test from an empty account.
    urllib.request.urlopen(urllib.request.Request(endpoint + "/moto-api/reset", method="POST")).close()

    ddb = boto3.client("dynamodb", region_name="us-east-1", endpoint_url=endpoint)
    DynamoDBLockClient.create_lock_table(ddb, "locks")
    yield endpoint, ddb
    srv.stop()


@pytest.fixture
def java(classpath: str, server: Any) -> Iterator[JavaClient]:
    client = JavaClient(classpath, server[0], "java-owner")
    yield client
    client.close()


def python_client(ddb: Any, **kw: Any) -> DynamoDBLockClient:
    return DynamoDBLockClient(
        ddb,
        "locks",
        owner_name="python-owner",
        lease_duration=LEASE_MS / 1000,
        heartbeat_period=HEARTBEAT_MS / 1000,
        **kw,
    )


def test_java_lock_blocks_python_until_released(java: JavaClient, server: Any) -> None:
    py = python_client(server[1])
    try:
        assert java("acquire job 0 from-java")["ok"]
        start = time.monotonic()
        assert py.try_acquire_lock("job", additional_time_to_wait_for_lock=0.5, refresh_period=0.1) is None
        # Python watched the lock for a full lease while Java heartbeated it.
        assert time.monotonic() - start >= LEASE_MS / 1000
        seen = py.get_lock("job")
        assert seen is not None and seen.owner_name == "java-owner" and seen.data == b"from-java"
        assert java("release job")["ok"]
        lock = py.acquire_lock("job", additional_time_to_wait_for_lock=0)
        assert lock.owner_name == "python-owner"
    finally:
        py.close()


def test_python_lock_blocks_java_until_released(java: JavaClient, server: Any) -> None:
    py = python_client(server[1])
    try:
        lock = py.acquire_lock("job", data=b"from-python")
        got = java("get job")
        assert got["present"] and got["owner"] == "python-owner"
        assert got["data"] == "ZnJvbS1weXRob24="  # base64 of b"from-python"
        start = time.monotonic()
        assert not java("acquire job 500")["ok"]
        assert time.monotonic() - start >= LEASE_MS / 1000  # Python's heartbeats kept it
        assert py.release_lock(lock)
        assert java("acquire job 0")["ok"]
        assert not py.has_lock("job")
    finally:
        py.close()


def test_java_takes_over_from_a_crashed_python_owner(java: JavaClient, server: Any) -> None:
    crashed = python_client(server[1], create_heartbeat_background_thread=False)
    crashed.acquire_lock("job")  # never heartbeated or released
    start = time.monotonic()
    assert java(f"acquire job {LEASE_MS}")["ok"]
    assert time.monotonic() - start >= LEASE_MS / 1000
    assert not crashed.release_lock(crashed.get_lock("job"))  # type: ignore[arg-type]


def test_python_takes_over_from_a_crashed_java_owner(classpath: str, server: Any) -> None:
    doomed = JavaClient(classpath, server[0], "doomed-java")
    assert doomed("acquire job 0")["ok"]
    doomed.kill()
    py = python_client(server[1])
    try:
        start = time.monotonic()
        lock = py.acquire_lock("job", refresh_period=0.1)
        assert lock.owner_name == "python-owner"
        assert time.monotonic() - start >= LEASE_MS / 1000
    finally:
        py.close()


def test_same_item_layout(java: JavaClient, server: Any) -> None:
    ddb = server[1]
    assert java("acquire j 0 x")["ok"]
    py = python_client(ddb)
    try:
        py.acquire_lock("p", data=b"x")
        java_item = ddb.get_item(TableName="locks", Key={"key": {"S": "j"}})["Item"]
        python_item = ddb.get_item(TableName="locks", Key={"key": {"S": "p"}})["Item"]
        assert sorted(java_item) == sorted(python_item)
        assert {k: list(v) for k, v in java_item.items()} == {k: list(v) for k, v in python_item.items()}
    finally:
        py.close()
