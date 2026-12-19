from __future__ import annotations

import os
from typing import Any, Iterator

import pytest

os.environ.setdefault("AWS_ACCESS_KEY_ID", "testing")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "testing")
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")

boto3 = pytest.importorskip("boto3")
moto = pytest.importorskip("moto")


@pytest.fixture
def ddb() -> Iterator[Any]:
    """A DynamoDB client backed by moto's in-memory mock."""
    with moto.mock_aws():
        yield boto3.client("dynamodb", region_name="us-east-1")
