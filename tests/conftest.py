from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import boto3
import pytest
from agents import set_tracing_disabled
from moto import mock_aws

from agent_runs.application.stores import Stores

set_tracing_disabled(True)


@pytest.fixture
def table() -> Iterator[Any]:
    with mock_aws():
        yield boto3.resource("dynamodb", region_name="eu-west-2").create_table(
            TableName="agent_runs",
            BillingMode="PAY_PER_REQUEST",
            KeySchema=[
                {"AttributeName": "PK", "KeyType": "HASH"},
                {"AttributeName": "SK", "KeyType": "RANGE"},
            ],
            AttributeDefinitions=[
                {"AttributeName": "PK", "AttributeType": "S"},
                {"AttributeName": "SK", "AttributeType": "S"},
                {"AttributeName": "active_owner", "AttributeType": "S"},
            ],
            GlobalSecondaryIndexes=[  # the same sparse index as service/template.yaml
                {
                    "IndexName": "active",
                    "KeySchema": [{"AttributeName": "active_owner", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "KEYS_ONLY"},
                }
            ],
        )


@pytest.fixture
def stores(table: Any) -> Stores:
    return Stores.for_table(table)
