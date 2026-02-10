"""Tap, target and stream test fixtures."""

from __future__ import annotations

import typing as t

import pytest

from singer_sdk import Stream, Tap
from singer_sdk.typing import (
    DateTimeType,
    IntegerType,
    PropertiesList,
    Property,
    StringType,
)


class SimpleTestStream(Stream):
    """Test stream class."""

    name = "test"
    schema = PropertiesList(
        Property("id", IntegerType, required=True),
        Property("value", StringType, required=True),
        Property("updatedAt", DateTimeType, required=True),
    ).to_dict()
    replication_key = "updatedAt"

    def __init__(self, tap: Tap):
        """Create a new stream."""
        super().__init__(tap, schema=self.schema, name=self.name)

    def get_records(
        self,
        context: dict | None,  # noqa: ARG002
    ) -> t.Iterable[dict[str, t.Any]]:
        """Generate records."""
        yield {"id": 1, "value": "Egypt", "updatedAt": "2021-01-01T00:00:00Z"}
        yield {"id": 2, "value": "Germany", "updatedAt": "2021-02-01T00:00:00Z"}
        yield {"id": 3, "value": "India", "updatedAt": "2021-03-01T00:00:00Z"}


class FullTableStream(Stream):
    """Test stream class with no replication key (defaults to FULL_TABLE)."""

    name = "full_table_test"
    schema = PropertiesList(
        Property("id", IntegerType, required=True),
        Property("value", StringType, required=True),
    ).to_dict()
    # No replication_key set - should default to FULL_TABLE

    def __init__(self, tap: Tap):
        """Create a new stream."""
        super().__init__(tap, schema=self.schema, name=self.name)

    def get_records(
        self,
        context: dict | None,  # noqa: ARG002
    ) -> t.Iterable[dict[str, t.Any]]:
        """Generate records."""
        yield {"id": 1, "value": "Record1"}
        yield {"id": 2, "value": "Record2"}
        yield {"id": 3, "value": "Record3"}


class SimpleTestTap(Tap):
    """Test tap class."""

    name = "test-tap"
    config_jsonschema = PropertiesList(
        Property("username", StringType, required=True),
        Property("password", StringType, required=True),
        Property("start_date", DateTimeType),
        additional_properties=False,
    ).to_dict()

    def discover_streams(self) -> list[Stream]:
        """List all streams."""
        return [
            SimpleTestStream(self),
            FullTableStream(self),
        ]


@pytest.fixture
def tap() -> SimpleTestTap:
    """Tap instance."""
    return SimpleTestTap(
        config={
            "username": "utest",
            "password": "ptest",
            "start_date": "2021-01-01",
        },
        parse_env_config=False,
    )
