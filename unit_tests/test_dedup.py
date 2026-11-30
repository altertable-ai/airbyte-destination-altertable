from __future__ import annotations

from typing import Generator
from unittest.mock import MagicMock, patch

import pytest
from airbyte_cdk.models import (
    AirbyteRecordMessage,
    AirbyteStream,
    ConfiguredAirbyteCatalog,
    ConfiguredAirbyteStream,
    DestinationSyncMode,
    SyncMode,
)

from destination_altertable.altertable_writer import AltertableWriter


CONFIG = {
    "host": "localhost",
    "port": 15002,
    "username": "test",
    "password": "test",
    "catalog": "my_catalog",
    "schema": "main",
    "tls": False,
}


def make_stream(cursor_field: list[str]) -> ConfiguredAirbyteStream:
    return ConfiguredAirbyteStream(
        stream=AirbyteStream(
            name="ads_reports_hourly",
            json_schema={
                "type": "object",
                "properties": {
                    "ad_id": {"type": "integer"},
                    "stat_time_hour": {"type": "string"},
                    "impressions": {"type": "integer"},
                },
            },
            supported_sync_modes=[SyncMode.incremental],
        ),
        sync_mode=SyncMode.incremental,
        destination_sync_mode=DestinationSyncMode.append_dedup,
        primary_key=[["ad_id"], ["stat_time_hour"]],
        cursor_field=cursor_field,
        generation_id=1,
        minimum_generation_id=0,
        sync_id=1,
    )


@pytest.fixture
def client() -> Generator[MagicMock, None, None]:
    with patch(
        "destination_altertable.altertable_writer.altertable_flightsql.Client"
    ) as client_class:
        yield client_class.return_value


def flush_one_record(client: MagicMock, cursor_field: list[str]):
    writer = AltertableWriter(CONFIG)
    writer.set_streams(ConfiguredAirbyteCatalog(streams=[make_stream(cursor_field)]))
    writer.buffer_record(
        AirbyteRecordMessage(
            stream="ads_reports_hourly",
            data={"ad_id": 1, "stat_time_hour": "2026-11-25 01:00", "impressions": 3},
            emitted_at=1000,
        )
    )
    writer.flush()
    return client.ingest.call_args.kwargs["incremental_options"]


def test_dedup_breaks_cursor_ties_on_extraction_time(client: MagicMock) -> None:
    # A re-pulled hour has the same key and cursor as the stored row; the server
    # only replaces a row when the cursor is strictly greater, so the newest
    # extraction must decide.
    options = flush_one_record(client, ["stat_time_hour"])

    assert options.primary_key == ["ad_id", "stat_time_hour"]
    assert options.cursor_field == ["stat_time_hour", "_airbyte_extracted_at"]


def test_dedup_without_cursor_keeps_the_newest_extraction(client: MagicMock) -> None:
    options = flush_one_record(client, [])

    assert options.cursor_field == ["_airbyte_extracted_at"]
