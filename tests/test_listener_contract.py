"""Contract tests for the Spark-free parts of the listener.

These run without a Spark session: ``build_metric_row`` is pure, so the write
contract (column names, types, ownership stamping, query-name attribution) can
be verified in plain pytest.
"""

from __future__ import annotations

import json
from datetime import datetime

import pytest

from realtime_observability import ObservabilityConfig, build_metric_row
from realtime_observability.metrics import TELEMETRY_COLUMNS


CONFIG = ObservabilityConfig(
    telemetry_table="example_test.realtime_observability.stream_progress_metrics",
    service="slot-levels-tws",
    team="data-platform",
    plane="streaming",
)


def test_row_has_every_schsample_column():
    row = build_metric_row("STARTED", {"id": "q1", "runId": "r1", "name": "s"}, CONFIG)
    assert set(row) == set(TELEMETRY_COLUMNS)


def test_progress_payload_from_json_string_is_normalized():
    progress = {
        "id": "q1",
        "runId": "r1",
        "name": "slot-levels-tws-lakebase-sink",
        "timestamp": "2026-10-06T12:00:00.000Z",
        "batchId": 42,
        "numInputRows": 100,
        "inputRowsPerSecond": 10.5,
        "processedRowsPerSecond": 9.5,
        "durationMs": {"commitBatch": 1234},
        "stateOperators": [{"numRowsTotal": 5}],
        "sources": [{"description": "kafka"}],
    }
    row = build_metric_row("PROGRESS", json.dumps(progress), CONFIG)

    assert row["event_type"] == "PROGRESS"
    assert row["query_name"] == "slot-levels-tws-lakebase-sink"
    assert row["batch_id"] == 42
    assert row["num_input_rows"] == 100
    assert row["input_rows_per_second"] == pytest.approx(10.5)
    # 'Z'-suffixed ISO timestamp parses to an aware datetime.
    assert isinstance(row["event_timestamp"], datetime)
    # durationMs is preserved as JSON so the commit-latency alert can read it.
    assert json.loads(row["duration_ms_json"]) == {"commitBatch": 1234}


def test_ownership_is_stamped_into_raw_event_json():
    row = build_metric_row("STARTED", {"id": "q1", "name": "s"}, CONFIG)
    raw = json.loads(row["raw_event_json"])
    assert raw["_observability"] == {
        "service": "slot-levels-tws",
        "team": "data-platform",
        "plane": "streaming",
    }


def test_missing_numeric_fields_become_none_not_errors():
    row = build_metric_row("IDLE", {"id": "q1"}, CONFIG)
    assert row["batch_id"] is None
    assert row["num_input_rows"] is None
    assert row["input_rows_per_second"] is None
    assert row["event_timestamp"] is None


def test_terminated_exception_is_captured():
    row = build_metric_row(
        "TERMINATED", {"id": "q1", "runId": "r1"}, CONFIG, exception="boom"
    )
    assert row["exception"] == "boom"


def test_telemetry_table_must_be_three_part():
    with pytest.raises(ValueError):
        ObservabilityConfig(telemetry_table="only.two")
