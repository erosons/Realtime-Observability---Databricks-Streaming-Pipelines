"""Tests for the pipeline event-log adapter helpers."""

from __future__ import annotations

import json

import pytest

from realtime_observability import event_detail, event_log_raw_sql, normalize_event_row
from realtime_observability.pipeline_events import PIPELINE_EVENT_FIELDS


class _Struct:
    """Minimal attribute-style stand-in for a Spark Row struct."""

    def __init__(self, **kwargs):
        self.__dict__.update(kwargs)


def test_normalize_from_mapping_with_nested_origin():
    row = {
        "origin": {
            "pipeline_id": "p1",
            "pipeline_name": "sample_realtime",
            "update_id": "u1",
            "flow_name": "f1",
        },
        "event_type": "flow_progress",
        "timestamp": "2026-10-06T12:00:00Z",
        "level": "INFO",
        "error": None,
        "details": "{}",
    }
    out = normalize_event_row(row)
    assert set(out) == set(PIPELINE_EVENT_FIELDS)
    assert out["pipeline_id"] == "p1"
    assert out["flow_name"] == "f1"
    assert out["event_type"] == "flow_progress"


def test_normalize_from_attribute_style_row():
    row = _Struct(
        origin=_Struct(
            pipeline_id="p2",
            pipeline_name="n",
            update_id="u2",
            flow_name=None,
        ),
        event_type="update_progress",
        timestamp="t",
        level="ERROR",
        error="x",
        details="{}",
    )
    out = normalize_event_row(row)
    assert out["pipeline_id"] == "p2"
    assert out["update_id"] == "u2"
    assert out["flow_name"] is None
    assert out["level"] == "ERROR"


def test_event_detail_walks_json_string_payload():
    details = json.dumps(
        {"flow_progress": {"metrics": {"backlog_bytes": 2048}, "status": "RUNNING"}}
    )
    assert event_detail(details, "flow_progress", "metrics", "backlog_bytes") == 2048
    assert event_detail(details, "flow_progress", "status") == "RUNNING"


def test_event_detail_missing_key_returns_none():
    assert event_detail("{}", "flow_progress", "metrics") is None
    assert event_detail("not json", "flow_progress") is None
    assert event_detail(None, "flow_progress") is None


def test_event_log_raw_sql_mentions_source_and_view():
    sql = event_log_raw_sql(
        "example_test.sample_bronze_realtime.event_log_sample_lakepayload",
        "example_test.realtime_observability.event_log_raw",
    )
    assert "CREATE OR REPLACE VIEW" in sql
    assert "example_test.realtime_observability.event_log_raw" in sql
    assert "event_log_sample_lakepayload" in sql
    assert "origin" in sql
    assert "details" in sql
    assert "UNION ALL" not in sql  # single source -> no union


def test_event_log_raw_sql_unions_multiple_sources():
    sql = event_log_raw_sql(
        [
            "example_test.sample_bronze_realtime.event_log_pipeline_a",
            "example_test.sample_bronze_realtime.event_log_pipeline_b",
        ],
        "example_test.realtime_observability.event_log_raw",
    )
    assert sql.count("UNION ALL") == 1
    assert "event_log_pipeline_a" in sql
    assert "event_log_pipeline_b" in sql
    # explicit by-name projection on every source, never a positional union.
    assert sql.count("origin") == 2
    assert sql.count("event_type") == 2


def test_event_log_raw_sql_requires_a_source():
    with pytest.raises(ValueError):
        event_log_raw_sql([], "example_test.realtime_observability.event_log_raw")
