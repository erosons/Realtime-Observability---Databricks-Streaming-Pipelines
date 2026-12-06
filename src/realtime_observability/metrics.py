"""Pyspark-free telemetry record contract and normalization.

This module deliberately imports no pyspark so it can be unit-tested (and
reasoned about) without a Spark runtime. ``listener.py`` builds its Spark
``StructType`` from ``TELEMETRY_COLUMNS`` and calls ``build_metric_row`` here;
the Delta table DDL in ``setup_observability`` must stay in the same order.
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any, Mapping

from .config import ObservabilityConfig

# Column order == the stream_progress_metrics DDL == listener.TELEMETRY_SCHEMA.
TELEMETRY_COLUMNS: tuple[str, ...] = (
    "event_type",
    "query_name",
    "query_id",
    "run_id",
    "event_timestamp",
    "batch_id",
    "batch_duration_ms",
    "num_input_rows",
    "input_rows_per_second",
    "processed_rows_per_second",
    "duration_ms_json",
    "state_operators_json",
    "sources_json",
    "raw_event_json",
    "exception",
)


def _parse_timestamp(value: Any) -> datetime | None:
    """Parse an ISO-8601 string (or passthrough datetime) to an aware datetime."""
    if value is None or isinstance(value, datetime):
        return value
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text:
        return None
    # fromisoformat on older runtimes does not accept a trailing 'Z'.
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        return None


def _as_int(value: Any) -> int | None:
    try:
        return int(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def _as_float(value: Any) -> float | None:
    try:
        return float(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def _str_or_none(value: Any) -> str | None:
    return str(value) if value is not None else None


def build_metric_row(
    event_type: str,
    payload: Mapping[str, Any] | str,
    config: ObservabilityConfig,
    exception: str | None = None,
) -> dict[str, Any]:
    """Normalize a listener event into a ``stream_progress_metrics`` record.

    Pure and Spark-free so it can be unit-tested without a cluster. The raw
    event plus the config's ownership fields are preserved in
    ``raw_event_json`` for post-incident investigation. The returned dict's keys
    are exactly ``TELEMETRY_COLUMNS``.
    """
    data: Mapping[str, Any]
    data = json.loads(payload) if isinstance(payload, str) else payload

    raw = dict(data)
    raw["_observability"] = config.ownership()

    return {
        "event_type": event_type,
        "query_name": data.get("name") or data.get("queryName"),
        "query_id": _str_or_none(data.get("id")),
        "run_id": _str_or_none(data.get("runId")),
        "event_timestamp": _parse_timestamp(data.get("timestamp")),
        "batch_id": _as_int(data.get("batchId")),
        "batch_duration_ms": _as_int(data.get("batchDuration")),
        "num_input_rows": _as_int(data.get("numInputRows")),
        "input_rows_per_second": _as_float(data.get("inputRowsPerSecond")),
        "processed_rows_per_second": _as_float(data.get("processedRowsPerSecond")),
        "duration_ms_json": json.dumps(data.get("durationMs", {})),
        "state_operators_json": json.dumps(data.get("stateOperators", [])),
        "sources_json": json.dumps(data.get("sources", [])),
        "raw_event_json": json.dumps(raw, default=str),
        "exception": exception,
    }
