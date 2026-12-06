"""Spark Declarative / Lakeflow pipeline event-log adapter helpers.

A declarative pipeline is managed by the pipeline runtime, so its primary
observability adapter is the published event log — not the notebook
``StreamingQueryListener``. These helpers normalize published event-log rows
into the shared pipeline event contract and render the ``event_log_raw``
projection SQL used by the shared SQL layer.
"""

from __future__ import annotations

import json
from typing import Any, Mapping

# The normalized pipeline event contract (one row per published event-log row).
PIPELINE_EVENT_FIELDS = (
    "pipeline_id",
    "pipeline_name",
    "update_id",
    "flow_name",
    "event_type",
    "timestamp",
    "level",
    "error",
    "details",
)


def _get(obj: Any, key: str) -> Any:
    """Read ``key`` from a dict-like or an attribute-style (Row/struct) object."""
    if obj is None:
        return None
    if isinstance(obj, Mapping):
        return obj.get(key)
    return getattr(obj, key, None)


def normalize_event_row(row: Any) -> dict[str, Any]:
    """Project a published event-log row onto the normalized event contract.

    Accepts either a mapping or a Spark ``Row`` (which exposes nested
    ``origin`` as an attribute-style struct). ``details`` is preserved as-is so
    alert logic can parse only the fields it needs while the raw payload stays
    available for investigation.
    """
    origin = _get(row, "origin")
    return {
        "pipeline_id": _get(origin, "pipeline_id"),
        "pipeline_name": _get(origin, "pipeline_name"),
        "update_id": _get(origin, "update_id"),
        "flow_name": _get(origin, "flow_name"),
        "event_type": _get(row, "event_type"),
        "timestamp": _get(row, "timestamp"),
        "level": _get(row, "level"),
        "error": _get(row, "error"),
        "details": _get(row, "details"),
    }


def event_detail(details: Any, *path: str) -> Any:
    """Safely walk a JSON ``details`` payload (string or dict) by key path.

    Returns ``None`` if the payload cannot be parsed or any key is missing —
    mirrors the ``details:flow_progress.metrics...`` access used in the views.
    """
    data: Any
    if isinstance(details, str):
        try:
            data = json.loads(details)
        except (ValueError, TypeError):
            return None
    else:
        data = details
    for key in path:
        if not isinstance(data, Mapping):
            return None
        data = data.get(key)
    return data


def event_log_raw_sql(source_tables: "str | list[str]", view_name: str) -> str:
    """Render the ``event_log_raw`` projection over one or more event-log tables.

    ``source_tables`` may be a single table name or an iterable of names. When
    several Spark Declarative / Lakeflow pipelines each publish their own
    event-log table, they are combined with ``UNION ALL`` using an explicit,
    by-name column projection (never a positional union) so every pipeline's
    events share one contract and keep their own
    ``origin.pipeline_id`` / ``origin.pipeline_name`` — which is what lets the
    shared views, alerts, and a dashboard pipeline filter span all of them.
    """
    if isinstance(source_tables, str):
        tables = [source_tables]
    else:
        tables = [t for t in source_tables if t]
    if not tables:
        raise ValueError("event_log_raw_sql requires at least one source table")

    projection = (
        "SELECT\n"
        "  id,\n"
        "  sequence,\n"
        "  origin,\n"
        "  timestamp,\n"
        "  message,\n"
        "  level,\n"
        "  maturity_level,\n"
        "  error,\n"
        "  details,\n"
        "  event_type\n"
        "FROM {table}"
    )
    body = "\nUNION ALL\n".join(projection.format(table=t) for t in tables)
    return f"CREATE OR REPLACE VIEW {view_name} AS\n{body}"
