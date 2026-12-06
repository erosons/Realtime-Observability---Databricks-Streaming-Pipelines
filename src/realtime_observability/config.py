"""Workload-facing configuration for the realtime observability framework.

A notebook provides workload-specific configuration (which telemetry table to
write to, and the stable ownership fields to stamp on every record). The
package owns listener registration, event serialization, schema validation,
and the Delta write contract — the notebook never parses metrics itself.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

# Fully-qualified name of the Delta table the listener appends to. Keep this in
# sync with the ``stream_progress_metrics`` DDL in ``setup_observability``.
DEFAULT_TELEMETRY_TABLE = (
    "example_test.realtime_observability.stream_progress_metrics"
)


@dataclass(frozen=True)
class ObservabilityConfig:
    """Immutable configuration attached to every persisted telemetry record.

    Attributes:
        telemetry_table: Three-part UC name of the listener telemetry table.
        service: Logical workload name (e.g. ``slot-levels-tws``).
        team: Owning team, used for routing and dashboards.
        plane: Execution plane — ``streaming`` for notebook streams,
            ``pipeline`` for Spark Declarative / Lakeflow pipelines.
        query_name: Optional stream name filter. When set, the listener only
            persists events for the matching ``name`` so one shared session can
            run several streams without cross-contaminating telemetry.
        extra_tags: Any additional stable string fields to stamp on each record
            (surfaced only in ``raw_event_json`` today, reserved for future
            schema columns).
    """

    telemetry_table: str = DEFAULT_TELEMETRY_TABLE
    service: str = "unknown-service"
    team: str = "data-platform"
    plane: str = "streaming"
    query_name: str | None = None
    extra_tags: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.telemetry_table or self.telemetry_table.count(".") != 2:
            raise ValueError(
                "telemetry_table must be a three-part Unity Catalog name "
                f"(catalog.schema.table); got {self.telemetry_table!r}"
            )
        if not self.service:
            raise ValueError("service must be a non-empty workload name")

    def ownership(self) -> dict[str, Any]:
        """Return the stable ownership fields stamped on every record."""
        tags = {
            "service": self.service,
            "team": self.team,
            "plane": self.plane,
        }
        tags.update(self.extra_tags)
        return tags
