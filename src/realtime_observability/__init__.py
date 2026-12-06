"""Realtime observability framework — reusable listener + pipeline adapters.

Install the same approved version on every notebook cluster that runs a
monitored stream; do not copy listener code into production notebooks. The
shared SQL layer (see ``setup_observability``) normalizes both the notebook
listener and published pipeline event logs for dashboards and SQL Alerts.

Import note: the pyspark-free pieces (config, metrics, pipeline_events,
streaming) import eagerly. The listener imports pyspark, which is supplied by
the Databricks runtime but is absent in a plain local/test environment, so it
is imported under try/except — the unit tests and SQL-layer helpers run without
a Spark install, while clusters get the full API.
"""

from __future__ import annotations

from .config import ObservabilityConfig
from .metrics import build_metric_row
from .pipeline_events import (
    event_detail,
    event_log_raw_sql,
    normalize_event_row,
)
from .streaming import start_lakebase_stream

try:  # pyspark is present on Databricks clusters, absent in local/test envs
    from .listener import (
        LakebaseProgressListener,
        register_stream_listener,
        unregister_stream_listener,
    )
except ModuleNotFoundError:  # pragma: no cover - exercised only without pyspark
    LakebaseProgressListener = None  # type: ignore[assignment]
    register_stream_listener = None  # type: ignore[assignment]
    unregister_stream_listener = None  # type: ignore[assignment]

__version__ = "0.1.0"

__all__ = [
    "ObservabilityConfig",
    "LakebaseProgressListener",
    "build_metric_row",
    "register_stream_listener",
    "unregister_stream_listener",
    "start_lakebase_stream",
    "normalize_event_row",
    "event_detail",
    "event_log_raw_sql",
    "__version__",
]
