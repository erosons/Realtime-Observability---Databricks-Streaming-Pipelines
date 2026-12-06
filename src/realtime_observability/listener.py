"""Delta-persisting ``StreamingQueryListener`` and idempotent registration.

This is the only module that imports pyspark. The Spark driver publishes query
lifecycle events to any registered listener after ``spark.streams.addListener``
is called. This module normalizes those events (via the pyspark-free
``metrics`` module) and appends them to a Unity Catalog Delta table. The
callback is best-effort: a telemetry failure can never affect the monitored
stream's data processing.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Mapping

from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from .config import ObservabilityConfig
from .metrics import TELEMETRY_COLUMNS, build_metric_row

# Lifecycle event types persisted to the telemetry table.
EVENT_STARTED = "STARTED"
EVENT_PROGRESS = "PROGRESS"
EVENT_IDLE = "IDLE"
EVENT_TERMINATED = "TERMINATED"

# Explicit schema so the append never relies on Spark type inference (empty or
# all-null batches would otherwise infer the wrong types). Field names/order
# must equal metrics.TELEMETRY_COLUMNS and the stream_progress_metrics DDL.
TELEMETRY_SCHEMA = StructType(
    [
        StructField("event_type", StringType(), True),
        StructField("query_name", StringType(), True),
        StructField("query_id", StringType(), True),
        StructField("run_id", StringType(), True),
        StructField("event_timestamp", TimestampType(), True),
        StructField("batch_id", LongType(), True),
        StructField("batch_duration_ms", LongType(), True),
        StructField("num_input_rows", LongType(), True),
        StructField("input_rows_per_second", DoubleType(), True),
        StructField("processed_rows_per_second", DoubleType(), True),
        StructField("duration_ms_json", StringType(), True),
        StructField("state_operators_json", StringType(), True),
        StructField("sources_json", StringType(), True),
        StructField("raw_event_json", StringType(), True),
        StructField("exception", StringType(), True),
    ]
)

# Guard against the Spark schema and the pyspark-free column contract drifting.
assert [f.name for f in TELEMETRY_SCHEMA.fields] == list(
    TELEMETRY_COLUMNS
), "TELEMETRY_SCHEMA must match metrics.TELEMETRY_COLUMNS"


class LakebaseProgressListener(StreamingQueryListener):
    """Persist one normalized record per query lifecycle event."""

    def __init__(self, spark, config: ObservabilityConfig) -> None:
        self._spark = spark
        self._config = config

    # -- persistence ---------------------------------------------------------
    def _append(
        self,
        event_type: str,
        payload: Mapping[str, Any] | str,
        exception: str | None = None,
    ) -> None:
        """Best-effort append; telemetry must never break the stream."""
        try:
            row = build_metric_row(event_type, payload, self._config, exception)
            # query_name filter keeps one session's streams isolated.
            if self._config.query_name and row["query_name"] not in (
                None,
                self._config.query_name,
            ):
                return
            (
                self._spark.createDataFrame([row], schema=TELEMETRY_SCHEMA)
                .write.format("delta")
                .mode("append")
                .saveAsTable(self._config.telemetry_table)
            )
        except Exception as exc:  # noqa: BLE001 - telemetry is non-fatal
            print(
                f"[realtime_observability] telemetry append failed "
                f"({event_type}): {exc}",
                flush=True,
            )

    # -- StreamingQueryListener API ------------------------------------------
    def onQueryStarted(self, event) -> None:  # noqa: N802 - Spark API name
        self._append(
            EVENT_STARTED,
            {
                "id": str(event.id),
                "runId": str(event.runId),
                "name": event.name,
                "timestamp": datetime.now(timezone.utc).isoformat(),
            },
        )

    def onQueryProgress(self, event) -> None:  # noqa: N802 - Spark API name
        encoded = event.progress.json
        if callable(encoded):  # some runtimes expose json as a method
            encoded = encoded()
        self._append(EVENT_PROGRESS, encoded)

    def onQueryIdle(self, event) -> None:  # noqa: N802 - Spark API name
        self._append(
            EVENT_IDLE,
            {
                "id": str(event.id),
                "timestamp": datetime.now(timezone.utc).isoformat(),
            },
        )

    def onQueryTerminated(self, event) -> None:  # noqa: N802 - Spark API name
        self._append(
            EVENT_TERMINATED,
            {
                "id": str(event.id),
                "runId": str(event.runId),
                "timestamp": datetime.now(timezone.utc).isoformat(),
            },
            exception=getattr(event, "exception", None),
        )


# Per-session registry so rerunning a notebook cell does not attach duplicate
# listeners (and so write duplicate metric rows). Keyed by the Spark session's
# identity plus the telemetry target.
_REGISTERED: dict[tuple[int, str], LakebaseProgressListener] = {}


def register_stream_listener(
    spark, config: ObservabilityConfig
) -> LakebaseProgressListener:
    """Attach a telemetry listener once per (session, telemetry_table).

    Idempotent: a second call with the same session and telemetry target
    returns the already-registered listener instead of adding another.
    """
    key = (id(spark), config.telemetry_table)
    existing = _REGISTERED.get(key)
    if existing is not None:
        return existing

    listener = LakebaseProgressListener(spark, config)
    spark.streams.addListener(listener)
    _REGISTERED[key] = listener
    return listener


def unregister_stream_listener(spark, config: ObservabilityConfig) -> None:
    """Detach a previously registered listener, if present."""
    key = (id(spark), config.telemetry_table)
    listener = _REGISTERED.pop(key, None)
    if listener is not None:
        try:
            spark.streams.removeListener(listener)
        except Exception:  # noqa: BLE001 - best-effort teardown
            pass
