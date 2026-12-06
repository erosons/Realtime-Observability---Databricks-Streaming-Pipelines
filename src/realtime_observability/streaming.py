"""Lakebase native PostgreSQL sink helper.

Thin wrapper that validates the streaming contract (a durable checkpoint and a
genuinely streaming DataFrame) and starts the native ``postgresql`` sink. The
listener must already be registered before the returned query starts producing
progress events.
"""

from __future__ import annotations

from typing import Any


def start_lakebase_stream(
    output_df,
    *,
    query_name: str,
    checkpoint_location: str,
    target_table: str | None = None,
    endpoint: str | None = None,
    database: str | None = None,
    dbtable: str | None = None,
    upsert_key: str | None = None,
    output_mode: str = "update",
    realtime_trigger: str | None = None,
    processing_trigger: str | None = None,
    batch_interval: str = "100 milliseconds",
    batch_size: str = "1000",
    extra_options: dict[str, Any] | None = None,
):
    """Start and return the Lakebase native PostgreSQL sink query.

    Two connection modes are supported, matching the realtime_data_ingestion
    workload:

    * UC-table mode: pass ``target_table`` (a UC name backed by Lakebase); the
      query is started with ``.toTable(target_table)``.
    * Endpoint mode: pass ``endpoint``, ``database`` and ``dbtable`` for the
      non-UC path, started with ``.start()``.

    Args:
        output_df: The streaming DataFrame to sink.
        query_name: Stable query name; must match ``ObservabilityConfig.query_name``
            when a filter is used so telemetry is attributed correctly.
        checkpoint_location: Durable checkpoint path. A temporary checkpoint is
            never acceptable for a production stream.
        realtime_trigger: When set, uses ``trigger(realTime=...)`` (Real-Time
            Mode). Mutually exclusive with ``processing_trigger``.
        processing_trigger: When set, uses ``trigger(processingTime=...)``.

    Raises:
        ValueError: if the DataFrame is not streaming, the checkpoint is
            missing, or neither a UC table nor a full endpoint target is given.
    """
    if not getattr(output_df, "isStreaming", False):
        raise ValueError("output_df must be a streaming DataFrame")
    if not checkpoint_location:
        raise ValueError(
            "checkpoint_location is required; a production stream must use a "
            "durable, access-controlled checkpoint"
        )

    endpoint_mode = bool(endpoint and database and dbtable)
    if not target_table and not endpoint_mode:
        raise ValueError(
            "provide either target_table (UC mode) or endpoint+database+dbtable "
            "(endpoint mode)"
        )

    writer = (
        output_df.writeStream.queryName(query_name)
        .format("postgresql")
        .outputMode(output_mode)
        .option("checkpointLocation", checkpoint_location)
        .option("batchinterval", batch_interval)
        .option("batchsize", batch_size)
    )

    if endpoint_mode:
        writer = (
            writer.option("endpoint", endpoint)
            .option("database", database)
            .option("dbtable", dbtable)
        )
    if upsert_key:
        writer = writer.option("upsertkey", upsert_key)
    for key, value in (extra_options or {}).items():
        writer = writer.option(key, value)

    if realtime_trigger and processing_trigger:
        raise ValueError(
            "pass only one of realtime_trigger or processing_trigger"
        )
    if realtime_trigger:
        writer = writer.trigger(realTime=realtime_trigger)
    elif processing_trigger:
        writer = writer.trigger(processingTime=processing_trigger)

    if endpoint_mode:
        return writer.start()
    return writer.toTable(target_table)
