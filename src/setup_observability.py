# Databricks notebook source
# MAGIC %md
# MAGIC # Realtime Observability — SQL layer setup
# MAGIC
# MAGIC Creates (idempotently) the listener telemetry table and the normalized
# MAGIC health views that the dashboard and the native Databricks SQL Alerts read:
# MAGIC
# MAGIC - `stream_progress_metrics` (table) — listener evidence from notebook streams
# MAGIC - `event_log_raw` (view) — projection over the published pipeline event log
# MAGIC - `pipeline_update_health` (view) — update state + duration
# MAGIC - `pipeline_flow_health` (view) — flow status, backlog, quality
# MAGIC - `pipeline_stream_health` (view) — streaming progress emitted inside a pipeline
# MAGIC
# MAGIC All object names are parameterized by `catalog`/`schema`; the published
# MAGIC event-log source is passed as `event_log_source`. View creation is
# MAGIC resilient — a view whose source is not yet published is skipped with a
# MAGIC clear message instead of failing the whole run (the telemetry table and
# MAGIC its alert still deploy).

# COMMAND ----------
# Parameters
import sys

dbutils.widgets.text("catalog", "example_test")  # noqa: F821
dbutils.widgets.text("schema", "realtime_observability")  # noqa: F821
dbutils.widgets.text(  # noqa: F821
    # One table, or a comma-separated list — one published event-log table per
    # Spark Declarative pipeline. They are UNION ALL-ed into event_log_raw.
    "event_log_source",
    "example_test.sample_bronze_realtime.event_log_sample_lakepayload",
)
# Deployed package root (passed by the job as ${workspace.file_path}/src) so we
# can import the reusable package instead of re-defining its SQL here.
dbutils.widgets.text("src_dir", "")  # noqa: F821

catalog = dbutils.widgets.get("catalog")  # noqa: F821
schema = dbutils.widgets.get("schema")  # noqa: F821
event_log_source = dbutils.widgets.get("event_log_source")  # noqa: F821
src_dir = dbutils.widgets.get("src_dir")  # noqa: F821

# One published event-log table per declarative pipeline (comma-separated).
event_log_sources = [s.strip() for s in event_log_source.split(",") if s.strip()]

# Put the deployed src dir on the path, then import the single source of truth
# for the event_log_raw projection. Fail loudly if it is missing — that means
# the deploy did not sync the package, which we want to see, not paper over.
if src_dir and src_dir not in sys.path:
    sys.path.insert(0, src_dir)
from realtime_observability.pipeline_events import event_log_raw_sql  # noqa: E402

fqs = f"{catalog}.{schema}"
print(f"[setup] target schema = {fqs}")
print(f"[setup] event-log source(s) = {event_log_sources}")
print(f"[setup] src_dir = {src_dir or '(not set — relying on existing sys.path)'}")

# COMMAND ----------
# Schemas are provisioned via terraform. Attempt a guarded create so a personal
# dev workspace is self-serve, but degrade to clear guidance where the deploying
# identity lacks CREATE SCHEMA (test/prod service principals) — DDL for the
# schema itself belongs in terraform/schemas.tf, not here.
try:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {fqs}")
    print(f"[setup] schema {fqs} present")
except Exception as exc:  # noqa: BLE001
    print(
        f"[setup] could not ensure schema {fqs} ({exc}). "
        "Provision it via terraform/schemas.tf before deploying this bundle."
    )

# COMMAND ----------
# Step 2 — listener telemetry table. Column names/types are the write contract
# shared with realtime_observability.listener.TELEMETRY_SCHEMA.
spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {fqs}.stream_progress_metrics (
      event_type STRING,
      query_name STRING,
      query_id STRING,
      run_id STRING,
      event_timestamp TIMESTAMP,
      batch_id BIGINT,
      batch_duration_ms BIGINT,
      num_input_rows BIGINT,
      input_rows_per_second DOUBLE,
      processed_rows_per_second DOUBLE,
      duration_ms_json STRING,
      state_operators_json STRING,
      sources_json STRING,
      raw_event_json STRING,
      exception STRING
    )
    USING DELTA
    """
)
print(f"[setup] table {fqs}.stream_progress_metrics ready")

# COMMAND ----------
# View DDL. Each is created independently and failures are isolated: a view
# whose source (the published event log) does not yet exist is reported and
# skipped rather than aborting the run.

VIEW_DDL = {
    # Step 4 — raw event-log projection. Built by the package so the column
    # contract has a single definition (guarded by test_pipeline_event_parsing).
    # Retains the raw `details` payload and the whole `origin` struct the
    # operational views depend on.
    "event_log_raw": event_log_raw_sql(event_log_sources, f"{fqs}.event_log_raw"),
    # Step 5 — pipeline update health (latest state + duration per update).
    "pipeline_update_health": f"""
        CREATE OR REPLACE VIEW {fqs}.pipeline_update_health AS
        WITH latest_update_state AS (
          SELECT
            origin.pipeline_id AS pipeline_id,
            origin.pipeline_name AS pipeline_name,
            origin.update_id AS update_id,
            FROM_JSON(
              details,
              'struct<update_progress: struct<state: string>>'
            ).update_progress.state AS update_state,
            timestamp,
            ROW_NUMBER() OVER (
              PARTITION BY origin.update_id
              ORDER BY timestamp DESC
            ) AS row_number
          FROM {fqs}.event_log_raw
          WHERE event_type = 'update_progress'
        ), update_durations AS (
          SELECT
            origin.pipeline_id AS pipeline_id,
            origin.pipeline_name AS pipeline_name,
            origin.update_id AS update_id,
            MIN(CASE WHEN event_type = 'create_update' THEN timestamp END) AS start_time,
            MAX(CASE
              WHEN event_type = 'update_progress'
               AND FROM_JSON(
                 details,
                 'struct<update_progress: struct<state: string>>'
               ).update_progress.state IN ('COMPLETED', 'FAILED', 'CANCELED')
              THEN timestamp
            END) AS end_time
          FROM {fqs}.event_log_raw
          WHERE event_type IN ('create_update', 'update_progress')
            AND origin.update_id IS NOT NULL
          GROUP BY
            origin.pipeline_id,
            origin.pipeline_name,
            origin.update_id
        )
        SELECT
          s.pipeline_id,
          s.pipeline_name,
          s.update_id,
          d.start_time,
          COALESCE(d.end_time, CURRENT_TIMESTAMP()) AS end_time,
          ROUND(
            TIMESTAMPDIFF(
              MILLISECOND,
              d.start_time,
              COALESCE(d.end_time, CURRENT_TIMESTAMP())
            ) / 1000
          ) AS duration_seconds,
          s.update_state
        FROM latest_update_state s
        JOIN update_durations d
          ON s.pipeline_id = d.pipeline_id
         AND s.update_id = d.update_id
        WHERE s.row_number = 1
    """,
    # Step 5 — pipeline flow health and backlog.
    "pipeline_flow_health": f"""
        CREATE OR REPLACE VIEW {fqs}.pipeline_flow_health AS
        SELECT
          origin.pipeline_name AS pipeline_name,
          origin.pipeline_id AS pipeline_id,
          origin.update_id AS update_id,
          origin.flow_name AS flow_name,
          timestamp,
          details:flow_progress.status AS flow_status,
          TRY_CAST(details:flow_progress.metrics.num_output_rows AS BIGINT) AS output_rows,
          TRY_CAST(details:flow_progress.metrics.num_upserted_rows AS BIGINT) AS upserted_rows,
          TRY_CAST(details:flow_progress.metrics.num_deleted_rows AS BIGINT) AS deleted_rows,
          TRY_CAST(details:flow_progress.data_quality.dropped_records AS BIGINT) AS dropped_records,
          TRY_CAST(details:flow_progress.metrics.backlog_bytes AS DOUBLE) AS backlog_bytes,
          TRY_CAST(details:flow_progress.metrics.backlog_files AS DOUBLE) AS backlog_files
        FROM {fqs}.event_log_raw
        WHERE event_type = 'flow_progress'
          AND origin.flow_name IS NOT NULL
    """,
    # Step 5 — pipeline stream health.
    "pipeline_stream_health": f"""
        CREATE OR REPLACE VIEW {fqs}.pipeline_stream_health AS
        SELECT
          origin.pipeline_name AS pipeline_name,
          origin.pipeline_id AS pipeline_id,
          origin.update_id AS update_id,
          origin.flow_name AS flow_name,
          timestamp,
          PARSE_JSON(
            GET_JSON_OBJECT(details, '$.stream_progress.progress_json')
          ) AS stream_progress_json
        FROM {fqs}.event_log_raw
        WHERE event_type = 'stream_progress'
    """,
}

# event_log_raw must come first — the other views select from it.
failures = {}
for name in (
    "event_log_raw",
    "pipeline_update_health",
    "pipeline_flow_health",
    "pipeline_stream_health",
):
    try:
        spark.sql(VIEW_DDL[name])
        print(f"[setup] view {fqs}.{name} created")
    except Exception as exc:  # noqa: BLE001
        failures[name] = str(exc)
        print(f"[setup] SKIPPED view {fqs}.{name}: {exc}")

# COMMAND ----------
if failures:
    print(
        "[setup] completed with skipped views (likely the published event-log "
        f"source {event_log_source} is not available in this environment):"
    )
    for name, err in failures.items():
        print(f"  - {name}: {err.splitlines()[0] if err else ''}")
else:
    print("[setup] all telemetry objects created successfully")

dbutils.notebook.exit(  # noqa: F821
    "Success" if not failures else f"PartialSuccess: skipped {sorted(failures)}"
)
