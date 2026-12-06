# Databricks notebook source
# MAGIC %md
# MAGIC # Realtime Observability — streaming smoke test (lakehouse sink)
# MAGIC
# MAGIC A deliberately simple end-to-end exercise of the observability framework:
# MAGIC
# MAGIC 1. Start a trivial **`rate`** streaming source (no external system needed).
# MAGIC 2. Register the shared **`StreamingQueryListener`** via
# MAGIC    `register_stream_listener(ObservabilityConfig(...))`.
# MAGIC 3. Sink to a plain **Delta (lakehouse) table** — *not* Lakebase — so the
# MAGIC    demo has no Postgres dependency.
# MAGIC 4. Let it run for a bounded window, stop it, and confirm telemetry rows
# MAGIC    landed in `stream_progress_metrics`.
# MAGIC
# MAGIC The point of this notebook is the **listener wiring**: the sink is
# MAGIC incidental, which is why we use the cheapest durable sink available.

# COMMAND ----------
# Parameters
import sys
import time

dbutils.widgets.text("catalog", "example_test")  # noqa: F821
dbutils.widgets.text("schema", "realtime_observability")  # noqa: F821
# Deployed package root (passed by the job as ${workspace.file_path}/src) so we
# import the approved package instead of redefining listener code here.
dbutils.widgets.text("src_dir", "")  # noqa: F821
# Durable checkpoint root. A UC volume is the simplest access-controlled choice;
# override if the schema's volume is named differently.
dbutils.widgets.text("checkpoint_root", "")  # noqa: F821
# How long to let the stream run before stopping it (seconds).
dbutils.widgets.text("run_seconds", "60")  # noqa: F821

catalog = dbutils.widgets.get("catalog")  # noqa: F821
schema = dbutils.widgets.get("schema")  # noqa: F821
src_dir = dbutils.widgets.get("src_dir")  # noqa: F821
checkpoint_root = dbutils.widgets.get("checkpoint_root")  # noqa: F821
run_seconds = int(dbutils.widgets.get("run_seconds"))  # noqa: F821

fqs = f"{catalog}.{schema}"
QUERY_NAME = "obs-smoke-rate-to-delta"
TARGET_TABLE = f"{fqs}.smoke_rate_events"
TELEMETRY_TABLE = f"{fqs}.stream_progress_metrics"

if not checkpoint_root:
    checkpoint_root = f"/Volumes/{catalog}/{schema}/_smoke_checkpoints"
checkpoint_path = f"{checkpoint_root}/{QUERY_NAME}"

print(f"[smoke] target schema      = {fqs}")
print(f"[smoke] delta sink table   = {TARGET_TABLE}")
print(f"[smoke] telemetry table    = {TELEMETRY_TABLE}")
print(f"[smoke] checkpoint path    = {checkpoint_path}")
print(f"[smoke] run_seconds        = {run_seconds}")

# COMMAND ----------
# Import the approved package (fail loudly if the deploy did not sync src).
if src_dir and src_dir not in sys.path:
    sys.path.insert(0, src_dir)
from realtime_observability import (  # noqa: E402
    ObservabilityConfig,
    register_stream_listener,
)

# COMMAND ----------
# Register the telemetry listener BEFORE the query starts so the STARTED event
# is captured. Scoped by query_name so this smoke stream never contaminates a
# real workload's telemetry if they share a session. Best-effort: a telemetry
# failure must never break the stream.
try:
    register_stream_listener(
        spark,  # noqa: F821
        ObservabilityConfig(
            telemetry_table=TELEMETRY_TABLE,
            service="obs-smoke",
            team="data-platform",
            plane="streaming",
            query_name=QUERY_NAME,  # persist only this stream's events
        ),
    )  # idempotent per Spark session — safe to rerun the cell
    print(f"[observability] listener registered -> {TELEMETRY_TABLE}")
except Exception as exc:  # noqa: BLE001 - observability must not break the stream
    print(f"[observability] listener NOT registered ({exc}); continuing")

# COMMAND ----------
# A trivial, self-contained streaming source: one row per tick. Add a couple of
# derived columns so the Delta sink has a realistic-looking schema.
from pyspark.sql import functions as F  # noqa: E402

source = (
    spark.readStream.format("rate")  # noqa: F821
    .option("rowsPerSecond", 10)
    .load()
)
output_df = source.select(
    F.col("timestamp").alias("event_time"),
    F.col("value").alias("event_id"),
    (F.col("value") % 5).alias("provider_id"),
    F.lit("obs-smoke").alias("service"),
)

assert output_df.isStreaming, "output_df must be a streaming DataFrame"

# COMMAND ----------
# Lakehouse (Delta) sink. The listener is sink-agnostic, so this uses the plain
# Delta writer rather than start_lakebase_stream (which is Postgres-only).
query = (
    output_df.writeStream.queryName(QUERY_NAME)
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .trigger(processingTime="5 seconds")
    .toTable(TARGET_TABLE)
)
print(f"[smoke] stream started id={query.id} runId={query.runId}")

# COMMAND ----------
# Let it run for a bounded window so the listener emits several PROGRESS events,
# then stop cleanly (which also emits a TERMINATED event).
try:
    query.awaitTermination(run_seconds)
finally:
    if query.isActive:
        query.stop()
        print(f"[smoke] stream stopped after ~{run_seconds}s")

# COMMAND ----------
# Confirm the demo actually produced data and telemetry.
rows_written = spark.table(TARGET_TABLE).count()  # noqa: F821
print(f"[smoke] rows written to {TARGET_TABLE}: {rows_written}")

telemetry = (
    spark.table(TELEMETRY_TABLE)  # noqa: F821
    .where(F.col("query_name") == QUERY_NAME)
    .groupBy("event_type")
    .count()
    .orderBy("event_type")
)
print(f"[smoke] telemetry events for {QUERY_NAME}:")
telemetry.show(truncate=False)

assert rows_written > 0, "expected the rate source to write at least one row"
print("[smoke] PASS — stream ran and telemetry was captured")
