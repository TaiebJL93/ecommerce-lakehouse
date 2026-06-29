# Research: Real-Time Clickstream Lakehouse Pipeline

**Phase**: 0 — Pre-Design Research
**Date**: 2026-06-29
**Feature**: [spec.md](spec.md) | **Plan**: [plan.md](plan.md)

## Decision 1: Notebook Execution Model (Streaming vs. Micro-Batch)

**Decision**: Micro-batch scheduled notebooks, not continuous structured streaming.

**Rationale**: Fabric Eventstream delivers events to a Lakehouse Delta table (or files) continuously. The Bronze notebook reads new data from that landing table on a scheduled trigger (every 5 minutes via Fabric Data Pipeline). This avoids long-running streaming jobs that are harder to monitor, restart, and test in Fabric's current compute model. Silver runs every 15 minutes; Gold runs every 30 minutes (offset to run after Silver completes).

**Alternatives considered**:
- *Continuous Spark Structured Streaming*: Possible in Fabric, but long-running Spark sessions incur higher cost and lose state on executor restart. Micro-batch achieves the same ≤5-minute latency SLA (SC-001) without stateful checkpointing complexity.
- *Fabric Real-Time Intelligence (KQL)*: Better suited for sub-second latency requirements; this pipeline's 5-minute SLA does not justify the additional complexity.

---

## Decision 2: Fabric Notebook Git Integration Format

**Decision**: Store notebooks in Fabric Git Integration format — each notebook is a folder `<DisplayName>.Notebook/` containing `notebook-content.py` (PySpark source) and `.platform` (JSON metadata).

**Rationale**: When a Fabric workspace is connected to GitHub or Azure DevOps via Fabric's Git integration, it syncs workspace items in this exact folder structure. Using this format from the start means the repo can be directly connected to a Fabric workspace without manual conversion.

**`.platform` file schema** (required by Fabric Git sync):
```json
{
  "$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
  "metadata": {
    "type": "Notebook",
    "displayName": "<NotebookDisplayName>",
    "description": "<Optional description>"
  },
  "config": {
    "version": "2.0",
    "logicalId": "<UUID-v4>"
  }
}
```

**`notebook-content.py` header** (required by Fabric/Synapse PySpark kernel):
```python
# Fabric notebook source

# METADATA ********************
# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "<LakehouseID>",
# META       "default_lakehouse_name": "ClickstreamLakehouse"
# META     }
# META   }
# META }
```

**Alternatives considered**:
- *`.ipynb` format*: Supported but produces large JSON files with cell outputs committed to Git. The `.py` format is cleaner for diffs and code review.
- *Databricks notebook format (`# Databricks notebook source`)*: Not compatible with Fabric; Fabric uses `# Fabric notebook source`.

---

## Decision 3: Catalog Join Strategy

**Decision**: Broadcast join (`F.broadcast(catalog_df)`) — LEFT OUTER semantics — for Silver enrichment.

**Rationale**: Product catalogs for typical e-commerce platforms range from thousands to low millions of SKUs. At ~100 bytes per catalog row, even 10M products = ~1GB, well within Fabric Spark's broadcast threshold (default 10MB, configurable up to 8GB with `spark.sql.autoBroadcastJoinThreshold`). Broadcasting the catalog to every executor eliminates the shuffle join overhead and is 3–10x faster for fact-dimension joins of this shape.

LEFT OUTER join is required by FR-007 and FR-008: all events must appear in Silver, even when `product_id` is absent from the catalog (CATALOG_MISS flag).

**Exact join operation**:
```python
silver_df = (
    validated_bronze_df
    .join(broadcast(catalog_df), on="product_id", how="left")
    .withColumn("_catalog_miss", col("product_name").isNull())
)
```

**Alternatives considered**:
- *Sort-merge join*: Correct but 5–10x slower for this access pattern; only necessary if catalog exceeds broadcast limit.
- *INNER join*: Drops CATALOG_MISS events — violates FR-008.
- *Lookup via `mapPartitions`*: Overly complex when broadcast join handles the same case natively.

---

## Decision 4: Deduplication Strategy

**Decision**: Delta Lake `MERGE INTO` (upsert) keyed on `event_id` for Bronze and Silver writes, with a `dropDuplicates("event_id")` within each micro-batch before the merge.

**Rationale**: Delta Lake's `MERGE INTO` guarantees idempotent upserts — if the same `event_id` arrives in a later batch, the existing row is not overwritten (using `WHEN NOT MATCHED INSERT` only, no `WHEN MATCHED UPDATE`). Within a single micro-batch, `dropDuplicates` removes intra-batch duplicates before the merge. This satisfies SC-010 (only one record per event_id in Silver/Gold).

**Pattern**:
```python
from delta.tables import DeltaTable

bronze_table = DeltaTable.forName(spark, "ClickstreamLakehouse.bronze_events")
bronze_table.alias("target").merge(
    new_batch_df.alias("source"),
    "target.event_id = source.event_id"
).whenNotMatchedInsertAll().execute()
```

**Alternatives considered**:
- *`overwrite` mode with `replaceWhere`*: Cannot handle deduplication across batches without full partition scans.
- *Window function `ROW_NUMBER()` on historical table*: Expensive full-table scan on every batch — not viable at scale.

---

## Decision 5: Schema Change Detection and Handling

**Decision**: Compare incoming DataFrame columns against a versioned expected schema set at notebook load time. Deviations are classified as additive (new columns) or breaking (missing required columns). Additive changes log a warning and strip unknown columns before writing. Breaking changes quarantine the affected event with code `SCHEMA_BREAKING_CHANGE`.

**Rationale**: Forward-compatible schema evolution (additive) is the industry default for streaming pipelines (Postel's Law). Breaking changes (missing required fields) cannot be safely handled with defaults in all cases, so quarantine with a specific rejection code gives engineers visibility without silently corrupting data.

**Delta schema evolution**: Bronze and Silver tables use `mergeSchema=False` by default — the Delta table schema is locked to the version defined in `src/schemas/`. To promote a schema version, engineers update the StructType in `src/schemas/` and run a one-time schema migration notebook.

**Alternatives considered**:
- *`mergeSchema=True` on Delta write*: Automatically adds new columns but silently expands the table schema, making it harder to track what changed and when.
- *Halt pipeline on any schema change*: Too brittle for a production pipeline receiving third-party events.

---

## Decision 6: Testing Architecture

**Decision**: Pytest with a module-scoped local `SparkSession` for unit tests; integration tests run inside Fabric Notebooks against real Lakehouse paths.

**Rationale**: Local SparkSession (no Hadoop dependencies beyond local mode) runs in any CI environment without a cluster. Unit tests cover all transformation and validation logic. Integration tests validate end-to-end data flow using Fabric's actual storage and compute, run manually or via Fabric Pipeline as a separate test notebook.

**Unit test session fixture** (`tests/conftest.py`):
```python
import pytest
from pyspark.sql import SparkSession

@pytest.fixture(scope="module")
def spark():
    return (
        SparkSession.builder
        .master("local[2]")
        .appName("clickstream-tests")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
```

**Alternatives considered**:
- *Mocking the SparkSession*: Produces brittle tests that don't verify actual DataFrame transformations.
- *Only integration tests in Fabric*: Slow feedback loop; CI cannot run without Fabric access.

---

## Decision 7: Gold Aggregation Window

**Decision**: Aggregate by truncating `event_timestamp` to the nearest hour (`date_trunc("hour", event_timestamp)`). Late-arriving events (within 60 minutes of the hour boundary) trigger a Gold `MERGE INTO` to update the existing hour row. Events beyond 60 minutes reach Silver but set a `_late_beyond_window` flag and are excluded from Gold updates.

**Exact aggregation**:
```python
gold_df = (
    silver_df
    .withColumn("hour_key", date_trunc("hour", col("event_timestamp")))
    .groupBy("hour_key")
    .agg(
        count(when(col("event_type") == "view", 1)).alias("total_page_views"),
        countDistinct("session_id").alias("unique_sessions"),
        count(when(col("event_type") == "add_to_cart", 1)).alias("add_to_cart_count"),
        count(when(col("event_type") == "checkout", 1)).alias("checkout_count"),
        count(when(col("event_type") == "purchase", 1)).alias("order_count"),
        sum(when(col("event_type") == "purchase", col("product_price")).otherwise(lit(0))).alias("revenue"),
        count(when(col("_catalog_miss") == True, 1)).alias("catalog_miss_count"),
        count(when(col("_late_beyond_window") == True, 1)).alias("late_arrival_count"),
    )
    .withColumn(
        "conversion_rate",
        when(col("unique_sessions") > 0,
             col("order_count").cast("double") / col("unique_sessions").cast("double")
        ).otherwise(lit(0.0))
    )
    .withColumn("event_date", to_date(col("hour_key")))
    .withColumn("event_hour", hour(col("hour_key")))
    .withColumn("aggregated_at", current_timestamp())
)
```

**Alternatives considered**:
- *Spark Structured Streaming with event-time windows*: Manages late arrival via watermarks natively but requires a long-running session (see Decision 1).
- *Fixed 30-minute batch recompute of the last 2 hours*: Simpler but recomputes data that hasn't changed.
