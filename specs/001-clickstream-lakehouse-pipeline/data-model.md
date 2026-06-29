# Data Model: Real-Time Clickstream Lakehouse Pipeline

**Phase**: 1 — Design
**Date**: 2026-06-29
**Feature**: [spec.md](spec.md) | **Plan**: [plan.md](plan.md) | **Research**: [research.md](research.md)

All tables are Delta Lake format stored in `ClickstreamLakehouse` on OneLake. PySpark `StructType` definitions live in `src/schemas/`.

---

## Entity Relationship Overview

```
Fabric Eventstream
      │ (JSON events, near real-time)
      ▼
┌─────────────────────────┐
│  bronze_events           │  Raw immutable store + validation flags
│  (append-only, 90 days)  │
└────────────┬────────────┘
             │ validated events (_is_valid = True)
             ▼
┌─────────────────────────┐       ┌──────────────────────────┐
│  silver_events           │◄──────│  product_catalog          │
│  (enriched, 1 year)      │  LEFT │  (dimension, refreshed    │
└────────────┬────────────┘  OUTER │   ≥ daily)                │
             │               JOIN  └──────────────────────────┘
             ▼
┌─────────────────────────┐
│  gold_hourly_metrics     │  Pre-aggregated, indefinite retention
│  (hourly grain)          │
└─────────────────────────┘

┌─────────────────────────┐
│  quarantine_events       │  Rejected events (null fields / schema breaks)
│  (90-day retention)      │
└─────────────────────────┘
```

---

## Table 1: `bronze_events` (Raw Ingestion)

**Purpose**: Immutable append-only store of every received event. Preserves original payload. Carries validation flags; does NOT filter anything out — both valid and invalid events live here.

**Partitioning**: `PARTITIONED BY (event_date DATE)` — derived from `event_timestamp`

**PySpark StructType** (`src/schemas/bronze_events.py`):

```python
from pyspark.sql.types import (
    StructType, StructField,
    StringType, TimestampType, DateType, BooleanType
)

BRONZE_SCHEMA = StructType([
    # --- Mandatory event fields ---
    StructField("event_id",         StringType(),    nullable=False),
    StructField("session_id",       StringType(),    nullable=False),
    StructField("product_id",       StringType(),    nullable=False),
    StructField("event_type",       StringType(),    nullable=False),
    StructField("event_timestamp",  TimestampType(), nullable=False),

    # --- Optional event fields ---
    StructField("user_id",          StringType(),    nullable=True),  # null for anonymous
    StructField("page_url",         StringType(),    nullable=True),
    StructField("device_type",      StringType(),    nullable=True),  # web | mobile | tablet
    StructField("channel",          StringType(),    nullable=True),  # organic | paid | email | social
    StructField("properties",       StringType(),    nullable=True),  # JSON blob for extensibility

    # --- Pipeline metadata ---
    StructField("event_date",       DateType(),      nullable=False),  # partition column
    StructField("ingested_at",      TimestampType(), nullable=False),  # pipeline arrival time
    StructField("source_schema_version", StringType(), nullable=True), # detected schema hash/tag

    # --- Validation flags (set by 01_Bronze_Ingestion notebook) ---
    StructField("_is_valid",        BooleanType(),   nullable=False),
    StructField("_rejection_code",  StringType(),    nullable=True),   # NULL when valid
    StructField("_rejection_reason", StringType(),   nullable=True),   # NULL when valid
])
```

**Constraint notes**:
- `event_id` is the natural deduplication key; Delta MERGE uses `WHEN NOT MATCHED INSERT` only
- `event_date` is always derived from `event_timestamp` (never from `ingested_at`) to preserve event-time semantics
- `_is_valid = False` rows remain in Bronze for auditability but are never promoted to Silver

**Delta table properties**:
```sql
CREATE TABLE ClickstreamLakehouse.bronze_events
USING DELTA
PARTITIONED BY (event_date)
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact'   = 'true',
  'delta.logRetentionDuration'       = 'interval 90 days',
  'delta.deletedFileRetentionDuration' = 'interval 90 days'
);
```

---

## Table 2: `quarantine_events` (Rejected Events)

**Purpose**: Stores events that failed validation — null required fields or unrecoverable schema breaks. Engineers query this table to diagnose data quality issues and replay corrected events.

**Partitioning**: `PARTITIONED BY (rejected_date DATE)`

**PySpark StructType** (`src/schemas/quarantine_events.py`):

```python
from pyspark.sql.types import (
    StructType, StructField,
    StringType, TimestampType, DateType
)

QUARANTINE_SCHEMA = StructType([
    StructField("event_id",          StringType(),    nullable=True),   # may be null if event_id itself was null
    StructField("raw_payload",        StringType(),    nullable=False),  # full original JSON string
    StructField("rejection_code",     StringType(),    nullable=False),  # e.g. NULL_REQUIRED_FIELD
    StructField("rejection_reason",   StringType(),    nullable=False),  # human-readable description
    StructField("rejected_at",        TimestampType(), nullable=False),
    StructField("rejected_date",      DateType(),      nullable=False),  # partition column
    StructField("source_batch_id",    StringType(),    nullable=True),   # pipeline run ID for traceability
])
```

**Rejection codes** (exhaustive list):

| Code | Trigger Condition |
|------|-------------------|
| `NULL_REQUIRED_FIELD` | Any of `event_id`, `session_id`, `product_id`, `event_type`, `event_timestamp` is null |
| `INVALID_EVENT_TYPE` | `event_type` not in `{view, add_to_cart, checkout, purchase}` |
| `SCHEMA_BREAKING_CHANGE` | A required field is absent from the incoming schema (not just null — the column itself is missing) |
| `DUPLICATE_EVENT_ID` | `event_id` already exists in Bronze (logged only; not written to quarantine unless combined with another violation) |

---

## Table 3: `silver_events` (Enriched Events)

**Purpose**: Validated Bronze events enriched with product catalog attributes. The primary analytical table for session-level and product-level analysis.

**Partitioning**: `PARTITIONED BY (event_date DATE)`

**PySpark StructType** (`src/schemas/silver_events.py`):

```python
from pyspark.sql.types import (
    StructType, StructField,
    StringType, TimestampType, DateType, BooleanType, DecimalType
)

SILVER_SCHEMA = StructType([
    # --- Inherited from Bronze (validation columns dropped) ---
    StructField("event_id",         StringType(),      nullable=False),
    StructField("session_id",       StringType(),      nullable=False),
    StructField("product_id",       StringType(),      nullable=False),
    StructField("event_type",       StringType(),      nullable=False),
    StructField("event_timestamp",  TimestampType(),   nullable=False),
    StructField("user_id",          StringType(),      nullable=True),
    StructField("page_url",         StringType(),      nullable=True),
    StructField("device_type",      StringType(),      nullable=True),
    StructField("channel",          StringType(),      nullable=True),
    StructField("event_date",       DateType(),        nullable=False),

    # --- Catalog enrichment fields (null on CATALOG_MISS) ---
    StructField("product_name",         StringType(),         nullable=True),
    StructField("product_category",     StringType(),         nullable=True),
    StructField("product_subcategory",  StringType(),         nullable=True),
    StructField("product_price",        DecimalType(10, 2),   nullable=True),
    StructField("product_availability", StringType(),         nullable=True),  # in_stock | out_of_stock | discontinued

    # --- Enrichment metadata ---
    StructField("_catalog_miss",        BooleanType(),        nullable=False),
    StructField("_late_beyond_window",  BooleanType(),        nullable=False),  # True if > 60 min late
    StructField("enriched_at",          TimestampType(),      nullable=False),
])
```

**Silver enrichment join** (canonical PySpark operation):

```python
from pyspark.sql.functions import broadcast, col, current_timestamp, lit, unix_timestamp

# Load validated Bronze events not yet enriched (incremental)
bronze_valid = (
    spark.read.format("delta")
    .table("ClickstreamLakehouse.bronze_events")
    .filter(col("_is_valid") == True)
    .filter(col("event_date") >= current_date() - expr("INTERVAL 2 DAYS"))  # incremental window
)

# Load catalog snapshot (broadcast — assumed < 1 GB)
catalog = (
    spark.read.format("delta")
    .table("ClickstreamLakehouse.product_catalog")
    .select("product_id", "product_name", "product_category",
            "product_subcategory", "product_price", "product_availability")
)

# Late-arrival flag: events ingested more than 60 minutes after their event_timestamp
bronze_flagged = bronze_valid.withColumn(
    "_late_beyond_window",
    (unix_timestamp(col("ingested_at")) - unix_timestamp(col("event_timestamp"))) > 3600
)

# LEFT OUTER join — all events survive; catalog fields are null on miss
silver_df = (
    bronze_flagged
    .join(broadcast(catalog), on="product_id", how="left")
    .withColumn("_catalog_miss", col("product_name").isNull())
    .withColumn("enriched_at", current_timestamp())
    .drop("ingested_at", "source_schema_version", "_is_valid", "_rejection_code", "_rejection_reason")
)
```

---

## Table 4: `gold_hourly_metrics` (Aggregated Business Metrics)

**Purpose**: Pre-aggregated hourly business metrics optimized for Direct Lake Power BI consumption. One row per hour. Updated on late-arrival via `MERGE INTO`.

**Partitioning**: `PARTITIONED BY (event_date DATE)`

**PySpark StructType** (`src/schemas/gold_hourly_metrics.py`):

```python
from pyspark.sql.types import (
    StructType, StructField,
    TimestampType, DateType, IntegerType, LongType, DoubleType, DecimalType
)

GOLD_SCHEMA = StructType([
    StructField("hour_key",           TimestampType(),    nullable=False),  # e.g. 2026-06-29T14:00:00
    StructField("event_date",         DateType(),         nullable=False),  # partition column
    StructField("event_hour",         IntegerType(),      nullable=False),  # 0–23
    StructField("total_page_views",   LongType(),         nullable=False),
    StructField("unique_sessions",    LongType(),         nullable=False),
    StructField("add_to_cart_count",  LongType(),         nullable=False),
    StructField("checkout_count",     LongType(),         nullable=False),
    StructField("order_count",        LongType(),         nullable=False),
    StructField("conversion_rate",    DoubleType(),       nullable=False),  # order_count / unique_sessions
    StructField("revenue",            DecimalType(18, 2), nullable=False),
    StructField("catalog_miss_count", LongType(),         nullable=False),
    StructField("late_arrival_count", LongType(),         nullable=False),
    StructField("aggregated_at",      TimestampType(),    nullable=False),
])
```

**Gold aggregation and upsert** (canonical PySpark operation):

```python
from pyspark.sql.functions import (
    col, count, countDistinct, sum, when, date_trunc,
    hour, to_date, current_timestamp, lit
)
from delta.tables import DeltaTable

# Silver events for the current and previous hour (covers late arrivals)
silver_window = (
    spark.read.format("delta")
    .table("ClickstreamLakehouse.silver_events")
    .filter(col("event_timestamp") >= date_trunc("hour", current_timestamp() - expr("INTERVAL 2 HOURS")))
    .filter(col("_late_beyond_window") == False)  # exclude events beyond window from Gold
)

gold_new = (
    silver_window
    .withColumn("hour_key", date_trunc("hour", col("event_timestamp")))
    .groupBy("hour_key")
    .agg(
        count(when(col("event_type") == "view",        True)).alias("total_page_views"),
        countDistinct("session_id")                        .alias("unique_sessions"),
        count(when(col("event_type") == "add_to_cart", True)).alias("add_to_cart_count"),
        count(when(col("event_type") == "checkout",    True)).alias("checkout_count"),
        count(when(col("event_type") == "purchase",    True)).alias("order_count"),
        sum(when(col("event_type") == "purchase", col("product_price")).otherwise(lit(0)))
                                                           .alias("revenue"),
        count(when(col("_catalog_miss") == True,       True)).alias("catalog_miss_count"),
        count(when(col("_late_beyond_window") == True, True)).alias("late_arrival_count"),
    )
    .withColumn(
        "conversion_rate",
        when(col("unique_sessions") > 0,
             col("order_count").cast("double") / col("unique_sessions").cast("double")
        ).otherwise(lit(0.0))
    )
    .withColumn("event_date",    to_date(col("hour_key")))
    .withColumn("event_hour",    hour(col("hour_key")))
    .withColumn("aggregated_at", current_timestamp())
)

# Upsert into Gold — update existing hour rows on late arrivals
gold_table = DeltaTable.forName(spark, "ClickstreamLakehouse.gold_hourly_metrics")
(
    gold_table.alias("target")
    .merge(gold_new.alias("source"), "target.hour_key = source.hour_key")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)
```

---

## Dimension Table: `product_catalog`

**Purpose**: Product reference data used for Silver enrichment. Read-only from the pipeline's perspective; refreshed by a separate catalog sync process.

**Expected schema** (minimum required fields for enrichment):

```python
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DecimalType, TimestampType
)

CATALOG_SCHEMA = StructType([
    StructField("product_id",           StringType(),       nullable=False),  # join key
    StructField("product_name",         StringType(),       nullable=True),
    StructField("product_category",     StringType(),       nullable=True),
    StructField("product_subcategory",  StringType(),       nullable=True),
    StructField("product_price",        DecimalType(10, 2), nullable=True),
    StructField("product_availability", StringType(),       nullable=True),
    StructField("catalog_updated_at",   TimestampType(),    nullable=True),
])
```

---

## Validation Logic Reference

### Mandatory Fields Check (`src/utils/validation.py`)

```python
from functools import reduce
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

MANDATORY_FIELDS = ["event_id", "session_id", "product_id", "event_type", "event_timestamp"]
VALID_EVENT_TYPES = frozenset({"view", "add_to_cart", "checkout", "purchase"})

def validate_events(df: DataFrame) -> DataFrame:
    null_condition = reduce(
        lambda acc, field: acc | F.col(field).isNull(),
        MANDATORY_FIELDS,
        F.lit(False)
    )
    type_condition = ~F.col("event_type").isin(list(VALID_EVENT_TYPES))

    return (
        df
        .withColumn("_is_valid", ~(null_condition | type_condition))
        .withColumn(
            "_rejection_code",
            F.when(null_condition, F.lit("NULL_REQUIRED_FIELD"))
             .when(type_condition, F.lit("INVALID_EVENT_TYPE"))
             .otherwise(F.lit(None).cast("string"))
        )
        .withColumn(
            "_rejection_reason",
            F.when(null_condition,
                   F.concat_ws(", ",
                       *[F.when(F.col(f).isNull(), F.lit(f)) for f in MANDATORY_FIELDS]
                   ))
             .when(type_condition,
                   F.concat_ws("", F.lit("event_type '"), F.col("event_type"),
                               F.lit("' not in allowed set")))
             .otherwise(F.lit(None).cast("string"))
        )
    )
```

### Schema Change Detection (`src/utils/schema_detector.py`)

```python
from pyspark.sql import DataFrame
from typing import Dict, List

EXPECTED_FIELDS: frozenset = frozenset({
    "event_id", "session_id", "user_id", "product_id", "event_type",
    "event_timestamp", "page_url", "device_type", "channel", "properties"
})

def detect_schema_changes(df: DataFrame, expected: frozenset = EXPECTED_FIELDS) -> Dict:
    incoming = frozenset(df.columns)
    added    = incoming - expected
    removed  = expected - incoming
    return {
        "added":       sorted(added),
        "removed":     sorted(removed),
        "has_changes": bool(added or removed),
        "is_breaking": bool(removed & frozenset(["event_id", "session_id",
                                                   "product_id", "event_type",
                                                   "event_timestamp"])),
    }
```

### Deduplication (`src/utils/deduplication.py`)

```python
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

def deduplicate_by_event_id(df: DataFrame) -> DataFrame:
    window = Window.partitionBy("event_id").orderBy(F.col("ingested_at").asc())
    return (
        df
        .withColumn("_row_num", F.row_number().over(window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )
```

---

## State Transitions

```
Incoming JSON event
        │
        ▼
  Schema detection
        ├─── Breaking change ──────────────────► quarantine_events (SCHEMA_BREAKING_CHANGE)
        │
        ▼
  Mandatory field validation
        ├─── Null required field ─────────────► quarantine_events (NULL_REQUIRED_FIELD)
        ├─── Invalid event_type ──────────────► quarantine_events (INVALID_EVENT_TYPE)
        │
        ▼
  Deduplication
        ├─── Duplicate event_id ──────────────► logged; first-seen copy proceeds
        │
        ▼
  bronze_events (_is_valid = True)
        │
        ▼
  Catalog LEFT OUTER JOIN
        ├─── product_id not in catalog ───────► silver_events (_catalog_miss = True)
        ├─── product_id found ────────────────► silver_events (enriched)
        │
        ▼
  Late-arrival classification
        ├─── > 60 min late ───────────────────► silver_events (_late_beyond_window = True)
        │                                        (excluded from Gold aggregation)
        ▼
  gold_hourly_metrics (hourly MERGE INTO)
```
