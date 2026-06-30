# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse_name": "ClickstreamLakehouse"
# META     }
# META   }
# META }

# CELL ********************

# Bronze Ingestion Notebook
# Reads from Eventstream landing table → deduplicates → validates → writes to
# bronze_events (valid) and quarantine_events (invalid).
# Scheduled every 5 minutes via Fabric Data Pipeline.

# CELL ********************

import hashlib
import json
from functools import reduce

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# CELL ********************
# --- Configuration ---

LAKEHOUSE      = "ClickstreamLakehouse"
LANDING_TABLE  = f"{LAKEHOUSE}.eventstream_landing"
BRONZE_TABLE   = f"{LAKEHOUSE}.bronze_events"
QUARANTINE_TABLE = f"{LAKEHOUSE}.quarantine_events"

MANDATORY_FIELDS  = ["event_id", "session_id", "product_id", "event_type", "event_timestamp"]
VALID_EVENT_TYPES = frozenset({"view", "add_to_cart", "checkout", "purchase"})

EXPECTED_FIELDS = frozenset({
    "event_id", "session_id", "user_id", "product_id", "event_type",
    "event_timestamp", "page_url", "device_type", "channel", "properties"
})

# CELL ********************
# --- Step 1: Read incoming batch from Eventstream landing table ---

landing_df = spark.read.format("delta").table(LANDING_TABLE)

if landing_df.isEmpty():
    print("No new events in landing table. Exiting.")
    dbutils.notebook.exit("NO_DATA")

# CELL ********************
# --- Step 2: Schema change detection ---

incoming_fields  = frozenset(landing_df.columns)
added_fields     = incoming_fields - EXPECTED_FIELDS
removed_fields   = EXPECTED_FIELDS - incoming_fields
mandatory_set    = frozenset(MANDATORY_FIELDS)
is_breaking      = bool(removed_fields & mandatory_set)

schema_hash = hashlib.md5(str(sorted(incoming_fields)).encode()).hexdigest()[:8]

if added_fields:
    print(f"[SCHEMA] Additive change detected — new fields: {sorted(added_fields)}")
    # Strip unknown columns so the Bronze table schema stays locked
    landing_df = landing_df.select([c for c in landing_df.columns if c in EXPECTED_FIELDS])

if is_breaking:
    breaking_missing = sorted(removed_fields & mandatory_set)
    print(f"[SCHEMA] BREAKING change — required fields missing: {breaking_missing}")
    # Quarantine entire batch as schema-breaking; pipeline continues
    breaking_payload = landing_df.toJSON().collect()
    breaking_rows = [
        {
            "event_id":         None,
            "raw_payload":      p,
            "rejection_code":   "SCHEMA_BREAKING_CHANGE",
            "rejection_reason": f"Required fields absent from schema: {breaking_missing}",
            "rejected_at":      F.current_timestamp(),
            "rejected_date":    F.current_date(),
            "source_batch_id":  dbutils.notebook.entry_point.getJobId() or "manual",
        }
        for p in breaking_payload
    ]
    if breaking_rows:
        q_df = spark.createDataFrame(breaking_rows)
        DeltaTable.forName(spark, QUARANTINE_TABLE).alias("t") \
            .merge(q_df.alias("s"), "1=0") \
            .whenNotMatchedInsertAll() \
            .execute()
    print(f"[SCHEMA] {len(breaking_rows)} events quarantined as SCHEMA_BREAKING_CHANGE")
    dbutils.notebook.exit("SCHEMA_BREAKING_CHANGE")

# CELL ********************
# --- Step 3: Add pipeline metadata columns ---

batch_df = (
    landing_df
    .withColumn("ingested_at",           F.current_timestamp())
    .withColumn("event_date",            F.to_date(F.col("event_timestamp")))
    .withColumn("source_schema_version", F.lit(schema_hash))
)

# CELL ********************
# --- Step 4: Intra-batch deduplication (first-seen by ingested_at) ---

dedup_window = Window.partitionBy("event_id").orderBy(F.col("ingested_at").asc())
batch_df = (
    batch_df
    .withColumn("_row_num", F.row_number().over(dedup_window))
    .filter(F.col("_row_num") == 1)
    .drop("_row_num")
)

# CELL ********************
# --- Step 5: Validation ---

null_condition = reduce(
    lambda acc, field: acc | F.col(field).isNull(),
    MANDATORY_FIELDS,
    F.lit(False),
)
type_condition = ~F.col("event_type").isin(list(VALID_EVENT_TYPES))

batch_df = (
    batch_df
    .withColumn("_is_valid", ~(null_condition | type_condition))
    .withColumn(
        "_rejection_code",
        F.when(null_condition, F.lit("NULL_REQUIRED_FIELD"))
         .when(type_condition, F.lit("INVALID_EVENT_TYPE"))
         .otherwise(F.lit(None).cast("string")),
    )
    .withColumn(
        "_rejection_reason",
        F.when(
            null_condition,
            F.concat_ws(
                ", ",
                *[F.when(F.col(f).isNull(), F.lit(f)) for f in MANDATORY_FIELDS],
            ),
        )
         .when(
             type_condition,
             F.concat_ws("", F.lit("event_type '"), F.col("event_type"),
                         F.lit("' not in allowed set")),
         )
         .otherwise(F.lit(None).cast("string")),
    )
)

# CELL ********************
# --- Step 6: Split valid vs quarantine ---

valid_df    = batch_df.filter(F.col("_is_valid") == True)
invalid_df  = batch_df.filter(F.col("_is_valid") == False)

total_received  = batch_df.count()
valid_count     = valid_df.count()
invalid_count   = invalid_df.count()

print(f"[COUNTS] received={total_received}, valid={valid_count}, invalid={invalid_count}")

# CELL ********************
# --- Step 7: Write quarantine events ---

if invalid_count > 0:
    quarantine_df = (
        invalid_df
        .withColumn("raw_payload",     F.to_json(F.struct(*[c for c in invalid_df.columns
                                                             if not c.startswith("_")])))
        .withColumn("rejection_code",  F.col("_rejection_code"))
        .withColumn("rejection_reason", F.col("_rejection_reason"))
        .withColumn("rejected_at",     F.col("ingested_at"))
        .withColumn("rejected_date",   F.col("event_date"))
        .withColumn("source_batch_id", F.lit(None).cast("string"))
        .select("event_id", "raw_payload", "rejection_code", "rejection_reason",
                "rejected_at", "rejected_date", "source_batch_id")
    )
    DeltaTable.forName(spark, QUARANTINE_TABLE).alias("t") \
        .merge(quarantine_df.alias("s"), "1=0") \
        .whenNotMatchedInsertAll() \
        .execute()
    print(f"[QUARANTINE] {invalid_count} events written to quarantine_events")

# CELL ********************
# --- Step 8: Write valid events to Bronze via MERGE INTO (dedup across batches) ---

if valid_count > 0:
    DeltaTable.forName(spark, BRONZE_TABLE).alias("target") \
        .merge(valid_df.alias("source"), "target.event_id = source.event_id") \
        .whenNotMatchedInsertAll() \
        .execute()
    print(f"[BRONZE] {valid_count} valid events merged into bronze_events")

print("[DONE] Bronze ingestion complete")
