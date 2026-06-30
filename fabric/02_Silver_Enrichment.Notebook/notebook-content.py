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

# Silver Enrichment Notebook
# Reads validated Bronze events → LEFT OUTER broadcast join with product_catalog
# → flags CATALOG_MISS and late arrivals → writes to silver_events via MERGE INTO.
# Scheduled every 15 minutes via Fabric Data Pipeline.

# CELL ********************

from delta.tables import DeltaTable
from pyspark.sql import functions as F

# CELL ********************
# --- Configuration ---

LAKEHOUSE      = "ClickstreamLakehouse"
BRONZE_TABLE   = f"{LAKEHOUSE}.bronze_events"
CATALOG_TABLE  = f"{LAKEHOUSE}.product_catalog"
SILVER_TABLE   = f"{LAKEHOUSE}.silver_events"

LATE_ARRIVAL_SECONDS = 3600  # 60-minute window

# CELL ********************
# --- Step 1: Read validated Bronze events (incremental 2-day window) ---

bronze_df = (
    spark.read.format("delta").table(BRONZE_TABLE)
    .filter(F.col("_is_valid") == True)
    .filter(F.col("event_date") >= F.current_date() - F.expr("INTERVAL 2 DAYS"))
)

if bronze_df.isEmpty():
    print("No validated Bronze events in window. Exiting.")
    dbutils.notebook.exit("NO_DATA")

print(f"[BRONZE] Read {bronze_df.count()} validated events")

# CELL ********************
# --- Step 2: Load product catalog snapshot (broadcast — assumed < 1 GB) ---

catalog_df = (
    spark.read.format("delta").table(CATALOG_TABLE)
    .select(
        "product_id",
        "product_name",
        "product_category",
        "product_subcategory",
        "product_price",
        "product_availability",
    )
)

print(f"[CATALOG] Loaded {catalog_df.count()} catalog rows")

# CELL ********************
# --- Step 3: Add late-arrival flag before join ---

bronze_flagged = bronze_df.withColumn(
    "_late_beyond_window",
    (
        F.unix_timestamp(F.col("ingested_at"))
        - F.unix_timestamp(F.col("event_timestamp"))
    ) > LATE_ARRIVAL_SECONDS,
)

# CELL ********************
# --- Step 4: LEFT OUTER broadcast join on product_id ---

silver_df = (
    bronze_flagged
    .join(F.broadcast(catalog_df), on="product_id", how="left")
    .withColumn("_catalog_miss", F.col("product_name").isNull())
    .withColumn("enriched_at",   F.current_timestamp())
    # Drop Bronze-only columns not needed in Silver
    .drop(
        "ingested_at",
        "source_schema_version",
        "_is_valid",
        "_rejection_code",
        "_rejection_reason",
    )
)

catalog_miss_count = silver_df.filter(F.col("_catalog_miss") == True).count()
late_count         = silver_df.filter(F.col("_late_beyond_window") == True).count()
print(f"[SILVER] catalog_miss={catalog_miss_count}, late_beyond_window={late_count}")

# CELL ********************
# --- Step 5: Write to silver_events via MERGE INTO (dedup on event_id) ---

DeltaTable.forName(spark, SILVER_TABLE).alias("target") \
    .merge(silver_df.alias("source"), "target.event_id = source.event_id") \
    .whenNotMatchedInsertAll() \
    .execute()

print(f"[DONE] Silver enrichment complete — {silver_df.count()} rows written")
