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

# Data Quality Monitor Notebook
# Reads quarantine_events and bronze_events for today, computes validation metrics,
# displays a summary table, and exits with DATA_QUALITY_ALERT if invalid_rate > 5%
# so Fabric Pipeline can trigger downstream notifications.
# Satisfies FR-013 (quarantine queryable) and FR-014 (observable counts).
# Scheduled after each Bronze ingestion run via Fabric Data Pipeline.

# CELL ********************

from pyspark.sql import functions as F

# CELL ********************
# --- Configuration ---

LAKEHOUSE        = "ClickstreamLakehouse"
BRONZE_TABLE     = f"{LAKEHOUSE}.bronze_events"
QUARANTINE_TABLE = f"{LAKEHOUSE}.quarantine_events"
SILVER_TABLE     = f"{LAKEHOUSE}.silver_events"
ALERT_THRESHOLD  = 0.05  # 5% invalid rate triggers alert

today = F.current_date()

# CELL ********************
# --- Step 1: Bronze counts for today ---

bronze_today = (
    spark.read.format("delta").table(BRONZE_TABLE)
    .filter(F.col("event_date") == today)
)

total_received = bronze_today.count()
valid_count    = bronze_today.filter(F.col("_is_valid") == True).count()
invalid_count  = bronze_today.filter(F.col("_is_valid") == False).count()
invalid_rate   = (invalid_count / total_received) if total_received > 0 else 0.0

print(f"[BRONZE TODAY] total={total_received}, valid={valid_count}, invalid={invalid_count}")

# CELL ********************
# --- Step 2: Quarantine breakdown by rejection_code ---

quarantine_today = (
    spark.read.format("delta").table(QUARANTINE_TABLE)
    .filter(F.col("rejected_date") == today)
)

quarantine_count = quarantine_today.count()
rejection_breakdown = (
    quarantine_today
    .groupBy("rejection_code")
    .agg(F.count("*").alias("count"))
    .orderBy(F.col("count").desc())
)

print("\n[QUARANTINE BREAKDOWN]")
rejection_breakdown.show(truncate=False)

# CELL ********************
# --- Step 3: Silver CATALOG_MISS count ---

silver_today = (
    spark.read.format("delta").table(SILVER_TABLE)
    .filter(F.col("event_date") == today)
)

catalog_miss_count = silver_today.filter(F.col("_catalog_miss") == True).count()
silver_total       = silver_today.count()

print(f"[SILVER TODAY] total={silver_total}, catalog_miss={catalog_miss_count}")

# CELL ********************
# --- Step 4: Summary table display ---

from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

summary_schema = StructType([
    StructField("metric",  StringType(), nullable=False),
    StructField("value",   StringType(), nullable=False),
])

summary_rows = [
    ("total_received_today",  str(total_received)),
    ("valid_count",           str(valid_count)),
    ("invalid_count",         str(invalid_count)),
    ("invalid_rate_pct",      f"{invalid_rate * 100:.2f}%"),
    ("quarantine_count",      str(quarantine_count)),
    ("catalog_miss_count",    str(catalog_miss_count)),
    ("alert_threshold_pct",   f"{ALERT_THRESHOLD * 100:.1f}%"),
    ("alert_triggered",       str(invalid_rate > ALERT_THRESHOLD)),
]

summary_df = spark.createDataFrame(summary_rows, schema=summary_schema)
print("\n[DATA QUALITY SUMMARY]")
summary_df.show(truncate=False)

# CELL ********************
# --- Step 5: Alert exit if threshold exceeded ---

if invalid_rate > ALERT_THRESHOLD:
    alert_msg = (
        f"DATA_QUALITY_ALERT: invalid_rate={invalid_rate * 100:.2f}% "
        f"exceeds threshold of {ALERT_THRESHOLD * 100:.1f}%. "
        f"invalid_count={invalid_count}, total_received={total_received}"
    )
    print(f"\n[ALERT] {alert_msg}")
    # Exit with alert code — Fabric Pipeline can check this via activity output
    dbutils.notebook.exit("DATA_QUALITY_ALERT")
else:
    print(f"\n[OK] Data quality within threshold ({invalid_rate * 100:.2f}% < {ALERT_THRESHOLD * 100:.1f}%)")
    dbutils.notebook.exit("OK")
