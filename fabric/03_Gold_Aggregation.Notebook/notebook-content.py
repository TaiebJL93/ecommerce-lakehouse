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

# Gold Aggregation Notebook
# Groups Silver events by truncated hour, computes all business metrics,
# fills zero-event hours via time-spine, upserts into gold_hourly_metrics
# via Delta MERGE INTO (whenMatchedUpdateAll + whenNotMatchedInsertAll).
# Scheduled every 30 minutes via Fabric Data Pipeline.

# CELL ********************

from decimal import Decimal

from delta.tables import DeltaTable
from pyspark.sql import functions as F

# CELL ********************
# --- Configuration ---

LAKEHOUSE    = "ClickstreamLakehouse"
SILVER_TABLE = f"{LAKEHOUSE}.silver_events"
GOLD_TABLE   = f"{LAKEHOUSE}.gold_hourly_metrics"

# Processing window: current hour + previous 2 hours (covers late arrivals ≤ 60 min)
PROCESSING_WINDOW_HOURS = 2

# CELL ********************
# --- Step 1: Read Silver events within processing window ---
# Exclude _late_beyond_window events from Gold aggregation (they reach Silver but
# must not update Gold to prevent unbounded recomputation).

silver_window = (
    spark.read.format("delta").table(SILVER_TABLE)
    .filter(
        F.col("event_timestamp") >= F.date_trunc(
            "hour",
            F.current_timestamp() - F.expr(f"INTERVAL {PROCESSING_WINDOW_HOURS} HOURS"),
        )
    )
    .filter(F.col("_late_beyond_window") == False)
)

silver_count = silver_window.count()
print(f"[SILVER] {silver_count} events in processing window")

# CELL ********************
# --- Step 2: Generate time-spine for zero-event hour handling ---
# Ensures a Gold row exists for every hour in the window, even with zero events.

time_spine = (
    spark.range(PROCESSING_WINDOW_HOURS + 1)
    .select(
        F.date_trunc(
            "hour",
            F.current_timestamp() - F.expr("INTERVAL 1 HOURS") * F.col("id"),
        ).alias("hour_key")
    )
    .select(
        F.col("hour_key"),
        F.to_date(F.col("hour_key")).alias("event_date"),
        F.hour(F.col("hour_key")).alias("event_hour"),
    )
)

# CELL ********************
# --- Step 3: Aggregate Silver events by hour ---

if silver_count > 0:
    aggregated = (
        silver_window
        .withColumn("hour_key", F.date_trunc("hour", F.col("event_timestamp")))
        .groupBy("hour_key")
        .agg(
            F.count(F.when(F.col("event_type") == "view",        True)).alias("total_page_views"),
            F.countDistinct("session_id")                             .alias("unique_sessions"),
            F.count(F.when(F.col("event_type") == "add_to_cart", True)).alias("add_to_cart_count"),
            F.count(F.when(F.col("event_type") == "checkout",    True)).alias("checkout_count"),
            F.count(F.when(F.col("event_type") == "purchase",    True)).alias("order_count"),
            F.sum(
                F.when(F.col("event_type") == "purchase", F.col("product_price"))
                 .otherwise(F.lit(Decimal("0.00")))
            ).alias("revenue"),
            F.count(F.when(F.col("_catalog_miss") == True, True)).alias("catalog_miss_count"),
        )
    )
else:
    # Empty aggregation — all hours will come from time-spine with zeros
    from pyspark.sql.types import (
        DecimalType, LongType, TimestampType
    )
    aggregated = spark.createDataFrame([], schema=None)  # handled by time-spine join below

# CELL ********************
# --- Step 4: Left-join aggregated metrics onto time-spine (zero-fill) ---
# time-spine guarantees a row for every hour; agg columns default to 0 on miss.

if silver_count > 0:
    gold_df = (
        time_spine
        .join(aggregated, on="hour_key", how="left")
        .withColumn("total_page_views",   F.coalesce(F.col("total_page_views"),   F.lit(0).cast("long")))
        .withColumn("unique_sessions",    F.coalesce(F.col("unique_sessions"),    F.lit(0).cast("long")))
        .withColumn("add_to_cart_count",  F.coalesce(F.col("add_to_cart_count"),  F.lit(0).cast("long")))
        .withColumn("checkout_count",     F.coalesce(F.col("checkout_count"),     F.lit(0).cast("long")))
        .withColumn("order_count",        F.coalesce(F.col("order_count"),        F.lit(0).cast("long")))
        .withColumn("revenue",            F.coalesce(F.col("revenue"),            F.lit(Decimal("0.00"))))
        .withColumn("catalog_miss_count", F.coalesce(F.col("catalog_miss_count"), F.lit(0).cast("long")))
    )
else:
    gold_df = (
        time_spine
        .withColumn("total_page_views",   F.lit(0).cast("long"))
        .withColumn("unique_sessions",    F.lit(0).cast("long"))
        .withColumn("add_to_cart_count",  F.lit(0).cast("long"))
        .withColumn("checkout_count",     F.lit(0).cast("long"))
        .withColumn("order_count",        F.lit(0).cast("long"))
        .withColumn("revenue",            F.lit(Decimal("0.00")))
        .withColumn("catalog_miss_count", F.lit(0).cast("long"))
    )

# CELL ********************
# --- Step 5: Compute derived metrics and final columns ---

gold_df = (
    gold_df
    .withColumn(
        "conversion_rate",
        F.when(
            F.col("unique_sessions") > 0,
            F.col("order_count").cast("double") / F.col("unique_sessions").cast("double"),
        ).otherwise(F.lit(0.0)),
    )
    # late_arrival_count is always 0 in Gold (late events are excluded from this table)
    .withColumn("late_arrival_count", F.lit(0).cast("long"))
    .withColumn("aggregated_at",      F.current_timestamp())
)

# CELL ********************
# --- Step 6: Upsert into gold_hourly_metrics via MERGE INTO ---
# whenMatchedUpdateAll: updates existing rows on late-arrival re-runs
# whenNotMatchedInsertAll: inserts new hour rows

DeltaTable.forName(spark, GOLD_TABLE).alias("target") \
    .merge(gold_df.alias("source"), "target.hour_key = source.hour_key") \
    .whenMatchedUpdateAll() \
    .whenNotMatchedInsertAll() \
    .execute()

rows_written = gold_df.count()
print(f"[GOLD] {rows_written} hour rows upserted into gold_hourly_metrics")
print("[DONE] Gold aggregation complete")
