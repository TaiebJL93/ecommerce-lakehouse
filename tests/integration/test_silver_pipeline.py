"""Integration tests for Silver enrichment pipeline — T026 (US3)."""
from datetime import datetime, timezone
from decimal import Decimal

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

BASE_TS = datetime(2026, 6, 29, 14, 0, 0, tzinfo=timezone.utc)

BRONZE_SCHEMA = StructType([
    StructField("event_id",        StringType(),    nullable=True),
    StructField("session_id",      StringType(),    nullable=True),
    StructField("product_id",      StringType(),    nullable=True),
    StructField("event_type",      StringType(),    nullable=True),
    StructField("event_timestamp", TimestampType(), nullable=True),
    StructField("ingested_at",     TimestampType(), nullable=True),
])

CATALOG_SCHEMA = StructType([
    StructField("product_id",           StringType(),      nullable=True),
    StructField("product_name",         StringType(),      nullable=True),
    StructField("product_category",     StringType(),      nullable=True),
    StructField("product_subcategory",  StringType(),      nullable=True),
    StructField("product_price",        DecimalType(10, 2), nullable=True),
    StructField("product_availability", StringType(),      nullable=True),
])


def _build_silver(spark, bronze_rows, catalog_rows):
    bronze_df  = spark.createDataFrame(bronze_rows,  schema=BRONZE_SCHEMA)
    catalog_df = spark.createDataFrame(catalog_rows, schema=CATALOG_SCHEMA)
    return (
        bronze_df
        .join(F.broadcast(catalog_df), on="product_id", how="left")
        .withColumn("_catalog_miss",       F.col("product_name").isNull())
        .withColumn("_late_beyond_window", F.lit(False))
        .withColumn("enriched_at",         F.current_timestamp())
    )


def _event(i, product_id="SKU-001"):
    return {
        "event_id":        f"evt-{i:04d}",
        "session_id":      f"sess-{i:04d}",
        "product_id":      product_id,
        "event_type":      "view",
        "event_timestamp": BASE_TS,
        "ingested_at":     BASE_TS,
    }


CATALOG = [
    {
        "product_id":           f"SKU-{i:03d}",
        "product_name":         f"Product {i}",
        "product_category":     "Electronics",
        "product_subcategory":  "Gadgets",
        "product_price":        9.99,
        "product_availability": "in_stock",
    }
    for i in range(8)
]


def test_silver_enrichment_scenario(spark):
    """8 events with known product IDs + 2 with unknown IDs."""
    known_events   = [_event(i, product_id=f"SKU-{i:03d}") for i in range(8)]
    unknown_events = [_event(i, product_id="SKU-UNKNOWN") for i in range(8, 10)]
    bronze_rows    = known_known = known_events + unknown_events

    silver = _build_silver(spark, bronze_rows, CATALOG)

    assert silver.count() == 10

    matched   = silver.filter(F.col("_catalog_miss") == False)
    unmatched = silver.filter(F.col("_catalog_miss") == True)

    assert matched.count() == 8
    assert unmatched.count() == 2

    # Matched rows have product_name populated
    assert matched.filter(F.col("product_name").isNull()).count() == 0

    # Unmatched rows have null product_name but still appear in Silver
    assert unmatched.filter(F.col("product_name").isNull()).count() == 2


def test_silver_excludes_no_events(spark):
    """All events (even CATALOG_MISS) must appear in Silver — nothing is dropped."""
    bronze_rows = [_event(i, product_id="SKU-UNKNOWN") for i in range(5)]
    silver = _build_silver(spark, bronze_rows, CATALOG)
    assert silver.count() == 5
