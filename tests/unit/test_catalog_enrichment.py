"""Unit tests for catalog enrichment (Silver join) — T023 (US3)."""
from datetime import datetime, timedelta, timezone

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
    StructField("event_id",       StringType(),    nullable=True),
    StructField("session_id",     StringType(),    nullable=True),
    StructField("product_id",     StringType(),    nullable=True),
    StructField("event_type",     StringType(),    nullable=True),
    StructField("event_timestamp", TimestampType(), nullable=True),
    StructField("ingested_at",    TimestampType(), nullable=True),
])

CATALOG_SCHEMA = StructType([
    StructField("product_id",           StringType(),      nullable=True),
    StructField("product_name",         StringType(),      nullable=True),
    StructField("product_category",     StringType(),      nullable=True),
    StructField("product_subcategory",  StringType(),      nullable=True),
    StructField("product_price",        DecimalType(10, 2), nullable=True),
    StructField("product_availability", StringType(),      nullable=True),
])


def _enrich(spark, bronze_rows, catalog_rows):
    """Apply the LEFT OUTER broadcast join and enrichment flags."""
    from decimal import Decimal
    bronze_df  = spark.createDataFrame(bronze_rows, schema=BRONZE_SCHEMA)
    catalog_df = spark.createDataFrame(catalog_rows, schema=CATALOG_SCHEMA)

    silver_df = (
        bronze_df
        .join(F.broadcast(catalog_df), on="product_id", how="left")
        .withColumn("_catalog_miss", F.col("product_name").isNull())
        .withColumn(
            "_late_beyond_window",
            (F.unix_timestamp(F.col("ingested_at")) - F.unix_timestamp(F.col("event_timestamp"))) > 3600,
        )
        .withColumn("enriched_at", F.current_timestamp())
    )
    return silver_df


def _event(i, product_id="SKU-001", offset_seconds=0):
    ts = BASE_TS + timedelta(seconds=offset_seconds)
    return {
        "event_id":        f"evt-{i:04d}",
        "session_id":      f"sess-{i:04d}",
        "product_id":      product_id,
        "event_type":      "view",
        "event_timestamp": BASE_TS,
        "ingested_at":     ts,
    }


CATALOG_ROW = {
    "product_id":           "SKU-001",
    "product_name":         "Widget Pro",
    "product_category":     "Electronics",
    "product_subcategory":  "Gadgets",
    "product_price":        9.99,
    "product_availability": "in_stock",
}


def test_matching_product_enriched(spark):
    silver = _enrich(spark, [_event(1)], [CATALOG_ROW])
    row = silver.first()
    assert row["product_name"] == "Widget Pro"
    assert row["product_category"] == "Electronics"
    assert row["_catalog_miss"] is False


def test_catalog_miss_flagged(spark):
    silver = _enrich(spark, [_event(1, product_id="SKU-UNKNOWN")], [CATALOG_ROW])
    row = silver.first()
    assert row["_catalog_miss"] is True
    assert row["product_name"] is None


def test_catalog_miss_not_quarantined(spark):
    silver = _enrich(spark, [_event(1, product_id="SKU-UNKNOWN")], [CATALOG_ROW])
    assert silver.count() == 1  # event in Silver, not removed


def test_enriched_fields_correct_values(spark):
    silver = _enrich(spark, [_event(1)], [CATALOG_ROW])
    row = silver.first()
    assert row["product_category"] == "Electronics"
    assert row["product_availability"] == "in_stock"
    from decimal import Decimal
    assert float(row["product_price"]) == pytest.approx(9.99)


def test_late_arrival_flag_set_correctly(spark):
    # 3601 seconds late → _late_beyond_window = True
    late_event   = _event(1, offset_seconds=3601)
    # 30 seconds late → _late_beyond_window = False
    timely_event = _event(2, offset_seconds=30)

    silver = _enrich(spark, [late_event, timely_event], [CATALOG_ROW])
    late_row   = silver.filter(F.col("event_id") == "evt-0001").first()
    timely_row = silver.filter(F.col("event_id") == "evt-0002").first()

    assert late_row["_late_beyond_window"] is True
    assert timely_row["_late_beyond_window"] is False
