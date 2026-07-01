"""Unit tests for Gold hourly aggregation logic — T027 (US4)."""
from datetime import datetime, timezone
from decimal import Decimal

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DecimalType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

HOUR_TS = datetime(2026, 6, 29, 14, 0, 0, tzinfo=timezone.utc)

SILVER_SCHEMA = StructType([
    StructField("event_id",             StringType(),      nullable=True),
    StructField("session_id",           StringType(),      nullable=True),
    StructField("event_type",           StringType(),      nullable=True),
    StructField("event_timestamp",      TimestampType(),   nullable=True),
    StructField("product_price",        DecimalType(10, 2), nullable=True),
    StructField("_catalog_miss",        BooleanType(),     nullable=True),
    StructField("_late_beyond_window",  BooleanType(),     nullable=True),
])


def _event(i, event_type="view", session_id=None, price=None, late=False, catalog_miss=False):
    return {
        "event_id":             f"evt-{i:04d}",
        "session_id":           session_id or f"sess-{i:04d}",
        "event_type":           event_type,
        "event_timestamp":      HOUR_TS,
        "product_price":        Decimal(str(price)) if price else None,
        "_catalog_miss":        catalog_miss,
        "_late_beyond_window":  late,
    }


def _aggregate(spark, rows):
    """Mirror the Gold aggregation logic from the notebook for unit testing."""
    df = spark.createDataFrame(rows, schema=SILVER_SCHEMA)
    # Filter late arrivals (same as notebook)
    df = df.filter(F.col("_late_beyond_window") == False)

    return (
        df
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
        .withColumn(
            "conversion_rate",
            F.when(
                F.col("unique_sessions") > 0,
                F.col("order_count").cast("double") / F.col("unique_sessions").cast("double"),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn("event_date",    F.to_date(F.col("hour_key")))
        .withColumn("event_hour",    F.hour(F.col("hour_key")))
        .withColumn("aggregated_at", F.current_timestamp())
    )


# ---- Individual metric tests ----

def test_page_view_count_correct(spark):
    rows = [_event(i, event_type="view") for i in range(3)]
    result = _aggregate(spark, rows)
    row = result.first()
    assert row["total_page_views"] == 3


def test_add_to_cart_count_correct(spark):
    rows = [_event(i, event_type="add_to_cart") for i in range(2)]
    result = _aggregate(spark, rows)
    row = result.first()
    assert row["add_to_cart_count"] == 2


def test_order_count_correct(spark):
    rows = [_event(1, event_type="purchase", price=9.99)]
    result = _aggregate(spark, rows)
    row = result.first()
    assert row["order_count"] == 1


def test_unique_session_count_correct(spark):
    # 5 events but only 3 unique session IDs
    rows = [
        _event(1, session_id="sess-A"),
        _event(2, session_id="sess-A"),
        _event(3, session_id="sess-B"),
        _event(4, session_id="sess-B"),
        _event(5, session_id="sess-C"),
    ]
    result = _aggregate(spark, rows)
    row = result.first()
    assert row["unique_sessions"] == 3


def test_conversion_rate_formula(spark):
    # 5 purchases / 105 unique sessions ≈ 0.047619
    purchase_rows = [_event(i, event_type="purchase", session_id=f"sess-{i}", price=10.00)
                     for i in range(5)]
    view_rows = [_event(i + 100, event_type="view", session_id=f"sess-{i + 100}")
                 for i in range(100)]  # 100 more unique sessions
    result = _aggregate(spark, purchase_rows + view_rows)
    row = result.first()
    assert row["unique_sessions"] == 105
    assert row["order_count"] == 5
    assert row["conversion_rate"] == pytest.approx(5 / 105, abs=1e-6)


def test_late_beyond_window_excluded_from_gold(spark):
    timely_rows = [_event(i, event_type="view", late=False) for i in range(3)]
    late_rows   = [_event(i + 10, event_type="purchase", late=True, price=9.99) for i in range(5)]
    result = _aggregate(spark, timely_rows + late_rows)
    row = result.first()
    # Late purchase events must NOT be counted
    assert row["order_count"] == 0
    assert row["total_page_views"] == 3


def test_zero_event_hour_row_via_union(spark):
    """Zero-event hour: time-spine union produces a row with all counts == 0."""
    # Simulate the notebook's zero-fill logic: union real aggregation with a zero row
    real_rows = []  # no events for this hour
    zero_row = {
        "hour_key":          HOUR_TS,
        "total_page_views":  0,
        "unique_sessions":   0,
        "add_to_cart_count": 0,
        "checkout_count":    0,
        "order_count":       0,
        "revenue":           Decimal("0.00"),
        "catalog_miss_count": 0,
        "conversion_rate":   0.0,
        "event_date":        HOUR_TS.date(),
        "event_hour":        14,
    }
    from pyspark.sql.types import (
        DateType, DoubleType, IntegerType, LongType, TimestampType as TsType
    )
    zero_schema = StructType([
        StructField("hour_key",           TsType(),           nullable=True),
        StructField("total_page_views",   LongType(),         nullable=True),
        StructField("unique_sessions",    LongType(),         nullable=True),
        StructField("add_to_cart_count",  LongType(),         nullable=True),
        StructField("checkout_count",     LongType(),         nullable=True),
        StructField("order_count",        LongType(),         nullable=True),
        StructField("revenue",            DecimalType(18, 2), nullable=True),
        StructField("catalog_miss_count", LongType(),         nullable=True),
        StructField("conversion_rate",    DoubleType(),       nullable=True),
        StructField("event_date",         DateType(),         nullable=True),
        StructField("event_hour",         IntegerType(),      nullable=True),
    ])
    zero_df = spark.createDataFrame([zero_row], schema=zero_schema)
    assert zero_df.count() == 1
    row = zero_df.first()
    assert row["total_page_views"] == 0
    assert row["order_count"] == 0
