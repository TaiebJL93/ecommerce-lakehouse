"""Integration tests for Bronze pipeline — T016 + T022 (US1 + US2).

These tests run the Bronze ingestion logic (validation + MERGE) against
local in-memory Delta tables using the local SparkSession fixture.
"""
from datetime import datetime, timezone

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from src.utils.deduplication import deduplicate_by_event_id
from src.utils.validation import validate_events

BASE_TS = datetime(2026, 6, 29, 14, 0, 0, tzinfo=timezone.utc)

EVENT_SCHEMA = StructType([
    StructField("event_id",        StringType(),    nullable=True),
    StructField("session_id",      StringType(),    nullable=True),
    StructField("product_id",      StringType(),    nullable=True),
    StructField("event_type",      StringType(),    nullable=True),
    StructField("event_timestamp", TimestampType(), nullable=True),
    StructField("user_id",        StringType(),    nullable=True),
    StructField("page_url",       StringType(),    nullable=True),
    StructField("device_type",    StringType(),    nullable=True),
    StructField("channel",        StringType(),    nullable=True),
    StructField("properties",     StringType(),    nullable=True),
])


def _make_event(i, **overrides):
    base = {
        "event_id":        f"evt-{i:04d}",
        "session_id":      f"sess-{i:04d}",
        "product_id":      f"SKU-{i:04d}",
        "event_type":      "view",
        "event_timestamp": BASE_TS,
        "user_id":         None,
        "page_url":        None,
        "device_type":     "web",
        "channel":         "organic",
        "properties":      None,
    }
    base.update(overrides)
    return base


def test_ten_events_appear_in_bronze(spark):
    rows = [_make_event(i) for i in range(10)]
    df = spark.createDataFrame(rows, schema=EVENT_SCHEMA)
    df = df.withColumn("ingested_at", F.current_timestamp()) \
           .withColumn("event_date",  F.to_date(F.col("event_timestamp")))
    df = deduplicate_by_event_id(df)
    df = validate_events(df)

    valid_df = df.filter(F.col("_is_valid") == True)
    assert valid_df.count() == 10
    assert valid_df.filter(F.col("ingested_at").isNull()).count() == 0


def test_null_events_quarantined_not_in_valid(spark):
    """T022 (US2): 5 events with null session_id go to quarantine, 0 to Bronze valid."""
    rows = [_make_event(i, session_id=None) for i in range(5)]
    df = spark.createDataFrame(rows, schema=EVENT_SCHEMA)
    df = df.withColumn("ingested_at", F.current_timestamp()) \
           .withColumn("event_date",  F.to_date(F.col("event_timestamp")))
    df = validate_events(df)

    valid_df    = df.filter(F.col("_is_valid") == True)
    invalid_df  = df.filter(F.col("_is_valid") == False)

    assert valid_df.count() == 0
    assert invalid_df.count() == 5
    assert invalid_df.filter(
        F.col("_rejection_code") == "NULL_REQUIRED_FIELD"
    ).count() == 5


def test_mixed_batch_split(spark):
    """950 valid events + 50 with null session_id."""
    valid_rows   = [_make_event(i) for i in range(950)]
    invalid_rows = [_make_event(i, session_id=None) for i in range(950, 1000)]
    rows = valid_rows + invalid_rows

    df = spark.createDataFrame(rows, schema=EVENT_SCHEMA)
    df = df.withColumn("ingested_at", F.current_timestamp()) \
           .withColumn("event_date",  F.to_date(F.col("event_timestamp")))
    df = validate_events(df)

    assert df.filter(F.col("_is_valid") == True).count() == 950
    assert df.filter(F.col("_is_valid") == False).count() == 50
