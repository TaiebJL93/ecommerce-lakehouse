"""Unit tests for Bronze ingestion logic — T011 (US1)."""
from datetime import datetime, timezone

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType


@pytest.fixture()
def raw_event_rows():
    """Ten raw event dicts without pipeline-added columns."""
    base_ts = datetime(2026, 6, 29, 14, 0, 0, tzinfo=timezone.utc)
    return [
        {
            "event_id": f"evt-{i:04d}",
            "session_id": f"sess-{i:04d}",
            "product_id": f"SKU-{i:04d}",
            "event_type": "view",
            "event_timestamp": base_ts,
            "user_id": None,
            "page_url": f"https://shop.example.com/p/{i}",
            "device_type": "web",
            "channel": "organic",
            "properties": None,
        }
        for i in range(10)
    ]


RAW_SCHEMA = StructType([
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


def _add_pipeline_columns(df):
    """Simulate what the Bronze notebook does: add ingested_at and event_date."""
    return (
        df
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("event_date",  F.to_date(F.col("event_timestamp")))
    )


def test_events_written_with_ingested_at(spark, raw_event_rows):
    df = spark.createDataFrame(raw_event_rows, schema=RAW_SCHEMA)
    result = _add_pipeline_columns(df)
    assert result.filter(F.col("ingested_at").isNull()).count() == 0


def test_events_written_with_event_date(spark, raw_event_rows):
    df = spark.createDataFrame(raw_event_rows, schema=RAW_SCHEMA)
    result = _add_pipeline_columns(df)
    assert result.filter(F.col("event_date").isNull()).count() == 0


def test_event_date_derived_from_event_timestamp(spark, raw_event_rows):
    df = spark.createDataFrame(raw_event_rows, schema=RAW_SCHEMA)
    result = _add_pipeline_columns(df)
    row = result.select("event_date", "event_timestamp").first()
    from datetime import date
    assert row["event_date"] == date(2026, 6, 29)


def test_original_payload_preserved(spark, raw_event_rows):
    df = spark.createDataFrame(raw_event_rows, schema=RAW_SCHEMA)
    result = _add_pipeline_columns(df)
    assert result.count() == 10
    assert result.filter(F.col("event_id").isNull()).count() == 0
    assert result.filter(F.col("product_id").isNull()).count() == 0
