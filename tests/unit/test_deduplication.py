"""Unit tests for deduplication logic — T012 (US1)."""
from datetime import datetime, timedelta, timezone

import pytest
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from src.utils.deduplication import deduplicate_by_event_id

BASE_TS = datetime(2026, 6, 29, 14, 0, 0, tzinfo=timezone.utc)

DUP_SCHEMA = StructType([
    StructField("event_id",   StringType(),    nullable=True),
    StructField("session_id", StringType(),    nullable=True),
    StructField("ingested_at", TimestampType(), nullable=True),
])


def _rows(*items):
    """Build list of (event_id, session_id, ingested_at) tuples."""
    return list(items)


def test_first_seen_event_retained(spark):
    t1 = BASE_TS
    t2 = BASE_TS + timedelta(seconds=30)
    rows = [
        ("evt-001", "sess-A", t1),
        ("evt-001", "sess-B", t2),  # duplicate, later arrival
    ]
    df = spark.createDataFrame(rows, schema=DUP_SCHEMA)
    result = deduplicate_by_event_id(df)
    assert result.count() == 1
    row = result.first()
    assert row["session_id"] == "sess-A"  # first-seen retained


def test_intra_batch_duplicates_removed(spark):
    rows = [
        ("evt-001", "sess-A", BASE_TS),
        ("evt-001", "sess-B", BASE_TS + timedelta(seconds=1)),
        ("evt-002", "sess-C", BASE_TS),
        ("evt-003", "sess-D", BASE_TS),
        ("evt-003", "sess-E", BASE_TS + timedelta(seconds=2)),
    ]
    df = spark.createDataFrame(rows, schema=DUP_SCHEMA)
    result = deduplicate_by_event_id(df)
    assert result.count() == 3


def test_unique_events_all_retained(spark):
    rows = [
        (f"evt-{i:03d}", f"sess-{i:03d}", BASE_TS + timedelta(seconds=i))
        for i in range(10)
    ]
    df = spark.createDataFrame(rows, schema=DUP_SCHEMA)
    result = deduplicate_by_event_id(df)
    assert result.count() == 10
