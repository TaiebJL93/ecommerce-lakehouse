"""Unit tests for event validation rules — T017 (US2).

Covers VR-001 through VR-010 (null mandatory fields + invalid event_type).
"""
from datetime import datetime, timezone

import pytest
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from src.utils.validation import validate_events

BASE_TS = datetime(2026, 6, 29, 14, 0, 0, tzinfo=timezone.utc)

EVENT_SCHEMA = StructType([
    StructField("event_id",        StringType(),    nullable=True),
    StructField("session_id",      StringType(),    nullable=True),
    StructField("product_id",      StringType(),    nullable=True),
    StructField("event_type",      StringType(),    nullable=True),
    StructField("event_timestamp", TimestampType(), nullable=True),
    StructField("user_id",        StringType(),    nullable=True),
])


def _valid_row(**overrides):
    base = {
        "event_id":        "evt-0001",
        "session_id":      "sess-0001",
        "product_id":      "SKU-0001",
        "event_type":      "view",
        "event_timestamp": BASE_TS,
        "user_id":         None,
    }
    base.update(overrides)
    return base


def _single(spark, **overrides):
    return spark.createDataFrame([_valid_row(**overrides)], schema=EVENT_SCHEMA)


# --- Mandatory field nulls (VR-001 to VR-005) ---

def test_null_event_id_quarantined(spark):
    result = validate_events(_single(spark, event_id=None))
    row = result.first()
    assert row["_is_valid"] is False
    assert row["_rejection_code"] == "NULL_REQUIRED_FIELD"


def test_null_session_id_quarantined(spark):
    result = validate_events(_single(spark, session_id=None))
    row = result.first()
    assert row["_is_valid"] is False
    assert row["_rejection_code"] == "NULL_REQUIRED_FIELD"


def test_null_product_id_quarantined(spark):
    result = validate_events(_single(spark, product_id=None))
    row = result.first()
    assert row["_is_valid"] is False
    assert row["_rejection_code"] == "NULL_REQUIRED_FIELD"


def test_null_event_type_quarantined(spark):
    result = validate_events(_single(spark, event_type=None))
    row = result.first()
    assert row["_is_valid"] is False
    assert row["_rejection_code"] == "NULL_REQUIRED_FIELD"


def test_null_event_timestamp_quarantined(spark):
    result = validate_events(_single(spark, event_timestamp=None))
    row = result.first()
    assert row["_is_valid"] is False
    assert row["_rejection_code"] == "NULL_REQUIRED_FIELD"


# --- Invalid event_type (VR-010) ---

def test_invalid_event_type_quarantined(spark):
    result = validate_events(_single(spark, event_type="click"))
    row = result.first()
    assert row["_is_valid"] is False
    assert row["_rejection_code"] == "INVALID_EVENT_TYPE"


# --- Valid event passes all checks ---

def test_valid_event_passes_all_checks(spark):
    for et in ("view", "add_to_cart", "checkout", "purchase"):
        result = validate_events(_single(spark, event_type=et))
        row = result.first()
        assert row["_is_valid"] is True
        assert row["_rejection_code"] is None
        assert row["_rejection_reason"] is None


# --- Mixed batch correct split ---

def test_mixed_batch_correct_split(spark):
    valid_rows   = [_valid_row(event_id=f"v-{i}", session_id=f"s-{i}") for i in range(950)]
    invalid_rows = [_valid_row(event_id=f"n-{i}", session_id=None) for i in range(50)]
    df = spark.createDataFrame(valid_rows + invalid_rows, schema=EVENT_SCHEMA)
    result = validate_events(df)
    assert result.filter(result["_is_valid"] == True).count() == 950
    assert result.filter(result["_is_valid"] == False).count() == 50
