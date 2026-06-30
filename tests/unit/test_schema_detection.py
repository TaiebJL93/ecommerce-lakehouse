"""Unit tests for schema change detection — T018 (US2).

Covers VR-020 (additive), VR-021 (breaking), VR-022 (optional absent).
"""
import pytest
from pyspark.sql.types import StringType, StructField, StructType

from src.utils.schema_detector import EXPECTED_FIELDS, detect_schema_changes

BASE_SCHEMA = StructType([StructField(f, StringType(), nullable=True) for f in sorted(EXPECTED_FIELDS)])


def test_no_changes_for_expected_schema(spark):
    df = spark.createDataFrame([], schema=BASE_SCHEMA)
    result = detect_schema_changes(df)
    assert result["has_changes"] is False
    assert result["is_breaking"] is False
    assert result["added"] == []
    assert result["removed"] == []


def test_added_field_detected(spark):
    schema = StructType(list(BASE_SCHEMA) + [StructField("ab_variant", StringType(), nullable=True)])
    df = spark.createDataFrame([], schema=schema)
    result = detect_schema_changes(df)
    assert result["has_changes"] is True
    assert result["is_breaking"] is False
    assert "ab_variant" in result["added"]


def test_removed_optional_field_not_breaking(spark):
    fields = [f for f in BASE_SCHEMA if f.name != "page_url"]
    df = spark.createDataFrame([], schema=StructType(fields))
    result = detect_schema_changes(df)
    assert "page_url" in result["removed"]
    assert result["is_breaking"] is False


def test_removed_required_field_is_breaking(spark):
    fields = [f for f in BASE_SCHEMA if f.name != "event_id"]
    df = spark.createDataFrame([], schema=StructType(fields))
    result = detect_schema_changes(df)
    assert result["is_breaking"] is True
    assert "event_id" in result["removed"]


def test_multiple_changes_detected(spark):
    # Remove session_id (mandatory), add new_field (additive)
    fields = [f for f in BASE_SCHEMA if f.name != "session_id"]
    fields.append(StructField("new_field", StringType(), nullable=True))
    df = spark.createDataFrame([], schema=StructType(fields))
    result = detect_schema_changes(df)
    assert result["has_changes"] is True
    assert result["is_breaking"] is True
    assert "session_id" in result["removed"]
    assert "new_field" in result["added"]
