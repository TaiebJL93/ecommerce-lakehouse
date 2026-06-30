from pyspark.sql.types import (
    BooleanType,
    DateType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

BRONZE_SCHEMA = StructType([
    # Mandatory event fields
    StructField("event_id",              StringType(),    nullable=False),
    StructField("session_id",            StringType(),    nullable=False),
    StructField("product_id",            StringType(),    nullable=False),
    StructField("event_type",            StringType(),    nullable=False),
    StructField("event_timestamp",       TimestampType(), nullable=False),

    # Optional event fields
    StructField("user_id",              StringType(),    nullable=True),
    StructField("page_url",             StringType(),    nullable=True),
    StructField("device_type",          StringType(),    nullable=True),
    StructField("channel",              StringType(),    nullable=True),
    StructField("properties",           StringType(),    nullable=True),

    # Pipeline metadata
    StructField("event_date",           DateType(),      nullable=False),
    StructField("ingested_at",          TimestampType(), nullable=False),
    StructField("source_schema_version", StringType(),   nullable=True),

    # Validation flags (set by Bronze ingestion notebook)
    StructField("_is_valid",            BooleanType(),   nullable=False),
    StructField("_rejection_code",      StringType(),    nullable=True),
    StructField("_rejection_reason",    StringType(),    nullable=True),
])
