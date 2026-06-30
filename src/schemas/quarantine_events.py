from pyspark.sql.types import (
    DateType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

QUARANTINE_SCHEMA = StructType([
    StructField("event_id",         StringType(),    nullable=True),   # may be null if event_id itself was null
    StructField("raw_payload",      StringType(),    nullable=False),
    StructField("rejection_code",   StringType(),    nullable=False),
    StructField("rejection_reason", StringType(),    nullable=False),
    StructField("rejected_at",      TimestampType(), nullable=False),
    StructField("rejected_date",    DateType(),      nullable=False),  # partition column
    StructField("source_batch_id",  StringType(),    nullable=True),
])
