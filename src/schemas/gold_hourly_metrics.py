from pyspark.sql.types import (
    DateType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    StructField,
    StructType,
    TimestampType,
)

GOLD_SCHEMA = StructType([
    StructField("hour_key",           TimestampType(),    nullable=False),
    StructField("event_date",         DateType(),         nullable=False),  # partition column
    StructField("event_hour",         IntegerType(),      nullable=False),
    StructField("total_page_views",   LongType(),         nullable=False),
    StructField("unique_sessions",    LongType(),         nullable=False),
    StructField("add_to_cart_count",  LongType(),         nullable=False),
    StructField("checkout_count",     LongType(),         nullable=False),
    StructField("order_count",        LongType(),         nullable=False),
    StructField("conversion_rate",    DoubleType(),       nullable=False),
    StructField("revenue",            DecimalType(18, 2), nullable=False),
    StructField("catalog_miss_count", LongType(),         nullable=False),
    StructField("late_arrival_count", LongType(),         nullable=False),
    StructField("aggregated_at",      TimestampType(),    nullable=False),
])
