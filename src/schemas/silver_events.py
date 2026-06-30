from pyspark.sql.types import (
    BooleanType,
    DateType,
    DecimalType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

SILVER_SCHEMA = StructType([
    # Inherited from Bronze (validation columns dropped)
    StructField("event_id",              StringType(),      nullable=False),
    StructField("session_id",            StringType(),      nullable=False),
    StructField("product_id",            StringType(),      nullable=False),
    StructField("event_type",            StringType(),      nullable=False),
    StructField("event_timestamp",       TimestampType(),   nullable=False),
    StructField("user_id",              StringType(),      nullable=True),
    StructField("page_url",             StringType(),      nullable=True),
    StructField("device_type",          StringType(),      nullable=True),
    StructField("channel",              StringType(),      nullable=True),
    StructField("event_date",           DateType(),        nullable=False),

    # Catalog enrichment fields (null on CATALOG_MISS)
    StructField("product_name",         StringType(),      nullable=True),
    StructField("product_category",     StringType(),      nullable=True),
    StructField("product_subcategory",  StringType(),      nullable=True),
    StructField("product_price",        DecimalType(10, 2), nullable=True),
    StructField("product_availability", StringType(),      nullable=True),

    # Enrichment metadata
    StructField("_catalog_miss",        BooleanType(),     nullable=False),
    StructField("_late_beyond_window",  BooleanType(),     nullable=False),
    StructField("enriched_at",          TimestampType(),   nullable=False),
])
