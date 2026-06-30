# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse_name": "ClickstreamLakehouse"
# META     }
# META   }
# META }

# CELL ********************

# Schema Initialization — run once before any pipeline notebooks
# Creates all four Delta tables with correct partitioning and TBLPROPERTIES.

# CELL ********************

spark.sql("""
CREATE TABLE IF NOT EXISTS ClickstreamLakehouse.bronze_events (
    event_id              STRING     NOT NULL,
    session_id            STRING     NOT NULL,
    product_id            STRING     NOT NULL,
    event_type            STRING     NOT NULL,
    event_timestamp       TIMESTAMP  NOT NULL,
    user_id               STRING,
    page_url              STRING,
    device_type           STRING,
    channel               STRING,
    properties            STRING,
    event_date            DATE       NOT NULL,
    ingested_at           TIMESTAMP  NOT NULL,
    source_schema_version STRING,
    _is_valid             BOOLEAN    NOT NULL,
    _rejection_code       STRING,
    _rejection_reason     STRING
)
USING DELTA
PARTITIONED BY (event_date)
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite'     = 'true',
    'delta.autoOptimize.autoCompact'       = 'true',
    'delta.logRetentionDuration'           = 'interval 90 days',
    'delta.deletedFileRetentionDuration'   = 'interval 90 days'
)
""")
print("bronze_events created")

# CELL ********************

spark.sql("""
CREATE TABLE IF NOT EXISTS ClickstreamLakehouse.quarantine_events (
    event_id         STRING,
    raw_payload      STRING    NOT NULL,
    rejection_code   STRING    NOT NULL,
    rejection_reason STRING    NOT NULL,
    rejected_at      TIMESTAMP NOT NULL,
    rejected_date    DATE      NOT NULL,
    source_batch_id  STRING
)
USING DELTA
PARTITIONED BY (rejected_date)
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite'   = 'true',
    'delta.logRetentionDuration'         = 'interval 90 days',
    'delta.deletedFileRetentionDuration' = 'interval 90 days'
)
""")
print("quarantine_events created")

# CELL ********************

spark.sql("""
CREATE TABLE IF NOT EXISTS ClickstreamLakehouse.silver_events (
    event_id              STRING         NOT NULL,
    session_id            STRING         NOT NULL,
    product_id            STRING         NOT NULL,
    event_type            STRING         NOT NULL,
    event_timestamp       TIMESTAMP      NOT NULL,
    user_id               STRING,
    page_url              STRING,
    device_type           STRING,
    channel               STRING,
    event_date            DATE           NOT NULL,
    product_name          STRING,
    product_category      STRING,
    product_subcategory   STRING,
    product_price         DECIMAL(10,2),
    product_availability  STRING,
    _catalog_miss         BOOLEAN        NOT NULL,
    _late_beyond_window   BOOLEAN        NOT NULL,
    enriched_at           TIMESTAMP      NOT NULL
)
USING DELTA
PARTITIONED BY (event_date)
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite'   = 'true',
    'delta.autoOptimize.autoCompact'     = 'true',
    'delta.logRetentionDuration'         = 'interval 365 days',
    'delta.deletedFileRetentionDuration' = 'interval 365 days'
)
""")
print("silver_events created")

# CELL ********************

spark.sql("""
CREATE TABLE IF NOT EXISTS ClickstreamLakehouse.gold_hourly_metrics (
    hour_key           TIMESTAMP      NOT NULL,
    event_date         DATE           NOT NULL,
    event_hour         INT            NOT NULL,
    total_page_views   BIGINT         NOT NULL,
    unique_sessions    BIGINT         NOT NULL,
    add_to_cart_count  BIGINT         NOT NULL,
    checkout_count     BIGINT         NOT NULL,
    order_count        BIGINT         NOT NULL,
    conversion_rate    DOUBLE         NOT NULL,
    revenue            DECIMAL(18,2)  NOT NULL,
    catalog_miss_count BIGINT         NOT NULL,
    late_arrival_count BIGINT         NOT NULL,
    aggregated_at      TIMESTAMP      NOT NULL
)
USING DELTA
PARTITIONED BY (event_date)
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact'   = 'true'
)
""")
print("gold_hourly_metrics created")

# CELL ********************

spark.sql("""
CREATE TABLE IF NOT EXISTS ClickstreamLakehouse.product_catalog (
    product_id           STRING         NOT NULL,
    product_name         STRING,
    product_category     STRING,
    product_subcategory  STRING,
    product_price        DECIMAL(10,2),
    product_availability STRING,
    catalog_updated_at   TIMESTAMP
)
USING DELTA
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true'
)
""")
print("product_catalog created")

# CELL ********************

print("Schema initialization complete. All tables ready.")
spark.sql("SHOW TABLES IN ClickstreamLakehouse").show()
