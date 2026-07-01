import pytest
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from src.schemas.bronze_events import BRONZE_SCHEMA
from src.schemas.gold_hourly_metrics import GOLD_SCHEMA
from src.schemas.quarantine_events import QUARANTINE_SCHEMA
from src.schemas.silver_events import SILVER_SCHEMA


@pytest.fixture(scope="module")
def spark():
    builder = (
        SparkSession.builder
        .master("local[2]")
        .appName("clickstream-tests")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="module")
def bronze_schema():
    return BRONZE_SCHEMA


@pytest.fixture(scope="module")
def silver_schema():
    return SILVER_SCHEMA


@pytest.fixture(scope="module")
def gold_schema():
    return GOLD_SCHEMA


@pytest.fixture(scope="module")
def quarantine_schema():
    return QUARANTINE_SCHEMA
