from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def deduplicate_by_event_id(df: DataFrame) -> DataFrame:
    """
    Retain the first-seen row per event_id (ordered by ingested_at ascending).
    Removes intra-batch duplicates before a MERGE INTO write.
    """
    window = Window.partitionBy("event_id").orderBy(F.col("ingested_at").asc())
    return (
        df
        .withColumn("_row_num", F.row_number().over(window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )
