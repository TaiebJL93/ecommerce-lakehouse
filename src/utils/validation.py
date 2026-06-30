from functools import reduce
from typing import List

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

MANDATORY_FIELDS: List[str] = [
    "event_id",
    "session_id",
    "product_id",
    "event_type",
    "event_timestamp",
]

VALID_EVENT_TYPES = frozenset({"view", "add_to_cart", "checkout", "purchase"})


def validate_events(df: DataFrame) -> DataFrame:
    """
    Adds _is_valid, _rejection_code, and _rejection_reason columns to every row.

    Rules applied:
      VR-001 to VR-005 — null mandatory fields → NULL_REQUIRED_FIELD
      VR-010           — event_type not in allowed set → INVALID_EVENT_TYPE
    """
    null_condition = reduce(
        lambda acc, field: acc | F.col(field).isNull(),
        MANDATORY_FIELDS,
        F.lit(False),
    )
    type_condition = ~F.col("event_type").isin(list(VALID_EVENT_TYPES))

    return (
        df
        .withColumn("_is_valid", ~(null_condition | type_condition))
        .withColumn(
            "_rejection_code",
            F.when(null_condition, F.lit("NULL_REQUIRED_FIELD"))
             .when(type_condition, F.lit("INVALID_EVENT_TYPE"))
             .otherwise(F.lit(None).cast("string")),
        )
        .withColumn(
            "_rejection_reason",
            F.when(
                null_condition,
                F.concat_ws(
                    ", ",
                    *[F.when(F.col(f).isNull(), F.lit(f)) for f in MANDATORY_FIELDS],
                ),
            )
             .when(
                 type_condition,
                 F.concat_ws(
                     "",
                     F.lit("event_type '"),
                     F.col("event_type"),
                     F.lit("' not in allowed set"),
                 ),
             )
             .otherwise(F.lit(None).cast("string")),
        )
    )
