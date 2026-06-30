from typing import Dict, List

from pyspark.sql import DataFrame

MANDATORY_FIELDS = frozenset({
    "event_id",
    "session_id",
    "product_id",
    "event_type",
    "event_timestamp",
})

EXPECTED_FIELDS = frozenset({
    "event_id",
    "session_id",
    "user_id",
    "product_id",
    "event_type",
    "event_timestamp",
    "page_url",
    "device_type",
    "channel",
    "properties",
})


def detect_schema_changes(
    df: DataFrame,
    expected: frozenset = EXPECTED_FIELDS,
) -> Dict:
    """
    Compare incoming DataFrame columns against the expected schema.

    Returns a dict:
      added      — new columns not in expected (additive change, VR-020)
      removed    — expected columns absent from df (VR-021 / VR-022)
      has_changes — True when added or removed is non-empty
      is_breaking — True when a mandatory field is in removed (VR-021)
    """
    incoming = frozenset(df.columns)
    added    = sorted(incoming - expected)
    removed  = sorted(expected - incoming)
    return {
        "added":       added,
        "removed":     removed,
        "has_changes": bool(added or removed),
        "is_breaking": bool(frozenset(removed) & MANDATORY_FIELDS),
    }
