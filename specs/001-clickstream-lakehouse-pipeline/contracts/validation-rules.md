# Validation Rules Catalogue

**Feature**: [spec.md](../spec.md) | **Data Model**: [data-model.md](../data-model.md)
**Version**: 1.0 | **Date**: 2026-06-29

This catalogue defines every validation rule applied at Bronze ingestion (FR-003, FR-005, FR-006). Rules are implemented in `src/utils/validation.py` and tested in `tests/unit/test_validation_rules.py`.

---

## Rule Set 1: Mandatory Field Presence

Applied to every incoming event before Bronze write. A single event may trigger multiple rules; the rejection reason lists all violated fields.

| Rule ID | Field | Condition | Rejection Code | Severity |
|---------|-------|-----------|----------------|----------|
| VR-001 | `event_id` | Must not be null or empty string | `NULL_REQUIRED_FIELD` | CRITICAL |
| VR-002 | `session_id` | Must not be null or empty string | `NULL_REQUIRED_FIELD` | CRITICAL |
| VR-003 | `product_id` | Must not be null or empty string | `NULL_REQUIRED_FIELD` | CRITICAL |
| VR-004 | `event_type` | Must not be null | `NULL_REQUIRED_FIELD` | CRITICAL |
| VR-005 | `event_timestamp` | Must not be null | `NULL_REQUIRED_FIELD` | CRITICAL |

**Outcome**: Any event failing one or more VR-001 through VR-005 is written to Bronze with `_is_valid = False` and also copied to `quarantine_events`.

---

## Rule Set 2: Allowed Value Constraints

| Rule ID | Field | Allowed Values | Rejection Code | Severity |
|---------|-------|----------------|----------------|----------|
| VR-010 | `event_type` | `view`, `add_to_cart`, `checkout`, `purchase` | `INVALID_EVENT_TYPE` | HIGH |
| VR-011 | `device_type` | `web`, `mobile`, `tablet`, `null` | `INVALID_FIELD_VALUE` | LOW (log only) |
| VR-012 | `channel` | `organic`, `paid`, `email`, `social`, `direct`, `null` | `INVALID_FIELD_VALUE` | LOW (log only) |

**Severity notes**:
- CRITICAL / HIGH: Event is quarantined; `_is_valid = False`
- LOW (log only): Event proceeds to Silver; deviation is logged to the monitoring table but does not set `_is_valid = False`

---

## Rule Set 3: Schema Shape Validation

Applied by `src/utils/schema_detector.py` comparing incoming DataFrame columns against the expected field set.

| Rule ID | Condition | Rejection Code | Handling |
|---------|-----------|----------------|----------|
| VR-020 | New column present in event (additive change) | — | Log warning with field name; strip column before Bronze write; event proceeds |
| VR-021 | Required column absent from incoming schema (breaking change) | `SCHEMA_BREAKING_CHANGE` | Affected events quarantined; pipeline does not halt; engineering alert triggered |
| VR-022 | Optional column absent from incoming schema | — | Log informational; event proceeds with null value for missing optional field |

**Schema version tracking**: Each processing batch records the set of incoming columns as a hash in `source_schema_version` on Bronze rows. Changes in this hash across batches signal a schema drift event.

---

## Rule Set 4: Deduplication

| Rule ID | Condition | Handling |
|---------|-----------|----------|
| VR-030 | `event_id` already exists in `bronze_events` | First-seen copy is retained; later copy is logged (count only) and discarded via `WHEN NOT MATCHED INSERT` merge semantics |

**Note**: Deduplication is enforced at the Bronze write boundary. Within a single micro-batch, `dropDuplicates("event_id")` removes intra-batch duplicates before the merge.

---

## Validation Outcome Summary

| Outcome | Destination Tables | `_is_valid` | Notes |
|---------|--------------------|-------------|-------|
| Passes all rules | `bronze_events` (valid) → Silver pipeline | `True` | Normal path |
| Fails VR-001–VR-005 or VR-010 | `bronze_events` (invalid) + `quarantine_events` | `False` | Quarantined |
| Fails VR-011–VR-012 (low severity) | `bronze_events` (valid) | `True` | Logged only |
| Fails VR-021 (schema breaking) | `quarantine_events` only | — | Not written to Bronze |
| Fails VR-030 (duplicate) | Discarded (not written) | — | Count logged |

---

## Adding or Modifying Rules

1. Add the rule to this catalogue with a new Rule ID following the numbering scheme
2. Implement the rule in `src/utils/validation.py`
3. Add a unit test in `tests/unit/test_validation_rules.py` that verifies rejection code and quarantine behaviour
4. Update `contracts/clickstream-event-schema.json` if the rule constrains a field's allowed values
5. Document the change in the Git commit message referencing the Rule ID
