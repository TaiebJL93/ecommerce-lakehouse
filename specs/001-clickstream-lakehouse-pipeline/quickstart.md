# Quickstart & Validation Guide: Real-Time Clickstream Lakehouse Pipeline

**Feature**: [spec.md](spec.md) | **Plan**: [plan.md](plan.md) | **Data Model**: [data-model.md](data-model.md)
**Date**: 2026-06-29

This guide describes how to set up the development environment, run the unit test suite locally, and perform end-to-end validation in a Fabric workspace. It is a validation guide — complete implementation details are in [plan.md](plan.md) and will be broken into tasks by `/speckit-tasks`.

---

## Prerequisites

### Local Development (unit tests)

| Requirement | Version | Notes |
|-------------|---------|-------|
| Python | 3.11+ | Match Fabric Spark Runtime 3.5 kernel |
| Java | JDK 11 or 17 | Required by PySpark local mode |
| pip | Latest | Install from `requirements-dev.txt` |
| Git | Any | Clone this repo |

### Fabric Workspace (integration tests)

| Requirement | Notes |
|-------------|-------|
| Microsoft Fabric capacity | F2 or higher; Spark enabled |
| Fabric workspace | Git integration connected to this repo |
| `ClickstreamLakehouse` Lakehouse item | Created in the workspace before running notebooks |
| Fabric Eventstream | Configured with a source (see Integration Test section) |

---

## Local Setup

```bash
# 1. Clone the repository
git clone <repo-url>
cd <repo-root>

# 2. Create and activate a virtual environment
python -m venv .venv
# Windows:
.venv\Scripts\activate
# macOS/Linux:
source .venv/bin/activate

# 3. Install development dependencies
pip install -r requirements-dev.txt
```

**`requirements-dev.txt` contents** (to be created during implementation):
```
pyspark==3.5.*
delta-spark==3.2.*
pytest==8.*
pytest-mock==3.*
```

---

## Unit Test Suite

Unit tests run locally without a Fabric workspace. They use a local `SparkSession` (see `tests/conftest.py`).

### Run all unit tests

```bash
pytest tests/unit/ -v
```

### Run a specific module

```bash
pytest tests/unit/test_validation_rules.py -v
pytest tests/unit/test_catalog_enrichment.py -v
pytest tests/unit/test_hourly_aggregation.py -v
```

### Expected test coverage by module

| Test File | What It Validates | Key Spec References |
|-----------|-------------------|---------------------|
| `test_validation_rules.py` | Null field detection, event_type allowlist, quarantine placement | FR-003, FR-004, VR-001–VR-012 |
| `test_schema_detection.py` | Additive field detection, breaking field detection, schema hash stability | FR-005, FR-006, VR-020–VR-022 |
| `test_catalog_enrichment.py` | LEFT OUTER join correctness, CATALOG_MISS flag, enriched field values | FR-007, FR-008 |
| `test_hourly_aggregation.py` | Event counts per type, conversion rate formula, zero-event hour row | FR-009, FR-011, SC-005 |
| `test_deduplication.py` | First-seen retention, intra-batch duplicate removal | VR-030, SC-010 |

### Acceptance scenarios mapped to tests

The following scenarios from the spec are covered by unit tests:

| Spec Scenario | Test | Pass Condition |
|---------------|------|---------------|
| US2 Scenario 1 — null session_id quarantined | `test_validation_rules.py::test_null_session_id_quarantined` | `_is_valid=False`, `_rejection_code='NULL_REQUIRED_FIELD'`, event in quarantine |
| US2 Scenario 4 — 50/1000 invalid events quarantined | `test_validation_rules.py::test_mixed_batch_correct_split` | Exactly 950 valid, 50 quarantined |
| US3 Scenario 2 — CATALOG_MISS not quarantined | `test_catalog_enrichment.py::test_catalog_miss_reaches_silver` | Event in Silver with `_catalog_miss=True`, not in quarantine |
| US4 Scenario 3 — late event updates closed hour | `test_hourly_aggregation.py::test_late_event_included_in_hour` | Gold row for closed hour updated with late event count |
| US4 Scenario 4 — zero-event hour has a row | `test_hourly_aggregation.py::test_zero_event_hour_produces_row` | Gold row exists with all count fields = 0 |

---

## Fabric Workspace Validation (Integration)

Integration tests run as Fabric Notebooks against the actual Lakehouse. They should be executed in order after deploying notebooks via Git sync.

### Setup steps

1. **Connect workspace to Git**: In Fabric workspace settings → Git integration → connect to this repo's `fabric/` directory
2. **Sync notebooks**: Fabric pulls all `.Notebook/` folders from `fabric/` into the workspace
3. **Attach Lakehouse**: Open each notebook and attach `ClickstreamLakehouse` as the default Lakehouse
4. **Initialize tables**: Run the schema initialization notebook (created during implementation) to create all Delta tables with the correct schemas

### Integration Scenario 1: End-to-End Event Flow

**Objective**: Verify an event published to Eventstream appears in Gold within 35 minutes.

**Steps**:
1. Publish 10 synthetic events matching the [event schema](contracts/clickstream-event-schema.json) to the Eventstream source
2. Wait 5 minutes; query `bronze_events` — expect 10 rows with `_is_valid = True`
3. Run `02_Silver_Enrichment` notebook manually (or wait for schedule); query `silver_events` — expect 10 rows
4. Run `03_Gold_Aggregation` notebook; query `gold_hourly_metrics` for the current hour — expect a row with `total_page_views >= 10`

**Pass condition**: All 10 events present in Gold within 35 minutes of Eventstream publish. No events in quarantine.

### Integration Scenario 2: Null Field Quarantine

**Objective**: Verify null `session_id` events are quarantined and do not reach Silver.

**Steps**:
1. Publish 5 events with `session_id = null` to Eventstream
2. After Bronze ingestion runs: query `bronze_events` where `_rejection_code = 'NULL_REQUIRED_FIELD'` — expect 5 rows
3. Query `quarantine_events` — expect 5 rows with `rejection_code = 'NULL_REQUIRED_FIELD'`
4. Query `silver_events` for the same `event_id` values — expect 0 rows

**Pass condition**: 5 quarantined, 0 in Silver.

### Integration Scenario 3: CATALOG_MISS Flow

**Objective**: Verify events with unknown product IDs appear in Silver with `_catalog_miss = True`.

**Steps**:
1. Publish 3 events with `product_id = 'NONEXISTENT-SKU'` (not in catalog) to Eventstream
2. Run Silver enrichment notebook
3. Query `silver_events` where `product_id = 'NONEXISTENT-SKU'` — expect 3 rows
4. Verify `_catalog_miss = True` and `product_name IS NULL` on those rows
5. Verify these 3 events are NOT in `quarantine_events`

**Pass condition**: 3 rows in Silver with `_catalog_miss = True`; 0 rows in quarantine.

### Integration Scenario 4: Hourly Metrics Accuracy

**Objective**: Verify conversion rate calculation and metric counts are correct.

**Steps**:
1. Publish exactly: 100 `view` events, 20 `add_to_cart` events, 10 `checkout` events, 5 `purchase` events — all with distinct `session_id` values (105 unique sessions)
2. Publish all events within the same clock hour
3. After Gold aggregation runs, query `gold_hourly_metrics` for that hour
4. Assert:
   - `total_page_views = 100`
   - `add_to_cart_count = 20`
   - `checkout_count = 10`
   - `order_count = 5`
   - `unique_sessions = 105`
   - `conversion_rate ≈ 0.0476` (5 ÷ 105)

**Pass condition**: All 5 assertions pass.

### Integration Scenario 5: Schema Change Detection

**Objective**: Verify pipeline logs schema deviation without halting.

**Steps**:
1. Publish 5 events with an extra field `"ab_variant": "C"` not in the expected schema
2. After Bronze ingestion: check pipeline logs for schema deviation warning mentioning `ab_variant`
3. Query `bronze_events` — expect 5 rows with `_is_valid = True` (additive change, not breaking)
4. Confirm `ab_variant` column is NOT present in `bronze_events` (stripped before write)

**Pass condition**: Events in Bronze, pipeline did not halt, new field stripped and logged.

---

## Performance Validation

Once deployed and receiving production traffic, verify SC-008 (10,000 events/minute sustained):

1. Monitor the Fabric Spark job metrics during a peak period
2. Check Bronze row count difference over a 1-minute window
3. Expected: ≥ 10,000 new rows per minute with no processing backlog in Eventstream

---

## Common Issues

| Symptom | Likely Cause | Resolution |
|---------|-------------|------------|
| `AnalysisException: Table not found` | Tables not initialized | Run schema initialization notebook first |
| Bronze count does not increase | Eventstream not connected or events not published | Check Eventstream source configuration in Fabric |
| All events quarantined | `event_type` mismatch — publisher sending `click` instead of `view` | Update publisher to use allowed event types (see `contracts/clickstream-event-schema.json`) |
| Silver enrichment shows 100% CATALOG_MISS | Product catalog table empty or not attached | Verify `product_catalog` table exists and has rows |
| Unit tests fail with Java error | Java not installed or `JAVA_HOME` not set | Install JDK 11+ and set `JAVA_HOME` environment variable |
