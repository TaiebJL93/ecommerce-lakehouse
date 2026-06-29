---
description: "Task list for Real-Time Clickstream Lakehouse Pipeline implementation"
---

# Tasks: Real-Time Clickstream Lakehouse Pipeline

**Input**: Design documents from `specs/001-clickstream-lakehouse-pipeline/`

**Prerequisites**: [plan.md](plan.md) · [spec.md](spec.md) · [research.md](research.md) · [data-model.md](data-model.md) · [contracts/](contracts/)

**Tests**: Included — test suite explicitly requested in plan (data quality validation, Spark joins, aggregation accuracy).

**Organization**: Tasks are grouped by user story to enable independent implementation and testing of each story.

## Format: `[ID] [P?] [Story] Description`

- **[P]**: Can run in parallel (different files, no dependencies on pending tasks)
- **[Story]**: User story this task belongs to (US1–US4 from spec.md)
- All file paths are relative to the repository root

---

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Create the repository structure, Fabric workspace skeleton, and developer tooling so all subsequent tasks have a place to land.

- [ ] T001 Create top-level directory structure: `fabric/`, `src/schemas/`, `src/utils/`, `tests/unit/`, `tests/integration/` (all empty except for placeholder `__init__.py` files)
- [ ] T002 [P] Create `requirements-dev.txt` at repo root with: `pyspark==3.5.*`, `delta-spark==3.2.*`, `pytest==8.*`, `pytest-mock==3.*`
- [ ] T003 [P] Create `.gitignore` at repo root covering Python bytecode (`__pycache__/`, `*.pyc`), virtual environments (`.venv/`), Jupyter checkpoints (`.ipynb_checkpoints/`), Fabric export artifacts (`*.pbix`, `*.xlsx`), and local Spark temp dirs (`spark-warehouse/`, `metastore_db/`)

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Delta schema StructTypes, shared utility stubs, the pytest SparkSession fixture, and the Lakehouse item metadata. Every user story depends on these — no user story work begins until this phase is complete.

**⚠️ CRITICAL**: No user story implementation can begin until this phase is complete.

- [ ] T004 [P] Create `src/schemas/bronze_events.py` defining `BRONZE_SCHEMA` as a PySpark `StructType` with all fields from [data-model.md](data-model.md#table-1-bronze_events-raw-ingestion): mandatory event fields, optional event fields, pipeline metadata columns (`ingested_at`, `event_date`, `source_schema_version`), and validation flags (`_is_valid`, `_rejection_code`, `_rejection_reason`)
- [ ] T005 [P] Create `src/schemas/quarantine_events.py` defining `QUARANTINE_SCHEMA` as a PySpark `StructType` with fields: `event_id` (nullable), `raw_payload`, `rejection_code`, `rejection_reason`, `rejected_at`, `rejected_date` (partition), `source_batch_id`
- [ ] T006 [P] Create `src/schemas/silver_events.py` defining `SILVER_SCHEMA` as a PySpark `StructType` inheriting all validated Bronze fields (minus validation flags) plus catalog enrichment fields (`product_name`, `product_category`, `product_subcategory`, `product_price`, `product_availability`) and enrichment metadata (`_catalog_miss`, `_late_beyond_window`, `enriched_at`)
- [ ] T007 [P] Create `src/schemas/gold_hourly_metrics.py` defining `GOLD_SCHEMA` as a PySpark `StructType` with: `hour_key` (TimestampType), `event_date` (partition), `event_hour` (IntegerType), metric columns (`total_page_views`, `unique_sessions`, `add_to_cart_count`, `checkout_count`, `order_count` — all LongType), `conversion_rate` (DoubleType), `revenue` (DecimalType(18,2)), `catalog_miss_count`, `late_arrival_count`, `aggregated_at`
- [ ] T008 Create `tests/conftest.py` with a module-scoped `spark` pytest fixture: `SparkSession.builder.master("local[2]").appName("clickstream-tests").config("spark.sql.shuffle.partitions", "4").getOrCreate()` — also import all four schema StructTypes so fixtures can create typed DataFrames
- [ ] T009 [P] Create Fabric Lakehouse item metadata file `fabric/ClickstreamLakehouse.Lakehouse/.platform` with JSON content: `$schema` pointing to Fabric Git integration platform properties 2.0.0 schema, `metadata.type = "Lakehouse"`, `metadata.displayName = "ClickstreamLakehouse"`, `config.version = "2.0"`, `config.logicalId = "<UUID-v4>"`
- [ ] T010 Create schema initialization notebook `fabric/00_Schema_Init.Notebook/.platform` (Fabric metadata) and `fabric/00_Schema_Init.Notebook/notebook-content.py`: using `spark.sql()`, create all four Delta tables (`bronze_events`, `silver_events`, `gold_hourly_metrics`, `quarantine_events`) with `USING DELTA PARTITIONED BY (event_date)` and the `TBLPROPERTIES` from [data-model.md](data-model.md) (`autoOptimize.optimizeWrite`, `autoOptimize.autoCompact`, `logRetentionDuration`, `deletedFileRetentionDuration`); also create `product_catalog` table with the catalog schema

**Checkpoint**: All Delta schemas defined, SparkSession fixture ready, Fabric workspace skeleton committed — user story phases can now begin.

---

## Phase 3: User Story 1 — Raw Event Ingestion Visible Within Minutes (Priority: P1) 🎯 MVP

**Goal**: Deliver a working notebook that reads from the Eventstream landing table, deduplicates by `event_id`, and writes every event (with `ingested_at` and `event_date` stamps) to `bronze_events` via Delta `MERGE INTO`, satisfying SC-001 (≤5 minutes end-to-end).

**Independent Test**: Publish 10 synthetic events to Eventstream, run the Bronze notebook, query `bronze_events` — expect exactly 10 rows with original payload preserved and `ingested_at` populated.

### Tests for User Story 1

- [ ] T011 [P] [US1] Create `tests/unit/test_bronze_ingestion.py`: write a test `test_events_written_to_bronze_with_ingested_at` that creates a small DataFrame matching `BRONZE_SCHEMA` (without `ingested_at`/`event_date`), calls the Bronze write function with a mocked SparkSession, and asserts the output DataFrame contains `ingested_at` (not null) and `event_date` derived from `event_timestamp`
- [ ] T012 [P] [US1] Create `tests/unit/test_deduplication.py` with three tests: `test_first_seen_event_retained` (two rows with same `event_id`, assert one row returned), `test_intra_batch_duplicates_removed` (batch of 5 events where 2 share an `event_id`, assert 4 rows returned), `test_unique_events_all_retained` (10 distinct `event_id` values, assert 10 rows returned)

### Implementation for User Story 1

- [ ] T013 [US1] Create `src/utils/deduplication.py` implementing `deduplicate_by_event_id(df: DataFrame) -> DataFrame`: use `Window.partitionBy("event_id").orderBy(col("ingested_at").asc())` with `row_number()`, filter to `_row_num == 1`, drop helper column — matches the canonical code in [data-model.md](data-model.md#deduplication)
- [ ] T014 [US1] Create `fabric/01_Bronze_Ingestion.Notebook/.platform` with Fabric Git metadata (type=Notebook, displayName="01_Bronze_Ingestion", UUID logicalId)
- [ ] T015 [US1] Implement `fabric/01_Bronze_Ingestion.Notebook/notebook-content.py` with `# Fabric notebook source` header and kernel metadata block for `synapse_pyspark`; read Eventstream landing table via `spark.read.format("delta").table("ClickstreamLakehouse.eventstream_landing")`; add `ingested_at = current_timestamp()` and `event_date = to_date(col("event_timestamp"))`; call `deduplicate_by_event_id`; write via `DeltaTable.forName(...).alias("target").merge(batch.alias("source"), "target.event_id = source.event_id").whenNotMatchedInsertAll().execute()` against `ClickstreamLakehouse.bronze_events`
- [ ] T016 [US1] Create `tests/integration/test_bronze_pipeline.py` with `test_ten_events_appear_in_bronze`: publishes 10 rows to the Eventstream landing table using `spark.createDataFrame`, runs the Bronze MERGE logic, queries `bronze_events`, asserts row count == 10 and `_is_valid` is absent (added in Phase 4) with all `ingested_at` values non-null

**Checkpoint**: US1 complete. Run `pytest tests/unit/test_bronze_ingestion.py tests/unit/test_deduplication.py -v` — all tests must pass. Then run the Fabric notebook in workspace and confirm Bronze table receives events.

---

## Phase 4: User Story 2 — Data Quality Enforcement at Ingestion (Priority: P2)

**Goal**: Integrate null-field validation, event_type allowlist checking, and schema deviation detection into the Bronze notebook so that invalid events are quarantined and valid events carry `_is_valid = True`, satisfying FR-003 through FR-006 and VR-001 through VR-022.

**Independent Test**: Submit 1,000 synthetic events where 50 have `session_id = null` — assert exactly 950 reach Bronze with `_is_valid = True`, 50 are in `quarantine_events` with `rejection_code = "NULL_REQUIRED_FIELD"`, and 0 quarantined events appear in Silver (Silver tested in US3 but its filter is implicit here).

### Tests for User Story 2

- [ ] T017 [P] [US2] Create `tests/unit/test_validation_rules.py` with the following tests:
  - `test_null_event_id_quarantined`: row with `event_id=None` → `_is_valid=False`, `_rejection_code="NULL_REQUIRED_FIELD"`
  - `test_null_session_id_quarantined`: row with `session_id=None` → same outcome
  - `test_null_product_id_quarantined`: row with `product_id=None` → same outcome
  - `test_null_event_type_quarantined`: row with `event_type=None` → same outcome
  - `test_null_event_timestamp_quarantined`: row with `event_timestamp=None` → same outcome
  - `test_invalid_event_type_quarantined`: row with `event_type="click"` → `_rejection_code="INVALID_EVENT_TYPE"`
  - `test_valid_event_passes_all_checks`: fully populated row with `event_type="view"` → `_is_valid=True`, both rejection columns null
  - `test_mixed_batch_correct_split`: DataFrame of 1,000 rows where 50 have `session_id=None` → assert 950 rows with `_is_valid=True`, 50 with `_is_valid=False`
- [ ] T018 [P] [US2] Create `tests/unit/test_schema_detection.py` with the following tests:
  - `test_no_changes_for_expected_schema`: DataFrame with exactly `EXPECTED_FIELDS` columns → `has_changes=False`, `is_breaking=False`
  - `test_added_field_detected`: DataFrame with extra column `ab_variant` → `added=["ab_variant"]`, `has_changes=True`, `is_breaking=False`
  - `test_removed_optional_field_not_breaking`: DataFrame missing `page_url` → `removed=["page_url"]`, `is_breaking=False`
  - `test_removed_required_field_is_breaking`: DataFrame missing `event_id` column → `is_breaking=True`
  - `test_multiple_changes_detected`: DataFrame with one extra + one missing field → both reflected in result

### Implementation for User Story 2

- [ ] T019 [US2] Create `src/utils/validation.py` implementing `validate_events(df: DataFrame) -> DataFrame` using `functools.reduce` across `MANDATORY_FIELDS` for null detection and `col("event_type").isin(VALID_EVENT_TYPES)` for allowlist check; assign `_is_valid`, `_rejection_code`, `_rejection_reason` columns as specified in [data-model.md](data-model.md#mandatory-fields-check); define `MANDATORY_FIELDS = ["event_id", "session_id", "product_id", "event_type", "event_timestamp"]` and `VALID_EVENT_TYPES = frozenset({"view", "add_to_cart", "checkout", "purchase"})`
- [ ] T020 [US2] Create `src/utils/schema_detector.py` implementing `detect_schema_changes(df: DataFrame, expected: frozenset = EXPECTED_FIELDS) -> Dict` comparing `frozenset(df.columns)` to `expected`; return dict with `added`, `removed`, `has_changes`, `is_breaking` (breaking = removed field is in mandatory set); define `EXPECTED_FIELDS` matching the 10 standard event fields
- [ ] T021 [US2] Update `fabric/01_Bronze_Ingestion.Notebook/notebook-content.py` to: (1) call `detect_schema_changes` on incoming batch and log result; (2) strip unknown additive columns; (3) quarantine breaking-schema events to `quarantine_events` with `rejection_code="SCHEMA_BREAKING_CHANGE"` before further processing; (4) call `validate_events` on remaining batch; (5) write invalid rows to `quarantine_events` with their rejection codes and `raw_payload` (original JSON string); (6) write valid rows to `bronze_events` via MERGE INTO; (7) log counts: total received, schema-breaking quarantined, validation-rejected, written to Bronze
- [ ] T022 [US2] Append to `tests/integration/test_bronze_pipeline.py`: test `test_null_events_quarantined_not_in_silver` — create 5 events with `session_id=None`, run validation pipeline logic, assert 0 rows in valid output, 5 rows in quarantine output with correct rejection code

**Checkpoint**: US2 complete. Run `pytest tests/unit/test_validation_rules.py tests/unit/test_schema_detection.py -v` — all 13 tests pass. Update the Bronze notebook in Fabric and confirm quarantine table receives invalid events.

---

## Phase 5: User Story 3 — Catalog-Enriched Event Dataset (Priority: P3)

**Goal**: Deliver a Silver enrichment notebook that broadcasts the product catalog and LEFT OUTER joins it to valid Bronze events, setting `_catalog_miss = True` for unmatched products. Satisfies FR-007, FR-008, and SC-004 (Silver ready within 15 minutes of Bronze write).

**Independent Test**: Query `silver_events` after running the enrichment notebook — confirm records include `product_name` for matched products, `_catalog_miss = True` and `product_name IS NULL` for unmatched products, and no unmatched products appear in `quarantine_events`.

### Tests for User Story 3

- [ ] T023 [P] [US3] Create `tests/unit/test_catalog_enrichment.py` with the following tests:
  - `test_matching_product_enriched`: Bronze row with `product_id="SKU-001"` + catalog row with same ID → Silver row has `product_name`, `product_category`, `product_price` populated and `_catalog_miss=False`
  - `test_catalog_miss_flagged`: Bronze row with `product_id="SKU-UNKNOWN"` (absent from catalog) → Silver row has `_catalog_miss=True`, all catalog fields null
  - `test_catalog_miss_not_quarantined`: CATALOG_MISS Bronze row → appears in Silver output DataFrame, not in a separate rejected set
  - `test_enriched_fields_correct_values`: Verify exact values for `product_name`, `product_category`, `product_price` match catalog row for matched product
  - `test_late_arrival_flag_set_correctly`: Event where `ingested_at - event_timestamp > 3600 seconds` → `_late_beyond_window=True`; event where difference ≤ 3600 → `_late_beyond_window=False`

### Implementation for User Story 3

- [ ] T024 [US3] Create `fabric/02_Silver_Enrichment.Notebook/.platform` with Fabric Git metadata (type=Notebook, displayName="02_Silver_Enrichment", UUID logicalId)
- [ ] T025 [US3] Implement `fabric/02_Silver_Enrichment.Notebook/notebook-content.py`: read validated Bronze events (`_is_valid == True`) for the incremental window (`event_date >= current_date() - 2 days`); load `product_catalog` snapshot selecting only join-needed columns; add `_late_beyond_window = (unix_timestamp("ingested_at") - unix_timestamp("event_timestamp")) > 3600`; perform `broadcast(catalog_df)` LEFT OUTER join on `product_id`; add `_catalog_miss = col("product_name").isNull()` and `enriched_at = current_timestamp()`; drop Bronze-only columns (`ingested_at`, `source_schema_version`, `_is_valid`, `_rejection_code`, `_rejection_reason`); write to `silver_events` via `MERGE INTO` on `event_id` (`WHEN NOT MATCHED INSERT`)
- [ ] T026 [US3] Create `tests/integration/test_silver_pipeline.py` with `test_silver_enrichment_scenario`: create 10 Bronze rows (8 with valid product IDs in catalog, 2 with unknown IDs), run enrichment join, assert 10 rows in Silver output, 8 have `_catalog_miss=False` with non-null `product_name`, 2 have `_catalog_miss=True` with null `product_name`, 0 rows in quarantine output

**Checkpoint**: US3 complete. Run `pytest tests/unit/test_catalog_enrichment.py -v` — all 5 tests pass. Run Silver notebook in Fabric and confirm `silver_events` is populated with catalog fields.

---

## Phase 6: User Story 4 — Hourly Business Metrics for Reporting (Priority: P4)

**Goal**: Deliver a Gold aggregation notebook that groups Silver events by truncated hour, computes all business metrics, and upserts into `gold_hourly_metrics` via `MERGE INTO` — enabling Direct Lake Power BI consumption without manual refresh. Satisfies FR-009 through FR-012 and SC-005 (Gold available within 30 minutes of hour close).

**Independent Test**: Feed exactly 100 `view` + 20 `add_to_cart` + 10 `checkout` + 5 `purchase` events from 105 distinct sessions in the same hour → Gold row shows `total_page_views=100`, `unique_sessions=105`, `order_count=5`, `conversion_rate≈0.0476`.

### Tests for User Story 4

- [ ] T027 [P] [US4] Create `tests/unit/test_hourly_aggregation.py` with the following tests:
  - `test_page_view_count_correct`: 3 view events in same hour → `total_page_views=3`
  - `test_add_to_cart_count_correct`: 2 add_to_cart events → `add_to_cart_count=2`
  - `test_order_count_correct`: 1 purchase event → `order_count=1`
  - `test_unique_session_count_correct`: 5 events across 3 distinct session IDs → `unique_sessions=3`
  - `test_conversion_rate_formula`: 5 orders ÷ 105 sessions → `conversion_rate` within 0.0001 of 0.047619
  - `test_zero_session_hour_row_produced`: DataFrame with 0 rows for a given hour → Gold groupBy still produces a row (achieved by pre-generating the hour key and using a union with an empty-counts row)
  - `test_late_beyond_window_excluded_from_gold`: Events with `_late_beyond_window=True` are filtered before aggregation; they do not inflate counts

### Implementation for User Story 4

- [ ] T028 [US4] Create `fabric/03_Gold_Aggregation.Notebook/.platform` with Fabric Git metadata (type=Notebook, displayName="03_Gold_Aggregation", UUID logicalId)
- [ ] T029 [US4] Implement `fabric/03_Gold_Aggregation.Notebook/notebook-content.py`: read `silver_events` for `event_timestamp >= date_trunc("hour", current_timestamp() - INTERVAL 2 HOURS)`; filter `_late_beyond_window == False`; add `hour_key = date_trunc("hour", col("event_timestamp"))`; apply `groupBy("hour_key").agg(...)` with all metric columns per the canonical code in [data-model.md](data-model.md#gold-aggregation-and-upsert); add `conversion_rate = when(unique_sessions > 0, order_count / unique_sessions).otherwise(0.0)`; add `event_date = to_date("hour_key")`, `event_hour = hour("hour_key")`, `aggregated_at = current_timestamp()`; upsert into `gold_hourly_metrics` via `DeltaTable.merge(...).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()`
- [ ] T030 [US4] Add zero-event hour handling in `fabric/03_Gold_Aggregation.Notebook/notebook-content.py`: generate a time-spine DataFrame of all hours in the processing window (using `spark.range` + `date_trunc`); left-join the aggregated metrics onto the time-spine; fill missing metric columns with 0; this guarantees a Gold row exists for every hour even if Silver had zero events for that hour (satisfies FR-011)
- [ ] T031 [US4] Create `tests/integration/test_gold_pipeline.py` with `test_gold_metrics_accuracy`: create Silver DataFrame with exactly 100 view + 20 add_to_cart + 10 checkout + 5 purchase events across 105 sessions in the same hour; run aggregation; assert Gold DataFrame has 1 row for that hour with all counts correct and `conversion_rate` within tolerance; also assert `aggregated_at` is not null

**Checkpoint**: US4 complete. Run `pytest tests/unit/test_hourly_aggregation.py -v` — all 7 tests pass. Run Gold notebook in Fabric and confirm `gold_hourly_metrics` populates. Open Power BI and confirm Direct Lake semantic model picks up new data without manual refresh.

---

## Phase 7: Polish & Cross-Cutting Concerns

**Purpose**: Data quality monitoring notebook, Fabric Pipeline orchestrator, and final end-to-end validation.

- [ ] T032 [P] Create `fabric/04_Data_Quality_Monitor.Notebook/.platform` with Fabric Git metadata (type=Notebook, displayName="04_Data_Quality_Monitor", UUID logicalId)
- [ ] T033 Create `fabric/04_Data_Quality_Monitor.Notebook/notebook-content.py`: read `quarantine_events` partitioned by `rejected_date` for today; group by `rejection_code` and count; read `bronze_events` for today and count `_is_valid=True` (valid) and `_is_valid=False` (invalid); display summary table: total_received, valid_count, invalid_count, invalid_rate (%), catalog_miss_count; raise `notebookutils.notebook.exit("DATA_QUALITY_ALERT")` if `invalid_rate > 5%` to allow Fabric Pipeline to catch and notify (satisfies FR-014)
- [ ] T034 [P] Run the full unit test suite with `pytest tests/unit/ -v` and confirm all tests pass; fix any failures before proceeding; record final pass count in a comment at the top of `tests/conftest.py`
- [ ] T035 Execute quickstart.md [Integration Scenario 1](quickstart.md#integration-scenario-1-end-to-end-event-flow) in Fabric workspace: publish 10 synthetic events and confirm Bronze → Silver → Gold propagation within the SLA windows; document actual observed latencies in `quickstart.md` under a "Observed Latencies" section
- [ ] T036 Execute quickstart.md [Integration Scenario 4](quickstart.md#integration-scenario-4-hourly-metrics-accuracy) with the exact event counts (100 view + 20 add_to_cart + 10 checkout + 5 purchase from 105 sessions); confirm Gold row matches expected values within tolerance

---

## Dependencies & Execution Order

### Phase Dependencies

- **Phase 1 (Setup)**: No dependencies — start immediately
- **Phase 2 (Foundational)**: Requires Phase 1 — BLOCKS all user stories
- **Phase 3 (US1)**: Requires Phase 2 completion
- **Phase 4 (US2)**: Requires Phase 2 + US1 Bronze notebook exists (T015) — validation is integrated into Bronze
- **Phase 5 (US3)**: Requires Phase 2 + Phase 4 (Silver reads Bronze valid events)
- **Phase 6 (US4)**: Requires Phase 5 (Gold aggregates Silver)
- **Phase 7 (Polish)**: Requires all user story phases complete

### User Story Dependencies (Summary)

```
Phase 1 Setup
    │
    ▼
Phase 2 Foundational ──────────────────────────────────┐
    │                                                   │
    ▼                                                   │
Phase 3 US1 (Bronze Ingestion) ──────────────────────┐ │
    │                                                  │ │
    ▼                                                  │ │
Phase 4 US2 (Validation)  ───────────────────────────┤ │
    │ (extends Bronze notebook from US1)               │ │
    ▼                                                  │ │
Phase 5 US3 (Silver Enrichment)  ────────────────────┤ │
    │                                                  │ │
    ▼                                                  │ │
Phase 6 US4 (Gold Aggregation)  ─────────────────────┘ │
    │                                                    │
    ▼                                                    │
Phase 7 Polish ─────────────────────────────────────────┘
```

### Within Each User Story

- Tests written before implementation (TDD order within each phase)
- Schemas (T004–T007) before notebooks that use them
- `src/utils/` modules before the notebooks that import them
- Bronze notebook (Phase 3) before Silver notebook (Phase 5)

---

## Parallel Execution Examples

### Phase 2 Parallelism (all schema files)

```
T004 src/schemas/bronze_events.py        ─┐
T005 src/schemas/quarantine_events.py    ─┤ all in parallel
T006 src/schemas/silver_events.py        ─┤ (different files)
T007 src/schemas/gold_hourly_metrics.py  ─┘
```

### Phase 3 + Phase 4 Test Parallelism

```
T011 tests/unit/test_bronze_ingestion.py ─┐
T012 tests/unit/test_deduplication.py    ─┤ parallel (different files)
T017 tests/unit/test_validation_rules.py ─┤
T018 tests/unit/test_schema_detection.py ─┘
```

### Phase 5 + Phase 6 Test Parallelism

```
T023 tests/unit/test_catalog_enrichment.py ─┐ parallel
T027 tests/unit/test_hourly_aggregation.py ─┘
```

---

## Implementation Strategy

### MVP First (User Story 1 Only)

1. Complete Phase 1: Setup
2. Complete Phase 2: Foundational (schemas + SparkSession fixture)
3. Complete Phase 3: US1 (Bronze ingestion + deduplication)
4. **STOP and VALIDATE**: Run unit tests + quickstart.md Scenario 1
5. Confirm events flowing into Bronze before adding validation

### Incremental Delivery

1. Phase 1 + 2: Foundation ready
2. Phase 3 (US1): Bronze ingestion — verify events arrive
3. Phase 4 (US2): Data quality gates — verify quarantine works
4. Phase 5 (US3): Silver enrichment — verify catalog join
5. Phase 6 (US4): Gold aggregation — verify Power BI receives data
6. Each phase is independently testable and deployable

### Single Developer Sequence

Following strict priority order with TDD:

```
T001 → T002 → T003
T004–T007 (parallel) → T008 → T009 → T010
T011 → T012 → T013 → T014 → T015 → T016
T017 → T018 → T019 → T020 → T021 → T022
T023 → T024 → T025 → T026
T027 → T028 → T029 → T030 → T031
T032 → T033 → T034 → T035 → T036
```

---

## Notes

- `[P]` tasks touch different files with no pending dependencies — safe to assign to parallel agents
- `[Story]` label traces each task to its user story acceptance criteria in spec.md
- All `tests/unit/` tests must pass locally (`pytest tests/unit/ -v`) before running Fabric notebooks
- All `tests/integration/` tests run inside Fabric Notebooks against the actual Lakehouse
- Commit after each checkpoint (end of each phase) with a descriptive message referencing the user story
- The Fabric `notebookutils` import is not available locally — mock it in unit tests with `pytest-mock`
- `product_catalog` table must exist and have rows before running Silver notebook (T025)
