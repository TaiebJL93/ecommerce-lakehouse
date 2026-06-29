# Implementation Plan: Real-Time Clickstream Lakehouse Pipeline

**Branch**: `001-clickstream-lakehouse-pipeline` | **Date**: 2026-06-29 | **Spec**: [spec.md](spec.md)

**Input**: Feature specification from `specs/001-clickstream-lakehouse-pipeline/spec.md`

## Summary

Build a four-stage Bronze → Silver → Gold → Power BI pipeline on Microsoft Fabric that ingests JSON clickstream events in near real-time, enforces data quality rules at ingestion, enriches events with product catalog attributes via a left-outer broadcast join, aggregates hourly business metrics, and serves a Direct Lake Power BI semantic model — all implemented as PySpark Fabric Notebooks stored in the Fabric workspace Git integration format (`.Notebook/notebook-content.py`).

## Technical Context

**Language/Version**: Python 3.11 with PySpark (Fabric Spark Runtime 3.5 — `synapse_pyspark` kernel)

**Primary Dependencies**:
- `pyspark` (bundled in Fabric Spark Runtime 3.5)
- `delta` (Delta Lake 3.x, bundled in Fabric)
- `notebookutils` (Fabric-native API for Lakehouse mounts, secret access, notebook chaining)
- `pytest` + `pyspark` local mode for unit tests
- `pytest-mock` for catalog stub fixtures

**Storage**: Microsoft Fabric Lakehouse (OneLake) — Delta Lake format for all four tables (Bronze, Silver, Gold, Quarantine); product catalog also Delta

**Testing**: `pytest` with local `SparkSession` for unit tests; Fabric Notebook execution for integration tests against actual Lakehouse tables

**Target Platform**: Microsoft Fabric workspace (Spark compute pool); notebooks synced via Git integration to GitHub/Azure DevOps

**Project Type**: Data engineering pipeline (batch micro-batch notebooks scheduled via Fabric Pipeline or Data Activator)

**Performance Goals**:
- Bronze ingestion latency ≤ 5 minutes end-to-end (SC-001)
- Silver enrichment completes within 15 minutes of Bronze write (SC-004)
- Gold aggregation available within 30 minutes of hour close (SC-005)
- Sustained throughput: 10,000 events/minute during peak (SC-008)

**Constraints**:
- Deduplication on `event_id` — first-write wins; duplicates logged and discarded
- Late-arrival tolerance: 60-minute window; events beyond 60 minutes reach Silver but are excluded from Gold updates
- Schema change handling: additive changes are forward-compatible (strip new fields, log deviation); breaking changes quarantine affected events
- No cross-region replication in scope for v1
- All secrets (connection strings, catalog credentials) accessed via Fabric environment variable / Key Vault reference, never hard-coded

**Scale/Scope**:
- Normal load: 1,000–10,000 events/minute
- Peak load (sales campaigns): up to 30,000 events/minute
- Data retention: Bronze 90 days, Silver 1 year, Gold indefinitely

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

> The project constitution (`/.specify/memory/constitution.md`) contains only unfilled template placeholders — no project-specific principles have been ratified. No constitution violations to check against. This gate is informally satisfied; the constitution should be populated before tasks are generated.

**Post-design re-check**: All design decisions in this plan use incremental Delta Lake patterns, broadcast joins for dimension tables, and standard pytest patterns for unit testing — no unusual complexity is introduced.

## Project Structure

### Documentation (this feature)

```text
specs/001-clickstream-lakehouse-pipeline/
├── plan.md              # This file
├── research.md          # Phase 0 output
├── data-model.md        # Phase 1 — Delta schema definitions
├── quickstart.md        # Phase 1 — validation guide
├── contracts/
│   ├── clickstream-event-schema.json   # JSON Schema for incoming events
│   └── validation-rules.md            # Named validation rules catalogue
└── tasks.md             # Phase 2 output (/speckit-tasks — NOT created here)
```

### Source Code (repository root)

Notebooks follow Microsoft Fabric Git integration format: each notebook is a folder named `<DisplayName>.Notebook/` containing a `.platform` metadata file and `notebook-content.py`.

```text
fabric/                                         # Fabric workspace Git sync root
├── ClickstreamLakehouse.Lakehouse/
│   └── .platform                              # Lakehouse item metadata
│
├── 01_Bronze_Ingestion.Notebook/
│   ├── .platform
│   └── notebook-content.py                    # Bronze ingestion + validation
│
├── 02_Silver_Enrichment.Notebook/
│   ├── .platform
│   └── notebook-content.py                    # Catalog join → Silver write
│
├── 03_Gold_Aggregation.Notebook/
│   ├── .platform
│   └── notebook-content.py                    # Hourly aggregation → Gold write
│
└── 04_Data_Quality_Monitor.Notebook/
    ├── .platform
    └── notebook-content.py                    # Validation metrics + alerting

src/                                            # Shared Python modules (pip-installed or %run)
├── schemas/
│   ├── __init__.py
│   ├── bronze_events.py                       # StructType definition for Bronze
│   ├── silver_events.py                       # StructType definition for Silver
│   ├── gold_hourly_metrics.py                 # StructType definition for Gold
│   └── quarantine_events.py                   # StructType definition for Quarantine
└── utils/
    ├── __init__.py
    ├── validation.py                          # validate_events(), build_quarantine_df()
    ├── schema_detector.py                     # detect_schema_changes()
    └── deduplication.py                       # deduplicate_by_event_id()

tests/
├── conftest.py                                # shared SparkSession fixture
├── unit/
│   ├── test_validation_rules.py
│   ├── test_schema_detection.py
│   ├── test_catalog_enrichment.py
│   ├── test_hourly_aggregation.py
│   └── test_deduplication.py
└── integration/
    ├── test_bronze_pipeline.py
    ├── test_silver_pipeline.py
    └── test_gold_pipeline.py

requirements-dev.txt                           # pytest, pytest-mock, pyspark (local)
```

**Structure Decision**: Fabric workspace items live under `fabric/` (synced to workspace via Git integration). Reusable Python logic lives under `src/` to be testable locally without a running Spark cluster. Unit tests under `tests/unit/` use a local SparkSession; integration tests under `tests/integration/` target actual Fabric Lakehouse paths and are run within Fabric Notebooks.

## Complexity Tracking

No constitution violations detected — no complexity justification required.
