# Feature Specification: Real-Time Clickstream Lakehouse Pipeline

**Feature Branch**: `001-clickstream-lakehouse-pipeline`

**Created**: 2026-06-29

**Status**: Draft

**Input**: User description: "Build a real-time e-commerce clickstream ingestion and catalog enrichment pipeline using Microsoft Fabric. It must ingest JSON clickstream events via Fabric Eventstream, load them into a Lakehouse Bronze zone, run PySpark transformations to join catalog dimensions (Silver), aggregate hourly conversion/traffic metrics (Gold), and prepare them for a Direct Lake Power BI model. Include data validation rules for null values and schema changes."

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Raw Event Ingestion Visible Within Minutes (Priority: P1)

As an e-commerce data engineer, I need clickstream events generated on the storefront to appear in the raw data store within minutes of occurring, so that the data platform stays current and downstream processes can operate on fresh data.

**Why this priority**: Without reliable real-time ingestion, all downstream enrichment and reporting is stale. This is the foundation the entire pipeline rests on.

**Independent Test**: Can be fully tested by triggering synthetic click events from a test storefront session and confirming their presence in the raw Bronze storage zone within 5 minutes, delivering a verified ingestion path.

**Acceptance Scenarios**:

1. **Given** the e-commerce platform emits a valid JSON clickstream event, **When** the event is published to the ingestion endpoint, **Then** the event appears in the Bronze storage zone within 5 minutes with its original payload preserved unchanged.
2. **Given** a burst of 10,000 events arrives within one minute, **When** all events are processed, **Then** all events are stored in Bronze with no data loss confirmed via event count reconciliation.
3. **Given** the ingestion stream is temporarily unavailable, **When** it recovers, **Then** events that arrived during the gap are replayed and stored in order without duplication.

---

### User Story 2 - Data Quality Enforcement at Ingestion (Priority: P2)

As a data engineer, I need every incoming clickstream event to be validated against defined rules (required fields, allowed values, schema shape) before it proceeds downstream, so that enriched and aggregated datasets remain trustworthy.

**Why this priority**: Corrupt or incomplete events flowing undetected into Silver/Gold layers would silently poison business metrics. Early quarantine protects all downstream consumers.

**Independent Test**: Can be fully tested by submitting events with known violations (null session ID, missing product ID, unexpected schema field) and confirming each is quarantined with a documented rejection reason, with no violation reaching the Silver layer.

**Acceptance Scenarios**:

1. **Given** an incoming event has a null value in a mandatory field (event ID, session ID, product ID, event type, or timestamp), **When** the event is processed, **Then** the event is quarantined with rejection reason "NULL_REQUIRED_FIELD" and does not advance to enrichment.
2. **Given** an incoming event contains fields not present in the expected schema, **When** the event is processed, **Then** the schema deviation is logged with the event ID and field name; compatible fields are preserved and the event proceeds with the unexpected fields stripped and the deviation recorded.
3. **Given** an incoming event is missing fields that were present in the previous schema version, **When** the event is processed, **Then** the pipeline logs the schema regression, applies a null-safe default where possible, and quarantines the event if no safe default exists.
4. **Given** a batch of 1,000 events where 50 have null required fields, **When** all are processed, **Then** exactly 950 proceed to enrichment and 50 are in the quarantine store with individual rejection reasons.

---

### User Story 3 - Catalog-Enriched Event Dataset (Priority: P3)

As a data analyst, I need clickstream events joined with current product catalog attributes (product name, category, price, availability status) so that I can analyze shopping behavior by product dimension without manual lookups.

**Why this priority**: Raw clickstream events contain only product IDs; business questions require product context. Without enrichment, analysts cannot segment by category, price tier, or brand.

**Independent Test**: Can be fully tested by querying the Silver dataset and confirming that event records include product name, category, price, and availability fields sourced from the catalog, delivering a usable enriched dataset for analysis.

**Acceptance Scenarios**:

1. **Given** validated Bronze events exist and the product catalog contains the referenced product IDs, **When** the enrichment process runs, **Then** each Silver record contains all catalog attributes for its product ID.
2. **Given** a clickstream event references a product ID not present in the current catalog, **When** enrichment runs, **Then** the event is included in Silver with catalog fields set to null and a flag indicating "CATALOG_MISS" — it is not quarantined.
3. **Given** the product catalog is updated with new pricing, **When** subsequent enrichment runs, **Then** new Silver records reflect the updated catalog values; previously enriched records are not retroactively modified.
4. **Given** enrichment completes, **When** a data analyst queries Silver events, **Then** enriched records are available within 15 minutes of the corresponding Bronze events being written.

---

### User Story 4 - Hourly Business Metrics for Reporting (Priority: P4)

As a business analyst or category manager, I need hourly aggregated metrics (page views, add-to-cart counts, conversion rate, revenue) available in Power BI without having to trigger a manual data refresh, so that I can monitor trading performance throughout the day.

**Why this priority**: Hourly granularity is the standard cadence for intraday e-commerce performance monitoring. Availability without manual refresh enables self-service BI consumption.

**Independent Test**: Can be fully tested by confirming that the Gold metrics table contains a closed-hour row with correct traffic counts, add-to-cart counts, and conversion rate within 30 minutes of the hour ending, and that the Power BI report reflects these values without a manual dataset refresh.

**Acceptance Scenarios**:

1. **Given** enriched Silver events exist for a completed hour, **When** the aggregation process runs, **Then** a Gold metrics row is produced for that hour containing: total page views, unique sessions, add-to-cart count, order count, and conversion rate (orders ÷ sessions).
2. **Given** a Gold metrics row for the most recent closed hour, **When** a business analyst opens the Power BI report, **Then** the report displays the latest hour's data without the analyst triggering a manual refresh.
3. **Given** a late-arriving event with a timestamp from a previously closed hour arrives within 60 minutes of that hour ending, **When** the event is processed, **Then** it is included in the correct historical hour's Gold metrics row, updating the aggregate.
4. **Given** an hour has zero events (e.g., scheduled maintenance window), **When** aggregation runs, **Then** a Gold metrics row for that hour is created with zero counts rather than an absent row, preserving a complete time series.

---

### Edge Cases

- What happens when the e-commerce platform sends duplicate events with the same event ID?
- How does the system handle events with future-dated timestamps (clock skew on the source platform)?
- What happens when the product catalog source becomes temporarily unavailable during an enrichment run?
- How are events handled when they arrive more than 60 minutes after their recorded timestamp (outside the late-arrival window)?
- What happens if the Gold aggregation process runs before Silver enrichment completes for the same hour?

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The system MUST continuously receive JSON-formatted clickstream events from the e-commerce platform in near real-time without requiring manual ingestion triggers.
- **FR-002**: The system MUST store every received event in the Bronze storage zone with its original payload fully preserved — no fields may be dropped or modified at this stage.
- **FR-003**: The system MUST validate each incoming event for the presence of mandatory fields: event ID, user session ID, product ID, event type, and event timestamp.
- **FR-004**: Events that fail mandatory field validation MUST be written to a quarantine store with a machine-readable rejection code and a human-readable description; they MUST NOT advance to enrichment.
- **FR-005**: The system MUST detect additions, removals, or type changes to the incoming event schema relative to the expected schema definition.
- **FR-006**: On schema deviation, the system MUST log the deviation (event ID, field name, deviation type) without halting the pipeline; compatible fields MUST be processed and incompatible-only records MUST be quarantined.
- **FR-007**: The system MUST enrich validated Bronze events with product catalog attributes (product name, category, price, availability) by matching on product ID.
- **FR-008**: Events referencing product IDs absent from the catalog MUST be included in the Silver layer with catalog fields null and a "CATALOG_MISS" indicator; they MUST NOT be quarantined.
- **FR-009**: The system MUST aggregate Silver events into hourly summaries containing: total page views, unique session count, add-to-cart count, completed order count, and conversion rate.
- **FR-010**: The system MUST include late-arriving events (up to 60 minutes past the hour boundary) in the correct hour's aggregate.
- **FR-011**: The system MUST produce a Gold metrics row for every hour in the operating window, including hours with zero events.
- **FR-012**: Aggregated Gold metrics MUST be made available to the business intelligence reporting layer in a manner that does not require manual refresh actions by report consumers.
- **FR-013**: The quarantine store MUST be queryable by data engineers to review rejected records, their rejection codes, and original payloads.
- **FR-014**: The system MUST emit an observable count of validated, quarantined, and catalog-miss events per processing cycle for operational monitoring.

### Key Entities

- **Clickstream Event**: A user interaction record capturing event ID, session ID, user ID (when authenticated), product ID, event type (view / add-to-cart / checkout / purchase), timestamp, and device/channel context.
- **Product Catalog**: Reference dataset of products with product ID, name, category hierarchy, current price, and availability status; updated periodically from the merchandising system.
- **Bronze Layer**: Immutable append-only store of raw events as received; serves as the system of record for reprocessing.
- **Silver Layer**: Cleansed, validated, catalog-enriched event dataset; primary source for analytical queries and aggregation.
- **Gold Layer**: Pre-aggregated hourly business metrics table; optimized for reporting consumption.
- **Quarantine Record**: A rejected event stored alongside its rejection code, rejection timestamp, and original raw payload for engineering investigation.
- **Validation Rule**: A named constraint (required field, schema shape expectation) applied to each incoming event during ingestion.
- **Schema Definition**: The expected field set and types for incoming clickstream events against which schema deviation is detected.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: Clickstream events are available in the Bronze storage zone within 5 minutes of the corresponding user action occurring on the e-commerce platform, measured end-to-end under normal load.
- **SC-002**: 100% of incoming events pass through validation; zero events bypass the validation step and enter the enrichment layer without a validation decision record.
- **SC-003**: Events with validation failures appear in the quarantine store within the same processing cycle (≤5 minutes) as events that pass validation, with no mixing of rejected and valid events in the Silver layer.
- **SC-004**: Enriched Silver datasets are available within 15 minutes of the raw Bronze events being written, under steady-state load.
- **SC-005**: Hourly Gold metrics for a completed hour are available in the reporting layer within 30 minutes of that hour ending.
- **SC-006**: Business intelligence reports reflect the most recently completed hour's data without any manual intervention by report consumers.
- **SC-007**: Schema deviations in incoming events are detected and logged within one processing cycle without the pipeline halting or data loss occurring.
- **SC-008**: The pipeline sustains ingestion and processing of at least 10,000 clickstream events per minute without event loss during peak load periods.
- **SC-009**: At least 95% of incoming events with valid required fields successfully complete enrichment and appear in the Silver layer.
- **SC-010**: Duplicate events (same event ID received more than once) are deduplicated such that only one record per event ID appears in the Silver and Gold layers.

## Assumptions

- Microsoft Fabric has been selected as the target data platform; all pipeline components (ingestion stream, Lakehouse storage zones, transformation compute, and BI reporting) operate within this platform.
- The e-commerce storefront is already instrumented and is emitting JSON clickstream events to the designated ingestion endpoint; storefront instrumentation is out of scope for this feature.
- Product catalog data is already available within the data platform and is refreshed at a cadence sufficient to keep enrichment current (assumed: at least daily).
- The five mandatory event fields are: `event_id`, `session_id`, `product_id`, `event_type`, and `event_timestamp`; this list can be extended without changing the validation architecture.
- A "conversion" is defined as a completed purchase (event_type = "purchase"); add-to-cart is tracked as a separate metric.
- Late-arrival tolerance window is 60 minutes; events arriving more than 60 minutes past their recorded timestamp are processed into Silver but flagged and excluded from Gold aggregation updates to prevent unbounded reprocessing.
- Duplicate detection is based on `event_id`; the first-seen record is retained and subsequent duplicates are logged and discarded.
- Event volume during normal operations is 1,000–10,000 events per minute; seasonal peaks (sales campaigns) may reach 30,000 events per minute and the pipeline must scale accordingly.
- Raw Bronze events are retained for 90 days; Silver enriched events for 1 year; Gold aggregates indefinitely.
- The pipeline operates in a single geographic region; cross-region replication and disaster recovery are out of scope for v1.
- The Power BI reporting model uses a Direct Lake connection to the Gold layer, enabling automatic data freshness without scheduled dataset refresh.
- Schema change handling follows a forward-compatible strategy: additive changes (new fields) are processed with new fields captured; breaking changes (removed required fields) trigger quarantine for the affected events.
