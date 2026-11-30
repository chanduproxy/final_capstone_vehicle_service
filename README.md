# final_capstone_vehicle_service
Vehicle Service Center Analytics (Use Case #22)
An end-to-end Data Engineering capstone pipeline built with Databricks, Delta Lake, dbt, Git, and Lakeflow Jobs (Workflows). 
This project ingests initial and incremental vehicle service CSV datasets into a governed Medallion architecture (Bronze $\rightarrow$ Silver $\rightarrow$ Gold), performs deterministic business-key merges in dbt, maintains historical audit trails via SCD Type 2 (dbt snapshot), enforces automated data quality tests, and preserves both an initial baseline and post-incremental reporting state.1. Business Context & Data GrainDomain: Automotive After-Sales & Vehicle Service Center OperationsPresenter: Chandu B (Use Case #22)Unity Catalog: final_capstone_projectPrimary Business Key & Grain: service_id (1 row per unique service ticket in curated Silver and current-state Gold layers)
Core Derived Business Measure:
$$\text{service\_amount} = \text{labour\_charge} + \text{parts\_charge} - \text{discount}$$Reporting Dimensions: Service City, Service Type (ANNUAL, STANDARD, EXPRESS), Vehicle Segment (SEDAN, SUV, EV, HATCHBACK), and Warranty / Payment Status.2. End-to-End Medallion Architecture

+-----------------------------------------------------------------------------------+
| 1. SOURCE LAYER (Unity Catalog Volume: final_capstone_project.source.input)       |
|    ├── Vehicle Service Initial.csv      (102 raw rows -> 92 clean baseline rows)  |
|    └── Vehicle Service Incremental.csv  (28 raw rows  -> 24 valid rows, 4 rejects) |
+-----------------------------------------------------------------------------------+
                                         │
                                         ▼
+-----------------------------------------------------------------------------------+
| 2. BRONZE LAYER (Schema: final_capstone_project.bronze - 4 Delta Tables)          |
|    ├── Raw Ingestion: vehicle_bronze & vehicle_bronze_incremental                 |
|    └── Audit & Quarantine: Duplicate keys (SRV0025, SRV0050) & Invalid Domains    |
|        (INVALID_STATUS, INVALID_TYPE) isolated with source-to-target row audit    |
+-----------------------------------------------------------------------------------+
                                         │
                                         ▼
+-----------------------------------------------------------------------------------+
| 3. SILVER LAYER (Schema: final_capstone_project.silver - 2 Delta Tables)          |
|    ├── vehicle_silver (92 rows) & vehicle_silver_incremental (24 valid rows)      |
|    └── Schema alignment, UPPER(TRIM(...)) standardization, type casting &         |
|        derived service_amount calculation (kept separate for dbt merge)           |
+-----------------------------------------------------------------------------------+
                                         │
                                         ▼
+-----------------------------------------------------------------------------------+
| 4. dbt TRANSFORMATION, SNAPSHOT & GOLD LAYER (Schemas: dbt_dev, gold, snapshot)   |
|    ├── Staging:      stg_vehicle_initial (92) & stg_vehicle_incremental (24)      |
|    ├── Intermediate: int_comparison (Full Outer Join) & int_merged_data (114/116) |
|    ├── SCD Type 2:   service_snapshot (check strategy on status, labour & parts)  |
|    │                 + gold_service_snapshot_display (replaces scd_id w/ batch_id)|
|    └── Dual Gold Marts:                                                           |
|        ├── gold_initial (Preserved 92-row baseline KPIs)                          |
|        └── gold_after_incremental (Refreshed post-merge KPIs & CDC deltas)        |
+-----------------------------------------------------------------------------------+
                                         │
                                         ▼
+-----------------------------------------------------------------------------------+
| 5. ORCHESTRATION & VERSION CONTROL (Lakeflow Jobs + GitHub)                       |
|    ├── Stage 1 (Initial_Load):     bronze_cap -> silver_cap -> dbt initial        |
|    └── Stage 2 (Incremental_Load): incremental_bronze -> incremental_silver       |
|                                    -> dbt merge, snapshot, Gold KPIs & dbt test   |
+-----------------------------------------------------------------------------------+
3. Complete Project & Repository Structurefinal_capstone_vehicle/
├── notebooks/                                  # Databricks PySpark & SQL Notebooks
│   ├── Bronze_cap.py                           # Initial CSV ingestion, audit logging & reject quarantine
│   ├── Silver_cap.py                           # Initial Silver standardization & deduplication (92 rows)
│   ├── Incremental_cap.py                      # Incremental CSV ingestion & schema validation (28 rows)
│   ├── incremental_silver.py                   # Incremental Silver standardization (24 valid, 4 rejected)
│   ├── initial_load_orchestrator.py            # Stage 1 orchestrator calling Bronze_cap & Silver_cap
│   ├── incremental_load_orchestrator.py        # Stage 2 orchestrator calling Incremental notebooks
│   └── gold_display_board.sql                  # Executive SQL queries for Gold KPIs & Snapshot Display
│
├── dbt_project/                                # dbt Core / dbt Cloud Transformation Project
│   ├── models/
│   │   ├── staging/
│   │   │   ├── sources.yml                     # Declares final_capstone_project.silver source tables
│   │   │   ├── stg_vehicle_initial.sql         # Staging view over vehicle_silver (92 rows)
│   │   │   └── stg_vehicle_incremental.sql     # Staging view over vehicle_silver_incremental (24 rows)
│   │   ├── intermediate/
│   │   │   ├── int_comparison.sql              # Full outer join on service_id (INSERT/UPDATE/NO_CHANGE)
│   │   │   └── int_merged_data.sql             # Deterministic merge retaining latest state per service_id
│   │   └── marts/
│   │       ├── schema.yml                      # Generic tests (unique, not_null, accepted_values)
│   │       ├── current_service_state.sql       # Unified live state feeding snapshots & Gold marts
│   │       ├── gold_initial.sql                # Preserved baseline Gold table (Initial load only)
│   │       ├── gold_after_incremental.sql      # Merged Gold table (Initial + Incremental)
│   │       ├── gold_service_kpis.sql           # Net revenue, completion rate, WIP & avg ticket value
│   │       ├── gold_city_performance.sql       # Revenue & service count by service_city
│   │       ├── gold_vehicle_performance.sql    # Revenue & service count by vehicle_type
│   │       └── gold_service_snapshot_display.sql # Clean reporting view hiding dbt_scd_id for batch_id
│   │
│   ├── snapshots/
│   │   └── service_snapshot.sql                # SCD Type 2 snapshot (strategy='check' on service_id)
│   │
│   ├── macros/
│   │   └── generate_schema_name.sql            # Routes marts cleanly to gold/snapshot without prefixes
│   │
│   ├── tests/
│   │   └── assert_positive_service_amount.sql  # Custom SQL test validating net revenue >= 0
│   │
│   └── dbt_project.yml                         # Materialization rules (views for staging/int, tables for marts)
│
└── README.md                                   # Project architecture, setup & execution documentation
4. Unity Catalog Schema LayoutCatalogSchemaObjectsPurposefinal_capstone_projectsourceVolume: inputStores raw Vehicle Service Initial.csv and Vehicle Service Incremental.csv.final_capstone_projectbronze4 Delta TablesRaw ingested records plus reject/audit tables for quarantined rows.final_capstone_projectsilvervehicle_silver, vehicle_silver_incrementalCleaned, standardized, and schema-aligned batch tables.final_capstone_projectdbt_devstg_*, int_*dbt staging and intermediate comparison/merge views.final_capstone_projectgoldgold_initial, gold_after_incremental, KPI tables, gold_service_snapshot_displayBusiness-ready reporting marts and clean snapshot display view.final_capstone_projectsnapshotservice_snapshotSCD Type 2 historical audit table tracking status and charge changes.5. Key Engineering HighlightsA. Data Quality & Reject QuarantineInitial Batch (102 rows): Quarantined duplicate service_id rows (SRV0025, SRV0050) and invalid records (INVALID_STATUS, INVALID_TYPE, null keys), yielding 92 verified baseline rows.Incremental Batch (28 rows): Quarantined 4 invalid/rejected rows, passing 24 valid records (status transitions from OPEN $\rightarrow$ COMPLETED, updated labour/parts charges, and new tickets SRV0101–SRV0113) into the dbt merge layer.B. Deterministic Merge & Idempotency (Safe Reruns)int_comparison performs a FULL OUTER JOIN on service_id between stg_vehicle_initial and stg_vehicle_incremental to classify records as INSERT, UPDATE, or NO_CHANGE.Re-running the Incremental pipeline with the same file updates matching keys in place and skips unchanged snapshot attributes—guaranteeing zero duplicate rows on reruns.C. SCD Type 2 Historical Tracking (dbt snapshot)Configured with unique_key='service_id' and strategy='check' monitoring service_status, labour_charge, and parts_charge.When an OPEN ticket closes to COMPLETED, dbt populates dbt_valid_to on the historical OPEN row and inserts the new COMPLETED row with dbt_valid_to = NULL.gold_service_snapshot_display provides an executive view replacing internal dbt_scd_id hashes with human-readable batch_id labels (BATCH_01_INITIAL / BATCH_02_INCREMENTAL).6. Business KPIs Tracked (Gold Layer)Total Net Service Revenue: $\sum (\text{labour\_charge} + \text{parts\_charge} - \text{discount})$ compared across gold_initial vs. gold_after_incremental.Total Service Count: COUNT(DISTINCT service_id) tracking total workload growth.Revenue & Service Count by City: Branch-level performance across Hyderabad, Pune, Mumbai, Chennai, and Bengaluru.Revenue & Service Count by Vehicle Type: Segment-level performance across SEDAN, SUV, EV, and HATCHBACK.Operational Throughput & WIP: Completion rate (COMPLETED vs. OPEN) and unrealized Work-In-Progress (WIP) revenue backlog.7. Pipeline Execution GuideStage 1: Initial Baseline LoadTrigger initial_load_orchestrator in Databricks (runs Bronze_cap $\rightarrow$ Silver_cap).Execute baseline dbt models and initial snapshot:dbt run --select stg_vehicle_initial gold_initial
dbt snapshot
dbt test --select stg_vehicle_initial gold_initial
Stage 2: Incremental Load & MergeTrigger incremental_load_orchestrator in Databricks (runs Incremental_cap $\rightarrow$ incremental_silver).Execute full dbt merge, snapshot update, Gold marts, and quality tests:dbt run
dbt snapshot
dbt test
Inspect final outputs in gold_display_board.sql (gold_after_incremental, gold_city_performance, gold_vehicle_performance, and gold_service_snapshot_display).