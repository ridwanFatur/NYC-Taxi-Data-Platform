# Assignment 1: Batch ETL into a Star Schema (Airflow · PostgreSQL · Superset)

An automated, idempotent monthly batch pipeline:

- **downloads** NYC Yellow Taxi trip files,
- **cleans** them in Python with explicit, counted rejection rules,
- **loads** them into a **PostgreSQL star schema** (one fact table, six dimensions),
- **logs and audits** every step,
- **serves** the business metrics on an **Apache Superset** dashboard provisioned as code.

| Component | Choice |
|---|---|
| Environment & scripting | Jupyter notebooks `01`–`05`, Python 3.10+ |
| Orchestration | **Apache Airflow 3.3** (LocalExecutor, TaskFlow API, Docker) |
| Database | **PostgreSQL 16** (Docker) |
| Visualization | **Apache Superset 6.1** (dashboard imported as code) |

| Light | Dark |
|---|---|
| ![Superset dashboard, light theme](docs/superset_dashboard.png) | ![Superset dashboard, dark theme](docs/superset_dashboard_dark.png) |

![Superset login page](docs/superset_login.png)

The dashboard uses a custom *Borough Pulse* brand: teal accent, indigo data colour and a coral highlight, Plus Jakarta Sans for text and Space Grotesk for figures, a pulse-line logo mark, and light and dark variants. Superset follows the OS setting, and you can switch with the theme menu in the navbar. The header is a gradient banner and each KPI card has its own accent colour. The login page is a centred card on a full-screen teal/indigo backdrop, and logging in opens this dashboard directly.

The KPI tiles are Handlebars charts on a virtual dataset (`kpi_monthly`). They show:
- the value
- the change from the previous month, for the latest month in the current filter
- two supporting figures, such as daily average and peak day, or tips share and tips

The *Peak Hours* chart is also a Handlebars chart, on the `hourly_profile` virtual dataset:
- each bar is shaded by its volume relative to the busiest hour, and the peak hour is coral
- a badge shows the peak hour
- the footer gives the quietest and busiest hours

The dataset applies the Month filter inside its SQL through Jinja (`filter_values`), so the shading and peak follow the selection. This needs the `ENABLE_TEMPLATE_PROCESSING` feature flag.

---

## 1. Quick start

### Option A: everything with one Docker Compose

After downloading the data (notebook `01. Download Data.ipynb`), start PostgreSQL, Airflow and Superset together
from the project root:

```bash
docker compose up -d --build      # stop with: docker compose down (data is kept)
```

or run the notebook **`06. Run All.ipynb`**. It does the same and also:
- prepares the folders (`AIRFLOW_UID`, copies `data/raw/` into `airflow/data/raw/`),
- waits until every service is healthy,
- shows the backfill progress.

The root `docker-compose.yml` doesn't redefine any service. It *includes* `postgresql/`, `airflow/` and `superset/`
`docker-compose.yml` unchanged, so each stack keeps its own `.env`, folders and Dockerfile. It only adds two things:
- the start order: Airflow and Superset wait for the database setup,
- the network `nyc-taxi-net`, which it creates itself.

Use Option A **or** Option B, not both at the same time: they share the container name `nyc-taxi-postgres` and the
ports. Notebook 06 stops the separate stacks first if they are running.

> On Linux, the plain `docker compose up` needs `AIRFLOW_UID` in `airflow/.env` set to your user id (`id -u`). Notebooks 03 and 06 set it for you.

### Option B: one notebook per component

Open the notebooks in order and run every cell:

| Notebook | What it does |
|---|---|
| `01. Download Data.ipynb` | Downloads the Yellow Taxi files for 2023-01 and 2023-02 and the zone lookup into `data/raw/` (standard library only) |
| `02. Run Postgresql.ipynb` | Checks Docker, starts PostgreSQL (`postgresql/`), creates the roles and databases, applies the star schema. Also: the Task 5 queries, stop / reset |
| `03. Run Airflow.ipynb` | Starts Airflow (`airflow/`). The DAG backfills both months automatically. Also: follow the backfill, trigger another month, stop |
| `04. Run Superset.ipynb` | Starts Superset (`superset/`) with the dashboard imported as code. Also: re-import, stop |
| `05. Run Test.ipynb` | Installs `tests/requirements.txt` into the notebook's own Python environment (no `.venv`) and runs the 22 unit tests. Needs no Docker, so it can run at any time |

Each component is its own Docker Compose stack, with its own `docker-compose.yml`, `.env` and folders, and the tests
have their own folder `tests/`. No folder is shared; where two of them need the same file (the `taxi_etl` package,
`schema.sql`), each has its own copy.
The PostgreSQL stack creates the Docker network `nyc-taxi-net`; Airflow and Superset join it and reach the database at
`nyc-taxi-postgres:5432`, so **run 02 before 03 and 04**.

Optional cells (triggering another month, re-import, stop, reset) are guarded by a flag such as
`STOP_AIRFLOW = False`, so *Run All* never stops anything. Set the flag to `True` and run the cell.

On a 16-CPU laptop the backfill takes about 3 minutes per month. Then:

| What | Where | Login |
|---|---|---|
| Airflow | http://localhost:8080 (DAG `nyc_taxi_monthly_etl`) | admin / admin |
| Superset | http://localhost:8088 (dashboard *NYC Taxi - Trip Analytics*) | admin / admin |
| PostgreSQL | `localhost:5433`, db `taxi_dw` | etl_user / etl_password |

Other months:
- To backfill more months, change `START_MONTH` / `END_MONTH` in notebook 01 and `TAXI_START_MONTH` / `TAXI_END_MONTH` in `airflow/.env`.
- To (re)load any month on demand, use section 6 of notebook 03 (DAG param `{"month": "2023-03"}`).

---

## 2. Architecture

```mermaid
flowchart LR
    TLC[(NYC TLC<br/>CloudFront)] -->|notebook 01 /<br/>requests in extract| RAW[airflow/data/raw/*.parquet]
    subgraph Airflow["Airflow DAG: nyc_taxi_monthly_etl (one run = one month)"]
        CS[create_schema] --> RP[resolve_period] --> S{{wait_for_source_file<br/>sensor, reschedule}} --> EX[extract_trips]
        CS --> LZ[load_dim_location]
        EX --> TR[transform_trips] --> LF[load_fact]
        LZ --> LF
        LF --> DQ[data_quality_checks] --> RM[refresh_marts] --> SUM[log_run_summary]
    end
    RAW --> EX
    TR --> PROC[airflow/data/processed/*.clean.parquet]
    subgraph PG["PostgreSQL: taxi_dw"]
        DW[(dw.* star schema)]
        MART[(mart.* materialized views)]
        AUD[(etl_audit.pipeline_runs)]
    end
    LF --> DW --> RM --> MART
    Airflow -. every step .-> AUD
    MART --> SS[Superset dashboard]
    AUD --> SS
```

**Separation of concerns:**
- `taxi_etl/` is a plain Python package with no Airflow imports in its logic, so the tests run it without Airflow.
- `dags/` only wires the steps together and uses Airflow features: connections, the sensor, retries, callbacks, params and catch-up.
- SQL lives in `sql/`.

### 2.1 Star schema (`sql/schema.sql`)

```mermaid
erDiagram
    fact_taxi_trips }o--|| dim_date : "pickup_date_key / dropoff_date_key"
    fact_taxi_trips }o--|| dim_time : "pickup_time_key / dropoff_time_key"
    fact_taxi_trips }o--|| dim_location : "pickup_location_key / dropoff_location_key"
    fact_taxi_trips }o--|| dim_vendor : vendor_key
    fact_taxi_trips }o--|| dim_payment_type : payment_type_key
    fact_taxi_trips }o--|| dim_rate_code : rate_code_key
    fact_taxi_trips {
        bigint trip_key PK
        timestamp pickup_datetime
        timestamp dropoff_datetime
        smallint passenger_count
        numeric trip_distance_miles
        numeric trip_duration_minutes
        numeric fare_amount
        numeric tip_amount
        numeric total_amount
        text source_file "lineage + idempotent reloads"
        text load_run_id
    }
    dim_date { int date_key PK "YYYYMMDD" date full_date text year_month bool is_weekend }
    dim_time { smallint time_key PK "hour 0-23" text day_part bool is_rush_hour }
    dim_location { smallint location_key PK "TLC LocationID" text borough text zone }
    dim_payment_type { smallint payment_type_key PK text payment_type_name bool is_revenue }
```

Design decisions:
- **Grain:** one row per trip. All money and distance measures are additive, so any roll-up is correct.
- **Role-playing dimensions:** date, time and location are each referenced twice (pickup and dropoff), so they aren't duplicated as tables.
- **`dim_date` and `dim_time` are generated in SQL** (2015–2030, 24 hours) rather than loaded. `dim_time` is hour-grain because the business questions are hour-level, and minute grain would be 60× larger for no gain.
- **Small, stable code sets** (vendor, payment type, rate code, TLC zone) keep the source code as the key, and every dimension has an explicit **Unknown member**. The fact load resolves keys with `LEFT JOIN … COALESCE(key, unknown)`, so an unexpected code never drops a trip or breaks a foreign key.
- **Foreign keys are enforced**, and indexes cover the common filter and join columns. Because each month loads in pickup order, a **BRIN** index on `pickup_datetime` serves time-range scans at a tiny size.
- **Mart layer:** four small materialized views in `mart.*` back the dashboard, so dashboard queries take milliseconds. They store **sums, not averages**, so Superset re-aggregates correctly under any filter. For example, fare per mile is computed as `SUM(fare)/SUM(miles)`.
- **Security:** Superset connects as a read-only role, `bi_reader`.

### 2.2 Pipeline behaviour

| Step | What it does | Idempotency |
|---|---|---|
| `create_schema` | Runs `schema.sql` + `marts.sql` (`SQLExecuteQueryOperator`) | `IF NOT EXISTS` / `ON CONFLICT DO NOTHING` |
| `wait_for_source_file` | `@task.sensor` in **reschedule** mode: TLC publishes about 2 months late, and reschedule frees the worker slot between pokes | |
| `extract_trips` | Streams the download to `.part`, renames atomically, validates the Parquet footer and required columns | Reuses a valid cached file; re-downloads a corrupt one |
| `load_dim_location` | Upserts the official zone lookup | `ON CONFLICT DO UPDATE` |
| `transform_trips` | Streams **250k-row Arrow batches** through `clean_trips()` and writes cleaned Parquet. Memory stays flat. | Overwrites its output atomically |
| `load_fact` | One transaction: advisory lock, `COPY` into a temp staging table, `DELETE` the month, `INSERT … SELECT` with key lookups, verify inserted = staged | A re-run **replaces** the month and never duplicates it. Any failure rolls back everything. |
| `data_quality_checks` | Row count matches the load, pickups within the month, no negative amounts (hard); unknown-zone share < 5% (soft) | `retries=0`: a data problem isn't fixed by retrying |
| `refresh_marts` | `REFRESH MATERIALIZED VIEW …` + `ANALYZE` | |
| `log_run_summary` | One `pipeline_end` JSON record with start/end times and per-step row counts | |

**Cleaning rules.** Each rejected row is counted per rule and stored in the audit table:

| Rule | Rows rejected, 2023-01 |
|---|---|
| `negative_or_missing_amount`: refunds/voids appear as negative amounts | 25,202 |
| `non_positive_or_excessive_duration`: dropoff ≤ pickup, or a trip over 6 hours | 3,956 |
| `invalid_distance`: below 0 or above 200 mi | 70 |
| `pickup_outside_period`: stray 2008/2022 records inside the 2023-01 file | 48 |
| `duplicate` (within a batch) | 0 |
| **Total: 29,276 of 3,066,766 (0.95%)** | |

**Other conformations:**
- `passenger_count = 0` becomes NULL (unknown).
- A missing rate code maps to 99; a missing payment type maps to 5 (Unknown).
- `Airport_fee` and `airport_fee` column-name variants are both accepted.

**Quality gate:** if more than `TAXI_MAX_REJECT_RATIO` (10%) of rows are rejected, the transform fails. This catches a schema or feed change before it reaches the warehouse.

### 2.3 Monitoring, logging and alerting (Task 4)

- **Structured logging** (`taxi_etl/logging_utils.py`). Every record is one JSON line, for example `{"event": "step_end", "step": "load_fact", "rows_in": …, "duration_seconds": …}`. Records go to the Airflow task log and to `airflow/logs/etl/pipeline.jsonl`, which is rotating and ready for Loki/ELK.
- **Run audit** (`etl_audit.pipeline_runs`). Each step upserts its status (`running`, then `success` or `failed`), timing, rows in/out/rejected, details (rejections per rule, quality-check results) and the error message. The audit is written over its own connection, so failures are recorded even when the main transaction rolls back, and an audit-write failure never breaks the pipeline. It appears as the *ETL Pipeline Runs* table on the dashboard.
- **Explicit error handling:**
  - Typed exceptions: `SourceValidationError`, `DataQualityError`, `LoadVerificationError`, `DataQualityCheckError`.
  - Each step logs `step_failed` with the stack trace and re-raises, so Airflow marks the task failed.
- **Airflow alerting:**
  - Retries with exponential backoff and `execution_timeout`.
  - `on_retry_callback` logs a warning.
  - `on_failure_callback` (task) and the DAG-level failure callback emit `airflow_task_failed` / `airflow_dag_failed` ERROR events, and also post to a Slack/Teams webhook when `ALERT_WEBHOOK_URL` is set.
  - A DAG success callback logs `airflow_dag_success`.

### 2.4 Answers (Task 5), Jan–Feb 2023

| Question | Result (from `sql/analytics_queries.sql`) |
|---|---|
| **Average fare per mile** | **$5.44** weighted (Σ fare / Σ miles, trips ≥ 0.1 mi). The per-trip average is $7.53, which short trips inflate; the median is $6.90. Manhattan is $6.18/mi, Queens $4.07/mi. |
| **Peak hours** | **18:00–18:59** (7.1% of trips), then 17:00 and 16:00. Peak is 18:00 on Tue–Sat, 17:00 on Monday and 16:00 on Sunday. The quietest hour is 04:00. |
| **Revenue by payment type** | Credit card **$133.1M (82.1%)**, cash $23.4M (14.4%), flex fare $4.2M (2.6%), dispute $0.9M, no charge $0.5M. The total is $162.2M across 5.92M trips. |

---

## 3. Assumptions & decisions

- **Months:** 2023-01 and 2023-02, the example given in the brief. The range is configurable.
- **Revenue = `total_amount`**, which includes surcharges, taxes, tips and tolls. *Fare per mile* uses `fare_amount` only, because that is the metered component.
- **One Postgres server hosts three databases** (warehouse, Airflow metadata, Superset metadata) to keep the local footprint small. In production these would be separate instances.
- **One Compose stack per component** (`postgresql/`, `airflow/`, `superset/`), each with its own `.env`. The root `docker-compose.yml` runs all three as one project by including those files unchanged (Compose `include`). Shared settings (database users and passwords) are repeated in each `.env` and must match `postgresql/.env`. Shared code is copied, not mounted: `airflow/taxi_etl/` (run by the DAG) and `tests/taxi_etl/` (run by the tests) are identical copies, so **after editing one, copy the change into the other**. The last cell of notebook 05 reports any file that differs. The same goes for `postgresql/sql/` and `airflow/sql/`.
- **Hour-grain time dimension; zone IDs used as keys** (see 2.1).
- **Duplicates** are removed within each 250k-row batch. The TLC feed has effectively none, and a cross-batch check would require holding the whole month in memory.
- **Airflow 3** with the FAB auth manager for the classic username/password login. The ETL builds its psycopg2 connection from the Airflow connection `taxi_dw`, because recent Postgres hooks may hand back a psycopg 3 connection.
- **Superset dashboard as code:** `superset/build_dashboard_bundle.py` generates the import bundle (database, 5 datasets with saved metrics, 11 charts, layout, dashboard CSS, and native filters for *Month*, *Payment Mode* and *Pickup Borough*) with deterministic UUIDs. `import_bundle.py` imports the datasets and charts with overwrite, then the dashboard. The stock `superset import-dashboards` command never updates existing charts, so a re-run would otherwise keep stale charts.
- **Superset look and feel:** the light and dark themes, the logo, the colour palette, the heatmap ramp and the home redirect live in `superset_config.py`; the card, KPI, chip and table styling lives in the dashboard CSS. The navbar wordmark and login page come from `branding/head_custom_extra.html`, which replaces Superset's empty template hook of that name. Two workarounds for Superset 6.1:
  - Chart subtitles are drawn by CSS, because 6.1 does not render "expanded" chart descriptions on dashboards.
  - The header card is HTML markdown with class names only. `HTML_SANITIZATION_SCHEMA_EXTENSIONS` allows `class` on `div`, `span` and `p`; no scripts or inline styles are allowed.
  - The status pills and payment dots are HTML cells rendered by the table charts.

**Production improvements.** I scoped these out for the assessment:
- monthly range partitions on the fact table, with partition swap instead of delete+insert
- secrets in a vault
- CeleryExecutor or KubernetesExecutor
- dbt for the mart layer
- OpenLineage

## 4. Repository layout

```
NYC-Taxi-Data-Platform/
├── 01. Download Data.ipynb           # raw files -> data/raw/
├── 02. Run Postgresql.ipynb
├── 03. Run Airflow.ipynb
├── 04. Run Superset.ipynb
├── 05. Run Test.ipynb                # pip install into the kernel, unit tests
├── 06. Run All.ipynb                 # Option A: everything with the root docker-compose.yml
├── docker-compose.yml                # includes the three stacks below unchanged
├── postgresql/                       # PostgreSQL stack
│   ├── docker-compose.yml  .env
│   ├── init/01-roles-and-databases.sql
│   ├── sql/                          # Task 2: schema.sql, marts.sql, refresh_marts.sql; Task 5: analytics_queries.sql
│   └── data/                         # PGDATA (git-ignored)
├── airflow/                          # Airflow stack
│   ├── docker-compose.yml  .env  Dockerfile  requirements-airflow.txt
│   ├── dags/nyc_taxi_monthly_etl.py  # Task 3/4: orchestration
│   ├── taxi_etl/                     # Task 3/4: ETL package (extract, transform, load, quality,
│   │                                 #   pipeline, audit, logging, alerting, cli) - Airflow's copy
│   ├── sql/                          # Airflow's own copy of schema.sql, marts.sql, refresh_marts.sql
│   ├── data/  logs/                  # git-ignored
├── superset/                         # Superset stack
│   ├── docker-compose.yml  .env  Dockerfile
│   ├── superset_config.py            # config + theme
│   ├── build_dashboard_bundle.py  import_bundle.py
│   └── branding/                     # logo mark, login + navbar styling
├── tests/                            # unit tests
│   ├── requirements.txt  pytest.ini  conftest.py
│   ├── taxi_etl/                     # the tests' own copy of the ETL package
│   └── test_period.py  test_transform.py
└── docs/                             # screenshots
```
