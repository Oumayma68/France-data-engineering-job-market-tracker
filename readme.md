# France Data Engineering Job Market Tracker

## Overview

This project is an end-to-end data engineering pipeline that monitors the French data engineering job market by collecting and analyzing job offers from the **France Travail API**.

It implements an automated data pipeline built around three core stages:

- **Orchestration & Ingestion:** Automated data collection with Python and Apache Airflow, including salary normalization and technical skill extraction.
- **Storage & Transformation:** Data storage in Snowflake and transformation using dbt.
- **Analytics & BI:** Business insights delivered through an interactive Metabase dashboard.

---

## Dashboard

![Metabase Dashboard](images/dashboard.png)

Key visualizations:

- **Market Overview** — total job offers, unique companies, and monthly job offers evolution.
- **Top Skills** — 10 most requested technical skills.
- **Skills Trends** — evolution of the 5 most requested skills over time.
- **Average Salary by Skill** — salary comparison across technical skills.
- **Top Hiring Cities** — 10 cities with the highest number of job offers.

---

## Architecture

```mermaid

flowchart LR
    direction LR

    API["🌐 France Travail API"]
    Airflow["🚀 Apache Airflow"]
    dbt[["🛠️ dbt Core<br/>(Transformation Engine)"]]
    Metabase["📊 Metabase Dashboard"]

    subgraph Snowflake ["❄️ Snowflake Cloud Data Warehouse"]
        direction LR
        Raw[("📁 RAW_JOBS<br/>(Raw Layer)")]
        Staging[("🧹 PUBLIC_STAGING<br/>(Staging Layer)")]
        Intermediate[("📂 PUBLIC_INTERMEDIATE<br/>(Intermediate Layer)")]
        Marts[("🎯 PUBLIC_MARTS<br/>(Analytics Layer)")]

        Raw --> Staging --> Intermediate --> Marts
    end

    API -->|Ingest| Airflow
    Airflow -->|Load| Raw
    Airflow -->|Execute dbt| dbt
    dbt -->|Transform in Snowflake| Staging
    Marts -->|Query| Metabase

    classDef external fill:#f8f9fa,stroke:#343a40,stroke-width:2px,color:#212529,font-weight:bold;
    classDef orchestrator fill:#e8f0fe,stroke:#1a73e8,stroke-width:2px,color:#1557b0,font-weight:bold;
    classDef warehouse fill:#ffffff,stroke:#4a5568,stroke-width:2px,color:#2d3748;
    classDef dbtStyle fill:#fff5f5,stroke:#e53e3e,stroke-width:2px,color:#9b2c2c,font-weight:bold;
    classDef bi fill:#f3f0ff,stroke:#7048e8,stroke-width:2px,color:#5733d6,font-weight:bold;

    class API external;
    class Airflow orchestrator;
    class Raw,Staging,Intermediate,Marts warehouse;
    class dbt dbtStyle;
    class Metabase bi;

    style Snowflake fill:#f1f3f5,stroke:#ced4da,stroke-width:2px,stroke-dasharray:5 5,color:#495057,font-weight:bold;

```

---

## Data Pipeline

### 1. Data Collection – France Travail API

- Collects job offers using multiple search queries (`"data engineer"`, `"ingénieur données"`, `"data analytics engineer"`, `"analytics engineer"`).
- Filters job offers based on the CDI contract type.
- Normalizes data into a unified `JobOffer` schema.
- Extracts technical skills using rule-based keyword matching.
- Normalizes salaries to gross annual amounts and discards implausible values (outside 15k–300k EUR/year), so a mis-parsed rate cannot pollute the salary marts.
- Retries network errors, HTTP 429 and 5xx responses with `HTTPAdapter` and urllib3 `Retry`.

> **Note:** Adzuna was initially evaluated as a data source but was not retained. France Travail was selected for its structured job offer data.

### 2. Data Loading – Snowflake (RAW Layer)

The loader lives in `loaders/snowflake_loader.py`.

- Loads job offers into `RAW_JOBS`.
- Uses a temporary staging table and a single `MERGE` operation to insert new offers and update existing ones (no duplicates).
- Two timestamps per offer: `COLLECTED_AT` (first time it was collected, never overwritten) and `LAST_SEEN_AT` (last time the API returned it). Source freshness is measured on `LAST_SEEN_AT`, so it reflects the last successful run.
- Timestamps are converted to real datetime values (`pd.to_datetime(..., utc=True, errors="coerce")`) before being handed to `write_pandas`, avoiding any reliance on Snowflake's implicit ISO-string parsing.

### 3. Data Transformation & Quality

- Transforms raw data using dbt through staging, intermediate, and mart layers.
- Applies dbt schema tests and custom data quality tests.
- Checks source freshness before building downstream models.

### 4. Orchestration Logic (Airflow)

The `job_market_tracker` DAG runs daily at 06:00 UTC, with four tasks:

1. `collect_all_jobs` – Collects every search query, deduplicates offers by ID and loads them into `RAW_JOBS` with a single `MERGE`.
2. `dbt_source_freshness` – Checks the freshness of `RAW_JOBS`.
3. `dbt_build` – Runs seeds, models and tests (not retried).
4. `dbt_docs_generate` – Generates the dbt documentation.

If one query fails, the offers from the others are still saved and the failure is logged. If the API is unreachable, the remaining queries are skipped.

---

## Analytics Layer (dbt)

### dbt Lineage Graph

![dbt Lineage Graph](images/lineage_graph.png)

### Models

- **Seeds:** Reference data for job platforms.
- **Staging (`stg_jobs`):** Cleans and standardizes raw job data.
- **Intermediate (`jobs_clean`):** Curated dataset prepared for analysis.
- **Marts:**
  - `monthly_stats` – Monthly hiring and salary metrics.
  - `skill_trends` – Technical skill demand over time.
  - `skills_salary` – Average salary by technical skill.
  - `geographic_stats` – Hiring activity by city.

---

## Data Quality

**dbt Schema Tests:** Generic tests such as `unique`, `not_null`, and `accepted_values`, defined in the schema YAML files.

**Custom dbt Tests:**

- `assert_no_excluded_contracts_in_jobs_clean.sql` – Checks that excluded contract types are not present in `jobs_clean`.
- `assert_no_future_published_dates.sql` – Warns when raw publication dates are in the future (`stg_jobs` drops them).
- `assert_salary_min_lte_max.sql` – Validates salary range consistency (warn severity; `stg_jobs` sets inverted ranges to `NULL`).

**Python Tests (pytest):**

- `test_salary_parser.py` – France Travail salary extraction, edge cases and plausibility validation.
- `test_skills.py` – Technical skill extraction.
- `test_francetravail_collector.py` – API parsing, pagination, retries and token refresh.
- `test_snowflake_loader.py` – `MERGE` SQL generation and DataFrame preparation.

**CI** (`.github/workflows/ci.yml`): `ruff` + `pytest` and `dbt parse` on every push.

---

## How to Run

### Prerequisites

- Python 3.10+
- Apache Airflow 3.x
- Snowflake account
- France Travail API credentials
- dbt Core with Snowflake adapter
- Metabase (optional, for dashboard visualization)

### 1. Install Dependencies

```bash
pip install -r setup/requirements.txt        # runtime (Airflow itself installed separately)
pip install -r setup/requirements-dev.txt    # tests + linter only
pytest                                       # run the unit tests
```

### 2. Set Up Snowflake

Run `setup/snowflake_setup.sql` once in a Snowflake worksheet, with a role that can create databases and warehouses (e.g. `SYSADMIN`). It creates the `JOBMARKET` database and the `COMPUTE_WH` warehouse. `RAW_JOBS` is created automatically at the first load.

### 3. Configure Airflow Variables

Create an application through the France Travail API portal to obtain your client ID and client secret.

In the Airflow UI, add the following variables:

```text
FRANCETRAVAIL_CLIENT_ID=your_client_id
FRANCETRAVAIL_CLIENT_SECRET=your_client_secret
```

The DAG raises an `AirflowException` with the missing variable names if either is absent, instead of a raw `KeyError`.

### 4. Configure Airflow Connection

Create a connection named `jmt_snowflake_default` with:

| Field | Value |
|---|---|
| Conn Type | Snowflake |
| Login | Your Snowflake username |
| Password | Your Snowflake password |
| Schema | `PUBLIC` |
| Extra (JSON) | `{"account": "...", "database": "JOBMARKET", "warehouse": "COMPUTE_WH", "snowflake_schema": "PUBLIC"}` |

The DAG expects the project at `/opt/airflow/projects/job-market-tracker` (dbt project and profiles in its `dbt/` folder). Data is loaded into `JOBMARKET.PUBLIC.RAW_JOBS`.

### 5. Configure dbt

Copy `setup/profiles.yml.example` to your dbt profiles directory and update it with your Snowflake credentials.

### 6. Configure Metabase (Optional)

Open Metabase and add a Snowflake database connection:

| Field | Value |
|---|---|
| Account name | `your-account.region` (from your Snowflake URL) |
| Username | Your Snowflake username |
| Password | Your Snowflake password |
| Warehouse | `COMPUTE_WH` |
| Database name | `JOBMARKET` |
| Schema | `PUBLIC_MARTS` |

### 7. Run the DAG
Before running the DAG, execute `dbt seed` to create the platforms table in Snowflake.
1. Activate `job_market_tracker` in the Airflow UI.
2. Trigger it manually or wait for the daily schedule at 06:00.

---

## Results

### Airflow DAG

![Airflow DAG](images/dag.png)

### Snowflake Tables

![RAW_JOBS table](images/RAW_JOBS.png)

![SKILL_TRENDS table](images/SKILL_TRENDS.png)

---

## Questions This Project Answers

- How is demand for data engineering roles evolving month over month?
- Which technical skills (Python, Spark, Airflow…) are most in demand?
- How does demand for specific skills evolve over time?
- Which skills are associated with higher salaries on the French market?
- Which cities have the highest number of Data Engineering job offers?

---

## Known Limitations

- Only CDI offers from France Travail are collected.
- The collector fetches at most 150 offers per search query (3 pages of 50).
- Skills come from keyword matching on title and description, not from an NLP model.
- Offers that disappear from the API stay in `RAW_JOBS`; `LAST_SEEN_AT` shows when each was last returned.