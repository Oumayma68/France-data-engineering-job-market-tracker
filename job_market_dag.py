
import logging
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import Variable


sys.path.insert(0, "/opt/airflow/projects/job-market-tracker")


logger = logging.getLogger(__name__)


# ------------------------------------------------------------
# CONFIGURATION
# ------------------------------------------------------------

DEFAULT_ARGS = {
    "owner": "oumayma",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

QUERIES = [
    "data engineer",
    "ingénieur données",
    "data analytics engineer",
    "analytics engineer",
]

DBT_PROJECT_DIR = "/opt/airflow/projects/job-market-tracker/dbt"


# ------------------------------------------------------------
# HELPERS
# ------------------------------------------------------------

def _get_france_travail_credentials() -> tuple[str, str]:
    """Read France Travail credentials from Airflow Variables."""
    names = ("FRANCETRAVAIL_CLIENT_ID", "FRANCETRAVAIL_CLIENT_SECRET")

    values = {name: Variable.get(name, default=None) for name in names}
    missing = [name for name, value in values.items() if not value]

    if missing:
        raise AirflowException(
            f"Missing Airflow Variable(s): {', '.join(missing)}. "
            f"Set them with `airflow variables set <NAME> <VALUE>`."
        )

    return values[names[0]], values[names[1]]


# ------------------------------------------------------------
# FRANCE TRAVAIL: COLLECT ALL QUERIES
# ------------------------------------------------------------

def collect_all_jobs():
    """Collect every query and save to Snowflake."""

    from collectors.francetravail import (
        FranceTravailCollector,
        FranceTravailUnavailable,
    )
    from loaders.snowflake_loader import save_jobs

    client_id, client_secret = _get_france_travail_credentials()
    collector = FranceTravailCollector(client_id, client_secret)

    jobs_by_id = {}
    failed_queries = []

    for query in QUERIES:
        try:
            for job in collector.collect(query=query):
                jobs_by_id[job.id] = job

        except FranceTravailUnavailable:
            failed_queries.append(query)
            logger.exception(
                "France Travail unreachable during query %r; skipping rest",
                query,
            )
            break

        except Exception:
            failed_queries.append(query)
            logger.exception("Collection failed for query %r", query)

    jobs_to_save = list(jobs_by_id.values())

    logger.info(
        "Collected %s unique jobs from %s queries (failed: %s)",
        len(jobs_to_save),
        len(QUERIES),
        failed_queries,
    )

    # Fail the task if every query failed and no jobs were collected.
    if failed_queries and not jobs_to_save:
        raise AirflowException(
            f"Collection failed, nothing saved: {failed_queries}"
        )

    # save_jobs() is transactional (single MERGE): if it raises, nothing
    # was written. If it succeeds, everything was written.
    save_jobs(jobs_to_save)

    logger.info("Saved %s jobs to Snowflake.", len(jobs_to_save))

    if failed_queries:
        logger.warning(
            "Partial collection: saved %s jobs; %s queries failed: %s",
            len(jobs_to_save),
            len(failed_queries),
            failed_queries,
        )

    return len(jobs_to_save)


# ------------------------------------------------------------
# DAG
# ------------------------------------------------------------

def _dbt_command(subcommand: str) -> str:
    return (
        f"dbt {subcommand} --project-dir {DBT_PROJECT_DIR} "
        f"--profiles-dir {DBT_PROJECT_DIR}"
    )


with DAG(
    dag_id="job_market_tracker",
    description="France Travail → Snowflake RAW → dbt → Metabase",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 1, 1),
    schedule="0 6 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["job-market", "data-engineering", "dbt"],
) as dag:

    # Collect all keywords, deduplicate and merge into Snowflake.
    # HTTP retries happen per request in the collector. Airflow can also
    # retry the whole task, which is safe because the load is a MERGE.
    collect_jobs = PythonOperator(
        task_id="collect_all_jobs",
        python_callable=collect_all_jobs,
    )

    # Check freshness of RAW_JOBS (on LAST_SEEN_AT).
    dbt_source_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=_dbt_command("source freshness"),
    )

    # dbt build: seeds + models + tests.
    dbt_build_task = BashOperator(
        task_id="dbt_build",
        bash_command=_dbt_command("build"),
        retries=0,
    )

    # Generate dbt documentation.
    dbt_docs = BashOperator(
        task_id="dbt_docs_generate",
        bash_command=_dbt_command("docs generate"),
    )

    collect_jobs >> dbt_source_freshness >> dbt_build_task >> dbt_docs

