
"""Load collected jobs into Snowflake RAW_JOBS using staging + MERGE."""

import json
import logging
import uuid

import pandas as pd

from collectors.base import JobOffer

logger = logging.getLogger(__name__)

SNOWFLAKE_CONN_ID = "jmt_snowflake_default"
SNOWFLAKE_DATABASE = "JOBMARKET"
SNOWFLAKE_SCHEMA = "PUBLIC"
RAW_TABLE = "RAW_JOBS"

STRING_COLUMNS = {
    "TITLE",
    "COMPANY",
    "LOCATION",
    "CONTRACT_TYPE",
    "SOURCE",
    "URL",
}

TIMESTAMP_COLUMNS = {
    "PUBLISHED_AT",
    "COLLECTED_AT",
    "LAST_SEEN_AT",
}


# ─────────────────────────────────────────────────────────────
# DATAFRAME PREPARATION
# ─────────────────────────────────────────────────────────────

def prepare_dataframe(jobs: list[JobOffer]) -> pd.DataFrame:
    """Prepare jobs for Snowflake staging."""

    df = (
        pd.DataFrame([job.to_dict() for job in jobs])
        .sort_values("published_at", na_position="first")
        .drop_duplicates(subset=["id"], keep="last")
        .reset_index(drop=True)
    )

    df.columns = df.columns.str.upper()

    # Convert skills lists to JSON strings for Snowflake VARIANT.
    df["SKILLS"] = df["SKILLS"].apply(
        lambda skills: (
            json.dumps(skills, ensure_ascii=False)
            if isinstance(skills, list) and skills
            else None
        )
    )

    # Every returned offer has been seen during this collection.
    df["LAST_SEEN_AT"] = df["COLLECTED_AT"]

    return df


# ─────────────────────────────────────────────────────────────
# SQL BUILDERS
# ─────────────────────────────────────────────────────────────

def build_update_assignment(column: str) -> str:
    """Build one assignment for the MERGE UPDATE clause."""

    if column == "COLLECTED_AT":
        # Preserve the first collection date.
        return (
            'target."COLLECTED_AT" = COALESCE('
            'LEAST(target."COLLECTED_AT", source."COLLECTED_AT"), '
            'target."COLLECTED_AT", source."COLLECTED_AT")'
        )

    if column == "SKILLS":
        # Never erase existing skills with NULL.
        return (
            'target."SKILLS" = CASE '
            'WHEN source."SKILLS" IS NULL THEN target."SKILLS" '
            'ELSE PARSE_JSON(source."SKILLS") END'
        )

    if column in STRING_COLUMNS:
        # Never overwrite existing values with empty strings.
        return (
            f'target."{column}" = CASE '
            f'WHEN source."{column}" IS NULL '
            f"OR TRIM(source.\"{column}\") = '' "
            f'THEN target."{column}" '
            f'ELSE source."{column}" END'
        )

    # Update other values when the source provides a non-NULL value.
    return (
        f'target."{column}" = '
        f'COALESCE(source."{column}", target."{column}")'
    )


def build_merge_sql(
    target_table: str,
    staging_table: str,
    columns: list[str],
) -> str:
    """Build the incremental MERGE statement."""

    quoted_columns = ", ".join(f'"{column}"' for column in columns)

    update_set = ", ".join(
        build_update_assignment(column)
        for column in columns
        if column != "ID"
    )

    insert_values = ", ".join(
        'PARSE_JSON(source."SKILLS")'
        if column == "SKILLS"
        else f'source."{column}"'
        for column in columns
    )

    return f"""
        MERGE INTO {target_table} AS target
        USING {staging_table} AS source
            ON target."ID" = source."ID"

        WHEN MATCHED THEN UPDATE SET
            {update_set}

        WHEN NOT MATCHED THEN INSERT (
            {quoted_columns}
        )
        VALUES (
            {insert_values}
        )
    """


def build_create_target_sql(
    target_table: str,
    staging_table: str,
    columns: list[str],
) -> str:
    """Create the target table with SKILLS as VARIANT."""

    select_columns = ", ".join(
        'PARSE_JSON("SKILLS") AS "SKILLS"'
        if column == "SKILLS"
        else f'"{column}"'
        for column in columns
    )

    return f"""
        CREATE TABLE IF NOT EXISTS {target_table} AS
        SELECT {select_columns}
        FROM {staging_table}
        WHERE 1 = 0
    """


# ─────────────────────────────────────────────────────────────
# SNOWFLAKE I/O
# ─────────────────────────────────────────────────────────────

def _get_connection():
    """Get Snowflake connection from Airflow."""

    from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

    return SnowflakeHook(
        snowflake_conn_id=SNOWFLAKE_CONN_ID
    ).get_conn()


def _write_staging(
    conn,
    df: pd.DataFrame,
    table_name: str,
    database: str,
    schema: str,
) -> int:
    """Write jobs into a temporary staging table."""

    from snowflake.connector.pandas_tools import write_pandas

    success, _, nrows, _ = write_pandas(
        conn,
        df,
        table_name=table_name,
        database=database,
        schema=schema,
        overwrite=False,
        auto_create_table=True,
        table_type="temp",
    )

    if not success:
        raise RuntimeError("Failed to load jobs into Snowflake staging")

    return nrows


def ensure_target_schema(
    cursor,
    target_table: str,
    staging_table: str,
    columns: list[str],
) -> None:
    """Create the target table if it does not exist yet."""

    cursor.execute(
        build_create_target_sql(
            target_table,
            staging_table,
            columns,
        )
    )


def save_jobs(jobs: list[JobOffer], conn=None) -> int:
    """Upsert jobs into RAW_JOBS and return the number processed."""

    if not jobs:
        logger.info("No jobs to save")
        return 0

    df = prepare_dataframe(jobs)

    database = SNOWFLAKE_DATABASE
    schema = SNOWFLAKE_SCHEMA
    target_table = f"{database}.{schema}.{RAW_TABLE}"

    staging_name = f"STG_RAW_JOBS_{uuid.uuid4().hex.upper()}"
    staging_table = f"{database}.{schema}.{staging_name}"

    owns_connection = conn is None

    if owns_connection:
        conn = _get_connection()

    try:
        nrows = _write_staging(
            conn,
            df,
            staging_name,
            database,
            schema,
        )

        logger.info("%s jobs loaded into staging", nrows)

        with conn.cursor() as cursor:
            ensure_target_schema(
                cursor,
                target_table,
                staging_table,
                list(df.columns),
            )

            cursor.execute(
                build_merge_sql(
                    target_table,
                    staging_table,
                    list(df.columns),
                )
            )

        logger.info(
            "Incremental MERGE completed: %s jobs processed",
            nrows,
        )

        return nrows

    finally:
        try:
            with conn.cursor() as cursor:
                cursor.execute(
                    f"DROP TABLE IF EXISTS {staging_table}"
                )
        except Exception:
            logger.exception("Could not drop staging table")

        if owns_connection:
            conn.close()
