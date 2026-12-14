from datetime import datetime, timezone

import pandas as pd

from collectors.base import JobOffer
from loaders import snowflake_loader as loader


def job(job_id="ft_1", skills=None, published_at=None, **overrides) -> JobOffer:
    values = dict(
        id=job_id,
        title="Data Engineer",
        company="ACME",
        location="Paris",
        contract_type="CDI",
        salary_min=45000.0,
        salary_max=55000.0,
        skills=skills,
        source="francetravail",
        url="https://example.com",
        published_at=published_at,
        collected_at=datetime(2026, 12, 10, 6, 0, tzinfo=timezone.utc),
    )
    values.update(overrides)
    return JobOffer(**values)


# ── prepare_dataframe ────────────────────────────────────────

def test_dataframe_columns_are_uppercase_and_include_last_seen_at():
    df = loader.prepare_dataframe([job()])

    assert "ID" in df.columns
    assert "LAST_SEEN_AT" in df.columns
    assert df.loc[0, "LAST_SEEN_AT"] == df.loc[0, "COLLECTED_AT"]


def test_empty_or_missing_skills_become_null_and_lists_become_json():
    df = loader.prepare_dataframe(
        [
            job("a", skills=None),
            job("b", skills=[]),
            job("c", skills=["python", "sql"]),
        ]
    ).set_index("ID")

    # NULL-like (None or NaN depending on the pandas version): both are
    # written as SQL NULL by write_pandas.
    assert pd.isna(df.loc["a", "SKILLS"])
    assert pd.isna(df.loc["b", "SKILLS"])
    assert df.loc["c", "SKILLS"] == '["python", "sql"]'


def test_duplicates_keep_the_most_recently_published_offer():
    older = datetime(2026, 12, 1, tzinfo=timezone.utc)
    newer = datetime(2026, 12, 5, tzinfo=timezone.utc)

    df = loader.prepare_dataframe(
        [
            job("dup", title="new", published_at=newer),
            job("dup", title="old", published_at=older),
        ]
    )

    assert len(df) == 1
    assert df.loc[0, "TITLE"] == "new"


# ── SQL builders ─────────────────────────────────────────────

def test_collected_at_keeps_the_earliest_value():
    sql = loader.build_update_assignment("COLLECTED_AT")

    assert 'LEAST(target."COLLECTED_AT", source."COLLECTED_AT")' in sql


def test_last_seen_at_takes_the_new_value():
    sql = loader.build_update_assignment("LAST_SEEN_AT")

    assert sql.startswith('target."LAST_SEEN_AT" = COALESCE(source."LAST_SEEN_AT"')


def test_null_skills_never_erase_stored_skills():
    sql = loader.build_update_assignment("SKILLS")

    assert 'WHEN source."SKILLS" IS NULL THEN target."SKILLS"' in sql
    assert 'ELSE PARSE_JSON(source."SKILLS")' in sql


def test_blank_strings_never_overwrite_real_values():
    sql = loader.build_update_assignment("TITLE")

    assert "TRIM(source.\"TITLE\") = ''" in sql
    assert 'THEN target."TITLE"' in sql


def test_numbers_and_dates_use_coalesce():
    sql = loader.build_update_assignment("SALARY_MIN")

    assert sql == (
        'target."SALARY_MIN" = COALESCE(source."SALARY_MIN", target."SALARY_MIN")'
    )


def test_merge_sql_updates_every_column_but_id_and_inserts_all():
    columns = ["ID", "TITLE", "SKILLS", "COLLECTED_AT", "LAST_SEEN_AT"]

    sql = loader.build_merge_sql("DB.S.RAW_JOBS", "DB.S.STG", columns)

    assert 'ON target."ID" = source."ID"' in sql
    assert 'target."ID" =' not in sql.split("UPDATE SET")[1]
    assert 'target."LAST_SEEN_AT"' in sql
    assert 'PARSE_JSON(source."SKILLS")' in sql.split("VALUES")[1]
    assert '"ID", "TITLE", "SKILLS", "COLLECTED_AT", "LAST_SEEN_AT"' in sql


def test_create_target_sql_casts_skills_to_variant():
    sql = loader.build_create_target_sql("DB.S.RAW_JOBS", "DB.S.STG", ["ID", "SKILLS"])

    assert 'PARSE_JSON("SKILLS") AS "SKILLS"' in sql
    assert "WHERE 1 = 0" in sql

def test_save_jobs_with_no_jobs_does_nothing():
    assert loader.save_jobs([]) == 0

