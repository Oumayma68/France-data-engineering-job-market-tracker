WITH jobs AS (
    SELECT
        job_id,
        year,
        month,
        skills
    FROM {{ ref('jobs_clean') }}
),

monthly_job_counts AS (
    SELECT
        year,
        month,
        COUNT(DISTINCT job_id) AS total_jobs
    FROM jobs
    GROUP BY year, month
),

exploded AS (
    SELECT
        j.job_id,
        j.year,
        j.month,
        LOWER(TRIM(s.value::STRING)) AS skill
    FROM jobs j,
    LATERAL FLATTEN(input => j.skills) s
    WHERE j.skills IS NOT NULL
),

aggregated AS (
    SELECT
        skill,
        year,
        month,
        DATE_FROM_PARTS(year, month, 1) AS date,
        COUNT(DISTINCT job_id) AS mention_count
    FROM exploded
    WHERE skill IS NOT NULL
      AND skill != ''
    GROUP BY skill, year, month
),

with_rank AS (
    SELECT
        a.*,
        ROUND(100.0 * a.mention_count / NULLIF(m.total_jobs, 0), 2)
            AS pct_of_jobs,
        RANK() OVER (
            PARTITION BY a.year, a.month
            ORDER BY a.mention_count DESC
        ) AS monthly_rank
    FROM aggregated a
    INNER JOIN monthly_job_counts m
        ON a.year = m.year
       AND a.month = m.month
)

SELECT *
FROM with_rank
ORDER BY year, month, monthly_rank
