WITH geographic_jobs AS (
    SELECT
        job_id,
        company_norm,
        location_norm,
        salary_mid,
        published_at,

        -- 1. Extract the base city name
        REGEXP_REPLACE(
            CASE
                -- Handle cases like "75 - Paris" or "13001 - Marseille"
                -- (department/zip code followed by a hyphen)
                WHEN REGEXP_LIKE(TRIM(location_norm), '^[0-9]{2,5} - .+')
                THEN TRIM(SUBSTR(
                    location_norm,
                    POSITION('-' IN location_norm) + 1
                ))
                ELSE TRIM(location_norm)
            END,
            
            -- 2. Remove arrondissement suffixes 
            -- (e.g., " 1er arrondissement", " 16e", " 3ème", " 4eme")
            ' [0-9]+(er|ere|ème|eme|e)?( arrondissement)?$',
            ''
        ) AS city_raw

    FROM {{ ref('jobs_clean') }}
    WHERE location_norm IS NOT NULL
      AND TRIM(location_norm) != ''
),

cleaned_cities AS (
    SELECT
        *,
        -- 3. Final cleanup: trim leading/trailing spaces and collapse multiple spaces
        REGEXP_REPLACE(TRIM(city_raw), '\\s+', ' ') AS city
    FROM geographic_jobs
),

aggregated AS (
    SELECT
        city,
        COUNT(DISTINCT job_id) AS job_count,
        COUNT(DISTINCT company_norm) AS company_count,
        ROUND(AVG(salary_mid), 0) AS avg_salary,
        ROUND(MEDIAN(salary_mid), 0) AS median_salary,
        MIN(published_at) AS first_published_at,
        MAX(published_at) AS last_published_at
    FROM cleaned_cities
    WHERE city != '' -- Exclude locations that became empty after cleaning
    GROUP BY city
)

SELECT *
FROM aggregated
ORDER BY job_count DESC