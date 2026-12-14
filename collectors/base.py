import re
from dataclasses import asdict, dataclass
from datetime import datetime


@dataclass
class JobOffer:
    """Unified schema for all sources."""
    id: str
    title: str
    company: str
    location: str
    contract_type: str      
    salary_min: float | None
    salary_max: float | None
    skills: list[str] | None       # extracted from the title/description
    source: str              
    url: str
    published_at: datetime | None
    collected_at: datetime

    def to_dict(self) -> dict:
        d = asdict(self)
        d["published_at"] = self.published_at.isoformat() if self.published_at else None
        d["collected_at"] = self.collected_at.isoformat()
        return d


# Skills to detect automatically in the title/description

SKILLS_KEYWORDS = [
    # Programming
    "Python",
    "Java",
    "Scala",
    "SQL",

    # Big Data
    "Spark",
    "PySpark",
    "Hadoop",
    "Kafka",
    "Flink",

    # Cloud
    "AWS",
    "Azure",
    "GCP",

    # Data Warehousing
    "Snowflake",
    "Databricks",
    "BigQuery",
    "Redshift",

    # Data Engineering
    "dbt",
    "ETL",
    "ELT",

    # Data Integration & Ingestion
    "Fivetran",
    "Airbyte",

    # Databases & Search
    "PostgreSQL",
    "MySQL",
    "MongoDB",
    "Elasticsearch",

    # Orchestration
    "Airflow",
    "Dagster",
    "Prefect",

    # BI & Visualization
    "Power BI",
    "Tableau",
    "Looker",
    "Grafana",

    # Infrastructure & DevOps
    "Docker",
    "Kubernetes",
    "Terraform",
    "CI/CD",
]


def _compile_skill_pattern(skill: str) -> re.Pattern[str]:
    """Build a pattern that avoids matches in the middle of a word."""
    escaped = re.escape(skill)
    right = r"(?![^\W\d])"

    return re.compile(
        rf"(?<!\w){escaped}{right}",
        re.IGNORECASE
    )


_SKILL_PATTERNS = {
    skill: _compile_skill_pattern(skill)
    for skill in SKILLS_KEYWORDS
}


def extract_skills(text: str) -> list[str]:
    """Return recognized skills in lowercase normalized form."""
    if not text:
        return []

    return sorted({
        skill.lower()
        for skill in SKILLS_KEYWORDS
        if _SKILL_PATTERNS[skill].search(text)
    })


def extract_skills_or_none(text: str | None) -> list[str] | None:
    """Same as extract_skills, but None when there is no usable text."""
    if not text or not text.strip():
        return None
    return extract_skills(text)
