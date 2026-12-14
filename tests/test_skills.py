from collectors.base import extract_skills, extract_skills_or_none


def test_detects_existing_skills():
    # extract_skills returns normalized lowercase names
    assert sorted(
        extract_skills("Python, SQL, Apache Spark et Kafka")
    ) == sorted(["python", "sql", "spark", "kafka"])


def test_detects_java_without_matching_javascript():
    # "Java" is a keyword; "JavaScript" deliberately is not (not a data
    # engineering skill).
    assert extract_skills("Développeur Java") == ["java"]
    assert extract_skills("Développeur JavaScript") == []


def test_detects_skills_followed_by_version_number():
    assert sorted(
        extract_skills("Python3 et Java11")
    ) == sorted(["python", "java"])

    assert extract_skills("Apache Spark3") == ["spark"]
    assert extract_skills("Spark et PySpark") == ["pyspark", "spark"]


def test_is_case_insensitive_and_deduplicates():
    assert extract_skills("PYTHON python Python") == ["python"]


def test_empty_input():
    assert extract_skills("") == []
    assert extract_skills(None) == []


def test_skills_with_symbols():
    assert extract_skills("Maîtrise de CI/CD et Power BI") == [
        "ci/cd",
        "power bi",
    ]


def test_or_none_variant_distinguishes_no_text_from_no_skills():
    assert extract_skills_or_none(None) is None
    assert extract_skills_or_none("   ") is None
    assert extract_skills_or_none("Boulanger pâtissier") == []
    assert extract_skills_or_none("Expert dbt") == ["dbt"]
