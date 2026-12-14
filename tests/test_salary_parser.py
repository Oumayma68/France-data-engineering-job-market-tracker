import pytest

from collectors.francetravail import (
    _parse_salary as parse_salary,  # alias local: keeps tests readable
)


def test_salary_parser_yearly():
    assert parse_salary(
        "Salaire Annuel de 45000.0 Euros à 65000.0 Euros"
    ) == (45000.0, 65000.0, "yearly")


def test_salary_parser_yearly_single_value():
    assert parse_salary(
        "Salaire Annuel de 33000.0 Euros"
    ) == (33000.0, None, "yearly")


def test_salary_parser_monthly():
    assert parse_salary(
        "Salaire Mensuel de 2800.53 Euros"
    ) == (33606.36, None, "monthly")


def test_salary_parser_monthly_range():
    assert parse_salary(
        "Salaire Mensuel de 3000.0 Euros à 4000.0 Euros"
    ) == (36000.0, 48000.0, "monthly")


def test_salary_parser_monthly_single_value():
    assert parse_salary(
        "Salaire Mensuel de 1400.0 Euros"
    ) == (16800.0, None, "monthly")


@pytest.mark.parametrize(
    "label",
    [
        "Salaire Rémunération attractive, selon expérience.",
        "Salaire En fonction de votre expérience",
        "Salaire 13ème mois",
        "Salaire 13 ème mois, participation aux bénéfices, accès CE",
        "Salaire A définir selon le profil",
        "Salaire N/A",
        "Selon profil",
    ],
)
def test_salary_parser_unknown_labels(label):
    assert parse_salary(label) == (None, None, "unknown")


@pytest.mark.parametrize("value", ["", None, "   "])
def test_salary_parser_empty(value):
    assert parse_salary(value) == (None, None, "unknown")


def test_salary_parser_ignores_unknown_period():
    assert parse_salary(
        "Salaire de 2000 Euros"
    ) == (None, None, "unknown")


# ── Edge cases ───────────────────────────────────────────────

def test_hourly_rate_is_not_read_as_a_salary():
    assert parse_salary(
        "Salaire Horaire de 12.5 Euros"
    ) == (None, None, "unknown")


def test_daily_rate_is_not_read_as_a_salary():
    assert parse_salary(
        "Salaire Journalier de 450 Euros"
    ) == (None, None, "unknown")


def test_decimal_comma_is_supported():
    assert parse_salary(
        "Salaire Mensuel de 2800,53 Euros"
    ) == (33606.36, None, "monthly")


def test_space_as_thousands_separator_is_supported():
    assert parse_salary(
        "Salaire Mensuel de 2 500 Euros"
    ) == (30000.0, None, "monthly")


def test_non_breaking_space_as_thousands_separator_is_supported():
    assert parse_salary(
        "Salaire Annuel de 45 000 Euros à 55 000 Euros"
    ) == (45000.0, 55000.0, "yearly")


def test_reversed_range_is_swapped():
    assert parse_salary(
        "Salaire Annuel de 65000.0 Euros à 45000.0 Euros"
    ) == (45000.0, 65000.0, "yearly")

def test_period_without_amount_is_unknown():
    assert parse_salary(
        "Salaire Annuel selon profil"
    ) == (None, None, "unknown")
