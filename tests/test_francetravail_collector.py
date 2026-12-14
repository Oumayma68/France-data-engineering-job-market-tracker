import pytest
import requests

from collectors.francetravail import (
    FranceTravailCollector,
    FranceTravailUnavailable,
)


class FakeResponse:
    def __init__(self, status, data=None):
        self.status_code = status
        self.data = data or {}

    def json(self):
        return self.data

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}")


def make_offer(offer_id="123", contract="CDI"):
    return {
        "id": offer_id,
        "intitule": "Data Engineer",
        "description": "Python, SQL et Airflow",
        "typeContrat": contract,
        "dateCreation": "2026-12-01T09:30:00Z",
        "lieuTravail": {"libelle": "Paris"},
        "entreprise": {"nom": "Entreprise test"},
        "salaire": {"libelle": "Annuel de 45000 Euros à 55000 Euros"},
        "origineOffre": {"urlOrigine": "https://example.com/job/123"},
    }


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    monkeypatch.setattr("collectors.francetravail.time.sleep", lambda _: None)


@pytest.fixture
def collector(monkeypatch):
    """Collector whose token requests never reach the network."""
    collector = FranceTravailCollector("test-client-id", "test-client-secret")
    collector.token_calls = 0

    def fake_post(*args, **kwargs):
        collector.token_calls += 1
        return FakeResponse(200, {"access_token": f"token-{collector.token_calls}"})

    monkeypatch.setattr(collector.session, "post", fake_post)
    return collector


def fake_search(monkeypatch, collector, *responses):
    """Make session.get return the given responses in order."""
    calls = []
    queue = iter(responses)

    def fake_get(url, **kwargs):
        calls.append(kwargs)
        return next(queue)

    monkeypatch.setattr(collector.session, "get", fake_get)
    return calls


def test_collector_parses_offer(collector):
    job = collector._parse_job(make_offer())

    assert job.id == "ft_123"
    assert job.company == "Entreprise test"
    assert (job.salary_min, job.salary_max) == (45000.0, 55000.0)
    assert job.skills == ["airflow", "python", "sql"]


def test_collect_paginates_and_skips_non_cdi(monkeypatch, collector):
    calls = fake_search(
        monkeypatch,
        collector,
        FakeResponse(206, {"resultats": [make_offer("A"), make_offer("X", "CDD")]}),
        FakeResponse(206, {"resultats": [make_offer("B")]}),
        FakeResponse(204),
    )

    jobs = collector.collect("data engineer")

    assert [job.id for job in jobs] == ["ft_A", "ft_B"]
    assert [c["params"]["range"] for c in calls] == ["0-49", "50-99", "100-149"]


def test_retry_policy_is_mounted(collector):
    retry = collector.session.get_adapter("https://api.francetravail.io").max_retries

    assert retry.total == 2
    assert {429, 500, 503} <= set(retry.status_forcelist)


@pytest.mark.parametrize("error", [requests.ConnectionError, requests.Timeout])
def test_network_error_raises_unavailable(monkeypatch, collector, error):
    def fail(*args, **kwargs):
        raise error("API down")

    monkeypatch.setattr(collector.session, "get", fail)

    with pytest.raises(FranceTravailUnavailable):
        collector._get(0, "data engineer")


def test_rejected_token_is_refreshed_once(monkeypatch, collector):
    calls = fake_search(
        monkeypatch,
        collector,
        FakeResponse(401),
        FakeResponse(200, {"resultats": []}),
    )

    assert collector._get(0, "data engineer") == {"resultats": []}
    assert collector.token_calls == 2
    assert calls[1]["headers"]["Authorization"] == "Bearer token-2"


@pytest.mark.parametrize("statuses", [(401, 401), (500,)])
def test_http_error_is_raised(monkeypatch, collector, statuses):
    fake_search(monkeypatch, collector, *map(FakeResponse, statuses))

    with pytest.raises(requests.HTTPError):
        collector._get(0, "data engineer")
