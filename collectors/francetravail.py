"""
France Travail API collector: Fetches and parses offers.
"""

import logging
import re
import time
from datetime import datetime, timezone

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from collectors.base import JobOffer, extract_skills_or_none

logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────────────────────────

AUTH_URL = (
    "https://entreprise.francetravail.fr/"
    "connexion/oauth2/access_token"
)

SEARCH_URL = (
    "https://api.francetravail.io/"
    "partenaire/offresdemploi/v2/offres/search"
)

MAX_RESULTS = 150
RESULTS_PER_PAGE = 50
RATE_LIMIT_DELAY = 1.0
REQUEST_TIMEOUT = 5


RETRY_POLICY = Retry(
    total=2,
    backoff_factor=1,
    status_forcelist=[429, *range(500, 600)],
    allowed_methods=["GET", "POST"],  
    raise_on_status=False,  
)

# Salary parsing 
MIN_PLAUSIBLE_ANNUAL_SALARY = 15_000.0
MAX_PLAUSIBLE_ANNUAL_SALARY = 300_000.0
_MONTHS_RE = re.compile(r"sur\s+(\d+(?:[.,]\d+)?)\s*mois", re.IGNORECASE)
_AMOUNT_RE = re.compile(
    r"(\d{1,3}(?:\s\d{3})+(?:[.,]\d+)?|\d+(?:[.,]\d+)?)\s*Euros?",
    re.IGNORECASE,
)


class FranceTravailUnavailable(RuntimeError):
    """API unreachable, even after retries."""


def _parse_salary(
    salary_text: str | None,
) -> tuple[float | None, float | None, str]:
    """Parse France Travail salary labels into gross annual EUR."""
    if not salary_text:
        return None, None, "unknown"

    text = salary_text.replace("\xa0", " ").replace("\u202f", " ")
    if re.search(r"\bAnnuel\b", text, re.IGNORECASE):
        period, factor = "yearly", 1
    elif re.search(r"\bMensuel\b", text, re.IGNORECASE):
        period, factor = "monthly", 12
        months = _MONTHS_RE.search(text)
        if months:
            # "sur 13 mois" = 13 monthly payments per year
            factor = float(months.group(1).replace(",", "."))
    else:
        return None, None, "unknown"

    amounts = _AMOUNT_RE.findall(text)
    if not amounts:
        return None, None, "unknown"

    annual = [
        round(float(amount.replace(" ", "").replace(",", ".")) * factor, 2)
        for amount in amounts[:2]
    ]
    if not all(
        MIN_PLAUSIBLE_ANNUAL_SALARY <= value <= MAX_PLAUSIBLE_ANNUAL_SALARY
        for value in annual
    ):
        logger.warning(
            "Discarding implausible salary %r (parsed as %s)",
            salary_text,
            annual,
        )
        return None, None, "invalid"

    if len(annual) == 2 and annual[0] > annual[1]:
        annual.reverse()
    return annual[0], annual[1] if len(annual) > 1 else None, period


# ─────────────────────────────────────────────────────────────
# COLLECTOR
# ─────────────────────────────────────────────────────────────

class FranceTravailCollector:

    def __init__(
        self,
        client_id: str | None = None,
        client_secret: str | None = None,
    ):
        # Airflow supplies credentials from Airflow Variables.
        self.client_id = client_id
        self.client_secret = client_secret

        if not self.client_id or not self.client_secret:
            raise ValueError(
                "France Travail credentials are missing: provide "
                "client_id and client_secret."
            )

        self.session = requests.Session()
        self.session.mount("https://", HTTPAdapter(max_retries=RETRY_POLICY))

        self._token = None
        self._token_expiry = 0.0

        self.invalid_publication_dates = 0

    # ─────────────────────────────────────────────────────────
    # HTTP
    # ─────────────────────────────────────────────────────────

    def _send(self, method, url: str, **kwargs) -> requests.Response:
        """Call session.get/post and translate network errors."""
        try:
            return method(url, timeout=REQUEST_TIMEOUT, **kwargs)
        except requests.RequestException as error:
            raise FranceTravailUnavailable(
                f"France Travail unreachable: {error}"
            ) from error

    def _get_token(self) -> str:
        """Fetch (or reuse) an OAuth token."""
        if self._token and time.time() < self._token_expiry - 30:
            return self._token

        resp = self._send(
            self.session.post,
            AUTH_URL,
            params={"realm": "/partenaire"},
            data={
                "grant_type": "client_credentials",
                "client_id": self.client_id,
                "client_secret": self.client_secret,
                "scope": "api_offresdemploiv2 o2dsoffre",
            },
        )
        resp.raise_for_status()

        payload = resp.json()
        self._token = payload["access_token"]
        self._token_expiry = time.time() + payload.get("expires_in", 1490)
        return self._token

    def _get(self, start: int, query: str) -> dict:
        end = min(start + RESULTS_PER_PAGE, MAX_RESULTS) - 1
        params = {
            "motsCles": query,
            "typeContrat": "CDI",
            "range": f"{start}-{end}",
            "sort": 1,
        }

        # Second pass only if the token is rejected (401).
        for _ in range(2):
            resp = self._send(
                self.session.get,
                SEARCH_URL,
                headers={
                    "Authorization": f"Bearer {self._get_token()}",
                    "Accept": "application/json",
                },
                params=params,
            )
            if resp.status_code != 401:
                break
            self._token = None

        if resp.status_code == 204:
            return {"resultats": []}

        resp.raise_for_status()
        return resp.json()

    # ─────────────────────────────────────────────────────────
    # PARSING
    # ─────────────────────────────────────────────────────────

    def _parse_job(self, raw: dict) -> JobOffer:

        title = raw.get("intitule") or ""
        description = raw.get("description") or ""

        # ─── CONTRACT ────────────────────────────────────────

        contract_type = raw.get("typeContrat") or ""

        if contract_type != "CDI":
            raise ValueError(
                f"Unexpected contract type: {contract_type}"
            )

        # ─── SALARY ──────────────────────────────────────────

        salary = raw.get("salaire") or {}
        salary_text = salary.get("libelle", "")

        salary_min, salary_max, _ = (
            _parse_salary(salary_text)
        )

        # ─── LOCATION ────────────────────────────────────────

        location_data = raw.get("lieuTravail") or {}
        location = location_data.get("libelle", "")

        # ─── COMPANY ─────────────────────────────────────────

        company_data = raw.get("entreprise") or {}
        company = company_data.get("nom", "")

        # ─── DATE ────────────────────────────────────────────

        date_str = (
            raw.get("dateCreation")
            or raw.get("dateActualisation")
        )

        try:
            published_at = (
                datetime.fromisoformat(
                    date_str.replace("Z", "+00:00")
                )
                if date_str
                else None
            )

        except (ValueError, TypeError, AttributeError):
            published_at = None

        if published_at is None:
            self.invalid_publication_dates += 1

        # ─── URL ─────────────────────────────────────────────

        origin_data = raw.get("origineOffre") or {}
        url = origin_data.get("urlOrigine", "")

        # ─── BUILD OBJECT ────────────────────────────────────

        return JobOffer(
            id=f"ft_{raw.get('id')}",
            title=title,
            company=company,
            location=location,
            contract_type=contract_type,
            salary_min=salary_min,
            salary_max=salary_max,
            skills=extract_skills_or_none(f"{title} {description}"),
            source="francetravail",
            url=url,
            published_at=published_at,
            collected_at=datetime.now(timezone.utc),
        )

    # ─────────────────────────────────────────────────────────
    # COLLECT
    # ─────────────────────────────────────────────────────────

    def collect(
        self,
        query: str = "data engineer",
    ) -> list[JobOffer]:

        jobs = []
        self.invalid_publication_dates = 0

        logger.info(
            "Collecting France Travail CDI offers: %s",
            query,
        )

        for start in range(0, MAX_RESULTS, RESULTS_PER_PAGE):

            data = self._get(start, query)
            results = data.get("resultats") or []

            if not results:
                break

            for raw in results:

                # keep only CDI offers
                if raw.get("typeContrat") != "CDI":
                    logger.warning(
                        "Unexpected contract type for offer %s: %s",
                        raw.get("id"),
                        raw.get("typeContrat"),
                    )
                    continue

                jobs.append(self._parse_job(raw))

            logger.info(
                "Fetched %s jobs (start=%s)",
                len(results),
                start,
            )

            time.sleep(RATE_LIMIT_DELAY)

        logger.info(
            "Total collected for '%s': %s",
            query,
            len(jobs),
        )

        logger.warning(
            "Invalid publication dates for query '%s': %s",
            query,
            self.invalid_publication_dates,
        )

        return jobs