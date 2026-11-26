"""Shared SEC request and company-mapping helpers."""

import os

import dlt
from dlt.sources.helpers import requests

from pipelines.settings import SYMBOLS

SEC_DATA_URL = "https://data.sec.gov/"
SEC_FILES_URL = "https://www.sec.gov/"


def sec_headers() -> dict[str, str]:
    return {
        "User-Agent": os.environ["SEC_USER_AGENT"],
        "Accept-Encoding": "gzip, deflate",
        "Accept": "application/json",
    }


def get_sec_json(url: str) -> dict:
    response = requests.get(
        url,
        headers=sec_headers(),
        timeout=30,
    )
    response.raise_for_status()
    return response.json()


@dlt.resource(name="sec_companies", selected=False)
def sec_companies_resource(base_url: str = SEC_FILES_URL):
    payload = get_sec_json(f"{base_url.rstrip('/')}/files/company_tickers_exchange.json")
    fields = payload["fields"]
    for values in payload["data"]:
        company = dict(zip(fields, values, strict=True))
        if company["ticker"] in SYMBOLS:
            yield company
