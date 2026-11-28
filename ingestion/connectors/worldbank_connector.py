"""
ingestion/connectors/worldbank_connector.py

World Bank Indicators API v2 connector.

Endpoint shape (documented, confirmed live 20 Oct and 15 Nov 2026):
    https://api.worldbank.org/v2/country/{ref_area}/indicator/{indicator}?format=json&per_page=N&page=P

Response: a JSON array of two elements.
    [0] metadata: {"page": 1, "pages": 2, "per_page": 50, "total": 66, "lastupdated": "2026-10-08", ...}
    [1] records:  [{"indicator": {"id": "SP.POP.TOTL", ...}, "country": {...},
                    "countryiso3code": "ARE", "date": "2025", "value": 11346000, ...}, ...]

Design:
  - One snapshot per HTTP response. Paginate by reading "pages" from the first
    response; do not assume per_page makes it one page.
  - The HTTP client is injected so tests can hand in a fake. Never call the
    network from tests.
  - parse() is pure: no I/O, no clock, no config.

Status: stub. Implement to make tests/test_snapshots.py::TestWorldBankConnector pass.
"""

from __future__ import annotations

from typing import Callable, Protocol

import pandas as pd

from ingestion.base_connector import BaseConnector
from ingestion.snapshots import RawSnapshot, SourceRequest


class HttpResponse(Protocol):
    status_code: int
    headers: dict[str, str]
    content: bytes


HttpGet = Callable[[str, dict[str, str], dict[str, str]], HttpResponse]
"""Signature of the injected client: get(url, params, headers) -> HttpResponse."""

BASE_URL = "https://api.worldbank.org/v2"
API_VERSION = "v2"   # pin; a version change is a contract event (ADR-005)


class WorldBankConnector(BaseConnector):
    """
    Required config keys (config/sources.yaml):
        ref_area:   ISO 3166 alpha-3, e.g. ARE
        indicator:  World Bank indicator code, e.g. SP.POP.TOTL
    Optional:
        per_page:   default 50
    """

    def __init__(self, source_id: str, config: dict, http_get: HttpGet):
        self.http_get = http_get
        super().__init__(source_id, config)

    def _validate_config(self) -> None:
        raise NotImplementedError  # TODO(tali): require ref_area and indicator

    def _request(self, page: int) -> SourceRequest:
        """Build the request for one page. Keep params as strings."""
        raise NotImplementedError  # TODO(tali)

    def fetch_raw(self) -> list[RawSnapshot]:
        """
        Fetch page 1, read metadata["pages"], fetch the rest.
        Each response becomes one RawSnapshot (status, headers, body, sha256, UTC time).
        A non-200 status is still a snapshot (evidence of the failure) and
        should make run() report success=False.
        """
        raise NotImplementedError  # TODO(tali)

    def parse(self, snapshots: list[RawSnapshot]) -> pd.DataFrame:
        """
        Pure. Concatenate the record arrays from all pages into a frame with columns:
            ref_area (str), indicator (str), period (str), value (float, NaN for null),
            publisher (constant "worldbank"), snapshot_id (str, per row)
        Rows keep the API's order within a page; pages in page order.
        """
        raise NotImplementedError  # TODO(tali)

    def get_schema_version(self) -> str:
        return f"worldbank-{API_VERSION}"
