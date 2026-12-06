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
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from typing import Callable, Protocol

import pandas as pd

from ingestion.base_connector import BaseConnector
from ingestion.snapshots import RawSnapshot, SourceRequest, make_snapshot_id


class HttpResponse(Protocol):
    status_code: int
    headers: dict[str, str]
    content: bytes


HttpGet = Callable[[str, dict[str, str], dict[str, str]], HttpResponse]
"""Signature of the injected client: get(url, params, headers) -> HttpResponse."""

BASE_URL = "https://api.worldbank.org/v2"
API_VERSION = "v2"   # pin; a version change is a contract event (ADR-005)
PUBLISHER = "worldbank"
DEFAULT_PER_PAGE = 50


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
        missing = [k for k in ("ref_area", "indicator") if k not in self.config]
        if missing:
            raise ValueError(f"[{self.source_id}] WorldBankConnector requires {missing} in config")

    def _request(self, page: int) -> SourceRequest:
        """Build the request for one page. Params are strings: that is what goes on the wire."""
        return SourceRequest(
            url=f"{BASE_URL}/country/{self.config['ref_area']}/indicator/{self.config['indicator']}",
            params={
                "format": "json",
                "per_page": str(self.config.get("per_page", DEFAULT_PER_PAGE)),
                "page": str(page),
            },
            headers={"Accept": "application/json"},
        )

    def _fetch_page(self, page: int) -> RawSnapshot:
        """One HTTP call, one snapshot. Status is recorded, never judged here."""
        req = self._request(page)
        resp = self.http_get(req.url, req.params, req.headers)
        body = bytes(resp.content)
        retrieved_at = datetime.now(timezone.utc)
        digest = hashlib.sha256(body).hexdigest()
        return RawSnapshot(
            source_id=self.source_id,
            snapshot_id=make_snapshot_id(retrieved_at, digest),
            request=req,
            status_code=resp.status_code,
            content_type=dict(resp.headers).get("Content-Type", ""),
            response_headers=dict(resp.headers),
            retrieved_at=retrieved_at,
            content_sha256=digest,
            body=body,
        )

    def fetch_raw(self) -> list[RawSnapshot]:
        """
        Fetch page 1, read metadata["pages"], fetch the rest.
        A non-200 first page is returned on its own: run() records it and fails.
        """
        first = self._fetch_page(1)
        if first.status_code != 200:
            return [first]

        meta = json.loads(first.body)[0]
        pages = int(meta.get("pages", 1))
        snapshots = [first]
        for page in range(2, pages + 1):
            snap = self._fetch_page(page)
            snapshots.append(snap)
            if snap.status_code != 200:
                break   # keep what we have as evidence; run() will fail on the status
        return snapshots

    def parse(self, snapshots: list[RawSnapshot]) -> pd.DataFrame:
        """
        Pure. Columns: ref_area, indicator, period, value, publisher, snapshot_id.
        Rows keep the API's order within a page; pages in page order.
        Nulls from the API stay null (NaN); they are not dropped and not zero.
        """
        rows: list[dict] = []
        for snap in snapshots:
            payload = json.loads(snap.body)
            records = payload[1] if len(payload) > 1 and payload[1] else []
            for rec in records:
                rows.append({
                    "ref_area": rec.get("countryiso3code"),
                    "indicator": (rec.get("indicator") or {}).get("id"),
                    "period": rec.get("date"),
                    "value": rec.get("value"),
                    "publisher": PUBLISHER,
                    "snapshot_id": snap.snapshot_id,
                })
        df = pd.DataFrame(rows, columns=["ref_area", "indicator", "period", "value", "publisher", "snapshot_id"])
        df["value"] = pd.to_numeric(df["value"], errors="coerce").astype(float)
        return df

    def get_schema_version(self) -> str:
        return f"worldbank-{API_VERSION}"