"""
tests/test_snapshots.py

Acceptance tests for the raw snapshot interface (review item C4, ADR-008).

These are the definition of done for week 2, item 1. They are written against
the interface in ingestion/snapshots.py and ingestion/base_connector.py and
fail until those are implemented. No network: the World Bank connector is
exercised with a fake HTTP client over synthetic responses in the API's shape.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pytest

from ingestion.base_connector import BaseConnector
from ingestion.snapshots import (
    RawSnapshot,
    SnapshotExistsError,
    SnapshotStore,
    SourceRequest,
    make_snapshot_id,
)

NOW = datetime(2026, 11, 26, 14, 0, 0, tzinfo=timezone.utc)


def _snap(body: bytes, source_id: str = "src", when: datetime = NOW, status: int = 200) -> RawSnapshot:
    digest = hashlib.sha256(body).hexdigest()
    return RawSnapshot(
        source_id=source_id,
        snapshot_id=make_snapshot_id(when, digest),
        request=SourceRequest(url="https://example.test/data", params={"page": "1"}),
        status_code=status,
        content_type="application/json",
        response_headers={"Content-Type": "application/json"},
        retrieved_at=when,
        content_sha256=digest,
        body=body,
    )


# ---------------------------------------------------------------- dataclasses

class TestRawSnapshot:
    def test_rejects_naive_timestamp(self):
        with pytest.raises(ValueError):
            _snap(b"{}", when=datetime(2026, 11, 26, 14, 0, 0))

    def test_rejects_truncated_hash(self):
        body = b"{}"
        with pytest.raises(ValueError):
            RawSnapshot(
                source_id="src", snapshot_id="x", request=SourceRequest(url="u"),
                status_code=200, content_type="application/json", response_headers={},
                retrieved_at=NOW, content_sha256=hashlib.sha256(body).hexdigest()[:12], body=body,
            )

    def test_is_immutable(self):
        s = _snap(b"{}")
        with pytest.raises(Exception):
            s.body = b"tampered"  # type: ignore[misc]

    def test_meta_excludes_body_and_serialises(self):
        s = _snap(b'{"a": 1}')
        m = s.meta()
        assert "body" not in m
        assert m["retrieved_at"].endswith("+00:00")
        json.dumps(m)  # must be JSON-serialisable as is


# ---------------------------------------------------------------- store

class TestSnapshotStore:
    def test_write_once(self, tmp_path: Path):
        store = SnapshotStore(tmp_path)
        s = _snap(b'{"a": 1}')
        body_path = store.write(s)
        first_bytes = body_path.read_bytes()
        with pytest.raises(SnapshotExistsError):
            store.write(s)
        assert body_path.read_bytes() == first_bytes

    def test_body_hash_and_meta_on_disk(self, tmp_path: Path):
        store = SnapshotStore(tmp_path)
        s = _snap(b'{"a": 1}')
        body_path = store.write(s)
        assert hashlib.sha256(body_path.read_bytes()).hexdigest() == s.content_sha256
        meta_path = body_path.with_name(body_path.name.replace(".body", ".meta.json"))
        meta = json.loads(meta_path.read_text())
        assert meta["retrieved_at"].endswith("+00:00")
        assert meta["content_sha256"] == s.content_sha256
        assert meta["request"]["url"] == "https://example.test/data"

    def test_layout_is_source_year_month(self, tmp_path: Path):
        store = SnapshotStore(tmp_path)
        s = _snap(b"{}", source_id="worldbank_are_pop")
        body_path = store.write(s)
        assert body_path.relative_to(tmp_path).parts[:3] == ("worldbank_are_pop", "2026", "11")

    def test_read_round_trip(self, tmp_path: Path):
        store = SnapshotStore(tmp_path)
        s = _snap(b'{"a": [1, 2, 3]}')
        store.write(s)
        back = store.read(s.source_id, s.snapshot_id)
        assert back == s

    def test_exists_requires_both_files(self, tmp_path: Path):
        store = SnapshotStore(tmp_path)
        s = _snap(b"{}")
        assert not store.exists(s.source_id, s.snapshot_id)
        body_path = store.write(s)
        assert store.exists(s.source_id, s.snapshot_id)
        body_path.with_name(body_path.name.replace(".body", ".meta.json")).unlink()
        assert not store.exists(s.source_id, s.snapshot_id)

    def test_read_detects_tampered_body(self, tmp_path: Path):
        store = SnapshotStore(tmp_path)
        s = _snap(b'{"a": 1}')
        body_path = store.write(s)
        body_path.write_bytes(b'{"a": 2}')
        with pytest.raises(Exception):
            store.read(s.source_id, s.snapshot_id)


# ---------------------------------------------------------------- connector contract

class _GoodConnector(BaseConnector):
    def _validate_config(self) -> None: ...
    def fetch_raw(self) -> list[RawSnapshot]:
        return [_snap(b'[{"k": 1}, {"k": 2}]', source_id=self.source_id)]
    def parse(self, snapshots: list[RawSnapshot]) -> pd.DataFrame:
        return pd.DataFrame(json.loads(snapshots[0].body))
    def get_schema_version(self) -> str:
        return "test-1"


class _BadBodyConnector(_GoodConnector):
    def fetch_raw(self) -> list[RawSnapshot]:
        return [_snap(b"<html>not json</html>", source_id=self.source_id)]


class _FetchFailsConnector(_GoodConnector):
    def fetch_raw(self) -> list[RawSnapshot]:
        raise ConnectionError("publisher down")


class TestConnectorRun:
    def test_success_records_snapshot_ids(self, tmp_path: Path):
        store = SnapshotStore(tmp_path)
        r = _GoodConnector("good", {}).run(store)
        assert r.success
        assert r.records_fetched == 2
        assert len(r.snapshot_ids) == 1
        assert store.exists("good", r.snapshot_ids[0])

    def test_parse_failure_keeps_snapshot(self, tmp_path: Path):
        store = SnapshotStore(tmp_path)
        r = _BadBodyConnector("bad", {}).run(store)
        assert not r.success
        assert r.errors
        assert len(r.snapshot_ids) == 1
        assert store.exists("bad", r.snapshot_ids[0])

    def test_fetch_failure_writes_nothing(self, tmp_path: Path):
        store = SnapshotStore(tmp_path)
        r = _FetchFailsConnector("down", {}).run(store)
        assert not r.success
        assert r.snapshot_ids == []
        assert not any(tmp_path.rglob("*.body"))

    def test_replay_is_pure(self, tmp_path: Path):
        store = SnapshotStore(tmp_path)
        c = _GoodConnector("good", {})
        snaps = c.fetch_raw()
        for s in snaps:
            store.write(s)
        replayed = [store.read(s.source_id, s.snapshot_id) for s in snaps]
        pd.testing.assert_frame_equal(c.parse(snaps), c.parse(replayed))


# ---------------------------------------------------------------- World Bank

def _wb_page(page: int, pages: int, rows: list[tuple[str, float | None]]) -> bytes:
    meta = {"page": page, "pages": pages, "per_page": 50, "total": 66,
            "sourceid": "2", "lastupdated": "2026-10-08"}
    recs = [{"indicator": {"id": "SP.POP.TOTL", "value": "Population, total"},
             "country": {"id": "AE", "value": "United Arab Emirates"},
             "countryiso3code": "ARE", "date": d, "value": v,
             "unit": "", "obs_status": "", "decimal": 0} for d, v in rows]
    return json.dumps([meta, recs]).encode()


class _FakeResponse:
    def __init__(self, content: bytes, status_code: int = 200):
        self.content = content
        self.status_code = status_code
        self.headers = {"Content-Type": "application/json;charset=utf-8"}


class _FakeHttp:
    """Two pages: years 2025 down to 1976 on page 1 (50 rows), 1975 to 1960 on page 2 (16 rows)."""
    def __init__(self):
        self.calls: list[dict[str, str]] = []
        p1 = [(str(y), None if y >= 2025 else float(1_000_000 + y)) for y in range(2025, 1975, -1)]
        p2 = [(str(y), float(1_000_000 + y)) for y in range(1975, 1959, -1)]
        self.pages = {"1": _wb_page(1, 2, p1), "2": _wb_page(2, 2, p2)}

    def __call__(self, url: str, params: dict[str, str], headers: dict[str, str]) -> _FakeResponse:
        self.calls.append(dict(params))
        return _FakeResponse(self.pages[params.get("page", "1")])


class TestWorldBankConnector:
    @pytest.fixture
    def connector(self):
        from ingestion.connectors.worldbank_connector import WorldBankConnector
        return WorldBankConnector(
            "worldbank_are_pop",
            {"ref_area": "ARE", "indicator": "SP.POP.TOTL", "per_page": 50},
            http_get=_FakeHttp(),
        )

    def test_requires_ref_area_and_indicator(self):
        from ingestion.connectors.worldbank_connector import WorldBankConnector
        with pytest.raises(ValueError):
            WorldBankConnector("x", {"indicator": "SP.POP.TOTL"}, http_get=_FakeHttp())

    def test_paginates_one_snapshot_per_page(self, connector):
        snaps = connector.fetch_raw()
        assert len(snaps) == 2
        assert [s.request.params["page"] for s in snaps] == ["1", "2"]
        assert all(s.status_code == 200 for s in snaps)
        assert all(s.retrieved_at.tzinfo is not None for s in snaps)
        assert all(len(s.content_sha256) == 64 for s in snaps)

    def test_parse_shape_and_nulls(self, connector):
        df = connector.parse(connector.fetch_raw())
        assert len(df) == 66
        assert list(df.columns[:4]) == ["ref_area", "indicator", "period", "value"]
        assert df["ref_area"].eq("ARE").all()
        assert df["period"].iloc[0] == "2025" and df["period"].iloc[-1] == "1960"
        assert pd.isna(df["value"].iloc[0])            # 2025 is null in the fixture
        assert df["value"].iloc[1] == 1_000_000 + 2024
        assert (df["publisher"] == "worldbank").all()
        assert df["snapshot_id"].nunique() == 2

    def test_run_end_to_end(self, connector, tmp_path: Path):
        store = SnapshotStore(tmp_path)
        r = connector.run(store)
        assert r.success and r.records_fetched == 66 and len(r.snapshot_ids) == 2

    def test_non_200_is_saved_but_fails(self, tmp_path: Path):
        from ingestion.connectors.worldbank_connector import WorldBankConnector
        http = _FakeHttp()
        http.pages["1"] = b"<html>503</html>"
        def failing(url, params, headers):
            return _FakeResponse(http.pages["1"], status_code=503)
        c = WorldBankConnector("wb", {"ref_area": "ARE", "indicator": "SP.POP.TOTL"}, http_get=failing)
        store = SnapshotStore(tmp_path)
        r = c.run(store)
        assert not r.success
        assert len(r.snapshot_ids) == 1 and store.exists("wb", r.snapshot_ids[0])