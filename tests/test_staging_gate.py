"""
tests/test_staging_gate.py

Acceptance tests for review items C1 and C3: the gate between contracts and dbt.

  - a passing batch lands in validated/ and updates latest.parquet
  - a failing batch lands in quarantine/ with its violation report, and
    nothing appears under validated/
  - one failure anywhere makes the run unsuccessful (exit code 1)
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pytest

from ingestion.base_connector import IngestionResult
from orchestration.staging import stage_results
from validation.data_contracts import ContractResult, ContractViolation


def _ingest(source_id: str, df: pd.DataFrame | None = None, success: bool = True) -> IngestionResult:
    return IngestionResult(
        source_id=source_id, records_fetched=0 if df is None else len(df),
        schema_version="t-1", fetched_at=datetime.now(timezone.utc), success=success,
        data=pd.DataFrame() if df is None else df, snapshot_ids=["20261206T120000Z-abc123def456"],
    )


def _passed(source_id: str) -> ContractResult:
    return ContractResult(source_id=source_id, passed=True, records_checked=2)


def _failed(source_id: str) -> ContractResult:
    return ContractResult(source_id=source_id, passed=False, records_checked=2, violations=[
        ContractViolation(source_id=source_id, rule_name="not_null", column="v", severity="error",
                          expected="no nulls", actual="1 nulls found", failed_record_count=1),
    ])


DF = pd.DataFrame({"k": ["a", "b"], "v": [1.0, 2.0]})


class TestGate:
    def test_passing_batch_lands_in_validated(self, tmp_path: Path):
        s = stage_results({"src": _ingest("src", DF)}, {"src": _passed("src")}, "run_1", tmp_path)
        assert s.validated == ["src"] and s.quarantined == []
        assert (tmp_path / "validated" / "src" / "run_1" / "data.parquet").exists()
        assert (tmp_path / "validated" / "src" / "run_1" / "manifest.json").exists()
        latest = tmp_path / "validated" / "src" / "latest.parquet"
        pd.testing.assert_frame_equal(pd.read_parquet(latest), DF)
        assert s.success and s.exit_code == 0

    def test_failing_batch_lands_in_quarantine_only(self, tmp_path: Path):
        s = stage_results({"src": _ingest("src", DF)}, {"src": _failed("src")}, "run_1", tmp_path)
        assert s.quarantined == ["src"] and s.validated == []
        qdir = tmp_path / "quarantine" / "src" / "run_1"
        assert (qdir / "data.parquet").exists()
        report = json.loads((qdir / "violations.json").read_text())
        assert report["reason"] == "contract_failed"
        assert report["contract"]["violations"][0]["rule_name"] == "not_null"
        assert not (tmp_path / "validated").exists()
        assert not s.success and s.exit_code == 1

    def test_unvalidated_batch_is_quarantined(self, tmp_path: Path):
        # ingestion succeeded but no contract result exists for it
        s = stage_results({"src": _ingest("src", DF)}, {}, "run_1", tmp_path)
        assert s.quarantined == ["src"]
        report = json.loads((tmp_path / "quarantine" / "src" / "run_1" / "violations.json").read_text())
        assert report["reason"] == "not_validated"

    def test_ingestion_failure_fails_run_without_staging(self, tmp_path: Path):
        s = stage_results({"src": _ingest("src", success=False)}, {}, "run_1", tmp_path)
        assert s.ingestion_failed == ["src"]
        assert not (tmp_path / "validated").exists() and not (tmp_path / "quarantine").exists()
        assert s.exit_code == 1

    def test_one_failure_fails_the_whole_run(self, tmp_path: Path):
        s = stage_results(
            {"good": _ingest("good", DF), "bad": _ingest("bad", DF)},
            {"good": _passed("good"), "bad": _failed("bad")},
            "run_1", tmp_path,
        )
        assert s.validated == ["good"] and s.quarantined == ["bad"]
        assert s.exit_code == 1

    def test_failed_run_does_not_touch_previous_latest(self, tmp_path: Path):
        stage_results({"src": _ingest("src", DF)}, {"src": _passed("src")}, "run_1", tmp_path)
        latest = tmp_path / "validated" / "src" / "latest.parquet"
        before = latest.read_bytes()
        worse = pd.DataFrame({"k": ["x"], "v": [None]})
        stage_results({"src": _ingest("src", worse)}, {"src": _failed("src")}, "run_2", tmp_path)
        assert latest.read_bytes() == before
        assert (tmp_path / "quarantine" / "src" / "run_2").exists()

    def test_manifest_carries_snapshot_ids(self, tmp_path: Path):
        stage_results({"src": _ingest("src", DF)}, {"src": _passed("src")}, "run_1", tmp_path)
        m = json.loads((tmp_path / "validated" / "src" / "run_1" / "manifest.json").read_text())
        assert m["snapshot_ids"] == ["20261206T120000Z-abc123def456"]
        assert m["run_id"] == "run_1"