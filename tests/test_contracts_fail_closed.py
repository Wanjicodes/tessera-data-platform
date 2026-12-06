"""
tests/test_contracts_fail_closed.py

Acceptance tests for review item C2: the contract engine must fail closed.

Every case here passed silently on the June engine. In a regulatory pattern a
contract that cannot be evaluated is a failed contract, not a skipped one.

Contract file shape these tests expect (config/contracts.yaml):

    contracts:
      some_source:
        owner: wanjiru-ndungu
        licence: CC-BY-4.0
        attribution: "World Bank, Indicators API v2"
        api_version: v2
        rules:
          - rule: not_null
            column: value
            severity: error
      exempt_source:
        exempt: true
        reason: "internal fixture, never published"

The old shape (a bare list of rules under the source id) is rejected at load
time with a message pointing at the new shape.
"""

from __future__ import annotations

from datetime import timezone
from pathlib import Path

import pandas as pd
import pytest
import yaml

from validation.data_contracts import ContractConfigError, DataContractEngine

META = {
    "owner": "wanjiru-ndungu",
    "licence": "CC-BY-4.0",
    "attribution": "test publisher",
    "api_version": "v1",
}


def _engine(tmp_path: Path, contracts: dict) -> DataContractEngine:
    p = tmp_path / "contracts.yaml"
    p.write_text(yaml.safe_dump({"contracts": contracts}))
    return DataContractEngine(p)


def _src(rules: list[dict], **overrides) -> dict:
    return {**META, **overrides, "rules": rules}


# ------------------------------------------------------------- load-time checks

class TestLoadTimeValidation:
    def test_unknown_rule_name_rejected_at_load(self, tmp_path):
        with pytest.raises(ContractConfigError, match="typo_rule"):
            _engine(tmp_path, {"s": _src([{"rule": "typo_rule", "column": "v"}])})

    def test_rule_missing_required_column_rejected_at_load(self, tmp_path):
        with pytest.raises(ContractConfigError, match="column"):
            _engine(tmp_path, {"s": _src([{"rule": "not_null"}])})

    def test_regex_rule_requires_pattern(self, tmp_path):
        with pytest.raises(ContractConfigError, match="pattern"):
            _engine(tmp_path, {"s": _src([{"rule": "regex_match", "column": "c"}])})

    def test_source_without_licence_rejected_at_load(self, tmp_path):
        meta = {k: v for k, v in META.items() if k != "licence"}
        with pytest.raises(ContractConfigError, match="licence"):
            _engine(tmp_path, {"s": {**meta, "rules": [{"rule": "not_null", "column": "v"}]}})

    def test_source_without_owner_rejected_at_load(self, tmp_path):
        meta = {k: v for k, v in META.items() if k != "owner"}
        with pytest.raises(ContractConfigError, match="owner"):
            _engine(tmp_path, {"s": {**meta, "rules": [{"rule": "not_null", "column": "v"}]}})

    def test_old_list_shape_rejected_with_pointer(self, tmp_path):
        with pytest.raises(ContractConfigError, match="rules"):
            _engine(tmp_path, {"s": [{"rule": "not_null", "column": "v"}]})

    def test_invalid_severity_rejected_at_load(self, tmp_path):
        with pytest.raises(ContractConfigError, match="severity"):
            _engine(tmp_path, {"s": _src([{"rule": "not_null", "column": "v", "severity": "fatal"}])})

    def test_valid_config_loads(self, tmp_path):
        eng = _engine(tmp_path, {"s": _src([{"rule": "not_null", "column": "v"}])})
        assert eng.metadata("s")["licence"] == "CC-BY-4.0"


# ------------------------------------------------------------ run-time checks

class TestFailClosed:
    def test_missing_column_is_an_error_violation(self, tmp_path):
        eng = _engine(tmp_path, {"s": _src([{"rule": "not_null", "column": "value"}])})
        r = eng.validate("s", pd.DataFrame({"code": ["ARE"]}))
        assert not r.passed
        assert len(r.violations) == 1
        v = r.violations[0]
        assert v.rule_name == "missing_column"
        assert v.column == "value"
        assert v.severity == "error"

    def test_rule_that_raises_becomes_error_violation(self, tmp_path):
        # min_value on a text column raises a TypeError inside pandas
        eng = _engine(tmp_path, {"s": _src([{"rule": "min_value", "column": "v", "value": 10}])})
        r = eng.validate("s", pd.DataFrame({"v": ["a", "b"]}))
        assert not r.passed
        assert any(v.rule_name == "rule_error" and v.severity == "error" for v in r.violations)

    def test_source_with_no_contract_is_blocked(self, tmp_path):
        eng = _engine(tmp_path, {"other": _src([{"rule": "not_null", "column": "v"}])})
        r = eng.validate("unknown_source", pd.DataFrame({"a": [1]}))
        assert not r.passed
        assert r.violations[0].rule_name == "no_contract"
        assert r.violations[0].severity == "error"

    def test_explicit_exemption_passes_with_warning(self, tmp_path):
        eng = _engine(tmp_path, {"fixture": {"exempt": True, "reason": "internal fixture"}})
        r = eng.validate("fixture", pd.DataFrame({"a": [1]}))
        assert r.passed
        assert any(v.rule_name == "exempt" and v.severity == "warning" for v in r.violations)

    def test_exemption_requires_reason(self, tmp_path):
        with pytest.raises(ContractConfigError, match="reason"):
            _engine(tmp_path, {"fixture": {"exempt": True}})

    def test_regex_match_implemented(self, tmp_path):
        eng = _engine(tmp_path, {"s": _src([{"rule": "regex_match", "column": "code", "pattern": r"^[A-Z]{3}$"}])})
        r = eng.validate("s", pd.DataFrame({"code": ["ARE", "are", "SAU", "x1"]}))
        assert not r.passed
        v = r.violations[0]
        assert v.rule_name == "regex_match" and v.failed_record_count == 2

    def test_regex_match_treats_null_as_failure(self, tmp_path):
        eng = _engine(tmp_path, {"s": _src([{"rule": "regex_match", "column": "code", "pattern": r"^[A-Z]{3}$"}])})
        r = eng.validate("s", pd.DataFrame({"code": ["ARE", None]}))
        assert not r.passed and r.violations[0].failed_record_count == 1

    def test_warning_severity_does_not_fail(self, tmp_path):
        eng = _engine(tmp_path, {"s": _src([{"rule": "not_null", "column": "v", "severity": "warning"}])})
        r = eng.validate("s", pd.DataFrame({"v": [1, None]}))
        assert r.passed and r.warning_count == 1

    def test_violation_timestamp_is_utc_aware(self, tmp_path):
        eng = _engine(tmp_path, {"s": _src([{"rule": "not_null", "column": "v"}])})
        r = eng.validate("s", pd.DataFrame({"v": [None]}))
        ts = r.violations[0].checked_at
        assert ts.tzinfo is not None and ts.utcoffset() == timezone.utc.utcoffset(None)

    def test_clean_data_passes_with_no_violations(self, tmp_path):
        eng = _engine(tmp_path, {"s": _src([
            {"rule": "not_null", "column": "v"},
            {"rule": "unique", "column": "k"},
            {"rule": "regex_match", "column": "k", "pattern": r"^[A-Z]{3}$"},
        ])})
        r = eng.validate("s", pd.DataFrame({"k": ["ARE", "SAU"], "v": [1.0, 2.0]}))
        assert r.passed and r.violations == []