"""
data_contracts.py

Contract-based validation engine.

Data contracts are defined in config/contracts.yaml, not in code.
This separation is intentional: business rules should be readable
and editable by anyone, not buried in Python files.

The engine fails closed. A contract that cannot be evaluated is a failed
contract, not a skipped one:

  - a malformed contract file is refused at load time, before any data moves
  - a source with no contract is blocked, unless it is explicitly exempt with a reason
  - a column the contract names but the data lacks is an error
  - a rule that raises is an error, not a log line

A contract failure is a structured ContractResult that gets logged, routed
and acted on. The pipeline decides what to do with it (see item 3: a failed
error-severity contract stops the run).

Contract file shape:

    contracts:
      <source_id>:
        owner: <who answers for this source>
        licence: <licence identifier or URL>        required: unlicensed data is not published
        attribution: <text the publisher asks for>
        api_version: <pinned publisher API version>
        freshness_sla: <optional, e.g. "P1D">
        rules:
          - rule: not_null
            column: value
            severity: error        # error | warning, default error
      <fixture_id>:
        exempt: true
        reason: <why this source is not validated>
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import yaml

logger = logging.getLogger(__name__)

CONFIG_PATH = Path(__file__).parent.parent / "config" / "contracts.yaml"

SEVERITIES = {"error", "warning"}
REQUIRED_METADATA = ("owner", "licence")
METADATA_KEYS = ("owner", "licence", "attribution", "api_version", "freshness_sla")

# rule name -> keys the rule needs besides "rule" and "severity"
SUPPORTED_RULES: dict[str, tuple[str, ...]] = {
    "not_null": ("column",),
    "unique": ("column",),
    "accepted_values": ("column", "values"),
    "min_value": ("column", "value"),
    "max_value": ("column", "value"),
    "not_empty": (),
    "regex_match": ("column", "pattern"),
}


class ContractConfigError(Exception):
    """The contract file is malformed. Raised at load time; nothing runs."""


@dataclass
class ContractViolation:
    """A single rule that failed validation."""
    source_id: str
    rule_name: str
    column: str
    severity: str          # "error" | "warning"
    expected: Any
    actual: Any
    failed_record_count: int
    checked_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    def to_dict(self) -> dict:
        return {
            "source_id": self.source_id,
            "rule_name": self.rule_name,
            "column": self.column,
            "severity": self.severity,
            "expected": str(self.expected),
            "actual": str(self.actual),
            "failed_record_count": self.failed_record_count,
            "checked_at": self.checked_at.isoformat(),
        }


@dataclass
class ContractResult:
    """Full validation result for one source."""
    source_id: str
    passed: bool
    violations: list[ContractViolation] = field(default_factory=list)
    records_checked: int = 0

    @property
    def error_count(self) -> int:
        return sum(1 for v in self.violations if v.severity == "error")

    @property
    def warning_count(self) -> int:
        return sum(1 for v in self.violations if v.severity == "warning")

    def summary(self) -> str:
        return (
            f"[{self.source_id}] Contract {'PASSED' if self.passed else 'FAILED'}: "
            f"{self.records_checked} records, "
            f"{self.error_count} errors, {self.warning_count} warnings"
        )

    def to_dict(self) -> dict:
        return {
            "source_id": self.source_id,
            "passed": self.passed,
            "records_checked": self.records_checked,
            "error_count": self.error_count,
            "warning_count": self.warning_count,
            "violations": [v.to_dict() for v in self.violations],
        }


class DataContractEngine:
    """
    Loads contract definitions from YAML, refuses malformed ones, and validates
    DataFrames against them.
    """

    def __init__(self, config_path: Path = CONFIG_PATH):
        with open(config_path, encoding="utf-8") as f:
            raw = yaml.safe_load(f) or {}
        self._contracts: dict[str, dict] = raw.get("contracts") or {}
        self._validate_config()

    # ------------------------------------------------------------ load time

    def _validate_config(self) -> None:
        if not isinstance(self._contracts, dict):
            raise ContractConfigError("'contracts' must be a mapping of source_id to contract")

        for source_id, contract in self._contracts.items():
            where = f"contracts.{source_id}"

            if isinstance(contract, list):
                raise ContractConfigError(
                    f"{where}: a bare list of rules is the old shape. "
                    f"Use a mapping with owner, licence, attribution, api_version and a 'rules' list."
                )
            if not isinstance(contract, dict):
                raise ContractConfigError(f"{where}: expected a mapping, got {type(contract).__name__}")

            if contract.get("exempt"):
                if not contract.get("reason"):
                    raise ContractConfigError(f"{where}: exempt sources must give a 'reason'")
                continue

            for key in REQUIRED_METADATA:
                if not contract.get(key):
                    raise ContractConfigError(f"{where}: '{key}' is required (a source without it is not published)")

            rules = contract.get("rules")
            if not isinstance(rules, list) or not rules:
                raise ContractConfigError(f"{where}: 'rules' must be a non-empty list")

            for i, rule in enumerate(rules):
                self._validate_rule(f"{where}.rules[{i}]", rule)

    @staticmethod
    def _validate_rule(where: str, rule: Any) -> None:
        if not isinstance(rule, dict) or "rule" not in rule:
            raise ContractConfigError(f"{where}: each rule needs a 'rule' key")
        name = rule["rule"]
        if name not in SUPPORTED_RULES:
            raise ContractConfigError(
                f"{where}: unknown rule '{name}'. Supported: {sorted(SUPPORTED_RULES)}"
            )
        for key in SUPPORTED_RULES[name]:
            if key not in rule:
                raise ContractConfigError(f"{where}: rule '{name}' requires '{key}'")
        severity = rule.get("severity", "error")
        if severity not in SEVERITIES:
            raise ContractConfigError(f"{where}: severity must be one of {sorted(SEVERITIES)}, got '{severity}'")
        if name == "regex_match":
            try:
                re.compile(rule["pattern"])
            except re.error as e:
                raise ContractConfigError(f"{where}: invalid pattern: {e}") from e

    def metadata(self, source_id: str) -> dict:
        """Owner, licence, attribution and the rest; everything except the rules."""
        contract = self._contracts.get(source_id) or {}
        return {k: contract.get(k) for k in METADATA_KEYS}

    def sources(self) -> list[str]:
        return list(self._contracts)

    # -------------------------------------------------------------- run time

    def validate(self, source_id: str, df: pd.DataFrame) -> ContractResult:
        """
        Run all contract rules defined for this source_id.
        Returns a ContractResult; never raises for data problems.
        """
        contract = self._contracts.get(source_id)

        if contract is None:
            result = ContractResult(
                source_id=source_id, passed=False, records_checked=len(df),
                violations=[ContractViolation(
                    source_id=source_id, rule_name="no_contract", column="_table_",
                    severity="error", expected="a contract in contracts.yaml",
                    actual="none defined", failed_record_count=len(df),
                )],
            )
            logger.error(result.summary())
            return result

        if contract.get("exempt"):
            result = ContractResult(
                source_id=source_id, passed=True, records_checked=len(df),
                violations=[ContractViolation(
                    source_id=source_id, rule_name="exempt", column="_table_",
                    severity="warning", expected="validated source",
                    actual=contract["reason"], failed_record_count=0,
                )],
            )
            logger.warning(result.summary())
            return result

        violations: list[ContractViolation] = []
        for rule in contract["rules"]:
            rule_name = rule["rule"]
            column = rule.get("column")
            severity = rule.get("severity", "error")

            if column is not None and column not in df.columns:
                violations.append(ContractViolation(
                    source_id=source_id, rule_name="missing_column", column=column,
                    severity="error", expected=f"column '{column}' present (needed by {rule_name})",
                    actual=f"columns: {list(df.columns)[:10]}",
                    failed_record_count=len(df),
                ))
                continue

            try:
                violations.extend(self._apply_rule(source_id, df, rule_name, column, rule, severity))
            except Exception as e:  # noqa: BLE001 - any failure to evaluate is itself a violation
                logger.error(f"[{source_id}] Rule '{rule_name}' on '{column}' raised: {e}")
                violations.append(ContractViolation(
                    source_id=source_id, rule_name="rule_error", column=column or "_table_",
                    severity="error", expected=f"rule '{rule_name}' evaluates",
                    actual=f"{type(e).__name__}: {e}", failed_record_count=len(df),
                ))

        has_errors = any(v.severity == "error" for v in violations)
        result = ContractResult(
            source_id=source_id, passed=not has_errors,
            violations=violations, records_checked=len(df),
        )
        (logger.error if has_errors else logger.info)(result.summary())
        return result

    # -------------------------------------------------------------- rules

    def _apply_rule(
        self,
        source_id: str,
        df: pd.DataFrame,
        rule_name: str,
        column: str | None,
        rule: dict,
        severity: str,
    ) -> list[ContractViolation]:
        def violation(expected: Any, actual: Any, failed: int, col: str | None = column) -> ContractViolation:
            return ContractViolation(
                source_id=source_id, rule_name=rule_name, column=col or "_table_",
                severity=severity, expected=expected, actual=actual,
                failed_record_count=int(failed),
            )

        if rule_name == "not_null":
            null_count = int(df[column].isna().sum())
            return [violation("no nulls", f"{null_count} nulls found", null_count)] if null_count else []

        if rule_name == "unique":
            dup_count = int(df[column].duplicated().sum())
            return [violation("unique values", f"{dup_count} duplicates found", dup_count)] if dup_count else []

        if rule_name == "accepted_values":
            allowed = set(rule["values"])
            invalid = ~df[column].isin(allowed)
            invalid_count = int(invalid.sum())
            if invalid_count:
                examples = df[column][invalid].unique()[:5].tolist()
                return [violation(f"one of {sorted(allowed, key=str)}",
                                  f"{invalid_count} out-of-range values: {examples}", invalid_count)]
            return []

        if rule_name == "min_value":
            below = df[column] < rule["value"]
            below_count = int(below.sum())
            return [violation(f">= {rule['value']}", f"{below_count} values below threshold", below_count)] if below_count else []

        if rule_name == "max_value":
            above = df[column] > rule["value"]
            above_count = int(above.sum())
            return [violation(f"<= {rule['value']}", f"{above_count} values above threshold", above_count)] if above_count else []

        if rule_name == "not_empty":
            min_rows = rule.get("min_rows", 1)
            if len(df) < min_rows:
                return [violation(f">= {min_rows} rows", f"{len(df)} rows", max(0, min_rows - len(df)), "_table_")]
            return []

        if rule_name == "regex_match":
            # A null cannot match a pattern, so it counts as a failure.
            matched = df[column].astype("string").str.fullmatch(rule["pattern"]).fillna(False).astype(bool)
            failed = ~matched
            failed_count = int(failed.sum())
            if failed_count:
                examples = df[column][failed].head(5).tolist()
                return [violation(f"matches /{rule['pattern']}/",
                                  f"{failed_count} non-matching values: {examples}", failed_count)]
            return []

        # Unreachable: _validate_config refuses unknown rule names at load time.
        raise ContractConfigError(f"unsupported rule '{rule_name}'")