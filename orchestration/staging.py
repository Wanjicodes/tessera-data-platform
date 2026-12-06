"""
orchestration/staging.py

The gate between validation and transformation.

After contracts run, every source batch goes to exactly one of two places:

    data/validated/{source_id}/{run_id}/data.parquet     passed; dbt reads from here
    data/validated/{source_id}/latest.parquet            pointer dbt actually uses
    data/quarantine/{source_id}/{run_id}/data.parquet    failed; never reaches dbt
    data/quarantine/{source_id}/{run_id}/violations.json the reason, machine-readable

dbt's sources.yml points only at data/validated/, so a failed batch cannot reach
a mart by any path. "latest.parquet" is replaced atomically after a passing run,
so dbt never half-reads a run in progress.

No Prefect in this module: it is plain Python so it can be tested directly and
so it survives the move to Container Apps Jobs (ADR-007).
"""

from __future__ import annotations

import json
import os
import tempfile
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from ingestion.base_connector import IngestionResult
from validation.data_contracts import ContractResult

DATA_ROOT = Path(__file__).resolve().parent.parent / "data"


@dataclass
class StageSummary:
    run_id: str
    validated: list[str] = field(default_factory=list)
    quarantined: list[str] = field(default_factory=list)
    ingestion_failed: list[str] = field(default_factory=list)

    @property
    def success(self) -> bool:
        """True only when every source passed. One failure fails the run."""
        return not self.quarantined and not self.ingestion_failed

    @property
    def exit_code(self) -> int:
        return 0 if self.success else 1

    def to_dict(self) -> dict:
        return {
            "run_id": self.run_id,
            "success": self.success,
            "validated": self.validated,
            "quarantined": self.quarantined,
            "ingestion_failed": self.ingestion_failed,
        }


def _atomic_replace(src: Path, dst: Path) -> None:
    """Copy src over dst without a moment where dst is missing or partial."""
    dst.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=dst.parent, prefix=".latest-", suffix=".tmp")
    os.close(fd)
    tmp = Path(tmp_name)
    tmp.write_bytes(src.read_bytes())
    os.replace(tmp, dst)


def stage_results(
    ingestion_results: dict[str, IngestionResult],
    contract_results: dict[str, ContractResult],
    run_id: str,
    data_root: Path = DATA_ROOT,
) -> StageSummary:
    """
    Route every source to validated/ or quarantine/. Never silently drops a batch.

    A source that failed ingestion has no data to stage; it is recorded as
    ingestion_failed and the run fails.
    """
    summary = StageSummary(run_id=run_id)
    staged_at = datetime.now(timezone.utc).isoformat()

    for source_id, ingest in ingestion_results.items():
        if not ingest.success:
            summary.ingestion_failed.append(source_id)
            continue

        contract = contract_results.get(source_id)
        passed = contract is not None and contract.passed

        if passed:
            run_dir = data_root / "validated" / source_id / run_id
            run_dir.mkdir(parents=True, exist_ok=True)
            data_path = run_dir / "data.parquet"
            ingest.data.to_parquet(data_path, index=False)
            (run_dir / "manifest.json").write_text(json.dumps({
                "source_id": source_id,
                "run_id": run_id,
                "staged_at": staged_at,
                "records": int(len(ingest.data)),
                "snapshot_ids": ingest.snapshot_ids,
                "schema_version": ingest.schema_version,
                "contract": contract.to_dict(),
            }, indent=2))
            _atomic_replace(data_path, data_root / "validated" / source_id / "latest.parquet")
            summary.validated.append(source_id)
        else:
            run_dir = data_root / "quarantine" / source_id / run_id
            run_dir.mkdir(parents=True, exist_ok=True)
            ingest.data.to_parquet(run_dir / "data.parquet", index=False)
            (run_dir / "violations.json").write_text(json.dumps({
                "source_id": source_id,
                "run_id": run_id,
                "quarantined_at": staged_at,
                "records": int(len(ingest.data)),
                "snapshot_ids": ingest.snapshot_ids,
                "reason": "contract_failed" if contract is not None else "not_validated",
                "contract": contract.to_dict() if contract is not None else None,
            }, indent=2))
            summary.quarantined.append(source_id)

    return summary