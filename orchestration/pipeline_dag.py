"""
pipeline_dag.py

Prefect flow definitions for the full platform pipeline.

Each stage is a separate task, independently logged.
A failure in one source does not stop the other sources from being staged,
but it does fail the run: the process exits 1, the failed batch is in
data/quarantine/, and nothing from it reaches data/validated/ or dbt.

Exit code is the contract with whatever schedules this (Container Apps Jobs
in the cloud, see ADR-007): 0 means every source passed, 1 means look at
data/quarantine/ and observability/health_log.jsonl.

Run locally:
    python orchestration/pipeline_dag.py --source all --mode demo
"""

import argparse
import json
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path
from prefect import flow, task, get_run_logger
from prefect.task_runners import ConcurrentTaskRunner

from ingestion.multi_source_loader import run_ingestion
from orchestration.staging import stage_results, StageSummary
from validation.data_contracts import DataContractEngine
from observability.lineage import LineageTracker
from observability.monitors import PipelineMonitor

logging.basicConfig(level=logging.INFO)

HEALTH_LOG_PATH = Path(__file__).resolve().parent.parent / "observability" / "health_log.jsonl"


# ── Tasks ──────────────────────────────────────────────────────────────────────

@task(name="ingest-sources", retries=2, retry_delay_seconds=30)
def task_ingest(source_ids: list[str] | None = None):
    logger = get_run_logger()
    logger.info(f"Starting ingestion: sources={source_ids or 'all'}")
    results = run_ingestion(source_ids=source_ids)
    failed = [sid for sid, r in results.items() if not r.success]
    if failed:
        logger.warning(f"Sources failed ingestion: {failed}")
    return results


@task(name="validate-contracts")
def task_validate(ingestion_results: dict):
    logger = get_run_logger()
    engine = DataContractEngine()
    contract_results = {}

    for source_id, result in ingestion_results.items():
        if not result.success:
            logger.error(f"[{source_id}] Not validated: ingestion failed ({'; '.join(result.errors)[:200]})")
            continue
        contract_result = engine.validate(source_id, result.data)
        contract_results[source_id] = contract_result
        if not contract_result.passed:
            logger.error(
                f"[{source_id}] Contract FAILED: "
                f"{contract_result.error_count} errors, {contract_result.warning_count} warnings"
            )

    return contract_results


@task(name="stage-validated-and-quarantine")
def task_stage(ingestion_results: dict, contract_results: dict, run_id: str) -> StageSummary:
    logger = get_run_logger()
    summary = stage_results(ingestion_results, contract_results, run_id)
    if summary.validated:
        logger.info(f"Validated, visible to dbt: {summary.validated}")
    if summary.quarantined:
        logger.error(f"Quarantined, withheld from dbt: {summary.quarantined} (see data/quarantine/)")
    if summary.ingestion_failed:
        logger.error(f"Ingestion failed, nothing staged: {summary.ingestion_failed}")
    return summary


@task(name="record-lineage")
def task_record_lineage(ingestion_results: dict, contract_results: dict, run_id: str):
    tracker = LineageTracker()
    for source_id, result in ingestion_results.items():
        tracker.record(
            source_id=source_id,
            run_id=run_id,
            records_in=result.records_fetched,
            contract_passed=contract_results.get(source_id, None) is not None
            and contract_results[source_id].passed,
            schema_version=result.schema_version,
            ingested_at=result.fetched_at,
        )


@task(name="run-monitors")
def task_monitor(ingestion_results: dict, contract_results: dict, run_id: str):
    monitor = PipelineMonitor()
    report = monitor.evaluate(ingestion_results, contract_results, run_id=run_id)
    HEALTH_LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(HEALTH_LOG_PATH, "a", encoding="utf-8") as f:
        f.write(json.dumps(report.to_dict()) + "\n")
    return report


# ── Flow ───────────────────────────────────────────────────────────────────────

@flow(
    name="unified-data-platform-pipeline",
    task_runner=ConcurrentTaskRunner(),
    description="Ingestion, contracts, staging gate, lineage, monitoring",
)
def run_pipeline(
    source_ids: list[str] | None = None,
    mode: str = "production",
):
    logger = get_run_logger()
    run_id = f"run_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    logger.info(f"Pipeline started: run_id={run_id} mode={mode} sources={source_ids or 'all'}")

    ingestion_results = task_ingest(source_ids)
    contract_results = task_validate(ingestion_results)
    summary = task_stage(ingestion_results, contract_results, run_id)
    task_record_lineage(ingestion_results, contract_results, run_id)
    task_monitor(ingestion_results, contract_results, run_id)

    if summary.success:
        logger.info(f"Pipeline complete: run_id={run_id}, all {len(summary.validated)} sources validated")
    else:
        logger.error(
            f"Pipeline FAILED: run_id={run_id}, quarantined={summary.quarantined}, "
            f"ingestion_failed={summary.ingestion_failed}"
        )
    return {
        "run_id": run_id,
        "success": summary.success,
        "exit_code": summary.exit_code,
        "sources_ingested": len(ingestion_results),
        "validated": summary.validated,
        "quarantined": summary.quarantined,
        "ingestion_failed": summary.ingestion_failed,
    }


# ── CLI entry point ────────────────────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run the unified data platform pipeline")
    parser.add_argument("--source", nargs="+", default=None, help="Source IDs to run (default: all)")
    parser.add_argument("--mode", default="production", choices=["production", "demo"])
    args = parser.parse_args()

    result = run_pipeline(
        source_ids=args.source if args.source != ["all"] else None,
        mode=args.mode,
    )
    print(f"\nPipeline result: {json.dumps(result, indent=2)}")
    sys.exit(result["exit_code"])