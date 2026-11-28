"""
base_connector.py

Abstract base class for all data source connectors.

Every source implements the same two-step interface:

    fetch_raw()  -> list[RawSnapshot]   the bytes a publisher sent, untouched
    parse(...)   -> pd.DataFrame        a pure function of those bytes

run() sits between them and enforces the one rule the platform depends on:
bytes are written to the snapshot store before anything reads them. A parse
failure therefore still leaves evidence on disk; a fetch failure leaves nothing.

See ADR-008 (raw snapshots as the system of record).
"""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import pandas as pd

from ingestion.snapshots import RawSnapshot, SnapshotStore

logger = logging.getLogger(__name__)


@dataclass
class IngestionResult:
    """Structured result from any connector run."""
    source_id: str
    records_fetched: int
    schema_version: str
    fetched_at: datetime                 # tz-aware UTC, start of the run
    success: bool
    data: pd.DataFrame
    snapshot_ids: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_log_dict(self) -> dict:
        return {
            "source_id": self.source_id,
            "records_fetched": self.records_fetched,
            "schema_version": self.schema_version,
            "fetched_at": self.fetched_at.isoformat(),
            "success": self.success,
            "snapshot_count": len(self.snapshot_ids),
            "error_count": len(self.errors),
            "warning_count": len(self.warnings),
        }


class BaseConnector(ABC):
    """
    Abstract connector interface.

    Subclasses implement _validate_config, fetch_raw, parse and
    get_schema_version. They never override run().
    """

    def __init__(self, source_id: str, config: dict):
        self.source_id = source_id
        self.config = config
        self._validate_config()

    @abstractmethod
    def _validate_config(self) -> None:
        """Raise ValueError if required config keys are missing."""

    @abstractmethod
    def fetch_raw(self) -> list[RawSnapshot]:
        """
        Retrieve the source and return one RawSnapshot per response.
        Paginated sources return several. A non-200 response is still a
        snapshot: it is evidence of what the publisher sent.
        May raise on transport failure (timeout, DNS, connection refused).
        """

    @abstractmethod
    def parse(self, snapshots: list[RawSnapshot]) -> pd.DataFrame:
        """
        Pure. Same snapshots in, same frame out. No I/O, no clock, no config
        reads, no network. Raise on malformed content; run() handles it.
        """

    @abstractmethod
    def get_schema_version(self) -> str:
        """Schema version string for this source, used by the schema registry."""

    def run(self, store: SnapshotStore) -> IngestionResult:
        """
        Execute one ingestion cycle. Call this, not fetch_raw(), from the pipeline.

        Order is the point:
          1. fetch_raw
          2. write every snapshot to the store        (before any parsing)
          3. check every snapshot has status 200
          4. parse
        """
        started_at = datetime.now(timezone.utc)
        errors: list[str] = []
        warnings: list[str] = []
        snapshot_ids: list[str] = []

        def failed(reason: str) -> IngestionResult:
            errors.append(reason)
            logger.error("[%s] %s", self.source_id, reason)
            return IngestionResult(
                source_id=self.source_id,
                records_fetched=0,
                schema_version=self._safe_schema_version(),
                fetched_at=started_at,
                success=False,
                data=pd.DataFrame(),
                snapshot_ids=snapshot_ids,
                errors=errors,
                warnings=warnings,
            )

        logger.info("[%s] Starting ingestion", self.source_id)

        # 1. fetch
        try:
            snapshots = self.fetch_raw()
        except Exception as e:  # noqa: BLE001 - transport errors are the expected kind
            return failed(f"fetch failed: {type(e).__name__}: {e}")

        if not snapshots:
            return failed("fetch returned no snapshots")

        # 2. persist, before anything reads the bytes
        for snap in snapshots:
            try:
                store.write(snap)
            except Exception as e:  # noqa: BLE001
                return failed(f"snapshot write failed for {snap.snapshot_id}: {type(e).__name__}: {e}")
            snapshot_ids.append(snap.snapshot_id)

        # 3. the publisher must have answered 200 for every page
        bad = [s for s in snapshots if s.status_code != 200]
        if bad:
            return failed(
                "publisher returned non-200: "
                + ", ".join(f"{s.snapshot_id}={s.status_code}" for s in bad)
            )

        # 4. parse
        try:
            df = self.parse(snapshots)
        except Exception as e:  # noqa: BLE001
            return failed(f"parse failed: {type(e).__name__}: {e}")

        if df.empty:
            warnings.append("Source returned zero records")

        result = IngestionResult(
            source_id=self.source_id,
            records_fetched=len(df),
            schema_version=self._safe_schema_version(),
            fetched_at=started_at,
            success=True,
            data=df,
            snapshot_ids=snapshot_ids,
            warnings=warnings,
        )
        logger.info("[%s] Ingestion complete: %s", self.source_id, result.to_log_dict())
        return result

    def _safe_schema_version(self) -> str:
        try:
            return self.get_schema_version()
        except Exception:  # noqa: BLE001
            return "unknown"