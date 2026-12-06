"""
ingestion/connectors/csv_connector.py

CSV file connector: implements BaseConnector for flat file sources.

This is the demo connector used with the aviation dataset until that demo is
retired. It follows the same two-step shape as the API connectors: the file's
bytes are captured as a snapshot first, then parsed from that snapshot, so a
CSV source is replayable in exactly the same way as an API source.
"""

from __future__ import annotations

import hashlib
import io
import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from ingestion.base_connector import BaseConnector
from ingestion.snapshots import RawSnapshot, SourceRequest, make_snapshot_id


class CsvConnector(BaseConnector):
    """
    Reads a CSV file from a local path.
    Detects schema changes by hashing column names + dtypes.
    """

    def _validate_config(self) -> None:
        if "file_path" not in self.config:
            raise ValueError(f"[{self.source_id}] CsvConnector requires 'file_path' in config")
        if not Path(self.config["file_path"]).exists():
            raise FileNotFoundError(
                f"[{self.source_id}] Source file not found: {self.config['file_path']}\n"
                f"Run: python data/generate_demo_data.py to create demo datasets."
            )

    def fetch_raw(self) -> list[RawSnapshot]:
        """Read the file's bytes. One file, one snapshot. The URL is honest: file://."""
        path = Path(self.config["file_path"]).resolve()
        body = path.read_bytes()
        retrieved_at = datetime.now(timezone.utc)
        digest = hashlib.sha256(body).hexdigest()
        return [RawSnapshot(
            source_id=self.source_id,
            snapshot_id=make_snapshot_id(retrieved_at, digest),
            request=SourceRequest(url=path.as_uri()),
            status_code=200,
            content_type="text/csv",
            response_headers={},
            retrieved_at=retrieved_at,
            content_sha256=digest,
            body=body,
        )]

    def parse(self, snapshots: list[RawSnapshot]) -> pd.DataFrame:
        """Pure: parses the snapshot's bytes, never re-reads the path."""
        return pd.read_csv(io.BytesIO(snapshots[0].body))

    def get_schema_version(self) -> str:
        """
        Generates a schema fingerprint from column names and dtypes.
        If the source file's structure changes, this version changes,
        triggering a schema registry alert without manual monitoring.
        """
        try:
            df = pd.read_csv(self.config["file_path"], nrows=0)
            schema_dict = {col: str(dtype) for col, dtype in df.dtypes.items()}
            schema_str = json.dumps(schema_dict, sort_keys=True)
            fingerprint = hashlib.sha256(schema_str.encode()).hexdigest()[:12]
            return f"csv-{fingerprint}"
        except Exception:
            return self.config.get("schema_version", "unknown")