"""
ingestion/snapshots.py

Raw snapshots: the system of record for everything tessera ingests.

A snapshot is the bytes a publisher sent, saved before anything reads them,
together with enough meta data to say exactly how they were obtained. Parsing happends afterwords
and is a pure function of the snapshot, so any old snapshot can be replayed through today's parser.

See ADR-008 (raw snaphots as the system of record).

Status: dataclasses and exceptions are complete. SnapshotStore methods are stubs;
implement them to make tests/test_snapshots.py pass.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path



@dataclass(frozen=True)
class SourceRequest:
    """ How the bytes were asked for. Enough to repeat the request by hand."""
    url: str
    params: dict[str, str] = field(default_factory=dict)
    headers: dict[str, str] = field(default_factory=dict)       # never auth values; name the env var
    method: str = "GET"


@dataclass(frozen=True)
class RawSnapshot:
    """One HTTP response (or one file read), exactly as received."""
    source_id: str
    snapshot_id: str
    request: SourceRequest
    status_code: int
    content_type: str
    response_headers: dict[str, str]
    retrieved_at: datetime          # tz-aware UTC
    content_sha256: str             # full hex digest of body
    body: bytes

    def __post_init__(self) -> None:
        if self.retrieved_at.tzinfo is None or self.retrieved_at.utcoffset() != timezone.utc.utcoffset(None):
            raise ValueError("retrieved_at must be timezone-aware UTC")
        if len(self.content_sha256) != 64:
            raise ValueError("content_sha256 must be the full 64-character hex digest")

    def meta(self) -> dict:
        """Everything except the body, JSON-serialisable."""
        d = asdict(self)
        d.pop("body")
        d["retrieved_at"] = self.retrieved_at.isoformat()
        return d


def make_snapshot_id(retrieved_at: datetime, content_sha256: str) -> str:
    """Deterministic id: time of retrieval plus a prefix of the content hash."""
    return f"{retrieved_at:%Y%m%dT%H%M%SZ}-{content_sha256[:12]}"


class SnapshotExistsError(Exception): 
    """Raised on any attempt to write over an existing snapshot."""
   

class SnapshotStore:
    """
    Write-once store for raw snapshots.

    Layout under root:
        {source_id}/{YYYY}/{MM}/{snapshot_id}.body        the bytes, untouched
        {source_id}/{YYYY}/{MM}/{snapshot_id}.meta.json   RawSnapshot.meta()

    The body is written first, the meta file second. A snapshot without a meta
    file is incomplete and must be ignored by readers.

    Local filesystem for now. An ADLS implementation with the same three
    methods arrives in week A3; keep every path decision inside this class.
    """

    def __init__(self, root: Path):
        self.root = Path(root)

    def path_for(self, source_id: str, snapshot_id: str) -> Path:
        """Directory plus stem for a snapshot; callers add .body or .meta.json."""
        raise NotImplementedError  # TODO(tali): derive YYYY/MM from the snapshot_id prefix

    def write(self, snap: RawSnapshot) -> Path:
        """
        Write-once. Returns the body path.
        Raises SnapshotExistsError if either file already exists. Never overwrites.
        """
        raise NotImplementedError  # TODO(tali)

    def read(self, source_id: str, snapshot_id: str) -> RawSnapshot:
        """Rebuild a RawSnapshot from disk. Verifies the body hash matches the meta."""
        raise NotImplementedError  # TODO(tali)

    def exists(self, source_id: str, snapshot_id: str) -> bool:
        """True only when both body and meta are present."""
        raise NotImplementedError  # TODO(tali)


def _meta_from_json(text: str) -> dict:
    """Helper for read(): parse meta JSON and restore the datetime."""
    d = json.loads(text)
    d["retrieved_at"] = datetime.fromisoformat(d["retrieved_at"])
    d["request"] = SourceRequest(**d["request"])
    return d