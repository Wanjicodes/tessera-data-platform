"""
ingestion/snapshots.py

Raw snapshots: the system of record for everything tessera ingests.

A snapshot is the bytes a publisher sent, saved before anything reads them,
together with enough meta data to say exactly how they were obtained. Parsing happens afterwords
and is a pure function of the snapshot, so any old snapshot can be replayed through today's parser.

See ADR-008 (raw snapshots as the system of record).

Status: complete. Covered by tests/test_snapshots.py.
"""

from __future__ import annotations

import hashlib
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


class SnapshotIntegrityError(Exception):
    """Raised when a body on disk no longer matches the hash recorded in its meta."""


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

    BODY_SUFFIX = ".body"
    META_SUFFIX = ".meta.json"

    def __init__(self, root: Path):
        self.root = Path(root)

    # -- paths -----------------------------------------------------------

    def path_for(self, source_id: str, snapshot_id: str) -> Path:
        """Directory plus stem for a snapshot; callers add .body or .meta.json."""
        year, month = snapshot_id[0:4], snapshot_id[4:6]
        if not (year.isdigit() and month.isdigit()):
            raise ValueError(f"snapshot_id does not start with a YYYYMM timestamp: {snapshot_id!r}")
        return self.root / source_id / year / month / snapshot_id

    def _body_path(self, source_id: str, snapshot_id: str) -> Path:
        stem = self.path_for(source_id, snapshot_id)
        return stem.with_name(stem.name + self.BODY_SUFFIX)

    def _meta_path(self, source_id: str, snapshot_id: str) -> Path:
        stem = self.path_for(source_id, snapshot_id)
        return stem.with_name(stem.name + self.META_SUFFIX)

    # -- operations ------------------------------------------------------

    def write(self, snap: RawSnapshot) -> Path:
        """
        Write-once. Returns the body path.
        Raises SnapshotExistsError if either file already exists. Never overwrites.
        """
        body_path = self._body_path(snap.source_id, snap.snapshot_id)
        meta_path = self._meta_path(snap.source_id, snap.snapshot_id)
        if body_path.exists() or meta_path.exists():
            raise SnapshotExistsError(f"{snap.source_id}/{snap.snapshot_id}")

        body_path.parent.mkdir(parents=True, exist_ok=True)
        # 'xb' refuses to open an existing file, so two writers racing for the
        # same id cannot both succeed even if the exists() check above passed.
        with open(body_path, "xb") as f:
            f.write(snap.body)
        with open(meta_path, "x", encoding="utf-8") as f:
            json.dump(snap.meta(), f, indent=2, sort_keys=True)
        return body_path

    def read(self, source_id: str, snapshot_id: str) -> RawSnapshot:
        """Rebuild a RawSnapshot from disk. Verifies the body hash matches the meta."""
        body_path = self._body_path(source_id, snapshot_id)
        meta_path = self._meta_path(source_id, snapshot_id)
        if not meta_path.exists():
            raise FileNotFoundError(f"incomplete or missing snapshot: {source_id}/{snapshot_id}")

        meta = _meta_from_json(meta_path.read_text(encoding="utf-8"))
        body = body_path.read_bytes()
        actual = hashlib.sha256(body).hexdigest()
        if actual != meta["content_sha256"]:
            raise SnapshotIntegrityError(
                f"{source_id}/{snapshot_id}: body sha256 {actual[:12]} does not match "
                f"recorded {meta['content_sha256'][:12]}"
            )
        return RawSnapshot(body=body, **meta)

    def exists(self, source_id: str, snapshot_id: str) -> bool:
        """True only when both body and meta are present."""
        return (
            self._body_path(source_id, snapshot_id).exists()
            and self._meta_path(source_id, snapshot_id).exists()
        )


def _meta_from_json(text: str) -> dict:
    """Helper for read(): parse meta JSON and restore the datetime."""
    d = json.loads(text)
    d["retrieved_at"] = datetime.fromisoformat(d["retrieved_at"])
    d["request"] = SourceRequest(**d["request"])
    return d