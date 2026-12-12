"""Public data contracts for SQLite WAL checkpoint persistence and shard rollback ledger."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from citric_mycel_acc.biomass_step.contracts import BiomassModelState


class OptimisticLockConflict(RuntimeError):
    """Raised when a checkpoint commit supplies a stale optimistic_rev."""

    def __init__(self, expected_rev: int, actual_rev: int) -> None:
        super().__init__(f"Checkpoint optimistic lock conflict: expected_rev={expected_rev}, actual_rev={actual_rev}")
        self.expected_rev = expected_rev
        self.actual_rev = actual_rev


class BatchPayloadConflict(RuntimeError):
    """Raised when a known batch_id is re-submitted with a different payload fingerprint.

    The previously committed batch, its receipts, checkpoints, shards, and observations
    remain untouched. Clients must resubmit under a new batch_id to supplement or amend.
    """

    def __init__(self, batch_id: str, stored_fingerprint: str, incoming_fingerprint: str) -> None:
        super().__init__(
            f"Batch payload conflict for batch_id={batch_id!r}: stored_fingerprint={stored_fingerprint}, "
            f"incoming_fingerprint={incoming_fingerprint}; use a new batch_id to supplement"
        )
        self.batch_id = batch_id
        self.stored_fingerprint = stored_fingerprint
        self.incoming_fingerprint = incoming_fingerprint


@dataclass(frozen=True)
class BatchReceipt:
    """Idempotent deduplication receipt for an ingested fermentation batch."""

    batch_fingerprint: str
    batch_id: str
    formula_version: str
    checkpoint_rev: int
    valid_count: int
    replayed: bool
    created_at: str
    dedup_summary: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_fingerprint": self.batch_fingerprint, "batch_id": self.batch_id,
            "formula_version": self.formula_version, "checkpoint_rev": self.checkpoint_rev,
            "valid_count": self.valid_count, "replayed": self.replayed, "created_at": self.created_at,
            "dedup_summary": dict(self.dedup_summary),
        }


@dataclass(frozen=True)
class CheckpointSnapshot:
    """Persisted batch-invariant model checkpoint with optimistic concurrency revision."""

    checkpoint_id: str
    formula_version: str
    optimistic_rev: int
    batch_id: str
    model_state: BiomassModelState
    active_shard_ids: tuple[str, ...]
    guard_rule_version: str
    created_at: str
    note: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "checkpoint_id": self.checkpoint_id, "formula_version": self.formula_version,
            "optimistic_rev": self.optimistic_rev, "batch_id": self.batch_id,
            "model_state": self.model_state.to_dict(), "active_shard_ids": list(self.active_shard_ids),
            "guard_rule_version": self.guard_rule_version, "created_at": self.created_at, "note": self.note,
        }


@dataclass(frozen=True)
class ShardLedgerEntry:
    """Tracked tower shard record supporting retraction and checkpoint rollback."""

    shard_id: str
    batch_id: str
    formula_version: str
    status: str
    valid_count: int
    total_weight: str
    shard_payload: dict[str, Any]
    retract_reason: str | None
    updated_at: str
    ledger_id: int | None = None
    revision: int = 1

    def to_dict(self) -> dict[str, Any]:
        return {
            "shard_id": self.shard_id, "batch_id": self.batch_id, "formula_version": self.formula_version,
            "status": self.status, "valid_count": self.valid_count, "total_weight": self.total_weight,
            "retract_reason": self.retract_reason, "updated_at": self.updated_at,
            "ledger_id": self.ledger_id, "revision": self.revision,
        }


@dataclass(frozen=True)
class ObservationLedgerEntry:
    """Authoritative deduplicated broth observation keyed by its canonical tank/sequence identity."""

    canonical_key: tuple[str, int, int]
    formula_version: str
    content_digest: str
    effective_weight: float
    status: str
    origin_batch_id: str
    updated_batch_id: str
    sample_payload: dict[str, Any]
    update_count: int
    updated_at: str

    @property
    def tank_id(self) -> str:
        return self.canonical_key[0]

    def to_dict(self) -> dict[str, Any]:
        return {
            "canonical_key": list(self.canonical_key), "formula_version": self.formula_version,
            "content_digest": self.content_digest, "effective_weight": self.effective_weight,
            "status": self.status, "origin_batch_id": self.origin_batch_id,
            "updated_batch_id": self.updated_batch_id, "update_count": self.update_count,
            "updated_at": self.updated_at,
        }
