"""SQLite WAL checkpoint store with batch-id idempotency, an observation de-duplication ledger,
optimistic locks, append-only shard versioning, and shard rollbacks."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import threading
from typing import Any, Mapping, Sequence

from citric_mycel_acc.aerator_agg.contracts import TowerMomentShard
from citric_mycel_acc.biomass_step.contracts import BiomassModelState
from citric_mycel_acc.ferment_store.contracts import (
    BatchPayloadConflict,
    BatchReceipt,
    CheckpointSnapshot,
    ObservationLedgerEntry,
    OptimisticLockConflict,
    ShardLedgerEntry,
)
from citric_mycel_acc.spores_guard.contracts import GuardSummary


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _canonical_key_encode(key: tuple[str, int, int]) -> str:
    return json.dumps([key[0], int(key[1]), int(key[2])], separators=(",", ":"))


def _canonical_key_decode(raw: str) -> tuple[str, int, int]:
    parts = json.loads(raw)
    return str(parts[0]), int(parts[1]), int(parts[2])


SCHEMA_SQL = (
    "CREATE TABLE IF NOT EXISTS formula_versions ("
    "formula_version TEXT PRIMARY KEY, description TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL);"
    "CREATE TABLE IF NOT EXISTS checkpoint_snapshots ("
    "optimistic_rev INTEGER PRIMARY KEY, checkpoint_id TEXT NOT NULL UNIQUE, formula_version TEXT NOT NULL, "
    "batch_id TEXT NOT NULL, model_state_json TEXT NOT NULL, active_shards_json TEXT NOT NULL, "
    "guard_rule_version TEXT NOT NULL, note TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL, "
    "FOREIGN KEY (formula_version) REFERENCES formula_versions(formula_version));"
    # Idempotency key is batch_id; content_fingerprint detects same-id/different-payload replays.
    "CREATE TABLE IF NOT EXISTS batch_receipts ("
    "batch_id TEXT PRIMARY KEY, content_fingerprint TEXT NOT NULL, formula_version TEXT NOT NULL, "
    "checkpoint_rev INTEGER NOT NULL, valid_count INTEGER NOT NULL, dedup_summary_json TEXT NOT NULL DEFAULT '{}', "
    "created_at TEXT NOT NULL, "
    "FOREIGN KEY (formula_version) REFERENCES formula_versions(formula_version), "
    "FOREIGN KEY (checkpoint_rev) REFERENCES checkpoint_snapshots(optimistic_rev));"
    # One authoritative row per (formula_version, canonical observation key).
    "CREATE TABLE IF NOT EXISTS observation_ledger ("
    "formula_version TEXT NOT NULL, canonical_key_json TEXT NOT NULL, content_digest TEXT NOT NULL, "
    "effective_weight REAL NOT NULL, status TEXT NOT NULL, origin_batch_id TEXT NOT NULL, "
    "updated_batch_id TEXT NOT NULL, update_count INTEGER NOT NULL, sample_payload_json TEXT NOT NULL, "
    "updated_at TEXT NOT NULL, PRIMARY KEY (formula_version, canonical_key_json));"
    # Append-only shard history: stable shard_id per tower, revisions supersede without destroying history.
    "CREATE TABLE IF NOT EXISTS shard_ledger ("
    "ledger_id INTEGER PRIMARY KEY AUTOINCREMENT, shard_id TEXT NOT NULL, revision INTEGER NOT NULL, "
    "batch_id TEXT NOT NULL, formula_version TEXT NOT NULL, status TEXT NOT NULL, valid_count INTEGER NOT NULL, "
    "total_weight TEXT NOT NULL, shard_payload_json TEXT NOT NULL, retract_reason TEXT, updated_at TEXT NOT NULL, "
    "UNIQUE (shard_id, revision), "
    "FOREIGN KEY (formula_version) REFERENCES formula_versions(formula_version));"
    "CREATE INDEX IF NOT EXISTS idx_shard_lookup ON shard_ledger (shard_id, revision DESC);"
    "CREATE INDEX IF NOT EXISTS idx_observation_status ON observation_ledger (formula_version, status);"
)


@dataclass(frozen=True)
class LedgerCommitResult:
    """Outcome of an observation-ledger-aligned batch commit."""

    receipt: BatchReceipt
    checkpoint: CheckpointSnapshot
    inserted_observations: int
    corrected_observations: int
    duplicate_observations: int
    rebuilt_shard_ids: tuple[str, ...]
    touched: bool


class FermentStoreService:
    """Thread-safe SQLite WAL persistence engine for checkpoints and shard rollbacks."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self._db_path = str(db_path)
        if self._db_path != ":memory:":
            Path(self._db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self._db_path, check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA foreign_keys = ON;")
        self._conn.execute("PRAGMA busy_timeout = 5000;")
        if self._db_path != ":memory:":
            self._conn.execute("PRAGMA journal_mode = WAL;")
            self._conn.execute("PRAGMA synchronous = NORMAL;")
        with self._lock:
            self._conn.executescript(SCHEMA_SQL)

    def _safe_rollback(self) -> None:
        if self._conn.in_transaction:
            self._conn.execute("ROLLBACK;")

    def journal_mode(self) -> str:
        with self._lock:
            row = self._conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]) if row else ""

    def register_formula_version(self, formula_version: str, description: str = "") -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO formula_versions (formula_version, description, created_at) VALUES (?, ?, ?)",
                (formula_version, description, _utc_now()),
            )

    # ------------------------------------------------------------------ row mappers
    def _row_to_checkpoint(self, row: sqlite3.Row) -> CheckpointSnapshot:
        return CheckpointSnapshot(
            str(row["checkpoint_id"]), str(row["formula_version"]), int(row["optimistic_rev"]),
            str(row["batch_id"]), BiomassModelState.from_dict(json.loads(row["model_state_json"])),
            tuple(json.loads(row["active_shards_json"])), str(row["guard_rule_version"]),
            str(row["created_at"]), str(row["note"]),
        )

    def _row_to_shard(self, row: sqlite3.Row) -> ShardLedgerEntry:
        return ShardLedgerEntry(
            str(row["shard_id"]), str(row["batch_id"]), str(row["formula_version"]),
            str(row["status"]), int(row["valid_count"]), str(row["total_weight"]),
            json.loads(row["shard_payload_json"]), row["retract_reason"], str(row["updated_at"]),
            ledger_id=int(row["ledger_id"]), revision=int(row["revision"]),
        )

    def _row_to_observation(self, row: sqlite3.Row) -> ObservationLedgerEntry:
        return ObservationLedgerEntry(
            _canonical_key_decode(str(row["canonical_key_json"])), str(row["formula_version"]),
            str(row["content_digest"]), float(row["effective_weight"]), str(row["status"]),
            str(row["origin_batch_id"]), str(row["updated_batch_id"]),
            json.loads(row["sample_payload_json"]), int(row["update_count"]), str(row["updated_at"]),
        )

    def _active_shard_ids_tx(self, formula_version: str) -> tuple[str, ...]:
        rows = self._conn.execute(
            "SELECT s.shard_id FROM shard_ledger s JOIN ("
            "SELECT shard_id, MAX(revision) AS max_rev FROM shard_ledger GROUP BY shard_id"
            ") m ON s.shard_id = m.shard_id AND s.revision = m.max_rev "
            "WHERE s.status = 'ACTIVE' AND s.formula_version = ? ORDER BY s.shard_id ASC",
            (formula_version,),
        ).fetchall()
        return tuple(str(r["shard_id"]) for r in rows)

    def _insert_checkpoint_tx(
        self,
        new_rev: int,
        ckpt_id: str,
        batch_id: str,
        model_state: BiomassModelState,
        guard_rule_version: str,
        note: str,
        now: str,
    ) -> CheckpointSnapshot:
        active_ids = self._active_shard_ids_tx(model_state.formula_version)
        self._conn.execute(
            "INSERT INTO checkpoint_snapshots (optimistic_rev, checkpoint_id, formula_version, batch_id, "
            "model_state_json, active_shards_json, guard_rule_version, note, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (new_rev, ckpt_id, model_state.formula_version, batch_id, json.dumps(model_state.to_dict(), sort_keys=True),
             json.dumps(list(active_ids)), guard_rule_version, note, now),
        )
        return CheckpointSnapshot(ckpt_id, model_state.formula_version, new_rev, batch_id, model_state, active_ids, guard_rule_version, now, note)

    # ------------------------------------------------------------------ revisions / lookups
    def current_rev(self) -> int:
        with self._lock:
            row = self._conn.execute("SELECT COALESCE(MAX(optimistic_rev), 0) AS rev FROM checkpoint_snapshots").fetchone()
            return int(row["rev"]) if row else 0

    def find_receipt(self, batch_id: str) -> BatchReceipt | None:
        """Look up the idempotency receipt for a batch_id (the idempotency key)."""
        with self._lock:
            row = self._conn.execute("SELECT * FROM batch_receipts WHERE batch_id = ?", (batch_id,)).fetchone()
            return None if row is None else self._row_to_receipt(row)

    def _row_to_receipt(self, row: sqlite3.Row) -> BatchReceipt:
        return BatchReceipt(
            str(row["content_fingerprint"]), str(row["batch_id"]), str(row["formula_version"]),
            int(row["checkpoint_rev"]), int(row["valid_count"]), True, str(row["created_at"]),
            json.loads(row["dedup_summary_json"]),
        )

    def get_checkpoint_by_rev(self, optimistic_rev: int) -> CheckpointSnapshot | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM checkpoint_snapshots WHERE optimistic_rev = ?", (optimistic_rev,)).fetchone()
            return None if row is None else self._row_to_checkpoint(row)

    def latest_checkpoint(self, formula_version: str | None = None) -> CheckpointSnapshot | None:
        with self._lock:
            sql = "SELECT * FROM checkpoint_snapshots "
            params: tuple[object, ...] = ()
            if formula_version is not None:
                sql += "WHERE formula_version = ? "
                params = (formula_version,)
            row = self._conn.execute(sql + "ORDER BY optimistic_rev DESC LIMIT 1", params).fetchone()
            return None if row is None else self._row_to_checkpoint(row)

    def list_checkpoints(self, limit: int = 20) -> list[CheckpointSnapshot]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM checkpoint_snapshots ORDER BY optimistic_rev DESC LIMIT ?", (int(limit),)).fetchall()
            return [self._row_to_checkpoint(r) for r in rows]

    def list_active_shards(self, formula_version: str | None = None) -> list[ShardLedgerEntry]:
        """Return the latest ACTIVE revision of each shard (one row per stable shard_id)."""
        with self._lock:
            sql = (
                "SELECT s.* FROM shard_ledger s JOIN ("
                "SELECT shard_id, MAX(revision) AS max_rev FROM shard_ledger GROUP BY shard_id"
                ") m ON s.shard_id = m.shard_id AND s.revision = m.max_rev "
                "WHERE s.status = 'ACTIVE' "
            )
            params: tuple[object, ...] = ()
            if formula_version is not None:
                sql += "AND s.formula_version = ? "
                params = (formula_version,)
            rows = self._conn.execute(sql + "ORDER BY s.shard_id ASC", params).fetchall()
            return [self._row_to_shard(r) for r in rows]

    def list_shard_history(self, shard_id: str) -> list[ShardLedgerEntry]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM shard_ledger WHERE shard_id = ? ORDER BY revision ASC", (shard_id,)
            ).fetchall()
            return [self._row_to_shard(r) for r in rows]

    def get_shard(self, shard_id: str) -> ShardLedgerEntry | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM shard_ledger WHERE shard_id = ? ORDER BY revision DESC LIMIT 1", (shard_id,)
            ).fetchone()
            return None if row is None else self._row_to_shard(row)

    # ------------------------------------------------------------------ observation ledger
    def list_active_observations(self, formula_version: str | None = None) -> list[ObservationLedgerEntry]:
        with self._lock:
            sql = "SELECT * FROM observation_ledger WHERE status = 'ACTIVE' "
            params: tuple[object, ...] = ()
            if formula_version is not None:
                sql += "AND formula_version = ? "
                params = (formula_version,)
            rows = self._conn.execute(sql + "ORDER BY canonical_key_json ASC", params).fetchall()
            return [self._row_to_observation(r) for r in rows]

    def get_observation(
        self, formula_version: str, canonical_key: tuple[str, int, int]
    ) -> ObservationLedgerEntry | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM observation_ledger WHERE formula_version = ? AND canonical_key_json = ?",
                (formula_version, _canonical_key_encode(canonical_key)),
            ).fetchone()
            return None if row is None else self._row_to_observation(row)

    @staticmethod
    def stable_tower_shard_id(formula_version: str, tank_id: str) -> str:
        return f"tower:{formula_version}:{tank_id}"

    def _upsert_shard_revision_tx(
        self, shard: TowerMomentShard, batch_id: str, now: str
    ) -> tuple[str, int]:
        rev_row = self._conn.execute(
            "SELECT COALESCE(MAX(revision), 0) AS rev FROM shard_ledger WHERE shard_id = ?", (shard.shard_id,)
        ).fetchone()
        next_revision = (int(rev_row["rev"]) if rev_row else 0) + 1
        self._conn.execute(
            "INSERT INTO shard_ledger (shard_id, revision, batch_id, formula_version, status, valid_count, "
            "total_weight, shard_payload_json, retract_reason, updated_at) "
            "VALUES (?, ?, ?, ?, 'ACTIVE', ?, ?, ?, NULL, ?)",
            (shard.shard_id, next_revision, batch_id, shard.formula_version, shard.valid_count,
             shard.total_weight, json.dumps(shard.to_dict(), sort_keys=True), now),
        )
        return shard.shard_id, next_revision

    # ------------------------------------------------------------------ ledger-aligned commit
    def commit_ledger_batch(
        self,
        batch_id: str,
        content_fingerprint: str,
        formula_version: str,
        observations: Sequence[Mapping[str, Any]],
        rebuilt_shards: Sequence[TowerMomentShard],
        model_state: BiomassModelState,
        guard_summary: GuardSummary,
        expected_rev: int | None = None,
        note: str = "",
    ) -> LedgerCommitResult:
        """Atomically adjudicate a batch against the idempotency and observation ledgers.

        ``observations`` are dicts carrying canonical_key, content_digest, effective_weight,
        and the raw sample payload. Adjudication per canonical key:
          * unseen key                  -> INSERT (counted once)
          * same key, same digest       -> duplicate, no state change
          * same key, different digest  -> deterministic correction (largest digest wins)
        Batch-level:
          * unseen batch_id                          -> commit
          * known batch_id, same fingerprint         -> idempotent replay, zero side effects
          * known batch_id, different fingerprint    -> BatchPayloadConflict, nothing mutated
        """
        now = _utc_now()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                receipt_row = self._conn.execute(
                    "SELECT * FROM batch_receipts WHERE batch_id = ?", (batch_id,)
                ).fetchone()
                if receipt_row is not None:
                    stored_fp = str(receipt_row["content_fingerprint"])
                    if stored_fp != content_fingerprint:
                        self._conn.execute("ROLLBACK;")
                        raise BatchPayloadConflict(batch_id, stored_fp, content_fingerprint)
                    ckpt = self._conn.execute(
                        "SELECT * FROM checkpoint_snapshots WHERE optimistic_rev = ?",
                        (int(receipt_row["checkpoint_rev"]),),
                    ).fetchone()
                    self._conn.execute("COMMIT;")
                    dedup = json.loads(receipt_row["dedup_summary_json"])
                    return LedgerCommitResult(
                        receipt=self._row_to_receipt(receipt_row),
                        checkpoint=self._row_to_checkpoint(ckpt),
                        inserted_observations=int(dedup.get("inserted_observations", 0)),
                        corrected_observations=int(dedup.get("corrected_observations", 0)),
                        duplicate_observations=int(dedup.get("duplicate_observations", 0)),
                        rebuilt_shard_ids=tuple(dedup.get("rebuilt_shard_ids", ())),
                        touched=False,
                    )

                actual_rev = self.current_rev_locked()
                if expected_rev is not None and expected_rev != actual_rev:
                    raise OptimisticLockConflict(expected_rev=expected_rev, actual_rev=actual_rev)

                self._conn.execute(
                    "INSERT OR IGNORE INTO formula_versions (formula_version, description, created_at) VALUES (?, ?, ?)",
                    (formula_version, f"auto-registered via {batch_id}", now),
                )

                inserted = corrected = duplicate = 0
                # Deterministic, order-independent last-writer-wins on content digest.
                ordered = sorted(observations, key=lambda item: (tuple(item["canonical_key"]), str(item["content_digest"])))
                for item in ordered:
                    key_json = _canonical_key_encode(tuple(item["canonical_key"]))
                    digest = str(item["content_digest"])
                    existing = self._conn.execute(
                        "SELECT * FROM observation_ledger WHERE formula_version = ? AND canonical_key_json = ?",
                        (formula_version, key_json),
                    ).fetchone()
                    payload_json = json.dumps(item["sample_payload"], sort_keys=True)
                    weight = float(item["effective_weight"])
                    if existing is None:
                        self._conn.execute(
                            "INSERT INTO observation_ledger (formula_version, canonical_key_json, content_digest, "
                            "effective_weight, status, origin_batch_id, updated_batch_id, update_count, "
                            "sample_payload_json, updated_at) VALUES (?, ?, ?, ?, 'ACTIVE', ?, ?, 1, ?, ?)",
                            (formula_version, key_json, digest, weight, batch_id, batch_id, payload_json, now),
                        )
                        inserted += 1
                        continue
                    if str(existing["content_digest"]) == digest:
                        duplicate += 1
                        continue
                    # Correction: the larger content digest wins regardless of arrival order.
                    if digest > str(existing["content_digest"]):
                        self._conn.execute(
                            "UPDATE observation_ledger SET content_digest = ?, effective_weight = ?, "
                            "updated_batch_id = ?, update_count = update_count + 1, sample_payload_json = ?, "
                            "updated_at = ?, status = 'ACTIVE' "
                            "WHERE formula_version = ? AND canonical_key_json = ?",
                            (digest, weight, batch_id, payload_json, now, formula_version, key_json),
                        )
                        corrected += 1
                    else:
                        duplicate += 1

                rebuilt_ids: list[str] = []
                for shard in rebuilt_shards:
                    if not shard.is_empty():
                        sid, _ = self._upsert_shard_revision_tx(shard, batch_id, now)
                        rebuilt_ids.append(sid)

                new_rev = actual_rev + 1
                snapshot = self._insert_checkpoint_tx(
                    new_rev, f"ckpt-{formula_version}-r{new_rev:04d}", batch_id,
                    model_state, guard_summary.rule_version, note, now,
                )
                valid_total = sum(s.valid_count for s in rebuilt_shards if not s.is_empty())
                dedup_summary = {
                    "inserted_observations": inserted,
                    "corrected_observations": corrected,
                    "duplicate_observations": duplicate,
                    "rebuilt_shard_ids": rebuilt_ids,
                }
                self._conn.execute(
                    "INSERT INTO batch_receipts (batch_id, content_fingerprint, formula_version, checkpoint_rev, "
                    "valid_count, dedup_summary_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (batch_id, content_fingerprint, formula_version, new_rev, valid_total,
                     json.dumps(dedup_summary, sort_keys=True), now),
                )
                self._conn.execute("COMMIT;")
            except Exception:
                self._safe_rollback()
                raise

            receipt = BatchReceipt(
                content_fingerprint, batch_id, formula_version, new_rev, valid_total, False, now, dedup_summary
            )
            return LedgerCommitResult(
                receipt=receipt, checkpoint=snapshot, inserted_observations=inserted,
                corrected_observations=corrected, duplicate_observations=duplicate,
                rebuilt_shard_ids=tuple(rebuilt_ids), touched=True,
            )

    def current_rev_locked(self) -> int:
        row = self._conn.execute("SELECT COALESCE(MAX(optimistic_rev), 0) AS rev FROM checkpoint_snapshots").fetchone()
        return int(row["rev"]) if row else 0

    # ------------------------------------------------------------------ legacy checkpoint API
    def commit_batch_checkpoint(
        self,
        batch_id: str,
        batch_fingerprint: str,
        model_state: BiomassModelState,
        shards: Sequence[TowerMomentShard],
        guard_summary: GuardSummary,
        expected_rev: int | None = None,
        note: str = "",
    ) -> tuple[BatchReceipt, CheckpointSnapshot]:
        """Legacy shard-based checkpoint commit, retained for direct store consumers.

        Idempotency is keyed by batch_id: an exact retry (same fingerprint) replays the
        stored receipt without any side effect; a different fingerprint for a known
        batch_id is rejected with BatchPayloadConflict and mutates nothing.
        """
        now = _utc_now()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                existing = self._conn.execute(
                    "SELECT * FROM batch_receipts WHERE batch_id = ?", (batch_id,)
                ).fetchone()
                if existing is not None:
                    stored_fp = str(existing["content_fingerprint"])
                    if stored_fp != batch_fingerprint:
                        self._conn.execute("ROLLBACK;")
                        raise BatchPayloadConflict(batch_id, stored_fp, batch_fingerprint)
                    ckpt_row = self._conn.execute(
                        "SELECT * FROM checkpoint_snapshots WHERE optimistic_rev = ?",
                        (int(existing["checkpoint_rev"]),),
                    ).fetchone()
                    self._conn.execute("COMMIT;")
                    return self._row_to_receipt(existing), self._row_to_checkpoint(ckpt_row)

                actual_rev = self.current_rev_locked()
                if expected_rev is not None and expected_rev != actual_rev:
                    raise OptimisticLockConflict(expected_rev=expected_rev, actual_rev=actual_rev)

                self._conn.execute(
                    "INSERT OR IGNORE INTO formula_versions (formula_version, description, created_at) VALUES (?, ?, ?)",
                    (model_state.formula_version, f"auto-registered via {batch_id}", now),
                )
                for shard in shards:
                    if not shard.is_empty():
                        self._upsert_shard_revision_tx(shard, batch_id, now)

                new_rev = actual_rev + 1
                snapshot = self._insert_checkpoint_tx(
                    new_rev, f"ckpt-{model_state.formula_version}-r{new_rev:04d}", batch_id,
                    model_state, guard_summary.rule_version, note, now,
                )
                valid_total = sum(s.valid_count for s in shards if not s.is_empty())
                dedup_summary = {
                    "inserted_observations": valid_total,
                    "corrected_observations": 0,
                    "duplicate_observations": 0,
                    "rebuilt_shard_ids": [s.shard_id for s in shards if not s.is_empty()],
                }
                self._conn.execute(
                    "INSERT INTO batch_receipts (batch_id, content_fingerprint, formula_version, checkpoint_rev, "
                    "valid_count, dedup_summary_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (batch_id, batch_fingerprint, model_state.formula_version, new_rev, valid_total,
                     json.dumps(dedup_summary, sort_keys=True), now),
                )
                self._conn.execute("COMMIT;")
            except Exception:
                self._safe_rollback()
                raise
        return (
            BatchReceipt(batch_fingerprint, batch_id, model_state.formula_version, new_rev, valid_total, False, now, dedup_summary),
            snapshot,
        )

    # ------------------------------------------------------------------ retraction
    def retract_shard(
        self,
        shard_id: str,
        reason: str,
        rebuilt_state: BiomassModelState | None = None,
        guard_rule_version: str = "guard-v1",
        retracted_observation_keys: Sequence[tuple[str, int, int]] | None = None,
    ) -> tuple[ShardLedgerEntry, CheckpointSnapshot | None]:
        now = _utc_now()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                latest = self._conn.execute(
                    "SELECT * FROM shard_ledger WHERE shard_id = ? ORDER BY revision DESC LIMIT 1", (shard_id,)
                ).fetchone()
                if latest is None:
                    raise KeyError(f"Shard not found in ledger: {shard_id}")
                formula_version = str(latest["formula_version"])
                new_revision = int(latest["revision"]) + 1
                # Retraction is a new append-only revision; prior rows stay intact for audit.
                self._conn.execute(
                    "INSERT INTO shard_ledger (shard_id, revision, batch_id, formula_version, status, valid_count, "
                    "total_weight, shard_payload_json, retract_reason, updated_at) "
                    "VALUES (?, ?, ?, ?, 'RETRACTED', 0, '0', ?, ?, ?)",
                    (shard_id, new_revision, f"rollback:{shard_id}", formula_version,
                     latest["shard_payload_json"], reason, now),
                )
                if retracted_observation_keys:
                    for key in retracted_observation_keys:
                        self._conn.execute(
                            "UPDATE observation_ledger SET status = 'RETRACTED', updated_at = ? "
                            "WHERE formula_version = ? AND canonical_key_json = ?",
                            (now, formula_version, _canonical_key_encode(tuple(key))),
                        )
                updated_entry = self._row_to_shard(
                    self._conn.execute(
                        "SELECT * FROM shard_ledger WHERE shard_id = ? ORDER BY revision DESC LIMIT 1", (shard_id,)
                    ).fetchone()
                )
                rollback_snapshot: CheckpointSnapshot | None = None
                if rebuilt_state is not None:
                    rev_row = self._conn.execute("SELECT COALESCE(MAX(optimistic_rev), 0) AS rev FROM checkpoint_snapshots").fetchone()
                    new_rev = (int(rev_row["rev"]) if rev_row else 0) + 1
                    rollback_snapshot = self._insert_checkpoint_tx(
                        new_rev, f"ckpt-{rebuilt_state.formula_version}-r{new_rev:04d}-rb", f"rollback:{shard_id}",
                        rebuilt_state, guard_rule_version, f"retracted {shard_id}: {reason}", now,
                    )
                self._conn.execute("COMMIT;")
                return updated_entry, rollback_snapshot
            except Exception:
                self._safe_rollback()
                raise

    def close(self) -> None:
        with self._lock:
            self._conn.close()
