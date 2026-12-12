"""Top-level orchestration pipeline wiring all seven citric acid fermentation subpackages."""

from __future__ import annotations

import json
from pathlib import Path
import threading
from typing import Any, Mapping, Sequence

from citric_mycel_acc.aerator_agg import AeratorAggService, TowerMomentShard
from citric_mycel_acc.biomass_step import BiomassModelState, BiomassStepService, OptimizerConfig
from citric_mycel_acc.broth_capture import (
    BrothCaptureService,
    BrothSample,
    CanonicalObservation,
    GrowthWindow,
    MaskedBrothSlot,
    observation_content_digest,
)
from citric_mycel_acc.ferment_store import (
    BatchPayloadConflict,
    FermentStoreService,
    LedgerCommitResult,
    ObservationLedgerEntry,
    OptimisticLockConflict,
)
from citric_mycel_acc.spores_guard import GuardPolicy, SporesGuardService
from citric_mycel_acc.sugar_rescale import ScalerRecipe, SugarRescaleService
from citric_mycel_acc.yield_reconcile import YieldReconcileService


def _default_config_dir() -> Path:
    return Path(__file__).resolve().parents[2] / "config"


def generate_synthetic_broth(
    num_samples: int = 48,
    seed: int = 202611,
    formula_version: str = "citric-f2026.1",
    base_ts: int = 10_000,
    include_anomalies: bool = False,
) -> list[dict[str, Any]]:
    """Generate deterministic citric acid fed-batch fermentation telemetry records."""
    import random

    rng = random.Random(seed)
    tanks = ("TANK-A01", "TANK-A02", "TANK-B01", "TANK-B02")
    records: list[dict[str, Any]] = []
    for idx in range(num_samples):
        sugar = rng.uniform(55.0, 175.0)
        aeration = rng.uniform(0.55, 1.45)
        agitation = rng.uniform(1.2, 4.2)
        o2 = rng.uniform(22.0, 62.0)
        ph = rng.uniform(2.4, 4.1)
        biomass = max(4.0, min(68.0, 6.5 + 0.085 * sugar + 4.2 * aeration + 1.65 * agitation + 0.12 * o2 - 1.15 * ph + rng.uniform(-0.35, 0.35)))
        records.append({
            "tank_id": tanks[idx % len(tanks)], "harvest_ts": base_ts + idx * 900, "sample_seq": idx + 1,
            "formula_version": formula_version, "residual_sugar_g_l": round(sugar, 4),
            "aeration_vvm": round(aeration, 4), "agitation_kw_m3": round(agitation, 4),
            "dissolved_o2_pct": round(o2, 4), "broth_ph": round(ph, 4),
            "dry_biomass_g_l": round(biomass, 4), "sample_weight": round(rng.uniform(0.8, 1.4), 4), "is_padding": False,
        })

    if include_anomalies and num_samples >= 8:
        records.extend([
            {"tank_id": "TANK-A01", "harvest_ts": base_ts + 3600, "sample_seq": 9001, "formula_version": formula_version,
             "residual_sugar_g_l": 265.0, "aeration_vvm": 1.65, "agitation_kw_m3": 3.4, "dissolved_o2_pct": 34.0,
             "broth_ph": 2.9, "dry_biomass_g_l": 41.5, "sample_weight": 1.1, "is_padding": False},
            {"tank_id": "TANK-B02", "harvest_ts": base_ts + 4500, "sample_seq": 9002, "formula_version": formula_version,
             "residual_sugar_g_l": 240.0, "aeration_vvm": 0.65, "agitation_kw_m3": 1.1, "dissolved_o2_pct": 3.2,
             "broth_ph": 1.75, "dry_biomass_g_l": 5.1, "sample_weight": 1.0, "is_padding": False},
            {"tank_id": "__PAD__", "harvest_ts": base_ts + 5000, "sample_seq": 9003, "formula_version": formula_version,
             "residual_sugar_g_l": 0.0, "aeration_vvm": 0.0, "agitation_kw_m3": 0.0, "dissolved_o2_pct": 0.0,
             "broth_ph": 0.0, "dry_biomass_g_l": 0.0, "sample_weight": 0.0, "is_padding": True},
        ])
    return records


class CitricAlignmentPipeline:
    """End-to-end orchestrator for citric acid mycelial dry-weight alignment and checkpointing."""

    def __init__(self, db_path: str | Path = ":memory:", config_dir: str | Path | None = None) -> None:
        cfg_root = Path(config_dir) if config_dir is not None else _default_config_dir()
        broth_cfg = self._load_json_if_exists(cfg_root / "broth_spec.json")
        guard_cfg = self._load_json_if_exists(cfg_root / "aeration_limits.json")

        self._default_formula = str(broth_cfg.get("formula_version", "citric-f2026.1"))
        self._precision = int(broth_cfg.get("precision_digits", 50))
        self._opt_config = OptimizerConfig(
            float(broth_cfg.get("learning_rate", 0.08)), float(broth_cfg.get("ridge_lambda", 0.01)),
            float(broth_cfg.get("momentum_beta", 0.65)), float(broth_cfg.get("grad_clip_norm", 12.0)), self._precision,
        )
        sentinels = tuple(float(s) for s in broth_cfg.get("missing_sentinels", (-999.0, -999.0, -1e9)))
        self._capture = BrothCaptureService(default_formula=self._default_formula)
        self._rescale = SugarRescaleService(sentinels=sentinels, precision_digits=self._precision)
        self._agg = AeratorAggService(precision_digits=self._precision)
        self._guard = SporesGuardService(GuardPolicy.from_dict(guard_cfg) if guard_cfg else GuardPolicy.default_policy(), sentinels)
        self._store = FermentStoreService(db_path=db_path)
        self._reconcile = YieldReconcileService(precision_digits=self._precision)
        self._lock = threading.RLock()

        latest = self._store.latest_checkpoint()
        initial_state = latest.model_state if latest is not None else BiomassModelState.initial(self._default_formula, 5)
        self._stepper = BiomassStepService(initial_state.formula_version, len(initial_state.weights), self._opt_config, initial_state)
        self._recipes: dict[str, ScalerRecipe] = {}

    @staticmethod
    def _load_json_if_exists(path: Path) -> dict[str, Any]:
        return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}

    @property
    def store(self) -> FermentStoreService:
        return self._store

    @property
    def guard(self) -> SporesGuardService:
        return self._guard

    @property
    def stepper(self) -> BiomassStepService:
        return self._stepper

    def health_status(self) -> dict[str, Any]:
        with self._lock:
            latest = self._store.latest_checkpoint()
            return {
                "status": "ok", "formula_version": self._stepper.state.formula_version,
                "checkpoint_rev": self._store.current_rev(), "active_shards": len(self._store.list_active_shards()),
                "active_observations": len(self._store.list_active_observations()),
                "guard_rule_version": self._guard.policy.rule_version, "journal_mode": self._store.journal_mode(),
                "latest_checkpoint_id": latest.checkpoint_id if latest else None,
            }

    # ------------------------------------------------------------------ helpers
    def _slot_from_ledger(self, entry: ObservationLedgerEntry) -> MaskedBrothSlot:
        sample = BrothSample.from_mapping(entry.sample_payload, default_formula=entry.formula_version)
        return MaskedBrothSlot(sample, True, float(entry.sample_payload.get("sample_weight", 1.0)), "OK", entry.canonical_key)

    def _authoritative_observations(
        self,
        formula: str,
        batch_observations: Sequence[CanonicalObservation],
    ) -> list[CanonicalObservation]:
        """Merge the incoming batch over the persisted ledger using the same deterministic
        digest-max last-writer-wins rule the store enforces, so the rebuilt view matches
        what the transaction will persist regardless of arrival order or sharding."""
        view: dict[tuple[str, int, int], CanonicalObservation] = {}
        for entry in self._store.list_active_observations(formula_version=formula):
            slot = self._slot_from_ledger(entry)
            view[entry.canonical_key] = CanonicalObservation(slot=slot, content_digest=entry.content_digest)
        for obs in batch_observations:
            incumbent = view.get(obs.canonical_key)
            if incumbent is None or obs.content_digest > incumbent.content_digest:
                view[obs.canonical_key] = obs
        return [view[key] for key in sorted(view)]

    def _rebuild_formula_view(
        self, formula: str, authoritative: Sequence[CanonicalObservation]
    ) -> tuple[list[TowerMomentShard], BiomassModelState, list[Any], Any]:
        slots = [obs.slot for obs in authoritative]
        guard_summary = self._guard.evaluate_batch(slots)
        # Refit the recipe deterministically from the full authoritative set, so the
        # scaling transform is a pure function of the current observations and never
        # depends on which batch happened to arrive first (out-of-order/split invariance).
        recipe = self._rescale.fit_recipe(slots, formula, f"scaler-{formula}")
        self._recipes[formula] = recipe
        scaled = self._rescale.transform_slots(slots, recipe=recipe, weight_overrides=guard_summary.adjusted_weights)
        effective = [item for item in scaled if item.is_valid and item.effective_weight > 0.0]

        by_tower: dict[str, list[Any]] = {}
        for item in effective:
            by_tower.setdefault(item.tank_id, []).append(item)
        shards = [
            self._agg.reduce_samples(
                by_tower[tid], self._store.stable_tower_shard_id(formula, tid), formula
            )
            for tid in sorted(by_tower)
        ]

        dim = len(self._stepper.state.weights)
        rebuilder = BiomassStepService(formula, dim, self._opt_config, BiomassModelState.initial(formula, dim))
        if effective:
            rebuilder.accumulate_samples(effective, formula_version=formula)
        rebuilt_state = rebuilder.commit_step(expected_formula_version=formula).new_state
        return shards, rebuilt_state, effective, guard_summary

    # ------------------------------------------------------------------ alignment
    def align_batch(
        self,
        records: Sequence[Mapping[str, Any] | BrothSample],
        batch_id: str,
        formula_version: str | None = None,
        window: GrowthWindow | None = None,
        microbatch_size: int = 8,
        expected_rev: int | None = None,
        verify_invariance: bool = False,
    ) -> dict[str, Any]:
        with self._lock:
            active_formula = formula_version or self._default_formula
            capture = self._capture.ingest_raw(records, window=window, default_formula=active_formula)
            batch_observations = capture.canonical_observations
            fingerprint = self._capture.compute_canonical_batch_fingerprint(batch_observations, active_formula)

            # Fast-path idempotency adjudication before any expensive recomputation.
            existing = self._store.find_receipt(batch_id)
            if existing is not None:
                if existing.batch_fingerprint != fingerprint:
                    raise BatchPayloadConflict(batch_id, existing.batch_fingerprint, fingerprint)
                ckpt = self._store.get_checkpoint_by_rev(existing.checkpoint_rev)
                return {
                    "receipt": existing.to_dict(), "checkpoint": ckpt.to_dict() if ckpt else None,
                    "replayed": True, "touched": False,
                    "capture": {
                        "total_received": capture.total_received, "valid_count": capture.valid_count,
                        "trimmed_out_count": capture.trimmed_out_count, "masked_count": capture.masked_count,
                        "duplicate_collapsed_count": capture.duplicate_collapsed_count,
                    },
                }

            if expected_rev is not None and expected_rev != self._store.current_rev():
                raise OptimisticLockConflict(expected_rev=expected_rev, actual_rev=self._store.current_rev())

            pre_state = self._stepper.state
            reset_triggered = self._stepper.ensure_formula_version(active_formula)
            if reset_triggered:
                pre_state = self._stepper.state

            authoritative = self._authoritative_observations(active_formula, batch_observations)
            rebuilt_shards, rebuilt_state, effective_scaled, guard_summary = self._rebuild_formula_view(
                active_formula, authoritative
            )

            observation_payloads = [
                {
                    "canonical_key": obs.canonical_key,
                    "content_digest": obs.content_digest,
                    "effective_weight": obs.slot.effective_weight,
                    "sample_payload": obs.slot.sample.to_dict(),
                }
                for obs in batch_observations
            ]
            commit: LedgerCommitResult = self._store.commit_ledger_batch(
                batch_id=batch_id,
                content_fingerprint=fingerprint,
                formula_version=active_formula,
                observations=observation_payloads,
                rebuilt_shards=rebuilt_shards,
                model_state=rebuilt_state,
                guard_summary=guard_summary,
                expected_rev=expected_rev,
                note=f"aligned {len(rebuilt_shards)} authoritative tower shards",
            )
            self._stepper.load_state(commit.checkpoint.model_state)

            reconcile = self._reconcile.reconcile_step(
                effective_scaled, pre_state, commit.checkpoint.model_state, commit.checkpoint
            )
            result: dict[str, Any] = {
                "receipt": commit.receipt.to_dict(), "checkpoint": commit.checkpoint.to_dict(),
                "replayed": False, "touched": commit.touched,
                "version_reset_triggered": reset_triggered,
                "dedup": {
                    "inserted_observations": commit.inserted_observations,
                    "corrected_observations": commit.corrected_observations,
                    "duplicate_observations": commit.duplicate_observations,
                    "in_batch_duplicates_collapsed": capture.duplicate_collapsed_count,
                    "authoritative_observation_count": len(authoritative),
                    "rebuilt_shard_ids": list(commit.rebuilt_shard_ids),
                },
                "capture": {
                    "total_received": capture.total_received, "in_window_count": capture.in_window_count,
                    "trimmed_out_count": capture.trimmed_out_count, "valid_count": capture.valid_count,
                    "masked_count": capture.masked_count, "dropped_reasons": dict(capture.dropped_reasons),
                    "duplicate_collapsed_count": capture.duplicate_collapsed_count,
                },
                "guard_summary": {
                    "rule_version": guard_summary.rule_version, "passed_count": guard_summary.passed_count,
                    "tail_preserved_count": guard_summary.tail_preserved_count,
                    "downweighted_count": guard_summary.downweighted_count, "rejected_count": guard_summary.rejected_count,
                },
                "step": {
                    "valid_sample_count": len(effective_scaled),
                    "total_effective_weight": round(
                        sum(item.effective_weight for item in effective_scaled), 6
                    ),
                },
                "reconciliation": reconcile.to_dict(),
            }
            if verify_invariance:
                inv = self._reconcile.verify_five_way_invariance(
                    effective_scaled, pre_state, self._opt_config, max(2, microbatch_size // 2)
                )
                result["five_way_invariance"] = inv.to_dict()
            return result

    # ------------------------------------------------------------------ retraction
    def retract_shard(self, shard_id: str, reason: str) -> dict[str, Any]:
        with self._lock:
            target = self._store.get_shard(shard_id)
            if target is None:
                raise KeyError(f"Unknown shard_id: {shard_id}")
            formula = target.formula_version
            tank_id = shard_id.split(":", 2)[2] if shard_id.startswith("tower:") else shard_id.split(":")[-1]

            retracted_keys = tuple(
                entry.canonical_key
                for entry in self._store.list_active_observations(formula_version=formula)
                if entry.tank_id == tank_id
            )
            remaining = [
                CanonicalObservation(
                    slot=self._slot_from_ledger(entry), content_digest=entry.content_digest
                )
                for entry in self._store.list_active_observations(formula_version=formula)
                if entry.tank_id != tank_id
            ]
            rebuilt_shards, rebuilt_state, _, _ = self._rebuild_formula_view(formula, remaining)

            entry, snapshot = self._store.retract_shard(
                shard_id, reason, rebuilt_state, self._guard.policy.rule_version,
                retracted_observation_keys=retracted_keys,
            )
            if self._stepper.state.formula_version == formula:
                self._stepper.load_state(rebuilt_state)
            return {
                "retracted_shard_id": entry.shard_id, "status": entry.status, "reason": entry.retract_reason,
                "retracted_observations": len(retracted_keys),
                "remaining_active_shards": len(self._store.list_active_shards(formula_version=formula)),
                "rebuilt_shard_ids": [s.shard_id for s in rebuilt_shards],
                "checkpoint": snapshot.to_dict() if snapshot else None,
            }

    def update_guard_rules(self, patch: Mapping[str, Any]) -> dict[str, Any]:
        with self._lock:
            updated = self._guard.update_policy(patch)
            return {"updated": True, "rule_version": updated.rule_version, "policy": updated.to_dict()}

    def run_benchmark(self, samples_count: int = 600, batch_size: int = 12) -> dict[str, Any]:
        raw = generate_synthetic_broth(num_samples=samples_count, seed=202611, formula_version=self._default_formula)
        capture = self._capture.ingest_raw(raw, default_formula=self._default_formula)
        recipe = self._rescale.fit_recipe(capture.slots, formula_version=self._default_formula)
        scaled = self._rescale.transform_slots(capture.slots, recipe=recipe)
        return self._reconcile.run_benchmark(scaled, batch_size=batch_size, formula_version=self._default_formula).to_dict()

    def run_fault_replay(self) -> dict[str, Any]:
        """Replay contamination downweighting, formula reset, idempotency, lock conflict, and rollback."""
        batch1_raw = generate_synthetic_broth(24, seed=141401, formula_version="citric-f2026.1", base_ts=10_000, include_anomalies=True)
        window = GrowthWindow(start_ts=10_000, end_ts=40_000)
        res1 = self.align_batch(batch1_raw, "fault-b1", "citric-f2026.1", window, 6, expected_rev=0, verify_invariance=True)
        # Exact retry under the SAME batch_id must replay with zero side effects.
        replay_dup = self.align_batch(batch1_raw, "fault-b1", "citric-f2026.1", window, 6)

        # Same batch_id, altered payload -> conflict rejection, original records untouched.
        tampered = [dict(rec) for rec in batch1_raw]
        tampered[0] = {**tampered[0], "residual_sugar_g_l": float(tampered[0]["residual_sugar_g_l"]) + 12.5}
        conflict_caught = False
        try:
            self.align_batch(tampered, "fault-b1", "citric-f2026.1", window, 6)
        except BatchPayloadConflict:
            conflict_caught = True

        # New batch re-reporting the same tank/sequence as batch1: correction applies once, no double weight.
        overlap_raw = generate_synthetic_broth(8, seed=141402, formula_version="citric-f2026.1", base_ts=10_000)
        res_overlap = self.align_batch(overlap_raw, "fault-b1b", "citric-f2026.1", window, 6)

        lock_caught = False
        try:
            batch_extra = generate_synthetic_broth(8, seed=141499, formula_version="citric-f2026.1", base_ts=50_000)
            self.align_batch(batch_extra, "fault-conflict", "citric-f2026.1", expected_rev=0)
        except OptimisticLockConflict:
            lock_caught = True

        shards = self._store.list_active_shards(formula_version="citric-f2026.1")
        retract_res = self.retract_shard(shards[-1].shard_id, "late QA contamination audit") if shards else None
        batch2_raw = generate_synthetic_broth(16, seed=141403, formula_version="citric-f2026.2", base_ts=20_000)
        res2 = self.align_batch(batch2_raw, "fault-b2", "citric-f2026.2", microbatch_size=4, verify_invariance=True)

        return {
            "batch1_guard": res1["guard_summary"],
            "batch1_five_way_invariant": res1["five_way_invariance"]["is_invariant"],
            "idempotent_replay_detected": bool(replay_dup["replayed"]),
            "payload_conflict_blocked": conflict_caught,
            "overlap_correction": res_overlap["dedup"],
            "optimistic_lock_conflict_caught": lock_caught,
            "late_shard_retracted": retract_res["retracted_shard_id"] if retract_res else None,
            "formula_switch_reset_triggered": bool(res2["version_reset_triggered"]),
            "final_checkpoint_rev": self._store.current_rev(),
        }

    def close(self) -> None:
        self._store.close()
