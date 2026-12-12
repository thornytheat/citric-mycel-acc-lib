"""Idempotency and de-duplication tests: batch-id conflict blocking, single-effect tank
corrections, in-batch/cross-batch duplicate suppression, and out-of-order split consistency."""

from __future__ import annotations

import copy
import unittest

from citric_mycel_acc.broth_capture import (
    BrothCaptureService,
    BrothSample,
    observation_content_digest,
)
from citric_mycel_acc.ferment_store import BatchPayloadConflict, OptimisticLockConflict
from citric_mycel_acc.pipeline import CitricAlignmentPipeline


def _record(tank: str, ts: int, seq: int, sugar: float = 120.0, biomass: float = 22.5, weight: float = 1.0) -> dict:
    return {
        "tank_id": tank, "harvest_ts": ts, "sample_seq": seq, "formula_version": "citric-f2026.1",
        "residual_sugar_g_l": sugar, "aeration_vvm": 1.1, "agitation_kw_m3": 2.5,
        "dissolved_o2_pct": 38.0, "broth_ph": 3.1, "dry_biomass_g_l": biomass,
        "sample_weight": weight, "is_padding": False,
    }


class TestCaptureDedup(unittest.TestCase):
    def setUp(self) -> None:
        self.svc = BrothCaptureService()

    def test_identical_duplicate_rows_collapse_once(self) -> None:
        rows = [_record("TANK-A01", 1000, 1), _record("TANK-A01", 1000, 1), _record("TANK-A01", 1000, 1)]
        report = self.svc.ingest_raw(rows)
        self.assertEqual(report.valid_count, 3)
        self.assertEqual(report.duplicate_collapsed_count, 2)
        self.assertEqual(len(report.canonical_observations), 1)
        self.assertEqual(report.canonical_observations[0].duplicate_count, 3)

    def test_conflicting_same_key_resolves_deterministically_regardless_of_order(self) -> None:
        a = _record("TANK-A01", 1000, 1, sugar=110.0)
        b = _record("TANK-A01", 1000, 1, sugar=140.0)
        rep_ab = self.svc.ingest_raw([a, b])
        rep_ba = self.svc.ingest_raw([b, a])
        self.assertEqual(len(rep_ab.canonical_observations), 1)
        self.assertEqual(len(rep_ba.canonical_observations), 1)
        winner_ab = rep_ab.canonical_observations[0]
        winner_ba = rep_ba.canonical_observations[0]
        self.assertEqual(winner_ab.content_digest, winner_ba.content_digest)
        digest_a = observation_content_digest(BrothSample.from_mapping(a))
        digest_b = observation_content_digest(BrothSample.from_mapping(b))
        expected = max(digest_a, digest_b)
        self.assertEqual(winner_ab.content_digest, expected)

    def test_canonical_fingerprint_is_order_and_duplicate_invariant(self) -> None:
        base = [_record("TANK-A01", 1000, 1), _record("TANK-B01", 2000, 2), _record("TANK-A02", 3000, 3)]
        rep_one = self.svc.ingest_raw(base)
        rep_dup = self.svc.ingest_raw(base + [base[1], base[0]])
        rep_shuffled = self.svc.ingest_raw(list(reversed(base)))
        fp_one = self.svc.compute_canonical_batch_fingerprint(rep_one.canonical_observations, "citric-f2026.1")
        fp_dup = self.svc.compute_canonical_batch_fingerprint(rep_dup.canonical_observations, "citric-f2026.1")
        fp_shuf = self.svc.compute_canonical_batch_fingerprint(rep_shuffled.canonical_observations, "citric-f2026.1")
        self.assertEqual(fp_one, fp_dup)
        self.assertEqual(fp_one, fp_shuf)


class TestPipelineIdempotency(unittest.TestCase):
    def setUp(self) -> None:
        self.pipeline = CitricAlignmentPipeline(db_path=":memory:")

    def tearDown(self) -> None:
        self.pipeline.close()

    def test_same_batch_id_changed_payload_is_blocked_and_original_preserved(self) -> None:
        rows = [_record("TANK-A01", 1000 + i * 900, i + 1) for i in range(6)]
        first = self.pipeline.align_batch(rows, batch_id="B-100", expected_rev=0)
        self.assertEqual(first["checkpoint"]["optimistic_rev"], 1)
        original_shard = self.pipeline.store.list_active_shards()[0]
        original_weight = original_shard.total_weight
        original_rev = self.pipeline.store.current_rev()

        tampered = copy.deepcopy(rows)
        tampered[0]["residual_sugar_g_l"] += 42.0
        with self.assertRaises(BatchPayloadConflict) as ctx:
            self.pipeline.align_batch(tampered, batch_id="B-100")
        self.assertEqual(ctx.exception.batch_id, "B-100")

        # Nothing mutated: no new checkpoint, shard, observation, or weight change.
        self.assertEqual(self.pipeline.store.current_rev(), original_rev)
        still = self.pipeline.store.list_active_shards()[0]
        self.assertEqual(still.total_weight, original_weight)
        self.assertEqual(still.ledger_id, original_shard.ledger_id)
        self.assertEqual(len(self.pipeline.store.list_active_observations()), 6)

        # Exact retry under the same batch_id replays with zero side effects and a receipt.
        replay = self.pipeline.align_batch(copy.deepcopy(rows), batch_id="B-100")
        self.assertTrue(replay["replayed"])
        self.assertFalse(replay["touched"])
        self.assertEqual(replay["checkpoint"]["optimistic_rev"], 1)
        self.assertEqual(self.pipeline.store.current_rev(), 1)

    def test_supplement_under_new_batch_id_is_allowed(self) -> None:
        rows = [_record("TANK-A01", 1000 + i * 900, i + 1) for i in range(4)]
        self.pipeline.align_batch(rows, batch_id="B-1", expected_rev=0)
        extra = [_record("TANK-A02", 5000, 9)]
        second = self.pipeline.align_batch(extra, batch_id="B-2")
        self.assertFalse(second["replayed"])
        self.assertEqual(second["dedup"]["inserted_observations"], 1)
        self.assertEqual(len(self.pipeline.store.list_active_observations()), 5)

    def test_in_batch_duplicate_same_tank_sequence_counted_once(self) -> None:
        rows = [_record("TANK-A01", 1000, 1), _record("TANK-A01", 1000, 1), _record("TANK-A01", 2000, 2)]
        result = self.pipeline.align_batch(rows, batch_id="DUP-IN", expected_rev=0)
        self.assertEqual(result["dedup"]["inserted_observations"], 2)
        self.assertEqual(result["dedup"]["in_batch_duplicates_collapsed"], 1)
        shard = self.pipeline.store.list_active_shards(formula_version="citric-f2026.1")[0]
        self.assertEqual(shard.valid_count, 2)
        self.assertEqual(len(self.pipeline.store.list_active_observations()), 2)

    def test_cross_batch_duplicate_same_tank_sequence_not_double_weighted(self) -> None:
        rows1 = [_record("TANK-A01", 1000, 1, weight=1.0), _record("TANK-A01", 2000, 2, weight=1.0)]
        self.pipeline.align_batch(rows1, batch_id="X-1", expected_rev=0)
        weight_after_first = float(self.pipeline.store.list_active_shards()[0].total_weight)
        self.assertAlmostEqual(weight_after_first, 2.0, places=12)

        # Re-report the identical tank/sequence observations in a new batch.
        r2 = self.pipeline.align_batch(copy.deepcopy(rows1), batch_id="X-2")
        self.assertEqual(r2["dedup"]["inserted_observations"], 0)
        self.assertEqual(r2["dedup"]["duplicate_observations"], 2)
        weight_after_second = float(self.pipeline.store.list_active_shards()[0].total_weight)
        self.assertAlmostEqual(weight_after_second, weight_after_first, places=12)
        self.assertEqual(self.pipeline.store.list_active_shards()[0].valid_count, 2)

    def test_cross_batch_correction_applies_exactly_once_and_rebuilds_shard(self) -> None:
        original = _record("TANK-A01", 1000, 1, sugar=120.0, biomass=20.0, weight=1.0)
        self.pipeline.align_batch([original], batch_id="C-1", expected_rev=0)
        before = self.pipeline.store.get_observation("citric-f2026.1", ("TANK-A01", 1000, 1))
        self.assertIsNotNone(before)

        # Choose a winning correction deterministically: the larger content digest is
        # adjudicated as the correction, independent of submission order.
        base_digest = observation_content_digest(BrothSample.from_mapping(original))
        winner_payload = None
        for sugar in (121.0 + k for k in range(400)):
            candidate = _record("TANK-A01", 1000, 1, sugar=float(sugar), biomass=24.0, weight=1.0)
            if observation_content_digest(BrothSample.from_mapping(candidate)) > base_digest:
                winner_payload = candidate
                break
        assert winner_payload is not None

        r2 = self.pipeline.align_batch([winner_payload], batch_id="C-2")
        self.assertEqual(r2["dedup"]["corrected_observations"], 1)
        self.assertEqual(r2["dedup"]["inserted_observations"], 0)

        after = self.pipeline.store.get_observation("citric-f2026.1", ("TANK-A01", 1000, 1))
        self.assertIsNotNone(after)
        assert after is not None and before is not None
        self.assertEqual(after.update_count, before.update_count + 1)
        self.assertNotEqual(after.content_digest, before.content_digest)
        self.assertEqual(after.sample_payload["residual_sugar_g_l"], winner_payload["residual_sugar_g_l"])

        # Replaying the correction batch must not apply a second time.
        replay = self.pipeline.align_batch(copy.deepcopy([winner_payload]), batch_id="C-2")
        self.assertTrue(replay["replayed"])
        again = self.pipeline.store.get_observation("citric-f2026.1", ("TANK-A01", 1000, 1))
        assert again is not None
        self.assertEqual(again.update_count, after.update_count)
        self.assertEqual(len(self.pipeline.store.list_active_observations()), 1)

    def test_out_of_order_and_resplit_submissions_converge(self) -> None:
        rows_a = [_record("TANK-A01", 1000, 1, sugar=120.0), _record("TANK-B01", 2000, 2, sugar=130.0)]
        rows_b = [_record("TANK-A01", 1000, 1, sugar=150.0), _record("TANK-B01", 3000, 3, sugar=140.0)]

        p1 = CitricAlignmentPipeline(":memory:")
        p1.align_batch(rows_a, batch_id="O-1", expected_rev=0)
        p1.align_batch(list(reversed(rows_b)), batch_id="O-2")
        shards_p1 = {s.shard_id: (s.valid_count, s.total_weight, s.shard_payload["canonical_digest"])
                     for s in p1.store.list_active_shards()}
        obs_p1 = {o.canonical_key: o.content_digest for o in p1.store.list_active_observations()}
        state_p1 = p1.store.latest_checkpoint("citric-f2026.1").model_state.to_dict()
        recipe_p1 = p1._recipes["citric-f2026.1"].to_dict()

        p2 = CitricAlignmentPipeline(":memory:")
        merged = list(reversed(rows_a)) + rows_b
        p2.align_batch(merged, batch_id="O-SINGLE", expected_rev=0)
        shards_p2 = {s.shard_id: (s.valid_count, s.total_weight, s.shard_payload["canonical_digest"])
                     for s in p2.store.list_active_shards()}
        obs_p2 = {o.canonical_key: o.content_digest for o in p2.store.list_active_observations()}
        state_p2 = p2.store.latest_checkpoint("citric-f2026.1").model_state.to_dict()
        recipe_p2 = p2._recipes["citric-f2026.1"].to_dict()

        self.assertEqual(shards_p1, shards_p2)
        self.assertEqual(obs_p1, obs_p2)
        self.assertEqual(recipe_p1, recipe_p2)
        self.assertEqual(state_p1, state_p2)
        p1.close()
        p2.close()

    def test_shard_history_is_append_only_and_retraction_keeps_audit_trail(self) -> None:
        rows1 = [_record("TANK-A01", 1000, 1, sugar=120.0)]
        self.pipeline.align_batch(rows1, batch_id="H-1", expected_rev=0)
        correction = [_record("TANK-A01", 1000, 1, sugar=160.0)]
        self.pipeline.align_batch(correction, batch_id="H-2")
        shard_id = self.pipeline.store.stable_tower_shard_id("citric-f2026.1", "TANK-A01")
        history = self.pipeline.store.list_shard_history(shard_id)
        self.assertEqual([h.revision for h in history], [1, 2])
        self.assertTrue(all(h.status == "ACTIVE" for h in history))

        result = self.pipeline.retract_shard(shard_id, reason="QA hold")
        self.assertEqual(result["status"], "RETRACTED")
        history_after = self.pipeline.store.list_shard_history(shard_id)
        self.assertEqual([h.revision for h in history_after], [1, 2, 3])
        self.assertEqual(history_after[-1].status, "RETRACTED")
        # Earlier revisions remain queryable and untouched.
        self.assertEqual(history_after[0].valid_count, 1)
        self.assertEqual(len(self.pipeline.store.list_active_shards()), 0)
        self.assertEqual(self.pipeline.store.list_active_observations(), [])

    def test_optimistic_lock_still_enforced_on_new_batch(self) -> None:
        rows = [_record("TANK-A01", 1000, 1)]
        self.pipeline.align_batch(rows, batch_id="L-1", expected_rev=0)
        with self.assertRaises(OptimisticLockConflict):
            self.pipeline.align_batch([_record("TANK-A02", 2000, 2)], batch_id="L-2", expected_rev=0)


if __name__ == "__main__":
    unittest.main()
