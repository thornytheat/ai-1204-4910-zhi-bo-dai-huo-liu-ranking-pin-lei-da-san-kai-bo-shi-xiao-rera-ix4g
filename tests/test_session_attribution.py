"""Regression tests for M8 session attribution (场次归属边界) and unified settlement.

Covers:
* boundary adjudication: short reconnect = same session; category/host/gap/explicit
  boundaries = new session; room migration without category change stays continuous;
* duplicate reconnect reports and full-screen retries never double-deduct quota or
  double-count exposures;
* same-session keeps the original freshness clock (no re-granted warmup) and carries
  cross-room deal heat; category-switch restart isolates prior heat;
* old committed slate records written before the rule upgrade still replay with the
  same SHA-256 digest after additive schema migration.
"""

from __future__ import annotations

import io
import json
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from live_room_rerank.api import LiveRerankHttpApp
from live_room_rerank import cli
from live_room_rerank.core.slate_store_db import LiveSlateDatabase, load_rerank_policy
from live_room_rerank.live_slate_ledger.audit_reconciler import compute_canonical_digest
from live_room_rerank.live_slate_ledger.contracts import SlatePipelineInput
from live_room_rerank.live_slate_ledger.service import LiveSlateLedgerService
from live_room_rerank.newcomer_slot_booster.contracts import NewcomerQuotaBucket
from live_room_rerank.position_ips_debiaser.contracts import RawRoomExposure
from live_room_rerank.session_attribution.contracts import (
    SessionAttributionPolicy,
    StreamSegmentReport,
)
from live_room_rerank.session_attribution.scenario import run_session_reconnect_scenario
from live_room_rerank.session_attribution.service import SessionAttributionService
from live_room_rerank.stream_freshness_decay.contracts import DealFeedbackEvent

SAMPLE_DIR = Path(__file__).resolve().parents[1] / "sample_data"
T0 = 1764900000


def relaxed_policy() -> dict:
    policy = load_rerank_policy()
    policy["host_window"].update(
        {"window_seconds": 3600, "max_exposures_per_window": 10, "cooldown_seconds": 0}
    )
    return policy


def make_candidate(
    room_id: str,
    host_id: str,
    category: str,
    stream_start_ts: int,
    *,
    is_newcomer: bool = True,
    tier: str = "tier_seed",
    logit: float = 2.1,
) -> RawRoomExposure:
    return RawRoomExposure(
        room_id=room_id,
        host_id=host_id,
        category=category,
        subcategory=f"{category}_sub",
        channel="homepage_card",
        exposure_position=1,
        observed_propensity=0.92,
        raw_click_logit=logit,
        watch_seconds=220.0,
        expected_gmv=5200.0,
        interaction_rate=0.3,
        is_newcomer=is_newcomer,
        newcomer_tier=tier,
        stream_start_ts=stream_start_ts,
        relevance_label=2,
    )


def base_pool() -> list[RawRoomExposure]:
    return [
        make_candidate("rm_recon_a", "host_recon", "beauty", T0 - 600),
        make_candidate("rm_other_1", "host_other1", "apparel", T0 - 3600,
                       is_newcomer=False, logit=0.6),
        make_candidate("rm_other_2", "host_other2", "snacks", T0 - 7200,
                       is_newcomer=False, logit=0.1),
        make_candidate("rm_other_3", "host_other3", "home_living", T0 - 10800,
                       is_newcomer=False, logit=-0.4),
    ]


def make_report(
    report_id: str,
    segment_id: str,
    *,
    room_id: str = "rm_recon_a",
    category: str = "beauty",
    start_ts: int = T0 - 600,
    reported_ts: int = T0,
    event_kind: str = "segment_start",
    gap_seconds: int | None = None,
    previous_segment_id: str | None = None,
    explicit_new_session: bool = False,
    subcategory: str = "beauty_sub",
) -> StreamSegmentReport:
    return StreamSegmentReport(
        report_id=report_id,
        host_id="host_recon",
        segment_id=segment_id,
        room_id=room_id,
        category=category,
        subcategory=subcategory,
        segment_start_ts=start_ts,
        reported_ts=reported_ts,
        event_kind=event_kind,
        gap_seconds=gap_seconds,
        previous_segment_id=previous_segment_id,
        explicit_new_session=explicit_new_session,
    )


class TestSessionAttributionBoundary(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db = LiveSlateDatabase(Path(self.tmp.name) / "attr.sqlite3")
        self.svc = SessionAttributionService(policy=SessionAttributionPolicy(), db=self.db)

    def tearDown(self) -> None:
        self.db.close()
        self.tmp.cleanup()

    def test_first_segment_mints_deterministic_session(self) -> None:
        receipt = self.svc.adjudicate(make_report("r1", "seg1"))
        self.assertEqual(receipt.attribution, "first_segment")
        self.assertFalse(receipt.same_session)
        self.assertTrue(receipt.is_first_segment)
        self.assertEqual(receipt.session_id, "sess_host_recon_1764899400")
        self.assertEqual(receipt.effective_session_start_ts, T0 - 600)
        self.assertEqual(receipt.segment_index, 1)
        self.assertIsNone(receipt.previous_segment)

    def test_short_reconnect_same_room_continues_session(self) -> None:
        first = self.svc.adjudicate(make_report("r1", "seg1"))
        reconnect = self.svc.adjudicate(
            make_report(
                "r2", "seg2", start_ts=T0 + 900, reported_ts=T0 + 900,
                event_kind="reconnect", gap_seconds=45, previous_segment_id="seg1",
            )
        )
        self.assertEqual(reconnect.attribution, "same_session")
        self.assertTrue(reconnect.same_session)
        self.assertEqual(reconnect.boundary_reason, "short_reconnect_continuation")
        self.assertEqual(reconnect.session_id, first.session_id)
        # Continuous clock points at the original segment start.
        self.assertEqual(reconnect.effective_session_start_ts, T0 - 600)
        self.assertEqual(reconnect.segment_index, 2)
        self.assertEqual(reconnect.segment_count, 2)
        self.assertIsNotNone(reconnect.previous_segment)
        self.assertEqual(reconnect.previous_segment.segment_id, "seg1")
        self.assertEqual(reconnect.session_room_ids, ("rm_recon_a",))

    def test_room_migration_same_category_stays_continuation(self) -> None:
        self.svc.adjudicate(make_report("r1", "seg1"))
        moved = self.svc.adjudicate(
            make_report(
                "r2", "seg2", room_id="rm_recon_b", start_ts=T0 + 900,
                reported_ts=T0 + 900, event_kind="reconnect", gap_seconds=40,
                previous_segment_id="seg1",
            )
        )
        self.assertTrue(moved.same_session)
        self.assertEqual(moved.boundary_reason, "room_migration_continuation")
        self.assertTrue(moved.room_migrated)
        self.assertEqual(moved.session_room_ids, ("rm_recon_a", "rm_recon_b"))
        self.assertEqual(moved.carried_room_ids, ("rm_recon_a",))

    def test_category_change_hard_severs_session(self) -> None:
        self.svc.adjudicate(make_report("r1", "seg1"))
        switched = self.svc.adjudicate(
            make_report(
                "r2", "seg2", room_id="rm_recon_snack", category="snacks",
                subcategory="snacks_sub", start_ts=T0 + 1200, reported_ts=T0 + 1200,
                event_kind="reconnect", gap_seconds=30, previous_segment_id="seg1",
            )
        )
        self.assertEqual(switched.attribution, "new_session")
        self.assertFalse(switched.same_session)
        self.assertEqual(switched.boundary_reason, "category_changed")
        self.assertNotEqual(switched.session_id, "sess_host_recon_1764899400")
        self.assertEqual(switched.effective_session_start_ts, T0 + 1200)
        self.assertEqual(switched.session_room_ids, ("rm_recon_snack",))

    def test_host_change_severs_session(self) -> None:
        self.svc.adjudicate(make_report("r1", "seg1"))
        other_host = StreamSegmentReport(
            report_id="r2", host_id="host_other", segment_id="seg2", room_id="rm_x",
            category="beauty", segment_start_ts=T0 + 100, reported_ts=T0 + 100,
            event_kind="reconnect", gap_seconds=10, previous_segment_id="seg1",
        )
        receipt = self.svc.adjudicate(other_host)
        self.assertEqual(receipt.boundary_reason, "host_changed")
        self.assertFalse(receipt.same_session)

    def test_gap_beyond_grace_severs_session(self) -> None:
        self.svc.adjudicate(make_report("r1", "seg1"))
        long_gap = self.svc.adjudicate(
            make_report(
                "r2", "seg2", start_ts=T0 + 5000, reported_ts=T0 + 5000,
                event_kind="reconnect", gap_seconds=600, previous_segment_id="seg1",
            )
        )
        self.assertEqual(long_gap.boundary_reason, "reconnect_gap_exceeded")
        self.assertFalse(long_gap.same_session)

    def test_explicit_restart_marker_severs_even_with_matching_signals(self) -> None:
        self.svc.adjudicate(make_report("r1", "seg1"))
        restart = self.svc.adjudicate(
            make_report(
                "r2", "seg2", start_ts=T0 + 100, reported_ts=T0 + 100,
                event_kind="reconnect", gap_seconds=5, previous_segment_id="seg1",
                explicit_new_session=True,
            )
        )
        self.assertEqual(restart.boundary_reason, "explicit_session_restart")
        self.assertFalse(restart.same_session)

    def test_subcategory_boundary_is_configurable(self) -> None:
        strict = SessionAttributionService(
            policy=SessionAttributionPolicy(require_same_subcategory=True), db=self.db
        )
        strict.adjudicate(make_report("r1", "seg1", subcategory="serum"))
        changed = strict.adjudicate(
            make_report(
                "r2", "seg2", subcategory="lipstick", start_ts=T0 + 100,
                reported_ts=T0 + 100, event_kind="reconnect", gap_seconds=5,
                previous_segment_id="seg1",
            )
        )
        self.assertEqual(changed.boundary_reason, "subcategory_changed")

        loose_svc = SessionAttributionService(
            policy=SessionAttributionPolicy(require_same_subcategory=False), db=self.db
        )
        # New host db? Same db but report r3/seg3 references seg2's host session...
        # Use a fresh host to isolate the loose policy path.
        loose_report = StreamSegmentReport(
            report_id="r1b", host_id="host_loose", segment_id="seg1b", room_id="rA",
            category="beauty", subcategory="serum", segment_start_ts=T0, reported_ts=T0,
        )
        loose_svc.adjudicate(loose_report)
        cont = loose_svc.adjudicate(
            StreamSegmentReport(
                report_id="r2b", host_id="host_loose", segment_id="seg2b", room_id="rA",
                category="beauty", subcategory="lipstick", segment_start_ts=T0 + 60,
                reported_ts=T0 + 60, event_kind="reconnect", gap_seconds=10,
                previous_segment_id="seg1b",
            )
        )
        self.assertTrue(cont.same_session)

    def test_duplicate_report_id_returns_original_verdict_flagged(self) -> None:
        report = make_report("dup-r", "dup-seg")
        first = self.svc.adjudicate(report)
        second = self.svc.adjudicate(report)
        self.assertFalse(first.duplicate_report)
        self.assertTrue(second.duplicate_report)
        self.assertEqual(second.session_id, first.session_id)
        self.assertEqual(second.boundary_reason, "duplicate_report")
        # No extra segment row appended.
        self.assertEqual(len(self.db.list_session_segments(first.session_id)), 1)

    def test_same_segment_id_under_new_report_id_is_deduped(self) -> None:
        self.svc.adjudicate(make_report("orig-r", "same-seg"))
        retry = self.svc.adjudicate(
            make_report("new-r", "same-seg", reported_ts=T0 + 1)
        )
        self.assertTrue(retry.duplicate_report)
        self.assertEqual(retry.report_id, "orig-r")
        self.assertEqual(len(self.db.list_session_segments(retry.session_id)), 1)

    def test_plain_segment_start_without_gap_is_new_broadcast(self) -> None:
        self.svc.adjudicate(make_report("r1", "seg1"))
        fresh = self.svc.adjudicate(
            make_report("r2", "seg2", start_ts=T0 + 10000, reported_ts=T0 + 10000,
                        event_kind="segment_start")
        )
        self.assertEqual(fresh.boundary_reason, "new_segment_start")
        self.assertFalse(fresh.same_session)

    def test_reconnect_with_unknown_gap_still_continues(self) -> None:
        self.svc.adjudicate(make_report("r1", "seg1"))
        cont = self.svc.adjudicate(
            make_report("r2", "seg2", start_ts=T0 + 2000, reported_ts=T0 + 2000,
                        event_kind="reconnect", previous_segment_id="seg1")
        )
        self.assertTrue(cont.same_session)

    def test_report_from_dict_accepts_aliases_and_envelope(self) -> None:
        report = StreamSegmentReport.from_dict(
            {
                "report": {
                    "reportId": "alias-r",
                    "hostId": "h",
                    "stream_segment_id": "alias-seg",
                    "roomId": "r",
                    "category_name": "beauty",
                    "stream_start_ts": T0,
                    "kind": "reconnect",
                    "outage_gap_seconds": "12",
                }
            }
        )
        self.assertEqual(report.report_id, "alias-r")
        self.assertEqual(report.segment_id, "alias-seg")
        self.assertEqual(report.category, "beauty")
        self.assertEqual(report.event_kind, "reconnect")
        self.assertEqual(report.gap_seconds, 12)

    def test_policy_rejects_bad_thresholds(self) -> None:
        with self.assertRaises(ValueError):
            SessionAttributionPolicy(reconnect_gap_seconds=-1).validate()


class TestSessionSettlementEndToEnd(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp.name) / "settle.sqlite3"
        self.db = LiveSlateDatabase(self.db_path)
        self.ledger = LiveSlateLedgerService(db=self.db, policy=relaxed_policy())
        self.buckets = (NewcomerQuotaBucket("tier_seed", weight=1.0, max_slots=2),)

    def tearDown(self) -> None:
        self.ledger.db.close()
        self.tmp.cleanup()

    def _commit(self, step: str, request_id: str, ts: int, report: StreamSegmentReport,
                candidates: list[RawRoomExposure], events: tuple[DealFeedbackEvent, ...] = (),
                idempotency_key: str | None = None):
        inp = SlatePipelineInput(
            request_id=request_id,
            viewer_id="viewer_session",
            request_ts=ts,
            plan_id="plan_session_test",
            candidates=tuple(candidates),
            feedback_events=events,
            quota_buckets=self.buckets,
            total_reserved_slots=2,
            slate_size=4,
            session_report=report,
            idempotency_key=idempotency_key,
        )
        return self.ledger.execute_and_commit_slate(inp)

    def test_same_session_continuous_clock_and_quota_once(self) -> None:
        events = (
            DealFeedbackEvent("d1", "rm_recon_a", T0 - 240, 800.0),
            DealFeedbackEvent("d2", "rm_recon_a", T0 - 60, 650.0),
        )
        c1 = self._commit("s1", "req-1", T0, make_report("rep-1", "seg-1"), base_pool(), events)
        self.assertTrue(c1.conservation.all_passed)
        self.assertEqual(c1.quota_receipt.consumed_delta_by_bucket, {"tier_seed": 1})
        self.assertEqual(self.db.count_host_exposure_rows("viewer_session", "host_recon"), 1)

        t1 = T0 + 600
        reconnect = make_report(
            "rep-2", "seg-2", start_ts=t1 - 30, reported_ts=t1,
            event_kind="reconnect", gap_seconds=45, previous_segment_id="seg-1",
        )
        pool2 = [make_candidate("rm_recon_a", "host_recon", "beauty", t1 - 30)] + base_pool()[1:]
        c2 = self._commit("s2", "req-2", t1, reconnect, pool2, events)

        receipt = c2.session_receipt
        self.assertIsNotNone(receipt)
        self.assertTrue(receipt.same_session)
        self.assertEqual(receipt.session_id, c1.session_receipt.session_id)
        # Original session clock survives the reconnect: age 17min -> decay factor < 1.
        epoch = next(r for r in self.ledger.freshness_service.load_freshness_epochs(["rm_recon_a"]))
        self.assertEqual(epoch["stream_start_ts"], T0 - 600)
        self.assertLess(float(epoch["freshness_factor"]), 1.0)
        # Guarantee settled once per session: second segment deducts nothing.
        self.assertEqual(c2.quota_receipt.consumed_delta_by_bucket, {})
        self.assertEqual(c2.quota_receipt.total_consumed, 1)
        self.assertEqual(c2.slate.newcomer_usage_by_bucket, {})
        self.assertEqual(len(c2.session_quota_dedup), 1)
        self.assertTrue(c2.conservation.all_passed)
        # One genuine second impression, linked under the same session receipt.
        self.assertEqual(self.db.count_host_exposure_rows("viewer_session", "host_recon"), 2)
        # Session settlement ledger records exactly one guarantee for the session/host.
        settled = self.db.fetch_session_quota_settlements(receipt.session_id, "host_recon")
        self.assertEqual(len(settled), 1)
        self.assertEqual(settled[0]["slate_id"], c1.slate_id)

    def test_full_screen_retry_and_duplicate_report_have_no_double_effects(self) -> None:
        c1 = self._commit("s1", "req-1", T0, make_report("rep-1", "seg-1"), base_pool())
        t1 = T0 + 600
        report2 = make_report(
            "rep-2", "seg-2", start_ts=t1 - 30, reported_ts=t1,
            event_kind="reconnect", gap_seconds=45, previous_segment_id="seg-1",
        )
        pool2 = [make_candidate("rm_recon_a", "host_recon", "beauty", t1 - 30)] + base_pool()[1:]
        c2 = self._commit("s2", "req-2", t1, report2, pool2)
        consumed_after_s2 = c2.quota_receipt.total_consumed
        exposures_after_s2 = self.db.count_host_exposure_rows("viewer_session", "host_recon")
        version_after_s2 = self.db.max_host_window_version()

        # Exact full-screen retry: same request identity and report payload.
        retry = self._commit("s3", "req-2", t1, report2, pool2)
        self.assertTrue(retry.idempotent_replay)
        self.assertEqual(retry.slate_id, c2.slate_id)
        self.assertEqual(retry.quota_receipt.total_consumed, consumed_after_s2)
        self.assertEqual(self.db.count_host_exposure_rows("viewer_session", "host_recon"),
                         exposures_after_s2)
        self.assertEqual(self.db.max_host_window_version(), version_after_s2)

        # Duplicate reconnect report submitted under a brand-new request id.
        dup = self._commit("s4", "req-4-dup", t1 + 5, report2, pool2)
        self.assertTrue(dup.idempotent_replay)
        self.assertEqual(dup.slate_id, c2.slate_id)
        self.assertTrue(dup.session_receipt.duplicate_report)
        self.assertEqual(dup.quota_receipt.total_consumed, consumed_after_s2)
        self.assertEqual(self.db.count_host_exposure_rows("viewer_session", "host_recon"),
                         exposures_after_s2)

        # Direct adjudication of the same report is also a no-op duplicate.
        again = self.ledger.session_service.adjudicate(report2)
        self.assertTrue(again.duplicate_report)

        # All committed slates still pass SHA-256 replay.
        for commit in (c1, c2):
            replay = self.ledger.replay_and_audit(commit.slate_id)
            self.assertTrue(replay.digest_match)
            self.assertTrue(replay.conservation_passed)

    def test_category_switch_restart_is_new_session_without_heat_carry(self) -> None:
        old_events = (
            DealFeedbackEvent("d1", "rm_recon_a", T0 - 240, 800.0),
            DealFeedbackEvent("d2", "rm_recon_a", T0 - 60, 650.0),
            DealFeedbackEvent("d3", "rm_recon_a", T0 + 400, 900.0),
        )
        self._commit("s1", "req-1", T0, make_report("rep-1", "seg-1"), base_pool(), old_events)
        t1 = T0 + 600
        c2 = self._commit(
            "s2", "req-2", t1,
            make_report("rep-2", "seg-2", start_ts=t1 - 30, reported_ts=t1,
                        event_kind="reconnect", gap_seconds=45, previous_segment_id="seg-1"),
            [make_candidate("rm_recon_a", "host_recon", "beauty", t1 - 30)] + base_pool()[1:],
            old_events,
        )

        t2 = T0 + 1800
        switch_report = make_report(
            "rep-5", "seg-5", room_id="rm_recon_snack_c", category="snacks",
            subcategory="snacks_sub", start_ts=t2 - 20, reported_ts=t2,
            event_kind="reconnect", gap_seconds=30, previous_segment_id="seg-2",
        )
        pool5 = [
            make_candidate("rm_recon_snack_c", "host_recon", "snacks", t2 - 20, logit=2.2),
            *base_pool()[1:],
        ]
        events5 = old_events + (DealFeedbackEvent("d5", "rm_recon_snack_c", t2 - 10, 300.0),)
        c5 = self._commit("s5", "req-5", t2, switch_report, pool5, events5)

        self.assertFalse(c5.session_receipt.same_session)
        self.assertEqual(c5.session_receipt.boundary_reason, "category_changed")
        self.assertNotEqual(c5.session_receipt.session_id, c2.session_receipt.session_id)
        # The new session legitimately re-applies opening warmup.
        snack_epoch = next(
            r for r in self.ledger.freshness_service.load_freshness_epochs(["rm_recon_snack_c"])
        )
        self.assertGreater(float(snack_epoch["freshness_factor"]), 1.05)
        # Only the new room's own deal is in scope; previous beauty heat is excluded.
        self.assertEqual(int(snack_epoch["valid_deal_count"]), 1)
        # New logical session may settle its own newcomer guarantee, subject to budget.
        self.assertEqual(c5.quota_receipt.consumed_delta_by_bucket, {"tier_seed": 1})
        self.assertEqual(c5.quota_receipt.total_consumed, 2)
        self.assertTrue(c5.conservation.all_passed)

    def test_explicit_idempotency_key_dedupes_different_request_ids(self) -> None:
        c1 = self._commit("req-a", "req-a", T0, make_report("rep-1", "seg-1"), base_pool(),
                          idempotency_key="screen-retry-key-1")
        c2 = self._commit("req-b", "req-b", T0 + 1, make_report("rep-1", "seg-1"), base_pool(),
                          idempotency_key="screen-retry-key-1")
        self.assertTrue(c2.idempotent_replay)
        self.assertEqual(c2.slate_id, c1.slate_id)
        self.assertEqual(self.db.count_host_exposure_rows("viewer_session", "host_recon"), 1)

    def test_exposure_table_hard_dedup_ignores_identical_rows(self) -> None:
        # Storage-level guard: identical (host, viewer, room, exposed_ts) rows collapse.
        from live_room_rerank.host_window_limiter.contracts import HostExposureEvent
        from live_room_rerank.host_window_limiter.exposure_guard import persist_committed_exposures

        exposures = [
            HostExposureEvent("host_recon", "viewer_x", "rm_x", 1000, slate_id="slate-x"),
        ]
        persist_committed_exposures(self.db, exposures, window_seconds=3600)
        persist_committed_exposures(self.db, exposures, window_seconds=3600)
        self.assertEqual(self.db.count_host_exposure_rows("viewer_x", "host_recon"), 1)


class TestLegacyLedgerCompatibility(unittest.TestCase):
    """Old slate commits (pre-M8 schema/payload) must stay valid after upgrade."""

    OLD_SCHEMA = """
        CREATE TABLE freshness_epochs (
            room_id TEXT PRIMARY KEY, host_id TEXT NOT NULL, stream_start_ts INTEGER NOT NULL,
            last_request_ts INTEGER NOT NULL, freshness_factor REAL NOT NULL,
            valid_deal_count INTEGER NOT NULL, leaked_future_events INTEGER NOT NULL,
            epoch_version INTEGER NOT NULL, updated_at INTEGER NOT NULL
        );
        CREATE TABLE host_exposure_windows (
            exposure_id INTEGER PRIMARY KEY AUTOINCREMENT, host_id TEXT NOT NULL,
            viewer_id TEXT NOT NULL, room_id TEXT NOT NULL, exposed_ts INTEGER NOT NULL,
            window_start_ts INTEGER NOT NULL, window_end_ts INTEGER NOT NULL,
            window_version INTEGER NOT NULL, slate_id TEXT NOT NULL
        );
        CREATE INDEX idx_host_exp_lookup ON host_exposure_windows (host_id, viewer_id, exposed_ts);
        CREATE TABLE newcomer_quota_ledgers (
            plan_id TEXT NOT NULL, bucket_key TEXT NOT NULL, allocated_slots INTEGER NOT NULL,
            consumed_slots INTEGER NOT NULL, remaining_slots INTEGER NOT NULL,
            quota_version INTEGER NOT NULL, updated_at INTEGER NOT NULL,
            PRIMARY KEY (plan_id, bucket_key)
        );
        CREATE TABLE slate_commit_records (
            slate_id TEXT PRIMARY KEY, request_id TEXT NOT NULL, viewer_id TEXT NOT NULL,
            request_ts INTEGER NOT NULL, plan_id TEXT NOT NULL, freshness_epoch_max INTEGER NOT NULL,
            host_window_version INTEGER NOT NULL, quota_version INTEGER NOT NULL,
            slate_size INTEGER NOT NULL, newcomer_slots_filled INTEGER NOT NULL,
            conservation_passed INTEGER NOT NULL, digest_sha256 TEXT NOT NULL,
            payload_json TEXT NOT NULL, created_at INTEGER NOT NULL
        );
    """

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp.name) / "legacy.sqlite3"
        self._craft_legacy_database()
        self.db = LiveSlateDatabase(self.db_path)
        self.ledger = LiveSlateLedgerService(db=self.db, policy=load_rerank_policy())

    def tearDown(self) -> None:
        self.db.close()
        self.tmp.cleanup()

    def _craft_legacy_database(self) -> None:
        conn = sqlite3.connect(self.db_path)
        try:
            conn.executescript(self.OLD_SCHEMA)
            slate_id = "slate-oldreq-aaaaaaaa"
            payload = {
                "slate_id": slate_id,
                "request_id": "old-request",
                "viewer_id": "old-viewer",
                "request_ts": 1764840000,
                "plan_id": "plan-old",
                "freshness_epoch_max": 1,
                "host_window_version": 1,
                "quota_version": 1,
                "slate": {
                    "entries": [],
                    "metrics": {
                        "slate_size": 0, "positive_count": 0, "total_pool_positives": 0,
                        "has_positive_labels": False, "ndcg_at_k": 0.0, "recall_at_k": 0.0,
                        "precision_at_k": 0.0, "mrr": 0.0, "average_precision": 0.0,
                        "category_entropy": 0.0, "unique_categories": 0,
                        "max_window_category_count": 0, "consecutive_category_repeats": 0,
                    },
                    "category_counts": {},
                    "newcomer_slots_filled": 0,
                    "newcomer_usage_by_bucket": {},
                    "dropped_room_ids": [],
                    "constraint_satisfied": True,
                },
                "conservation": {
                    "slot_count_match": True, "unique_hosts_in_slate": True,
                    "quota_conservation_ok": True, "quota_usage_matches_slate": True,
                    "diversity_ok": True, "temporal_leak_blocked_count": 0,
                    "host_window_blocked_count": 0, "all_passed": True, "notes": [],
                },
                "quota_receipt": {
                    "plan_id": "plan-old", "quota_version": 1,
                    "consumed_delta_by_bucket": {}, "ledger_snapshot": {},
                    "total_allocated": 0, "total_consumed": 0, "total_remaining": 0,
                    "conservation_ok": True,
                },
                "leaked_event_ids": [],
            }
            digest = compute_canonical_digest(payload)
            conn.execute(
                """
                INSERT INTO slate_commit_records (
                    slate_id, request_id, viewer_id, request_ts, plan_id,
                    freshness_epoch_max, host_window_version, quota_version,
                    slate_size, newcomer_slots_filled, conservation_passed,
                    digest_sha256, payload_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    slate_id, "old-request", "old-viewer", 1764840000, "plan-old",
                    1, 1, 1, 0, 0, 1, digest,
                    json.dumps(payload, ensure_ascii=False, sort_keys=True), 1764840000,
                ),
            )
            conn.commit()
        finally:
            conn.close()

    def test_legacy_record_replays_with_same_digest_after_upgrade(self) -> None:
        listed = self.ledger.list_recent_commits(limit=10)
        self.assertEqual(len(listed), 1)
        self.assertEqual(listed[0]["slate_id"], "slate-oldreq-aaaaaaaa")
        self.assertTrue(listed[0]["conservation_passed"])

        replay = self.ledger.replay_and_audit("slate-oldreq-aaaaaaaa")
        self.assertTrue(replay.found)
        self.assertTrue(replay.digest_match)
        self.assertTrue(replay.conservation_passed)

        fetched = self.ledger.get_commit_record("slate-oldreq-aaaaaaaa")
        self.assertNotIn("session_attribution", fetched["payload"])

    def test_new_session_flow_works_on_upgraded_legacy_db(self) -> None:
        report = make_report("new-r1", "new-seg1", reported_ts=1764840100)
        inp = SlatePipelineInput(
            request_id="new-request", viewer_id="new-viewer", request_ts=1764840100,
            plan_id="plan-new", candidates=tuple(base_pool()),
            quota_buckets=(NewcomerQuotaBucket("tier_seed", weight=1.0),),
            total_reserved_slots=2, slate_size=4, session_report=report,
        )
        commit = self.ledger.execute_and_commit_slate(inp)
        self.assertTrue(commit.conservation.all_passed)
        self.assertIsNotNone(commit.session_receipt)
        self.assertEqual(commit.session_receipt.attribution, "first_segment")

        # The legacy record is still intact and verifiable.
        legacy_replay = self.ledger.replay_and_audit("slate-oldreq-aaaaaaaa")
        self.assertTrue(legacy_replay.digest_match)
        # Both records are now listed, newest first.
        listed = self.ledger.list_recent_commits(limit=10)
        self.assertEqual(len(listed), 2)
        self.assertEqual(listed[0]["slate_id"], commit.slate_id)


class TestLegacyDbWithDuplicateExposures(unittest.TestCase):
    def test_schema_upgrade_tolerates_duplicate_exposure_rows(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "dup.sqlite3"
            conn = sqlite3.connect(db_path)
            conn.executescript(TestLegacyLedgerCompatibility.OLD_SCHEMA)
            conn.execute(
                "INSERT INTO host_exposure_windows (host_id,viewer_id,room_id,exposed_ts,"
                "window_start_ts,window_end_ts,window_version,slate_id) VALUES (?,?,?,?,?,?,?,?)",
                ("h", "v", "r", 100, 0, 3600, 1, "s1"),
            )
            conn.execute(
                "INSERT INTO host_exposure_windows (host_id,viewer_id,room_id,exposed_ts,"
                "window_start_ts,window_end_ts,window_version,slate_id) VALUES (?,?,?,?,?,?,?,?)",
                ("h", "v", "r", 100, 0, 3600, 1, "s2"),
            )
            conn.commit()
            conn.close()

            # Opening with the new schema must not raise (unique index fallback).
            db = LiveSlateDatabase(db_path)
            try:
                self.assertIsNone(db.fetch_session_registry("anything"))
                self.assertEqual(db.count_host_exposure_rows("v", "h"), 2)
            finally:
                db.close()


class TestSessionScenarioRunnerAndSurfaces(unittest.TestCase):
    def test_sample_scenario_all_checks_pass(self) -> None:
        scenario = json.loads((SAMPLE_DIR / "session_reconnect_scenario.json").read_text("utf-8"))
        with tempfile.TemporaryDirectory() as tmp:
            result = run_session_reconnect_scenario(
                scenario, db_path=str(Path(tmp) / "scenario.sqlite3")
            )
        self.assertEqual(result["step_count"], 5)
        failed = {k: v for k, v in result["checks"].items() if not v}
        self.assertEqual(failed, {}, msg=f"Failing checks: {failed}")
        self.assertTrue(result["all_checks_passed"])

    def test_http_session_attribute_and_rerank_receipt(self) -> None:
        app = LiveRerankHttpApp(db_path=":memory:")
        payload1 = {
            "report_id": "http-rep-1", "host_id": "host_http", "segment_id": "http-seg-1",
            "room_id": "rm_http_a", "category": "beauty", "segment_start_ts": T0 - 600,
            "reported_ts": T0, "event_kind": "segment_start",
        }
        status, body = app.dispatch("POST", "/api/v1/session/attribute", payload1)
        self.assertEqual(status, 200)
        self.assertEqual(body["attribution"], "first_segment")
        session_id = body["session_id"]

        payload2 = {
            "report_id": "http-rep-2", "host_id": "host_http", "segment_id": "http-seg-2",
            "room_id": "rm_http_a", "category": "beauty", "segment_start_ts": T0 + 900,
            "reported_ts": T0 + 900, "event_kind": "reconnect", "gap_seconds": 30,
            "previous_segment_id": "http-seg-1",
        }
        status, body2 = app.dispatch("POST", "/api/v1/session/attribute", payload2)
        self.assertEqual(status, 200)
        self.assertTrue(body2["same_session"])
        self.assertEqual(body2["session_id"], session_id)

        status, detail = app.dispatch("GET", f"/api/v1/sessions/{session_id}")
        self.assertEqual(status, 200)
        self.assertEqual(detail["segment_count"], 2)

        status, missing = app.dispatch("GET", "/api/v1/sessions/does-not-exist")
        self.assertEqual(status, 404)

        # Rerank endpoint carries the session receipt and supports retry idempotency.
        cands = [c.to_dict() for c in base_pool()]
        rerank_payload = {
            "request_id": "http-sess-req", "viewer_id": "v_http", "request_ts": T0,
            "plan_id": "plan_http", "candidates": cands,
            "quota_buckets": [{"bucket_key": "tier_seed", "weight": 1.0, "max_slots": 2}],
            "total_reserved_slots": 2, "slate_size": 4,
            "session_report": payload1,
        }
        status, commit = app.dispatch("POST", "/api/v1/rerank", rerank_payload)
        self.assertEqual(status, 200)
        self.assertTrue(commit["conservation"]["all_passed"])
        self.assertIsNotNone(commit["session_attribution"])
        self.assertEqual(commit["session_attribution"]["session_id"], session_id)

        status, retry = app.dispatch("POST", "/api/v1/rerank", rerank_payload)
        self.assertEqual(status, 200)
        self.assertTrue(retry["idempotent_replay"])
        self.assertEqual(retry["slate_id"], commit["slate_id"])

        # Invalid report payload maps to 400.
        status, bad = app.dispatch("POST", "/api/v1/session/attribute", {"report_id": ""})
        self.assertEqual(status, 400)

    def test_cli_session_scenario_command(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli.main(["session", "scenario"])
        self.assertEqual(code, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["mode"], "session_scenario")
        self.assertTrue(data["all_checks_passed"], data["checks"])

    def test_cli_session_attribute_command(self) -> None:
        report_file = SAMPLE_DIR / "session_report_example.json"
        with tempfile.TemporaryDirectory() as tmp:
            db_file = str(Path(tmp) / "attr_cli.sqlite3")
            buf = io.StringIO()
            with redirect_stdout(buf):
                code = cli.main([
                    "session", "attribute", "--input", str(report_file), "--db-path", db_file,
                ])
            self.assertEqual(code, 0)
            data = json.loads(buf.getvalue())
            self.assertIn("receipt", data)
            self.assertIn("session", data)


if __name__ == "__main__":
    unittest.main()
