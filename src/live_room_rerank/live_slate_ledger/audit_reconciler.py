"""Cross-module live slate reconciliation, conservation audit, and replay verification.

M7 is the orchestration hub. Since the M8 session-attribution rule landed, every
settlement first adjudicates the reconnect segment into a unified
``session_id`` caliber:

* same-session continuations keep the original session clock (no re-granted
  opening warmup) and carry predecessor-segment deal heat across room migration;
* new sessions (category/host/gap/explicit boundary) use the fresh segment clock
  and never inherit the previous session's heat;
* duplicate reports and full-screen retries return the original committed record
  and perform no quota decrement or exposure write;
* per-(session, host) newcomer guarantee is settled at most once.

Legacy slate records written before M8 keep their exact payload/digest and remain
replayable: schema changes are additive and old rows are never rewritten.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import replace
from typing import Any

from live_room_rerank.category_dpp_reranker.contracts import RerankedLiveSlate
from live_room_rerank.category_dpp_reranker.service import CategoryDppRerankerService
from live_room_rerank.core.slate_store_db import LiveSlateDatabase
from live_room_rerank.gmv_watch_ranker.service import GmvWatchRankerService
from live_room_rerank.host_window_limiter.contracts import HostExposureEvent
from live_room_rerank.host_window_limiter.service import HostWindowLimiterService
from live_room_rerank.newcomer_slot_booster.contracts import (
    NewcomerQuotaBucket,
    QuotaDecrementReceipt,
)
from live_room_rerank.newcomer_slot_booster.service import NewcomerSlotBoosterService
from live_room_rerank.position_ips_debiaser.service import PositionIpsDebiasService
from live_room_rerank.session_attribution.attribution_engine import (
    apply_session_clock_to_candidates,
    scope_session_feedback_events,
)
from live_room_rerank.session_attribution.contracts import SessionAttributionReceipt
from live_room_rerank.session_attribution.service import SessionAttributionService
from live_room_rerank.stream_freshness_decay.service import StreamFreshnessDecayService

from .contracts import (
    ConservationAudit,
    ReplayAuditReport,
    SlateCommitRecord,
    SlatePipelineInput,
)


def compute_canonical_digest(payload: dict[str, Any]) -> str:
    """Compute deterministic SHA-256 digest over canonical JSON representation."""
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode(
        "utf-8"
    )
    return hashlib.sha256(encoded).hexdigest()


def build_slate_id(request_id: str, viewer_id: str, request_ts: int) -> str:
    """Construct a deterministic human-readable slate identifier."""
    suffix = hashlib.sha256(f"{request_id}|{viewer_id}|{request_ts}".encode("utf-8")).hexdigest()[:8]
    return f"slate-{request_id}-{suffix}"


def build_idempotency_key(pipeline_input: SlatePipelineInput, slate_id: str) -> str:
    """Resolve the settlement idempotency key (explicit key wins)."""
    if pipeline_input.idempotency_key:
        return str(pipeline_input.idempotency_key)
    return f"slate:{slate_id}"


def compute_request_fingerprint(pipeline_input: SlatePipelineInput) -> str:
    """Short deterministic fingerprint of the request identity/payload shape."""
    basis = json.dumps(
        {
            "request_id": pipeline_input.request_id,
            "viewer_id": pipeline_input.viewer_id,
            "request_ts": pipeline_input.request_ts,
            "candidate_rooms": sorted(c.room_id for c in pipeline_input.candidates),
            "session_report_id": (
                pipeline_input.session_report.report_id
                if pipeline_input.session_report is not None
                else None
            ),
        },
        ensure_ascii=False,
        sort_keys=True,
    )
    return hashlib.sha256(basis.encode("utf-8")).hexdigest()[:16]


def reconcile_slate_conservation(
    slate: RerankedLiveSlate,
    quota_receipt: QuotaDecrementReceipt,
    leaked_count: int,
    host_blocked_count: int,
    diversity_ok: bool,
) -> ConservationAudit:
    """Check slot conservation, host uniqueness, and exact newcomer quota reconciliation."""
    notes: list[str] = []
    sum_cats = sum(slate.category_counts.values())
    slot_count_match = len(slate.entries) == sum_cats
    if not slot_count_match:
        notes.append(f"Slate length {len(slate.entries)} != category sum {sum_cats}")

    hosts = [e.host_id for e in slate.entries]
    unique_hosts = len(hosts) == len(set(hosts))
    if not unique_hosts:
        notes.append("Duplicate host_id detected inside single committed slate")

    quota_usage_matches = (
        quota_receipt.consumed_delta_by_bucket == slate.newcomer_usage_by_bucket
        and sum(slate.newcomer_usage_by_bucket.values()) == slate.newcomer_slots_filled
    )
    if not quota_usage_matches:
        notes.append("Committed newcomer quota decrement diverges from slate filled buckets")

    if not quota_receipt.conservation_ok:
        notes.append("Quota ledger conservation check failed (allocated != consumed + remaining)")

    if not diversity_ok:
        notes.append("Category sliding window had to relax due to narrow candidate pool")

    all_passed = (
        slot_count_match
        and unique_hosts
        and quota_receipt.conservation_ok
        and quota_usage_matches
    )
    return ConservationAudit(
        slot_count_match=slot_count_match,
        unique_hosts_in_slate=unique_hosts,
        quota_conservation_ok=quota_receipt.conservation_ok,
        quota_usage_matches_slate=quota_usage_matches,
        diversity_ok=diversity_ok,
        temporal_leak_blocked_count=leaked_count,
        host_window_blocked_count=host_blocked_count,
        all_passed=all_passed,
        notes=tuple(notes),
    )


def _find_existing_commit(
    db: LiveSlateDatabase, idempotency_key: str, slate_id: str
) -> dict[str, Any] | None:
    """Locate a previously committed settlement by explicit key or slate identity."""
    key_row = db.fetch_slate_idempotency_key(idempotency_key)
    if key_row is not None:
        return db.fetch_slate_commit(str(key_row["slate_id"]))
    return db.fetch_slate_commit(slate_id)


def reconstruct_commit_record_from_stored(
    stored: dict[str, Any],
    *,
    idempotent_replay: bool,
    session_receipt: SessionAttributionReceipt | None = None,
) -> SlateCommitRecord:
    """Rebuild a SlateCommitRecord from a persisted row for idempotent replay."""
    payload = stored["payload"]
    if session_receipt is None and payload.get("session_attribution"):
        session_receipt = SessionAttributionReceipt.from_dict(payload["session_attribution"])
    return SlateCommitRecord(
        slate_id=str(stored["slate_id"]),
        request_id=str(stored["request_id"]),
        viewer_id=str(stored["viewer_id"]),
        request_ts=int(stored["request_ts"]),
        plan_id=str(stored["plan_id"]),
        freshness_epoch_max=int(stored["freshness_epoch_max"]),
        host_window_version=int(stored["host_window_version"]),
        quota_version=int(stored["quota_version"]),
        slate=RerankedLiveSlate.from_dict(payload["slate"]),
        conservation=ConservationAudit.from_dict(payload["conservation"]),
        quota_receipt=QuotaDecrementReceipt.from_dict(payload["quota_receipt"]),
        ips_diagnostics={},
        batch_feature_stats=(),
        leaked_event_ids=tuple(payload.get("leaked_event_ids", ())),
        digest_sha256=str(stored["digest_sha256"]),
        session_receipt=session_receipt,
        idempotent_replay=idempotent_replay,
        session_quota_dedup=tuple(payload.get("session_quota_dedup", ())),
    )


def _replay_session_receipt(
    session_service: SessionAttributionService | None,
    pipeline_input: SlatePipelineInput,
) -> SessionAttributionReceipt | None:
    """Best-effort adjudication of the attached report for a replay response."""
    if session_service is None or pipeline_input.session_report is None:
        return None
    return session_service.adjudicate(pipeline_input.session_report)


def _apply_session_quota_once(
    slate: RerankedLiveSlate,
    session_receipt: SessionAttributionReceipt,
    settled_buckets: set[str],
    slate_id: str,
    plan_id: str,
    request_ts: int,
) -> tuple[RerankedLiveSlate, list[dict[str, Any]], list[dict[str, Any]]]:
    """Exempt repeat same-session host slots from a second quota deduction.

    Returns the (possibly rebuilt) slate with quota usage re-consistent, the
    dedup audit notes, and the per-session settlement rows for newly filled
    reserved slots of the attributed host.
    """
    dedup_notes: list[dict[str, Any]] = []
    new_entries: list[Any] = []
    usage: dict[str, int] = {}
    filled = 0
    exempt_count = 0
    host_id = session_receipt.current_segment.host_id

    for entry in slate.entries:
        exempt = (
            entry.host_id == host_id
            and entry.filled_reserved_slot
            and entry.quota_bucket in settled_buckets
        )
        if exempt:
            exempt_count += 1
            dedup_notes.append(
                {
                    "session_id": session_receipt.session_id,
                    "host_id": entry.host_id,
                    "bucket_key": entry.quota_bucket,
                    "exempt_slots": 1,
                    "reason": "session_quota_already_settled",
                }
            )
            new_entry = replace(entry, filled_reserved_slot=False)
        else:
            new_entry = entry
        new_entries.append(new_entry)
        if new_entry.filled_reserved_slot:
            usage[new_entry.quota_bucket] = usage.get(new_entry.quota_bucket, 0) + 1
            filled += 1

    if exempt_count:
        slate = replace(
            slate,
            entries=tuple(new_entries),
            newcomer_usage_by_bucket=dict(sorted(usage.items())),
            newcomer_slots_filled=filled,
        )

    settlement_rows: list[dict[str, Any]] = [
        {
            "session_id": session_receipt.session_id,
            "host_id": entry.host_id,
            "bucket_key": entry.quota_bucket,
            "slots": 1,
            "slate_id": slate_id,
            "plan_id": plan_id,
            "created_at": request_ts,
        }
        for entry in slate.entries
        if entry.host_id == host_id and entry.filled_reserved_slot
    ]
    return slate, dedup_notes, settlement_rows


def execute_rerank_pipeline_and_commit(
    pipeline_input: SlatePipelineInput,
    db: LiveSlateDatabase,
    ips_service: PositionIpsDebiasService,
    ranker_service: GmvWatchRankerService,
    freshness_service: StreamFreshnessDecayService,
    limiter_service: HostWindowLimiterService,
    booster_service: NewcomerSlotBoosterService,
    reranker_service: CategoryDppRerankerService,
    session_service: SessionAttributionService | None = None,
) -> SlateCommitRecord:
    """Execute full M1 -> M2 -> M3 -> M4 -> M6 -> M5 -> M7 stateful propagation and commit."""
    slate_id = build_slate_id(
        pipeline_input.request_id, pipeline_input.viewer_id, pipeline_input.request_ts
    )
    idempotency_key = build_idempotency_key(pipeline_input, slate_id)
    fingerprint = compute_request_fingerprint(pipeline_input)

    # --- Idempotency guard 1: identical full-screen retry / repeated commit ---
    existing = _find_existing_commit(db, idempotency_key, slate_id)
    if existing is not None:
        replay_receipt = _replay_session_receipt(session_service, pipeline_input)
        return reconstruct_commit_record_from_stored(
            existing, idempotent_replay=True, session_receipt=replay_receipt
        )

    # --- M8: adjudicate session attribution before any downstream state change --
    session_receipt: SessionAttributionReceipt | None = None
    if session_service is not None and pipeline_input.session_report is not None:
        session_receipt = session_service.adjudicate(pipeline_input.session_report)
        # Duplicate reconnect report that already settled under another request id.
        if session_receipt.duplicate_report and session_receipt.settled_slate_id:
            duplicate_row = db.fetch_slate_commit(session_receipt.settled_slate_id)
            if duplicate_row is not None:
                return reconstruct_commit_record_from_stored(
                    duplicate_row, idempotent_replay=True, session_receipt=session_receipt
                )

    # --- Unified session caliber: continuous clock + scoped deal heat --------
    candidates: list[Any] = list(pipeline_input.candidates)
    feedback_events: list[Any] = list(pipeline_input.feedback_events)
    carried_heat_event_ids: tuple[str, ...] = ()
    if session_receipt is not None:
        candidates = apply_session_clock_to_candidates(
            candidates,
            host_id=session_receipt.current_segment.host_id,
            current_room_id=session_receipt.current_segment.room_id,
            effective_session_start_ts=session_receipt.effective_session_start_ts,
        )
        feedback_events, carried_heat_event_ids = scope_session_feedback_events(
            feedback_events,
            attribution=session_receipt.attribution,
            session_room_ids=session_receipt.session_room_ids,
            current_room_id=session_receipt.current_segment.room_id,
        )

    # M1: Position bias IPS debiasing & multi-channel calibration
    ips_report = ips_service.debias_candidates(
        list(candidates),
        use_channel_batch_calibration=pipeline_input.use_channel_batch_calibration,
    )
    ips_diag = ips_service.diagnose_position_bias(list(ips_report.signals))

    # M2: Multi-objective click/watch/GMV ranking
    ranking_res = ranker_service.score_candidates(list(ips_report.signals))

    # M3: Broadcast freshness half-life decay + future leakage guard (persists freshness_epochs)
    freshness_res = freshness_service.apply_freshness_decay(
        ranked_candidates=list(ranking_res.candidates),
        feedback_events=list(feedback_events),
        request_ts=pipeline_input.request_ts,
    )

    # M4: Host sliding exposure window & cooldown eligibility filter
    window_summary = limiter_service.filter_eligible_rooms(
        candidates=list(freshness_res.candidates),
        viewer_id=pipeline_input.viewer_id,
        request_ts=pipeline_input.request_ts,
        external_history=list(pipeline_input.external_host_exposures),
    )
    host_blocked_count = (
        window_summary.blocked_by_cap_count + window_summary.blocked_by_cooldown_count
    )

    # M6: Cold-start newcomer quota apportionment & candidate boost
    buckets = list(pipeline_input.quota_buckets)
    if not buckets:
        tiers = sorted({d.newcomer_tier for d in window_summary.decisions if d.is_newcomer})
        if tiers:
            buckets = [NewcomerQuotaBucket(bucket_key=t, weight=1.0) for t in tiers]

    quota_plan = booster_service.allocate_and_boost(
        plan_id=pipeline_input.plan_id,
        decisions=list(window_summary.decisions),
        buckets=buckets,
        request_ts=pipeline_input.request_ts,
        total_reserved_slots=pipeline_input.total_reserved_slots,
    )

    # M5: Category sliding-window DPP diversity rerank respecting newcomer quotas
    reranked_slate = reranker_service.rerank_slate(
        candidates=list(quota_plan.candidates),
        remaining_newcomer_by_bucket=quota_plan.remaining_by_bucket,
        slate_size_override=pipeline_input.slate_size,
    )
    diversity_audit = reranker_service.verify_window_diversity(list(reranked_slate.entries))

    # M8 quota caliber: a same logical session settles the host guarantee once.
    session_quota_dedup_notes: list[dict[str, Any]] = []
    session_quota_settlement_rows: list[dict[str, Any]] = []
    if session_receipt is not None and session_service is not None:
        settled_buckets = session_service.already_settled_quota_buckets(
            session_receipt.session_id, session_receipt.current_segment.host_id
        )
        reranked_slate, session_quota_dedup_notes, session_quota_settlement_rows = (
            _apply_session_quota_once(
                reranked_slate,
                session_receipt,
                settled_buckets,
                slate_id=slate_id,
                plan_id=pipeline_input.plan_id,
                request_ts=pipeline_input.request_ts,
            )
        )

    # Feedback 1: Decrement consumed newcomer quotas transactionally in SQLite WAL
    quota_receipt = booster_service.commit_quota_usage(
        plan_id=pipeline_input.plan_id,
        usage_by_bucket=reranked_slate.newcomer_usage_by_bucket,
        request_ts=pipeline_input.request_ts,
    )

    # Feedback 2: Persist committed slate exposures to host_exposure_windows in SQLite WAL
    new_exposures = [
        HostExposureEvent(
            host_id=entry.host_id,
            viewer_id=pipeline_input.viewer_id,
            room_id=entry.room_id,
            exposed_ts=pipeline_input.request_ts,
            slate_id=slate_id,
        )
        for entry in reranked_slate.entries
    ]
    new_window_version = limiter_service.record_host_exposures(new_exposures)

    # Reconcile conservation & persist commit record
    conservation = reconcile_slate_conservation(
        slate=reranked_slate,
        quota_receipt=quota_receipt,
        leaked_count=freshness_res.total_leaked_future_events,
        host_blocked_count=host_blocked_count,
        diversity_ok=bool(diversity_audit["diversity_ok"]),
    )

    canonical_payload = {
        "slate_id": slate_id,
        "request_id": pipeline_input.request_id,
        "viewer_id": pipeline_input.viewer_id,
        "request_ts": pipeline_input.request_ts,
        "plan_id": pipeline_input.plan_id,
        "freshness_epoch_max": freshness_res.max_epoch_version,
        "host_window_version": new_window_version,
        "quota_version": quota_receipt.quota_version,
        "slate": reranked_slate.to_dict(),
        "conservation": conservation.to_dict(),
        "quota_receipt": quota_receipt.to_dict(),
        "leaked_event_ids": list(freshness_res.leaked_event_ids),
        "session_attribution": (
            session_receipt.to_dict() if session_receipt is not None else None
        ),
        "session_quota_dedup": session_quota_dedup_notes,
        "carried_heat_event_ids": list(carried_heat_event_ids),
    }
    digest = compute_canonical_digest(canonical_payload)

    db.insert_slate_commit(
        {
            "slate_id": slate_id,
            "request_id": pipeline_input.request_id,
            "viewer_id": pipeline_input.viewer_id,
            "request_ts": pipeline_input.request_ts,
            "plan_id": pipeline_input.plan_id,
            "freshness_epoch_max": freshness_res.max_epoch_version,
            "host_window_version": new_window_version,
            "quota_version": quota_receipt.quota_version,
            "slate_size": len(reranked_slate.entries),
            "newcomer_slots_filled": reranked_slate.newcomer_slots_filled,
            "conservation_passed": conservation.all_passed,
            "digest_sha256": digest,
            "payload": canonical_payload,
            "created_at": pipeline_input.request_ts,
        }
    )

    # Persist settlement idempotency mapping and M8 session linkage.
    db.save_slate_idempotency_key(
        idempotency_key, slate_id, fingerprint, pipeline_input.request_ts
    )
    if session_receipt is not None and session_service is not None:
        session_service.link_settlement(session_receipt, slate_id)
        session_service.record_quota_settlements(session_quota_settlement_rows)

    return SlateCommitRecord(
        slate_id=slate_id,
        request_id=pipeline_input.request_id,
        viewer_id=pipeline_input.viewer_id,
        request_ts=pipeline_input.request_ts,
        plan_id=pipeline_input.plan_id,
        freshness_epoch_max=freshness_res.max_epoch_version,
        host_window_version=new_window_version,
        quota_version=quota_receipt.quota_version,
        slate=reranked_slate,
        conservation=conservation,
        quota_receipt=quota_receipt,
        ips_diagnostics=ips_diag,
        batch_feature_stats=ranking_res.feature_stats,
        leaked_event_ids=freshness_res.leaked_event_ids,
        digest_sha256=digest,
        session_receipt=session_receipt,
        idempotent_replay=False,
        session_quota_dedup=tuple(session_quota_dedup_notes),
    )


def verify_persisted_slate_replay(
    slate_id: str,
    db: LiveSlateDatabase,
    booster_service: NewcomerSlotBoosterService,
) -> ReplayAuditReport:
    """Reload a committed slate from SQLite WAL and verify its SHA-256 digest and conservation."""
    stored = db.fetch_slate_commit(slate_id)
    if stored is None:
        return ReplayAuditReport(
            slate_id=slate_id,
            found=False,
            stored_digest="",
            recomputed_digest="",
            digest_match=False,
            conservation_passed=False,
            stored_quota_version=0,
            current_quota_snapshot={},
        )
    recomputed = compute_canonical_digest(stored["payload"])
    quota_snap = booster_service.get_quota_snapshot(str(stored["plan_id"]))
    return ReplayAuditReport(
        slate_id=slate_id,
        found=True,
        stored_digest=str(stored["digest_sha256"]),
        recomputed_digest=recomputed,
        digest_match=(recomputed == str(stored["digest_sha256"])),
        conservation_passed=bool(stored["conservation_passed"]),
        stored_quota_version=int(stored["quota_version"]),
        current_quota_snapshot=quota_snap,
    )
