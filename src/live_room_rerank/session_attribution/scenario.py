"""Application-level narrative scenario runner for the M8 session attribution rule.

Runs the canonical failure-mode scenario end to end through M7:

1. first broadcast segment settles a newcomer guarantee slot;
2. a short reconnect (with a room migration but same host+category) is adjudicated
   as the same session -- continuous warmup clock, carried heat, quota once/session;
3. an exact full-screen retry is idempotent;
4. a duplicate reconnect report under a new request id is idempotent;
5. a category-switch restart opens a new session and isolates prior heat.

The runner returns machine-readable step receipts plus explicit invariant checks,
and is used by the ``cli session scenario`` command and the regression tests.
"""

from __future__ import annotations

import copy
from pathlib import Path
from typing import Any

from live_room_rerank.core.slate_store_db import LiveSlateDatabase, load_rerank_policy
from live_room_rerank.live_slate_ledger.contracts import SlatePipelineInput
from live_room_rerank.live_slate_ledger.service import LiveSlateLedgerService
from live_room_rerank.newcomer_slot_booster.contracts import NewcomerQuotaBucket
from live_room_rerank.position_ips_debiaser.contracts import RawRoomExposure
from live_room_rerank.session_attribution.contracts import StreamSegmentReport
from live_room_rerank.stream_freshness_decay.contracts import DealFeedbackEvent


def deep_merge_policy(base: dict[str, Any], overrides: dict[str, Any]) -> dict[str, Any]:
    """Deep-merge a scenario policy override dict onto the loaded policy."""
    merged = copy.deepcopy(base)
    for key, value in (overrides or {}).items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            merged[key] = deep_merge_policy(merged[key], value)
        else:
            merged[key] = copy.deepcopy(value)
    return merged


def _build_input(step: dict[str, Any], scenario: dict[str, Any]) -> SlatePipelineInput:
    report = StreamSegmentReport.from_dict(step["report"])
    candidates = tuple(RawRoomExposure.from_dict(c) for c in step.get("candidates", []))
    events = tuple(DealFeedbackEvent.from_dict(e) for e in step.get("feedback_events", []))
    buckets = tuple(NewcomerQuotaBucket.from_dict(b) for b in scenario.get("quota_buckets", []))
    return SlatePipelineInput(
        request_id=str(step["request_id"]),
        viewer_id=str(step.get("viewer_id", scenario.get("viewer_id", "viewer_scenario"))),
        request_ts=int(step["request_ts"]),
        plan_id=str(scenario["plan_id"]),
        candidates=candidates,
        feedback_events=events,
        quota_buckets=buckets,
        total_reserved_slots=(
            None
            if scenario.get("total_reserved_slots") is None
            else int(scenario["total_reserved_slots"])
        ),
        slate_size=step.get("slate_size", scenario.get("slate_size")),
        session_report=report,
        idempotency_key=step.get("idempotency_key"),
    )


def run_session_reconnect_scenario(
    scenario: dict[str, Any],
    db_path: str | Path = ":memory:",
    policy: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Execute every scenario step and evaluate the cross-caliber invariants."""
    base_policy = policy if policy is not None else load_rerank_policy()
    effective_policy = deep_merge_policy(base_policy, scenario.get("policy_overrides") or {})
    db = LiveSlateDatabase(db_path=db_path)
    ledger = LiveSlateLedgerService(db=db, policy=effective_policy)

    viewer_id = str(scenario.get("viewer_id", "viewer_scenario"))
    host_id = str(scenario.get("host_id", "host_recon"))
    step_results: list[dict[str, Any]] = []
    commits_by_slate: dict[str, Any] = {}

    for step in scenario.get("steps", []):
        pipeline_in = _build_input(step, scenario)
        commit = ledger.execute_and_commit_slate(pipeline_in)
        commits_by_slate[commit.slate_id] = commit
        receipt = commit.session_receipt
        current_room = (
            receipt.current_segment.room_id
            if receipt is not None
            else (step["report"].get("room_id") if isinstance(step.get("report"), dict) else None)
        )
        epoch_rows = (
            ledger.freshness_service.load_freshness_epochs([str(current_room)])
            if current_room
            else []
        )
        step_results.append(
            {
                "step_id": step.get("step_id"),
                "request_id": commit.request_id,
                "slate_id": commit.slate_id,
                "idempotent_replay": commit.idempotent_replay,
                "attribution": receipt.attribution if receipt else None,
                "same_session": receipt.same_session if receipt else None,
                "duplicate_report": receipt.duplicate_report if receipt else None,
                "boundary_reason": receipt.boundary_reason if receipt else None,
                "session_id": receipt.session_id if receipt else None,
                "effective_session_start_ts": (
                    receipt.effective_session_start_ts if receipt else None
                ),
                "quota_delta_by_bucket": dict(commit.quota_receipt.consumed_delta_by_bucket),
                "quota_total_consumed": commit.quota_receipt.total_consumed,
                "quota_total_remaining": commit.quota_receipt.total_remaining,
                "conservation_all_passed": commit.conservation.all_passed,
                "session_quota_dedup": [dict(item) for item in commit.session_quota_dedup],
                "host_exposure_rows": db.count_host_exposure_rows(viewer_id, host_id),
                "epoch_for_current_room": [
                    {
                        "room_id": r["room_id"],
                        "stream_start_ts": int(r["stream_start_ts"]),
                        "freshness_factor": float(r["freshness_factor"]),
                        "valid_deal_count": int(r["valid_deal_count"]),
                    }
                    for r in epoch_rows
                ],
            }
        )

    # Digest replay for every distinct committed slate.
    replays = {
        slate_id: ledger.replay_and_audit(slate_id).to_dict()
        for slate_id in commits_by_slate
    }
    quota_snapshot = ledger.booster_service.get_quota_snapshot(str(scenario["plan_id"]))

    checks = _evaluate_checks(scenario, step_results, replays, quota_snapshot)
    if str(db_path) == ":memory:":
        db.close()
    return {
        "scenario_id": scenario.get("scenario_id"),
        "title": scenario.get("title"),
        "mode": "session_scenario",
        "step_count": len(step_results),
        "steps": step_results,
        "replays": replays,
        "final_quota_snapshot": quota_snapshot,
        "checks": checks,
        "all_checks_passed": all(bool(v) for v in checks.values()),
    }


def _step(results: list[dict[str, Any]], step_id: str) -> dict[str, Any]:
    for item in results:
        if item["step_id"] == step_id:
            return item
    raise KeyError(f"Missing scenario step: {step_id}")


def _evaluate_checks(
    scenario: dict[str, Any],
    results: list[dict[str, Any]],
    replays: dict[str, dict[str, Any]],
    quota_snapshot: dict[str, Any],
) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    s1 = _step(results, "seg1_first")
    s2 = _step(results, "seg2_reconnect_same_session")
    s3 = _step(results, "seg3_full_screen_retry")
    s4 = _step(results, "seg4_duplicate_report")
    s5 = _step(results, "seg5_category_switch_new_session")

    checks["first_segment_receipt"] = s1["attribution"] == "first_segment"
    checks["short_reconnect_is_same_session"] = bool(s2["same_session"]) and (
        s2["boundary_reason"]
        in {"short_reconnect_continuation", "room_migration_continuation"}
    )
    checks["same_session_id_linked"] = s2["session_id"] == s1["session_id"]
    checks["continuous_session_clock_no_warmup_reset"] = (
        s2["effective_session_start_ts"] == s1["effective_session_start_ts"]
        and bool(s2["epoch_for_current_room"])
        and float(s2["epoch_for_current_room"][0]["freshness_factor"]) < 1.0
    )
    checks["same_session_quota_not_redispatched"] = (
        s2["quota_delta_by_bucket"] == {}
        and s2["quota_total_consumed"] == s1["quota_total_consumed"]
        and len(s2["session_quota_dedup"]) >= 1
    )
    checks["full_screen_retry_idempotent"] = (
        s3["idempotent_replay"] is True
        and s3["slate_id"] == s2["slate_id"]
        and s3["quota_total_consumed"] == s2["quota_total_consumed"]
        and s3["host_exposure_rows"] == s2["host_exposure_rows"]
    )
    checks["duplicate_report_idempotent"] = (
        s4["idempotent_replay"] is True
        and s4["slate_id"] == s2["slate_id"]
        and s4["duplicate_report"] is True
        and s4["quota_total_consumed"] == s2["quota_total_consumed"]
        and s4["host_exposure_rows"] == s2["host_exposure_rows"]
    )
    checks["category_switch_opens_new_session"] = (
        s5["same_session"] is False
        and s5["boundary_reason"] == "category_changed"
        and s5["session_id"] != s2["session_id"]
    )
    checks["new_session_fresh_clock_and_heat_isolation"] = (
        bool(s5["epoch_for_current_room"])
        and float(s5["epoch_for_current_room"][0]["freshness_factor"]) > 1.05
        and int(s5["epoch_for_current_room"][0]["valid_deal_count"]) == 1
    )
    checks["quota_conservation_final"] = bool(quota_snapshot.get("total_allocated") == 2) and (
        int(quota_snapshot.get("total_consumed", 0)) == 2
        and int(quota_snapshot.get("total_remaining", 0)) == 0
    )
    checks["all_commits_conservation_passed"] = all(
        item["conservation_all_passed"] for item in results
    )
    checks["all_unique_slates_digest_match"] = all(
        rep["digest_match"] and rep["found"] for rep in replays.values()
    )
    return checks
