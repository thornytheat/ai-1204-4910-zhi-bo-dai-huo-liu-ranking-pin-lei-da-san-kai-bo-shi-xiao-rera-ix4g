"""Service facade for M8 session attribution adjudication and registry state."""

from __future__ import annotations

from typing import Any

from live_room_rerank.core.slate_store_db import LiveSlateDatabase

from .attribution_engine import (
    adjudicate_boundary,
    expand_session_room_ids,
)
from .contracts import (
    ATTRIBUTION_SAME,
    SegmentDescriptor,
    SessionAttributionPolicy,
    SessionAttributionReceipt,
    StreamSegmentReport,
)


class SessionAttributionService:
    """Public entrypoint: adjudicate reconnect segment attribution with dedup.

    The service is the single owner of the ``stream_session_registry`` /
    ``stream_session_segments`` tables and produces the receipt consumed by M7
    so that freshness heat, newcomer quota, host frequency control and the
    final ledger all settle on the same ``session_id`` caliber.
    """

    def __init__(
        self,
        policy: SessionAttributionPolicy | LiveSlateDatabase | None = None,
        db: LiveSlateDatabase | None = None,
    ) -> None:
        # Tolerate both (policy, db) convention and a bare positional database.
        if isinstance(policy, LiveSlateDatabase):
            db = policy
            policy = None
        self.policy = policy or SessionAttributionPolicy()
        self.policy.validate()
        self.db = db

    @classmethod
    def from_policy(
        cls,
        policy_dict: dict[str, Any] | None,
        db: LiveSlateDatabase | None = None,
    ) -> "SessionAttributionService":
        return cls(policy=SessionAttributionPolicy.from_policy_dict(policy_dict), db=db)

    def adjudicate(self, report: StreamSegmentReport) -> SessionAttributionReceipt:
        """Adjudicate one segment report, persisting registry state idempotently.

        Repeated submissions with the same ``report_id`` (or the same physical
        ``segment_id`` under a new report id) return the original verdict flagged
        as ``duplicate_report=True`` and never append another segment row.
        """
        # Receipt business time follows the report clock so verdicts are
        # deterministic in replay/tests.
        decided_at = report.effective_reported_ts

        if self.db is not None:
            existing = self.db.fetch_session_segment_by_report(report.report_id)
            if existing is None:
                existing = self.db.fetch_session_segment_by_id(report.segment_id)
            if existing is not None:
                original = SessionAttributionReceipt.from_dict(existing["decision"])
                settled = existing.get("settled_slate_id") or original.settled_slate_id
                return original.as_duplicate(settled_slate_id=str(settled) if settled else None)

        prior_registry = self._load_prior_registry(report)
        prior_segment = self._latest_segment_row(prior_registry)

        outcome = adjudicate_boundary(
            report,
            self.policy,
            prior_registry=prior_registry,
            prior_segment=prior_segment,
            now_ts=decided_at,
        )

        prior_segments = (
            self.db.list_session_segments(str(prior_registry["session_id"]))
            if self.db is not None and prior_registry is not None
            else []
        )
        session_room_ids = expand_session_room_ids(
            outcome, prior_segments, report.room_id
        ) if outcome.attribution == ATTRIBUTION_SAME else outcome.session_room_ids
        carried_room_ids = tuple(
            room for room in session_room_ids if room != report.room_id
        ) if outcome.attribution == ATTRIBUTION_SAME else ()

        previous_descriptor = self._build_previous_descriptor(
            prior_registry, prior_segment
        )
        current_descriptor = SegmentDescriptor(
            report_id=report.report_id,
            segment_id=report.segment_id,
            host_id=report.host_id,
            room_id=report.room_id,
            category=report.category,
            subcategory=report.subcategory,
            segment_start_ts=int(report.segment_start_ts),
            reported_ts=report.effective_reported_ts,
            segment_index=outcome.segment_index,
        )

        receipt = SessionAttributionReceipt(
            rule_version=self.policy.rule_version,
            report_id=report.report_id,
            session_id=outcome.session_id,
            attribution=outcome.attribution,
            same_session=outcome.same_session,
            is_first_segment=outcome.is_first_segment,
            duplicate_report=False,
            boundary_reason=outcome.reason,
            decided_at=decided_at,
            gap_seconds=outcome.gap_seconds,
            effective_session_start_ts=outcome.effective_session_start_ts,
            segment_index=outcome.segment_index,
            segment_count=outcome.segment_count,
            room_migrated=outcome.room_migrated,
            current_segment=current_descriptor,
            previous_segment=previous_descriptor,
            session_room_ids=session_room_ids,
            carried_room_ids=carried_room_ids,
            settled_slate_id=None,
        )

        if self.db is not None:
            self._persist(report, receipt, outcome.segment_count, decided_at)

        return receipt

    def attribute_dict(self, raw_report: dict[str, Any]) -> dict[str, Any]:
        """Convenience JSON entrypoint used by the HTTP/CLI surfaces."""
        return self.adjudicate(StreamSegmentReport.from_dict(raw_report)).to_dict()

    # Naming alias for callers that prefer "resolve" terminology.
    resolve = adjudicate

    def get_session_detail(self, session_id: str) -> dict[str, Any] | None:
        """Return registry row plus ordered segment receipts for one session."""
        if self.db is None:
            return None
        registry = self.db.fetch_session_registry(session_id)
        if registry is None:
            return None
        segments = self.db.list_session_segments(session_id)
        return {
            "session": registry,
            "segment_count": len(segments),
            "segments": [
                {
                    "report_id": s["report_id"],
                    "segment_id": s["segment_id"],
                    "host_id": s["host_id"],
                    "room_id": s["room_id"],
                    "category": s["category"],
                    "segment_start_ts": s["segment_start_ts"],
                    "reported_ts": s["reported_ts"],
                    "gap_seconds": s["gap_seconds"],
                    "attribution": s["attribution"],
                    "boundary_reason": s["boundary_reason"],
                    "settled_slate_id": s["settled_slate_id"],
                }
                for s in segments
            ],
        }

    def link_settlement(self, receipt: SessionAttributionReceipt, slate_id: str) -> None:
        """Link the adjudicated report row to the committed final slate."""
        if self.db is None:
            return
        self.db.link_segment_settled_slate(receipt.report_id, slate_id)

    def already_settled_quota_buckets(self, session_id: str, host_id: str) -> set[str]:
        """Return quota buckets already settled for (session, host) once."""
        if self.db is None or not self.policy.quota_once_per_session:
            return set()
        rows = self.db.fetch_session_quota_settlements(session_id, host_id)
        return {str(r["bucket_key"]) for r in rows}

    def record_quota_settlements(self, rows: list[dict[str, Any]]) -> int:
        """Persist once-per-session host guarantee settlements (idempotent PK)."""
        if self.db is None or not self.policy.quota_once_per_session:
            return 0
        return self.db.insert_session_quota_settlements(rows)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _load_prior_registry(
        self, report: StreamSegmentReport
    ) -> dict[str, Any] | None:
        if self.db is None:
            return None
        if report.session_id:
            row = self.db.fetch_session_registry(report.session_id)
            if row is not None:
                return row
        if report.previous_session_id:
            row = self.db.fetch_session_registry(report.previous_session_id)
            if row is not None:
                return row
        if report.previous_segment_id:
            seg = self.db.fetch_session_segment_by_id(report.previous_segment_id)
            if seg is not None:
                return self.db.fetch_session_registry(str(seg["session_id"]))
        return self.db.fetch_latest_session_registry_by_host(report.host_id)

    def _latest_segment_row(self, registry: dict[str, Any] | None) -> dict[str, Any] | None:
        if self.db is None or registry is None:
            return None
        return self.db.fetch_session_segment_by_id(str(registry["last_segment_id"]))

    @staticmethod
    def _build_previous_descriptor(
        registry: dict[str, Any] | None,
        segment: dict[str, Any] | None,
    ) -> SegmentDescriptor | None:
        if registry is None:
            return None
        if segment is not None:
            return SegmentDescriptor(
                report_id=str(segment["report_id"]),
                segment_id=str(segment["segment_id"]),
                host_id=str(segment["host_id"]),
                room_id=str(segment["room_id"]),
                category=str(segment["category"]),
                subcategory=str(segment.get("subcategory", "") or ""),
                segment_start_ts=int(segment["segment_start_ts"]),
                reported_ts=int(segment["reported_ts"]),
                segment_index=int(registry["segment_count"]),
            )
        return SegmentDescriptor(
            report_id="",
            segment_id=str(registry["last_segment_id"]),
            host_id=str(registry["host_id"]),
            room_id=str(registry["last_room_id"]),
            category=str(registry["category"]),
            subcategory=str(registry.get("subcategory", "") or ""),
            segment_start_ts=int(registry["last_segment_start_ts"]),
            reported_ts=int(registry["last_seen_ts"]),
            segment_index=int(registry["segment_count"]),
        )

    def _persist(
        self,
        report: StreamSegmentReport,
        receipt: SessionAttributionReceipt,
        segment_count: int,
        decided_at: int,
    ) -> None:
        assert self.db is not None
        existing_registry = self.db.fetch_session_registry(receipt.session_id)
        if receipt.attribution == ATTRIBUTION_SAME and existing_registry is not None:
            registry_row = {
                "session_id": receipt.session_id,
                "host_id": report.host_id,
                "category": report.category,
                "subcategory": report.subcategory,
                "first_segment_id": str(existing_registry["first_segment_id"]),
                "first_room_id": str(existing_registry["first_room_id"]),
                "session_start_ts": int(existing_registry["session_start_ts"]),
                "last_segment_id": report.segment_id,
                "last_room_id": report.room_id,
                "last_segment_start_ts": report.segment_start_ts,
                "last_seen_ts": report.effective_reported_ts,
                "segment_count": segment_count,
                "rule_version": self.policy.rule_version,
                "created_at": int(existing_registry["created_at"]),
                "updated_at": decided_at,
            }
        else:
            registry_row = {
                "session_id": receipt.session_id,
                "host_id": report.host_id,
                "category": report.category,
                "subcategory": report.subcategory,
                "first_segment_id": report.segment_id,
                "first_room_id": report.room_id,
                "session_start_ts": receipt.effective_session_start_ts,
                "last_segment_id": report.segment_id,
                "last_room_id": report.room_id,
                "last_segment_start_ts": report.segment_start_ts,
                "last_seen_ts": report.effective_reported_ts,
                "segment_count": 1,
                "rule_version": self.policy.rule_version,
                "created_at": decided_at,
                "updated_at": decided_at,
            }
        self.db.upsert_session_registry(registry_row)
        self.db.insert_session_segment(
            {
                "report_id": report.report_id,
                "segment_id": report.segment_id,
                "session_id": receipt.session_id,
                "host_id": report.host_id,
                "room_id": report.room_id,
                "category": report.category,
                "subcategory": report.subcategory,
                "segment_start_ts": report.segment_start_ts,
                "reported_ts": report.effective_reported_ts,
                "gap_seconds": receipt.gap_seconds,
                "event_kind": report.event_kind,
                "attribution": receipt.attribution,
                "boundary_reason": receipt.boundary_reason,
                "settled_slate_id": None,
                "decision": receipt.to_dict(),
                "created_at": decided_at,
            }
        )


# Module-level convenience facade for lightweight callers/tests.
def adjudicate_session(
    report: StreamSegmentReport | dict[str, Any],
    db: LiveSlateDatabase | None = None,
    policy: SessionAttributionPolicy | dict[str, Any] | None = None,
) -> SessionAttributionReceipt:
    """Adjudicate a report with a throwaway or supplied service."""
    if isinstance(report, dict):
        report = StreamSegmentReport.from_dict(report)
    if isinstance(policy, SessionAttributionPolicy):
        svc = SessionAttributionService(policy=policy, db=db)
    else:
        svc = SessionAttributionService.from_policy(policy, db=db)
    return svc.adjudicate(report)


# Aliases following the naming used across the domain.
SessionResolver = SessionAttributionService
SessionJudge = SessionAttributionService

# Function-level naming aliases for lightweight callers/tests.
resolve_session_attribution = adjudicate_session
attribute_reconnect = adjudicate_session
adjudicate_reconnect = adjudicate_session
