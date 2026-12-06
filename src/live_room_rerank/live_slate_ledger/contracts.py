"""Public data contracts for M7 live slate commit ledger and conservation audit."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any

from live_room_rerank.category_dpp_reranker.contracts import RerankedLiveSlate
from live_room_rerank.gmv_watch_ranker.contracts import WelfordRunningStats
from live_room_rerank.host_window_limiter.contracts import HostExposureEvent
from live_room_rerank.newcomer_slot_booster.contracts import (
    NewcomerQuotaBucket,
    QuotaDecrementReceipt,
)
from live_room_rerank.position_ips_debiaser.contracts import RawRoomExposure
from live_room_rerank.session_attribution.contracts import (
    SessionAttributionReceipt,
    StreamSegmentReport,
)
from live_room_rerank.stream_freshness_decay.contracts import DealFeedbackEvent


@dataclass(frozen=True)
class SlatePipelineInput:
    """Complete request payload for one end-to-end live room reranking cycle."""

    request_id: str
    viewer_id: str
    request_ts: int
    plan_id: str
    candidates: tuple[RawRoomExposure, ...]
    feedback_events: tuple[DealFeedbackEvent, ...] = ()
    external_host_exposures: tuple[HostExposureEvent, ...] = ()
    quota_buckets: tuple[NewcomerQuotaBucket, ...] = ()
    total_reserved_slots: int | None = None
    slate_size: int | None = None
    use_channel_batch_calibration: bool = False
    # M8: optional disconnect/reconnect segment report. When present, the pipeline
    # adjudicates same-session vs new-session and applies one unified caliber to
    # freshness heat / quota / exposure receipts / ledger commit.
    session_report: StreamSegmentReport | None = None
    # Explicit idempotency key for full-screen retries; defaults to the
    # deterministic slate identity derived from request_id/viewer/request_ts.
    idempotency_key: str | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "SlatePipelineInput":
        cands = tuple(RawRoomExposure.from_dict(item) for item in raw.get("candidates", []))
        events = tuple(DealFeedbackEvent.from_dict(item) for item in raw.get("feedback_events", []))
        exposures = tuple(
            HostExposureEvent.from_dict(item) for item in raw.get("external_host_exposures", [])
        )
        buckets = tuple(
            NewcomerQuotaBucket.from_dict(item) for item in raw.get("quota_buckets", [])
        )
        reserved = raw.get("total_reserved_slots")
        slate_sz = raw.get("slate_size")
        session_raw = (
            raw.get("session_report")
            or raw.get("session")
            or raw.get("segment_report")
            or raw.get("reconnect_report")
        )
        session_report = (
            StreamSegmentReport.from_dict(session_raw)
            if isinstance(session_raw, dict) and session_raw
            else None
        )
        idem_key = raw.get("idempotency_key") or raw.get("idempotency") or raw.get("retry_key")
        return cls(
            request_id=str(raw["request_id"]),
            viewer_id=str(raw["viewer_id"]),
            request_ts=int(raw["request_ts"]),
            plan_id=str(raw.get("plan_id", "default-newcomer-plan")),
            candidates=cands,
            feedback_events=events,
            external_host_exposures=exposures,
            quota_buckets=buckets,
            total_reserved_slots=None if reserved is None else int(reserved),
            slate_size=None if slate_sz is None else int(slate_sz),
            use_channel_batch_calibration=bool(
                raw.get("use_channel_batch_calibration", False)
            ),
            session_report=session_report,
            idempotency_key=None if idem_key is None else str(idem_key),
        )


@dataclass(frozen=True)
class ConservationAudit:
    """Exact slot, host uniqueness, and newcomer quota conservation audit."""

    slot_count_match: bool
    unique_hosts_in_slate: bool
    quota_conservation_ok: bool
    quota_usage_matches_slate: bool
    diversity_ok: bool
    temporal_leak_blocked_count: int
    host_window_blocked_count: int
    all_passed: bool
    notes: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["notes"] = list(self.notes)
        return data

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "ConservationAudit":
        return cls(
            slot_count_match=bool(raw["slot_count_match"]),
            unique_hosts_in_slate=bool(raw["unique_hosts_in_slate"]),
            quota_conservation_ok=bool(raw["quota_conservation_ok"]),
            quota_usage_matches_slate=bool(raw["quota_usage_matches_slate"]),
            diversity_ok=bool(raw["diversity_ok"]),
            temporal_leak_blocked_count=int(raw["temporal_leak_blocked_count"]),
            host_window_blocked_count=int(raw["host_window_blocked_count"]),
            all_passed=bool(raw["all_passed"]),
            notes=tuple(raw.get("notes", ())),
        )


@dataclass(frozen=True)
class SlateCommitRecord:
    """Persisted live feed rerank commit record emitted by M7."""

    slate_id: str
    request_id: str
    viewer_id: str
    request_ts: int
    plan_id: str
    freshness_epoch_max: int
    host_window_version: int
    quota_version: int
    slate: RerankedLiveSlate
    conservation: ConservationAudit
    quota_receipt: QuotaDecrementReceipt
    ips_diagnostics: dict[str, Any]
    batch_feature_stats: tuple[WelfordRunningStats, ...]
    leaked_event_ids: tuple[str, ...]
    digest_sha256: str
    # M8 unified session attribution receipt (None for legacy/non-reconnect calls).
    session_receipt: SessionAttributionReceipt | None = None
    # True when this record was returned by an idempotent retry/replay rather
    # than executed anew (no quota decrement or exposure write occurred).
    idempotent_replay: bool = False
    # Per-session quota exemptions applied because the same logical session had
    # already settled the host guarantee (audit evidence for the receipt).
    session_quota_dedup: tuple[dict[str, Any], ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "slate_id": self.slate_id,
            "request_id": self.request_id,
            "viewer_id": self.viewer_id,
            "request_ts": self.request_ts,
            "plan_id": self.plan_id,
            "freshness_epoch_max": self.freshness_epoch_max,
            "host_window_version": self.host_window_version,
            "quota_version": self.quota_version,
            "slate": self.slate.to_dict(),
            "conservation": self.conservation.to_dict(),
            "quota_receipt": self.quota_receipt.to_dict(),
            "ips_diagnostics": dict(self.ips_diagnostics),
            "batch_feature_stats": [s.to_dict() for s in self.batch_feature_stats],
            "leaked_event_ids": list(self.leaked_event_ids),
            "digest_sha256": self.digest_sha256,
            "session_attribution": (
                self.session_receipt.to_dict() if self.session_receipt is not None else None
            ),
            "idempotent_replay": self.idempotent_replay,
            "session_quota_dedup": [dict(item) for item in self.session_quota_dedup],
        }


@dataclass(frozen=True)
class ReplayAuditReport:
    """Verification result when replaying a committed slate from SQLite WAL."""

    slate_id: str
    found: bool
    stored_digest: str
    recomputed_digest: str
    digest_match: bool
    conservation_passed: bool
    stored_quota_version: int
    current_quota_snapshot: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)
