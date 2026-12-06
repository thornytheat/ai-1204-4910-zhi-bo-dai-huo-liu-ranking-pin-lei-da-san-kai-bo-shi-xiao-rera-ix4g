"""Public data contracts for M8 session attribution (场次归属裁定).

The module adjudicates whether a stream disconnect/reconnect segment belongs to
the same logical broadcast session (``same_session`` / 续场) or starts a new one
(``new_session`` / 新场). Every downstream caliber -- freshness heat (M3),
newcomer guarantee quota (M6), host frequency control (M4) and the final slate
ledger (M7) -- consumes the same :class:`SessionAttributionReceipt`.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field, replace
from typing import Any

# Attribution verdicts for a reported segment relative to its predecessor.
ATTRIBUTION_FIRST = "first_segment"
ATTRIBUTION_SAME = "same_session"
ATTRIBUTION_NEW = "new_session"

# Adjudication reason codes (stable, persisted in receipts and audit trails).
REASON_FIRST_SEGMENT = "first_segment"
REASON_DUPLICATE_REPORT = "duplicate_report"
REASON_EXPLICIT_RESTART = "explicit_session_restart"
REASON_HOST_CHANGED = "host_changed"
REASON_CATEGORY_CHANGED = "category_changed"
REASON_SUBCATEGORY_CHANGED = "subcategory_changed"
REASON_ROOM_CHANGED = "room_changed"
REASON_GAP_EXCEEDED = "reconnect_gap_exceeded"
REASON_DURATION_EXCEEDED = "session_duration_exceeded"
REASON_SHORT_RECONNECT = "short_reconnect_continuation"
REASON_ROOM_MIGRATION = "room_migration_continuation"
REASON_NEW_SEGMENT = "new_segment_start"

VALID_ATTRIBUTIONS = (ATTRIBUTION_FIRST, ATTRIBUTION_SAME, ATTRIBUTION_NEW)
VALID_EVENT_KINDS = ("segment_start", "reconnect")


@dataclass(frozen=True)
class SessionAttributionPolicy:
    """Boundary thresholds for the session attribution rule engine."""

    rule_version: str = "2026.12-session-attribution-v1"
    # Maximum outage gap (seconds) for a reconnect to stay in the same session
    # when host/category continuity signals match.
    reconnect_gap_seconds: int = 300
    require_same_host: bool = True
    require_same_category: bool = True
    require_same_subcategory: bool = False
    # A host may migrate to another room (换房) while keeping host+category and a
    # short outage; the room id alone is not a session boundary.
    allow_room_migration: bool = True
    # Hard cap on logical session lifetime in seconds; 0 disables the cap.
    max_session_duration_seconds: int = 0
    # Settle a newcomer guarantee slot at most once per (session, host).
    quota_once_per_session: bool = True
    # Rely on the unique exposure dedup index / idempotent commit guard.
    exposure_dedup: bool = True

    def validate(self) -> None:
        if self.reconnect_gap_seconds < 0:
            raise ValueError("reconnect_gap_seconds must be >= 0")
        if self.max_session_duration_seconds < 0:
            raise ValueError("max_session_duration_seconds must be >= 0")
        if not self.rule_version:
            raise ValueError("rule_version must not be empty")

    @classmethod
    def from_policy_dict(cls, policy: dict[str, Any] | None) -> "SessionAttributionPolicy":
        sec = (policy or {}).get("session_attribution") or {}
        return cls(
            rule_version=str(sec.get("rule_version", cls.rule_version)),
            reconnect_gap_seconds=int(sec.get("reconnect_gap_seconds", 300)),
            require_same_host=bool(sec.get("require_same_host", True)),
            require_same_category=bool(sec.get("require_same_category", True)),
            require_same_subcategory=bool(sec.get("require_same_subcategory", False)),
            allow_room_migration=bool(sec.get("allow_room_migration", True)),
            max_session_duration_seconds=int(sec.get("max_session_duration_seconds", 0)),
            quota_once_per_session=bool(sec.get("quota_once_per_session", True)),
            exposure_dedup=bool(sec.get("exposure_dedup", True)),
        )


@dataclass(frozen=True)
class StreamSegmentReport:
    """Upstream report describing one stream segment start or a reconnect.

    ``report_id`` uniquely identifies a report submission (used to dedupe
    repeated reconnect reports). ``segment_id`` identifies the physical stream
    segment. Timestamps are unix seconds.
    """

    report_id: str
    host_id: str
    segment_id: str
    room_id: str
    category: str
    segment_start_ts: int
    reported_ts: int | None = None
    subcategory: str = ""
    # "segment_start" (a fresh broadcast segment) or "reconnect" (a drop/reconnect
    # of an ongoing broadcast; the event itself asserts a short interruption).
    event_kind: str = "segment_start"
    is_reconnect: bool = False
    # Explicit outage gap in seconds, or the previous segment end timestamp.
    gap_seconds: int | None = None
    previous_end_ts: int | None = None
    # Optional upstream-declared logical session / predecessor segment.
    session_id: str | None = None
    previous_session_id: str | None = None
    previous_segment_id: str | None = None
    # Upstream explicit boundary marker (manual restart / new broadcast).
    explicit_new_session: bool = False
    session_boundary: str = "auto"
    idempotency_key: str | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.report_id:
            raise ValueError("StreamSegmentReport.report_id is required")
        if not self.host_id:
            raise ValueError("StreamSegmentReport.host_id is required")
        if not self.segment_id:
            raise ValueError("StreamSegmentReport.segment_id is required")
        if not self.room_id:
            raise ValueError("StreamSegmentReport.room_id is required")
        if not self.category:
            raise ValueError("StreamSegmentReport.category is required")
        if int(self.segment_start_ts) < 0:
            raise ValueError("segment_start_ts must be >= 0")
        if self.event_kind not in VALID_EVENT_KINDS:
            raise ValueError(
                f"event_kind must be one of {VALID_EVENT_KINDS}, got {self.event_kind!r}"
            )
        if self.gap_seconds is not None and int(self.gap_seconds) < 0:
            raise ValueError("gap_seconds must be >= 0")

    @property
    def effective_reported_ts(self) -> int:
        return int(self.reported_ts if self.reported_ts is not None else self.segment_start_ts)

    @property
    def is_reconnect_event(self) -> bool:
        return self.is_reconnect or self.event_kind == "reconnect"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "StreamSegmentReport":
        # Accept nested {"report": {...}} envelopes and common key aliases so the
        # HTTP/JSON surface is tolerant of upstream naming variations.
        if "report" in raw and isinstance(raw["report"], dict) and "report_id" not in raw:
            raw = raw["report"]
        if "segment_report" in raw and isinstance(raw["segment_report"], dict):
            raw = {**raw["segment_report"], **{k: v for k, v in raw.items() if k != "segment_report"}}
        if "reconnect_report" in raw and isinstance(raw["reconnect_report"], dict):
            raw = {**raw["reconnect_report"], **{k: v for k, v in raw.items() if k != "reconnect_report"}}

        def pick(*keys: str, default: Any = None) -> Any:
            for key in keys:
                if key in raw and raw[key] is not None:
                    return raw[key]
            return default

        gap = pick("gap_seconds", "outage_gap_seconds", "disconnect_gap_seconds")
        prev_end = pick("previous_end_ts", "disconnect_ts", "stream_end_ts", "previous_segment_end_ts")
        return cls(
            report_id=str(pick("report_id", "reportId", "event_id", "reconnect_id") or ""),
            host_id=str(pick("host_id", "hostId", "anchor_id") or ""),
            segment_id=str(pick("segment_id", "segmentId", "stream_segment_id", "stream_id") or ""),
            room_id=str(pick("room_id", "roomId") or ""),
            category=str(pick("category", "category_name") or ""),
            segment_start_ts=int(pick("segment_start_ts", "stream_start_ts", "start_ts") or 0),
            reported_ts=None if pick("reported_ts", "report_ts", "event_ts", "reported_at") is None
            else int(pick("reported_ts", "report_ts", "event_ts", "reported_at")),
            subcategory=str(pick("subcategory", "sub_category") or ""),
            event_kind=str(pick("event_kind", "kind", "report_type") or "segment_start"),
            is_reconnect=bool(pick("is_reconnect", "reconnect", "is_reconnect_report", default=False)),
            gap_seconds=None if gap is None else int(gap),
            previous_end_ts=None if prev_end is None else int(prev_end),
            session_id=None if pick("session_id", "sessionId", "logical_session_id") is None
            else str(pick("session_id", "sessionId", "logical_session_id")),
            previous_session_id=None if pick("previous_session_id", "prev_session_id") is None
            else str(pick("previous_session_id", "prev_session_id")),
            previous_segment_id=None if pick("previous_segment_id", "prev_segment_id") is None
            else str(pick("previous_segment_id", "prev_segment_id")),
            explicit_new_session=bool(pick("explicit_new_session", "force_new_session", "new_session", default=False)),
            session_boundary=str(pick("session_boundary", "boundary", "restart_type") or "auto"),
            idempotency_key=None if pick("idempotency_key", "idempotency", "retry_key") is None
            else str(pick("idempotency_key", "idempotency", "retry_key")),
            extra={str(k): v for k, v in (raw.get("extra") or {}).items()},
        )


@dataclass(frozen=True)
class SegmentDescriptor:
    """Compact receipt descriptor for one segment of a logical session."""

    report_id: str
    segment_id: str
    host_id: str
    room_id: str
    category: str
    subcategory: str
    segment_start_ts: int
    reported_ts: int
    segment_index: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "SegmentDescriptor":
        return cls(**{k: raw[k] for k in cls.__dataclass_fields__ if k in raw})


@dataclass(frozen=True)
class SessionAttributionReceipt:
    """The unified session-attribution receipt written into every settlement.

    ``same_session`` is the single bool the ledger/quota/frequency/heat calibers
    all read: True means the current report continues ``previous_segment`` under
    ``session_id``; False means the report opens a new logical session (or is the
    first segment). ``duplicate_report`` marks a repeated report/submission that
    must not trigger any new quota deduction or exposure write.
    """

    rule_version: str
    report_id: str
    session_id: str
    attribution: str
    same_session: bool
    is_first_segment: bool
    duplicate_report: bool
    boundary_reason: str
    decided_at: int
    gap_seconds: int | None
    effective_session_start_ts: int
    segment_index: int
    segment_count: int
    room_migrated: bool
    current_segment: SegmentDescriptor
    previous_segment: SegmentDescriptor | None
    session_room_ids: tuple[str, ...]
    carried_room_ids: tuple[str, ...]
    settled_slate_id: str | None = None
    duplicate_of_report_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["session_room_ids"] = list(self.session_room_ids)
        data["carried_room_ids"] = list(self.carried_room_ids)
        return data

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "SessionAttributionReceipt":
        current = SegmentDescriptor.from_dict(raw["current_segment"])
        previous = (
            SegmentDescriptor.from_dict(raw["previous_segment"])
            if raw.get("previous_segment")
            else None
        )
        return cls(
            rule_version=str(raw["rule_version"]),
            report_id=str(raw["report_id"]),
            session_id=str(raw["session_id"]),
            attribution=str(raw["attribution"]),
            same_session=bool(raw["same_session"]),
            is_first_segment=bool(raw["is_first_segment"]),
            duplicate_report=bool(raw.get("duplicate_report", False)),
            boundary_reason=str(raw["boundary_reason"]),
            decided_at=int(raw["decided_at"]),
            gap_seconds=None if raw.get("gap_seconds") is None else int(raw["gap_seconds"]),
            effective_session_start_ts=int(raw["effective_session_start_ts"]),
            segment_index=int(raw["segment_index"]),
            segment_count=int(raw["segment_count"]),
            room_migrated=bool(raw.get("room_migrated", False)),
            current_segment=current,
            previous_segment=previous,
            session_room_ids=tuple(raw.get("session_room_ids", ())),
            carried_room_ids=tuple(raw.get("carried_room_ids", ())),
            settled_slate_id=None if raw.get("settled_slate_id") is None else str(raw["settled_slate_id"]),
            duplicate_of_report_id=(
                None
                if raw.get("duplicate_of_report_id") is None
                else str(raw["duplicate_of_report_id"])
            ),
        )

    def as_duplicate(self, *, settled_slate_id: str | None = None) -> "SessionAttributionReceipt":
        """Return the same verdict marked as a repeated report submission."""
        return replace(
            self,
            duplicate_report=True,
            boundary_reason=REASON_DUPLICATE_REPORT,
            settled_slate_id=self.settled_slate_id if settled_slate_id is None else settled_slate_id,
        )


# Descriptive aliases for callers that prefer decision/resolution terminology.
SessionAttributionDecision = SessionAttributionReceipt
SessionResolution = SessionAttributionReceipt
SessionReceipt = SessionAttributionReceipt
SegmentReport = StreamSegmentReport
ReconnectReport = StreamSegmentReport
