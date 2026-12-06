"""Pure session-attribution boundary engine.

The adjudication is intentionally deterministic and side-effect free: the
service layer loads prior registry state and persists the verdict, while this
module only encodes the boundary rule that every downstream caliber shares.

Boundary rule (the "场次归属边界"):

* A reported segment is the **same session (续场)** only when all continuity
  signals agree: same host, same category (subcategory when configured), the
  outage gap is within ``reconnect_gap_seconds`` whenever timing is known, the
  logical session lifetime cap is not exceeded, and there is no explicit
  restart marker. A room change (换房) alone does **not** sever the session when
  host + category stay continuous and the outage is short -- room is a delivery
  location, not a broadcast identity.
* Any hard boundary signal opens a **new session (新场)**: explicit restart,
  host change, category change (换品类 -- the heat-isolation axis), optional
  subcategory change, room change when ``allow_room_migration=False``, gap
  beyond the grace window, or session lifetime exceeded.
* A plain ``segment_start`` report with no reconnect semantics and no usable
  short-gap evidence is conservatively treated as a new broadcast.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any, Iterable

from live_room_rerank.stream_freshness_decay.contracts import DealFeedbackEvent

from .contracts import (
    ATTRIBUTION_FIRST,
    ATTRIBUTION_NEW,
    ATTRIBUTION_SAME,
    REASON_CATEGORY_CHANGED,
    REASON_DURATION_EXCEEDED,
    REASON_EXPLICIT_RESTART,
    REASON_FIRST_SEGMENT,
    REASON_GAP_EXCEEDED,
    REASON_HOST_CHANGED,
    REASON_NEW_SEGMENT,
    REASON_ROOM_CHANGED,
    REASON_ROOM_MIGRATION,
    REASON_SHORT_RECONNECT,
    REASON_SUBCATEGORY_CHANGED,
    SessionAttributionPolicy,
    StreamSegmentReport,
)


def build_session_id(host_id: str, segment_start_ts: int) -> str:
    """Deterministic logical session identifier for a freshly opened session."""
    return f"sess_{host_id}_{int(segment_start_ts)}"


def resolve_gap_seconds(
    report: StreamSegmentReport,
) -> int | None:
    """Resolve the outage gap with explicit value > previous end timestamp."""
    if report.gap_seconds is not None:
        return max(0, int(report.gap_seconds))
    if report.previous_end_ts is not None:
        return max(0, int(report.segment_start_ts) - int(report.previous_end_ts))
    return None


@dataclass(frozen=True)
class AttributionOutcome:
    """Pure adjudication result before persistence/receipt shaping."""

    attribution: str
    reason: str
    same_session: bool
    is_first_segment: bool
    session_id: str
    effective_session_start_ts: int
    gap_seconds: int | None
    room_migrated: bool
    segment_index: int
    segment_count: int
    session_room_ids: tuple[str, ...]
    carried_room_ids: tuple[str, ...]
    previous_room_id: str | None


def adjudicate_boundary(
    report: StreamSegmentReport,
    policy: SessionAttributionPolicy,
    *,
    prior_registry: dict[str, Any] | None,
    prior_segment: dict[str, Any] | None,
    now_ts: int,
) -> AttributionOutcome:
    """Apply the boundary rule against the latest known session for the host.

    ``prior_registry`` is the ``stream_session_registry`` row of the candidate
    predecessor session (resolved by upstream ids or latest-by-host);
    ``prior_segment`` is the row of its latest segment report.
    """
    policy.validate()
    gap = resolve_gap_seconds(report)

    # Explicit upstream boundary marker always wins (manual restart / new broadcast).
    if report.explicit_new_session or report.session_boundary in {
        "new",
        "new_session",
        "restart",
        "manual_restart",
        "explicit_new",
    }:
        session_id = report.session_id or build_session_id(report.host_id, report.segment_start_ts)
        return AttributionOutcome(
            attribution=ATTRIBUTION_NEW,
            reason=REASON_EXPLICIT_RESTART,
            same_session=False,
            is_first_segment=False,
            session_id=session_id,
            effective_session_start_ts=report.segment_start_ts,
            gap_seconds=gap,
            room_migrated=False,
            segment_index=1,
            segment_count=1,
            session_room_ids=(report.room_id,),
            carried_room_ids=(),
            previous_room_id=None,
        )

    if prior_registry is None:
        session_id = report.session_id or build_session_id(report.host_id, report.segment_start_ts)
        return AttributionOutcome(
            attribution=ATTRIBUTION_FIRST,
            reason=REASON_FIRST_SEGMENT,
            same_session=False,
            is_first_segment=True,
            session_id=session_id,
            effective_session_start_ts=report.segment_start_ts,
            gap_seconds=gap,
            room_migrated=False,
            segment_index=1,
            segment_count=1,
            session_room_ids=(report.room_id,),
            carried_room_ids=(),
            previous_room_id=None,
        )

    prior_host = str(prior_registry["host_id"])
    prior_category = str(prior_registry["category"])
    prior_subcategory = str(prior_registry.get("subcategory", "") or "")
    prior_room = str(prior_segment["room_id"]) if prior_segment is not None else str(
        prior_registry["last_room_id"]
    )
    prior_session_id = str(prior_registry["session_id"])
    prior_count = int(prior_registry["segment_count"])
    session_start = int(prior_registry["session_start_ts"])
    room_migrated = report.room_id != prior_room

    # ---- Hard boundary signals (each opens a new logical session) ----------
    if policy.require_same_host and report.host_id != prior_host:
        return _new_session_outcome(report, REASON_HOST_CHANGED, gap, room_migrated, prior_room)

    if policy.require_same_category and report.category != prior_category:
        # Category switch is the heat-isolation boundary: the restarted segment
        # must never inherit the previous category session's deal momentum.
        return _new_session_outcome(report, REASON_CATEGORY_CHANGED, gap, room_migrated, prior_room)

    if policy.require_same_subcategory and report.subcategory != prior_subcategory:
        return _new_session_outcome(
            report, REASON_SUBCATEGORY_CHANGED, gap, room_migrated, prior_room
        )

    if not policy.allow_room_migration and room_migrated:
        return _new_session_outcome(report, REASON_ROOM_CHANGED, gap, room_migrated, prior_room)

    if gap is not None and gap > int(policy.reconnect_gap_seconds):
        return _new_session_outcome(
            report, REASON_GAP_EXCEEDED, gap, room_migrated, prior_room
        )

    if (
        policy.max_session_duration_seconds > 0
        and report.segment_start_ts - session_start > policy.max_session_duration_seconds
    ):
        return _new_session_outcome(
            report, REASON_DURATION_EXCEEDED, gap, room_migrated, prior_room
        )

    # A plain fresh segment start without reconnect semantics / timing evidence
    # is a new broadcast rather than an unverified continuation.
    if not report.is_reconnect_event and gap is None:
        return _new_session_outcome(report, REASON_NEW_SEGMENT, gap, room_migrated, prior_room)

    # ---- Continuity accepted: short reconnect / verified short gap --------
    session_rooms: list[str] = []
    if prior_segment is not None:
        # The service passes the full segment list via prior_registry? We only have
        # the latest row here; the service enriches room ids through the registry
        # history when building the receipt. Keep the known predecessor room.
        session_rooms.append(prior_room)
    session_rooms.append(report.room_id)
    deduped_rooms = tuple(dict.fromkeys(session_rooms))

    reason = REASON_ROOM_MIGRATION if room_migrated else REASON_SHORT_RECONNECT
    return AttributionOutcome(
        attribution=ATTRIBUTION_SAME,
        reason=reason,
        same_session=True,
        is_first_segment=False,
        session_id=prior_session_id,
        # Continuous session clock: warmup/decay and heat window use the original
        # session start so a reconnect never re-grants opening warmup.
        effective_session_start_ts=session_start,
        gap_seconds=gap,
        room_migrated=room_migrated,
        segment_index=prior_count + 1,
        segment_count=prior_count + 1,
        session_room_ids=deduped_rooms,
        carried_room_ids=(prior_room,) if room_migrated and prior_room != report.room_id else (),
        previous_room_id=prior_room,
    )


def _new_session_outcome(
    report: StreamSegmentReport,
    reason: str,
    gap: int | None,
    room_migrated: bool,
    previous_room_id: str,
) -> AttributionOutcome:
    session_id = build_session_id(report.host_id, report.segment_start_ts)
    return AttributionOutcome(
        attribution=ATTRIBUTION_NEW,
        reason=reason,
        same_session=False,
        is_first_segment=False,
        session_id=session_id,
        # A genuinely new broadcast owns its own clock: warmup is legitimately
        # re-applied and prior-session heat must not carry.
        effective_session_start_ts=report.segment_start_ts,
        gap_seconds=gap,
        room_migrated=room_migrated,
        segment_index=1,
        segment_count=1,
        session_room_ids=(report.room_id,),
        carried_room_ids=(),
        previous_room_id=previous_room_id,
    )


def expand_session_room_ids(
    outcome: AttributionOutcome,
    prior_segments: Iterable[dict[str, Any]] | None,
    current_room_id: str,
) -> tuple[str, ...]:
    """Collect every room id ever used by the logical session (for heat scoping)."""
    rooms: list[str] = []
    if outcome.attribution == ATTRIBUTION_SAME and prior_segments:
        for seg in prior_segments:
            rooms.append(str(seg["room_id"]))
    rooms.append(current_room_id)
    return tuple(dict.fromkeys(rooms))


def scope_session_feedback_events(
    events: Iterable[DealFeedbackEvent],
    *,
    attribution: str,
    session_room_ids: tuple[str, ...],
    current_room_id: str,
) -> tuple[tuple[DealFeedbackEvent, ...], tuple[str, ...]]:
    """Scope deal heat events to the unified session caliber.

    * same session: keep every event whose room belongs to the logical session;
      events from predecessor rooms (换房续场) are re-keyed to the current
      segment room so M3's per-room momentum aggregation counts them, while the
      overridden session start keeps the causal window continuous.
    * new/first session: only the current segment room's events are in scope;
      M3's point-in-time cutoff against the fresh segment start additionally
      excludes any pre-restart events sharing the same room id.
    """
    scoped: list[DealFeedbackEvent] = []
    carried_ids: list[str] = []
    if attribution == ATTRIBUTION_SAME:
        session_rooms = set(session_room_ids)
        for ev in events:
            if ev.room_id not in session_rooms:
                continue
            if ev.room_id != current_room_id:
                scoped.append(replace(ev, room_id=current_room_id))
                carried_ids.append(ev.event_id)
            else:
                scoped.append(ev)
        return tuple(scoped), tuple(carried_ids)

    return (
        tuple(ev for ev in events if ev.room_id == current_room_id),
        (),
    )


def apply_session_clock_to_candidates(
    candidates: list[Any],
    *,
    host_id: str,
    current_room_id: str,
    effective_session_start_ts: int,
) -> list[Any]:
    """Override ``stream_start_ts`` on the attributed host's candidate(s).

    Matches the report's current room first; falls back to the host when the
    exact room is not present in the pool. Returns new frozen dataclass copies
    so upstream inputs are never mutated.
    """
    exact_matches = [
        c for c in candidates if getattr(c, "host_id", None) == host_id
        and getattr(c, "room_id", None) == current_room_id
    ]
    targets = exact_matches or [
        c for c in candidates if getattr(c, "host_id", None) == host_id
    ]
    target_ids = {id(c) for c in targets}
    adjusted: list[Any] = []
    for cand in candidates:
        if id(cand) in target_ids and getattr(cand, "stream_start_ts", None) != effective_session_start_ts:
            adjusted.append(replace(cand, stream_start_ts=int(effective_session_start_ts)))
        else:
            adjusted.append(cand)
    return adjusted
