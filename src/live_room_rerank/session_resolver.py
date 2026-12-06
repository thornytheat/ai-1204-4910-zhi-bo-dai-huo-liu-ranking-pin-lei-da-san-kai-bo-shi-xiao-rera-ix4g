"""Top-level compatibility alias for the M8 session attribution subsystem.

Canonical package: :mod:`live_room_rerank.session_attribution`.
"""

from __future__ import annotations

from live_room_rerank.session_attribution import (
    ATTRIBUTION_FIRST,
    ATTRIBUTION_NEW,
    ATTRIBUTION_SAME,
    SessionAttributionDecision,
    SessionAttributionPolicy,
    SessionAttributionReceipt,
    SessionAttributionService,
    SessionJudge,
    SessionResolution,
    SessionReceipt,
    SessionResolver,
    StreamSegmentReport,
    adjudicate_session,
    adjudicate_boundary,
    build_session_id,
    scope_session_feedback_events,
    apply_session_clock_to_candidates,
)

__all__ = [
    "SessionAttributionService",
    "SessionResolver",
    "SessionJudge",
    "adjudicate_session",
    "SessionAttributionPolicy",
    "StreamSegmentReport",
    "SessionAttributionReceipt",
    "SessionAttributionDecision",
    "SessionResolution",
    "SessionReceipt",
    "adjudicate_boundary",
    "build_session_id",
    "scope_session_feedback_events",
    "apply_session_clock_to_candidates",
    "ATTRIBUTION_FIRST",
    "ATTRIBUTION_SAME",
    "ATTRIBUTION_NEW",
]
