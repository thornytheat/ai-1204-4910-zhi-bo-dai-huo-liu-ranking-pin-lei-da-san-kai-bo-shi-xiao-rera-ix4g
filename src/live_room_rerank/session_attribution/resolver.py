"""Compatibility resolver entrypoint for M8 session attribution.

The canonical implementation lives in :mod:`live_room_rerank.session_attribution`;
this module re-exports the public adjudication surface for callers that use the
"resolver" naming convention.
"""

from __future__ import annotations

from .attribution_engine import (
    apply_session_clock_to_candidates,
    adjudicate_boundary,
    build_session_id,
    scope_session_feedback_events,
)
from .contracts import (
    SessionAttributionPolicy,
    SessionAttributionReceipt,
    SessionAttributionDecision,
    StreamSegmentReport,
)
from .service import SessionAttributionService, SessionJudge, SessionResolver, adjudicate_session

__all__ = [
    "SessionAttributionService",
    "SessionResolver",
    "SessionJudge",
    "adjudicate_session",
    "SessionAttributionPolicy",
    "StreamSegmentReport",
    "SessionAttributionReceipt",
    "SessionAttributionDecision",
    "adjudicate_boundary",
    "build_session_id",
    "scope_session_feedback_events",
    "apply_session_clock_to_candidates",
]
