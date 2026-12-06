"""M8 session_attribution: 场次归属裁定 (same-session vs new-session boundary).

Public facade for the reconnect session attribution subsystem. Cross-module
callers (notably ``live_slate_ledger``) should only import from this package,
its ``contracts`` or its ``service`` module, matching the repository DAG rule.
"""

from __future__ import annotations

from .attribution_engine import (
    apply_session_clock_to_candidates,
    adjudicate_boundary,
    build_session_id,
    scope_session_feedback_events,
)
from .contracts import (
    ATTRIBUTION_FIRST,
    ATTRIBUTION_NEW,
    ATTRIBUTION_SAME,
    REASON_CATEGORY_CHANGED,
    REASON_DUPLICATE_REPORT,
    REASON_EXPLICIT_RESTART,
    REASON_FIRST_SEGMENT,
    REASON_GAP_EXCEEDED,
    REASON_HOST_CHANGED,
    REASON_SHORT_RECONNECT,
    SegmentDescriptor,
    SessionAttributionDecision,
    SessionAttributionPolicy,
    SessionAttributionReceipt,
    SessionResolution,
    SessionReceipt,
    StreamSegmentReport,
)
from .service import (
    SessionAttributionService,
    SessionJudge,
    SessionResolver,
    adjudicate_session,
)

__all__ = [
    # Core service / convenience
    "SessionAttributionService",
    "SessionResolver",
    "SessionJudge",
    "adjudicate_session",
    # Contracts
    "SessionAttributionPolicy",
    "StreamSegmentReport",
    "SegmentDescriptor",
    "SessionAttributionReceipt",
    "SessionAttributionDecision",
    "SessionResolution",
    "SessionReceipt",
    # Pure engine helpers
    "adjudicate_boundary",
    "build_session_id",
    "scope_session_feedback_events",
    "apply_session_clock_to_candidates",
    # Verdict / reason constants
    "ATTRIBUTION_FIRST",
    "ATTRIBUTION_SAME",
    "ATTRIBUTION_NEW",
    "REASON_FIRST_SEGMENT",
    "REASON_DUPLICATE_REPORT",
    "REASON_EXPLICIT_RESTART",
    "REASON_HOST_CHANGED",
    "REASON_CATEGORY_CHANGED",
    "REASON_GAP_EXCEEDED",
    "REASON_SHORT_RECONNECT",
]
