"""Alias package for the M8 session attribution subsystem.

Canonical implementation: :mod:`live_room_rerank.session_attribution`.
This package exists so callers using the "reconnect session" naming can import
the same public contracts and service without a duplicate implementation.
"""

from __future__ import annotations

from live_room_rerank.session_attribution import (
    SessionAttributionPolicy,
    SessionAttributionReceipt,
    SessionAttributionService,
    SessionResolver,
    StreamSegmentReport,
    adjudicate_session,
)

# Domain-language aliases.
ReconnectSessionService = SessionAttributionService
SessionAttributionResolver = SessionAttributionService
ReconnectReport = StreamSegmentReport
SessionAttributionResult = SessionAttributionReceipt

__all__ = [
    "SessionAttributionService",
    "SessionResolver",
    "ReconnectSessionService",
    "SessionAttributionResolver",
    "SessionAttributionPolicy",
    "StreamSegmentReport",
    "ReconnectReport",
    "SessionAttributionReceipt",
    "SessionAttributionResult",
    "adjudicate_session",
]
