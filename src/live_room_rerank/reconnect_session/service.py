"""Alias service module for reconnect_session."""

from __future__ import annotations

from live_room_rerank.session_attribution.service import (
    SessionAttributionService,
    SessionJudge,
    SessionResolver,
    adjudicate_session,
)

ReconnectSessionService = SessionAttributionService

__all__ = [
    "SessionAttributionService",
    "SessionResolver",
    "SessionJudge",
    "ReconnectSessionService",
    "adjudicate_session",
]
