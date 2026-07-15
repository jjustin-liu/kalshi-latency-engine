"""Signal event types flowing from feed adapters to the strategy."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import Enum


class SignalKind(Enum):
    GOAL_HINT = "goal_hint"            # something happened (odds lurch); team = likely scorer's team
    GOAL_CONFIRMED = "goal_confirmed"  # explicit score change from an events feed
    VAR_REVIEW = "var_review"
    GOAL_DISALLOWED = "goal_disallowed"


@dataclass
class SignalEvent:
    match_key: str
    kind: SignalKind
    source: str                  # adapter name: polymarket | sofascore | real_notif | kalshi_scores
    team_code: str | None = None  # Kalshi 3-letter code benefiting from the event
    player: str | None = None
    confidence: float = 1.0
    detail: str = ""
    mono_ns: int = field(default_factory=time.monotonic_ns)
    wall_ts: float = field(default_factory=time.time)
