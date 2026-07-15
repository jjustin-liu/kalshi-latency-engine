"""Kalshi's own live game feed — PRIMARY goal source.

Kalshi ingests RunningBall/Sportradar in-stadium scout data (sub-second, the
professional feed) and re-exposes it on the authenticated API via
`GET /live_data/batch?milestone_ids=...`. This is the same data that SETTLES the
KXWCGAME markets, so:
  - it is typically ahead of ESPN and TV broadcast,
  - false positives are near zero (settlement authority),
  - one request covers every tracked match.

`details` (observed live) carries:
  home_aggregate_score / away_aggregate_score  -> the score (goal = a bump)
  home_significant_events / away_significant_events -> [{event_type, player, time}]
  last_play {competitor, description, occurence_ts} -> play-by-play + event time
  half / match_status / status_text / time / status / winner

Goal detection = aggregate-score delta (unambiguous team attribution, incl. own
goals). Scorer name comes from the newest goal-type significant event. Extra-time
goals (half OT/ET) are flagged so the strategy can skip them — KXWCGAME settles
on regulation only.
"""

from __future__ import annotations

import asyncio
import logging

from ..engine.bus import SignalEvent, SignalKind
from .base import FeedAdapter

log = logging.getLogger(__name__)

GOAL_EVENT_TYPES = {"goal", "own_goal", "owngoal", "penalty_goal", "penalty", "goal_penalty"}
EXTRA_TIME_HALVES = {"ot", "et", "aet"}
# last_play phrases that flag a VAR review before the score officially reverts
VAR_KEYWORDS = {"var", "disallow", "no goal", "overturn", "goal cancel", "cancelled goal", "ruled out"}


class KalshiLiveFeed(FeedAdapter):
    name = "kalshi_live"

    def __init__(self, queue, matches, cfg, client):
        super().__init__(queue, matches, cfg)
        self.client = client
        self.poll_s = float(cfg.get("poll_secs", 2))
        # milestone_id -> match_key
        self.mid_match = {m.milestone_id: mk for mk, m in matches.items() if m.milestone_id}
        # milestone_id -> {"home": score, "away": score}
        self.scores: dict[str, dict[str, int]] = {}
        self._primed: set[str] = set()
        # milestone_id -> last last_play ts we emitted a VAR hint for (dedupe)
        self._last_var_ts: dict[str, object] = {}

    async def run(self) -> None:
        if self.client.auth is None:
            log.warning("kalshi_live needs auth (live_data is a private endpoint); adapter idle")
            return
        if not self.mid_match:
            log.warning("kalshi_live: no milestone ids for tracked matches; adapter idle")
            return
        log.info("kalshi_live polling %d milestones every %.1fs", len(self.mid_match), self.poll_s)
        while True:
            try:
                datas = await self.client.get_live_datas(list(self.mid_match))
                for ld in datas:
                    await self._handle(ld)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("kalshi_live poll error: %s", e)
            await asyncio.sleep(self.poll_s)

    async def _handle(self, ld: dict) -> None:
        mid = ld.get("milestone_id")
        match_key = self.mid_match.get(mid)
        if not match_key:
            return
        d = ld.get("details") or {}
        if d.get("status") not in ("live", None) and d.get("widget_status") != "live":
            return
        match = self.matches[match_key]
        half = str(d.get("half", "")).lower()
        extra_time = half in EXTRA_TIME_HALVES or "overtime" in str(d.get("match_status", "")).lower() \
            or "extra" in str(d.get("match_status", "")).lower()

        cur = {"home": _int(d.get("home_aggregate_score")), "away": _int(d.get("away_aggregate_score"))}
        prev = self.scores.get(mid)
        self.scores[mid] = cur

        if mid not in self._primed:
            self._primed.add(mid)
            return  # baseline only; don't fire on goals that predate startup

        # last_play often flags a VAR review before the score officially reverts —
        # emit it as an early warning so we can stand down / exit before the crater.
        lp = d.get("last_play") or {}
        lp_desc = str(lp.get("description", "")).lower()
        lp_ts = lp.get("occurence_ts")
        if lp_ts is not None and lp_ts != self._last_var_ts.get(mid) and any(k in lp_desc for k in VAR_KEYWORDS):
            self._last_var_ts[mid] = lp_ts
            await self.emit(SignalEvent(
                match_key=match_key, kind=SignalKind.VAR_REVIEW, source=self.name,
                team_code=None, confidence=0.8, detail=f"last_play={lp.get('description')!r}",
            ))

        for side in ("home", "away"):
            delta = cur[side] - (prev or {}).get(side, 0)
            team_code = match.side_code(side)
            if delta > 0:
                for _ in range(delta):
                    player = self._newest_goal_scorer(d, side)
                    detail = (f"score={cur['home']}-{cur['away']} half={d.get('half')} "
                              f"t={d.get('time')} extra_time={extra_time} "
                              f"last_play={lp.get('description')!r}@{lp.get('occurence_ts')}")
                    await self.emit(SignalEvent(
                        match_key=match_key, kind=SignalKind.GOAL_CONFIRMED, source=self.name,
                        team_code=team_code, player=player,
                        confidence=0.6 if extra_time else 0.99, detail=detail,
                    ))
            elif delta < 0:
                # aggregate score fell -> the settlement feed retracted a goal
                # (VAR overturn or scoring correction). Signal it so we exit fast.
                await self.emit(SignalEvent(
                    match_key=match_key, kind=SignalKind.GOAL_DISALLOWED, source=self.name,
                    team_code=team_code, confidence=0.99,
                    detail=f"score fell to {cur['home']}-{cur['away']} (was {(prev or {}).get(side)}) "
                           f"t={d.get('time')} last_play={lp.get('description')!r}",
                ))

    @staticmethod
    def _newest_goal_scorer(details: dict, side: str) -> str | None:
        events = details.get(f"{side}_significant_events") or []
        goals = [e for e in events if str(e.get("event_type", "")).lower() in GOAL_EVENT_TYPES]
        if not goals:
            return None
        # events carry a "time" like "23'"; take the latest by that minute
        def minute(e):
            t = str(e.get("time", "")).replace("'", "").split("+")[0]
            return int(t) if t.isdigit() else 0
        return goals[-1].get("player") or max(goals, key=minute).get("player")


def _int(v) -> int:
    try:
        return int(v)
    except (TypeError, ValueError):
        return 0
