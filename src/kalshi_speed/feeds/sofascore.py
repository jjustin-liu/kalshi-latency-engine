"""Sofascore incident poller (unofficial API — polite single-match polling).

Role: CONFIRM + ENRICH. Emits goal_confirmed with scorer, resolves own goals by
score delta (robust vs. incident side conventions), and surfaces VAR reviews.

Endpoints:
  GET /api/v1/sport/football/events/live         -> find live event ids for our matches
  GET /api/v1/event/{id}/incidents               -> goals/cards/VAR for one match
"""

from __future__ import annotations

import asyncio
import logging
import random
import time

import httpx

from ..engine.bus import SignalEvent, SignalKind
from ..kalshi.markets import teams_match
from .base import FeedAdapter

log = logging.getLogger(__name__)

BASE = "https://api.sofascore.com/api/v1"
UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")

DISALLOW_CLASSES = {"goalnotawarded", "goalcancelled", "goaldisallowed", "penaltynotawarded"}


class SofascoreFeed(FeedAdapter):
    name = "sofascore"

    def __init__(self, queue, matches, cfg):
        super().__init__(queue, matches, cfg)
        self.live_poll = float(cfg.get("live_list_poll_secs", 60))
        self.incident_poll = float(cfg.get("incident_poll_secs", 5))
        # match_key -> sofascore event id
        self.event_ids: dict[str, int] = {}
        # match_key -> (home_score, away_score) last seen
        self.scores: dict[str, tuple[int, int]] = {}
        # match_key -> {home_is: team_code}
        self.side_codes: dict[str, dict[str, str | None]] = {}
        self.seen_incidents: dict[str, set] = {}
        self._http = httpx.AsyncClient(
            headers={"User-Agent": UA, "Accept": "application/json"},
            timeout=8.0,
        )
        self._backoff = 0.0

    async def run(self) -> None:
        pollers: dict[str, asyncio.Task] = {}
        try:
            while True:
                try:
                    await self._discover_live()
                except Exception as e:
                    log.warning("sofascore live-list error: %s", e)
                for mk, eid in self.event_ids.items():
                    if mk not in pollers or pollers[mk].done():
                        pollers[mk] = asyncio.create_task(self._poll_match(mk, eid))
                await asyncio.sleep(self.live_poll)
        finally:
            for t in pollers.values():
                t.cancel()
            await self._http.aclose()

    async def _get(self, path: str) -> dict | None:
        if self._backoff > time.monotonic():
            return None
        r = await self._http.get(BASE + path)
        if r.status_code in (403, 429, 503):
            wait = 30 + random.uniform(0, 30)
            self._backoff = time.monotonic() + wait
            log.warning("sofascore %s on %s; backing off %.0fs", r.status_code, path, wait)
            return None
        r.raise_for_status()
        return r.json()

    async def _discover_live(self) -> None:
        missing = [mk for mk in self.matches if mk not in self.event_ids]
        if not missing:
            return
        data = await self._get("/sport/football/events/live")
        if not data:
            return
        for ev in data.get("events", []):
            home = ev.get("homeTeam", {}).get("name", "")
            away = ev.get("awayTeam", {}).get("name", "")
            for mk in missing:
                match = self.matches[mk]
                names = list(match.team_names.values())
                if len(names) < 2:
                    continue
                if (teams_match(home, names[0]) and teams_match(away, names[1])) or \
                   (teams_match(home, names[1]) and teams_match(away, names[0])):
                    self.event_ids[mk] = ev["id"]
                    self.side_codes[mk] = {
                        "home": match.code_for_team_name(home),
                        "away": match.code_for_team_name(away),
                    }
                    hs = ev.get("homeScore", {}).get("current", 0) or 0
                    as_ = ev.get("awayScore", {}).get("current", 0) or 0
                    self.scores[mk] = (hs, as_)
                    log.info("sofascore matched %s -> event %s (%s vs %s, %d-%d)",
                             mk, ev["id"], home, away, hs, as_)

    async def _poll_match(self, match_key: str, event_id: int) -> None:
        self.seen_incidents.setdefault(match_key, set())
        # Prime seen-set so we don't fire on goals that happened before startup
        first = True
        while True:
            try:
                data = await self._get(f"/event/{event_id}/incidents")
                if data:
                    events = self._handle_incidents(match_key, data.get("incidents", []), prime=first)
                    first = False
                    for ev in events:
                        await self.emit(ev)
            except Exception as e:
                log.warning("sofascore poll error for %s: %s", match_key, e)
            await asyncio.sleep(self.incident_poll + random.uniform(0, 1))

    def _handle_incidents(self, match_key: str, incidents: list[dict], prime: bool) -> list[SignalEvent]:
        out: list[SignalEvent] = []
        seen = self.seen_incidents[match_key]
        sides = self.side_codes.get(match_key, {})
        # incidents come newest-first; process oldest-first
        for inc in reversed(incidents):
            key = (inc.get("incidentType"), inc.get("id") or (inc.get("time"), inc.get("addedTime")))
            if key in seen:
                continue
            seen.add(key)
            if prime:
                # record score baseline from primed goal incidents, don't signal
                if inc.get("incidentType") == "goal":
                    hs, as_ = inc.get("homeScore"), inc.get("awayScore")
                    if hs is not None and as_ is not None:
                        self.scores[match_key] = (hs, as_)
                continue
            itype = (inc.get("incidentType") or "").lower()
            iclass = (inc.get("incidentClass") or "").lower()
            if itype == "goal":
                team_code = self._benefiting_team(match_key, inc, sides)
                player = (inc.get("player") or {}).get("name")
                out.append(SignalEvent(
                    match_key=match_key, kind=SignalKind.GOAL_CONFIRMED, source=self.name,
                    team_code=team_code, player=player, confidence=0.98,
                    detail=f"minute={inc.get('time')} class={iclass}",
                ))
            elif itype == "vardecision":
                kind = SignalKind.GOAL_DISALLOWED if iclass in DISALLOW_CLASSES else SignalKind.VAR_REVIEW
                team_code = self._side_code(sides, inc.get("isHome"))
                out.append(SignalEvent(
                    match_key=match_key, kind=kind, source=self.name,
                    team_code=team_code, confidence=0.9, detail=f"var class={iclass}",
                ))
        return out

    def _benefiting_team(self, match_key: str, inc: dict, sides: dict) -> str | None:
        """Prefer score delta (robust for own goals); fall back to incident side."""
        hs, as_ = inc.get("homeScore"), inc.get("awayScore")
        prev = self.scores.get(match_key)
        if hs is not None and as_ is not None and prev is not None:
            self.scores[match_key] = (hs, as_)
            if hs > prev[0]:
                return sides.get("home")
            if as_ > prev[1]:
                return sides.get("away")
        is_home = inc.get("isHome")
        own_goal = (inc.get("incidentClass") or "").lower() == "owngoal"
        if is_home is None:
            return None
        side = ("away" if is_home else "home") if own_goal else ("home" if is_home else "away")
        return sides.get(side)

    @staticmethod
    def _side_code(sides: dict, is_home) -> str | None:
        if is_home is None:
            return None
        return sides.get("home" if is_home else "away")
