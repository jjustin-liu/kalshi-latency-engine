"""ESPN scoreboard feed — primary goal CONFIRM + ENRICH source.

Why ESPN over Sofascore: fully public (no auth, no Cloudflare 403), reliable,
and it is one of Kalshi's own settlement sources for KXWCGAME — so our view of
"did a goal happen" matches the authority that settles the market.

One request to the scoreboard covers every live match:
  GET site.api.espn.com/apis/site/v2/sports/soccer/{league}/scoreboard

Goal detection = an increase in a team's aggregate score (unambiguous about who
benefits, including own goals). Scorer / penalty / own-goal / minute come from
the matching `competitions[].details[]` scoring play. Extra-time goals (period
>= 3) are flagged so the strategy can skip them — KXWCGAME settles on regulation
only.
"""

from __future__ import annotations

import asyncio
import logging
import time

import httpx

from ..engine.bus import SignalEvent, SignalKind
from ..kalshi.markets import teams_match
from .base import FeedAdapter

log = logging.getLogger(__name__)

UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")


class ESPNFeed(FeedAdapter):
    name = "espn"

    def __init__(self, queue, matches, cfg):
        super().__init__(queue, matches, cfg)
        self.league = cfg.get("league", "fifa.world")
        self.poll_s = float(cfg.get("poll_secs", 3))
        self.url = f"https://site.api.espn.com/apis/site/v2/sports/soccer/{self.league}/scoreboard"
        # espn event id -> match_key
        self.event_match: dict[str, str] = {}
        # espn event id -> {espn_team_id: kalshi_code}
        self.team_codes: dict[str, dict[str, str]] = {}
        # espn event id -> {espn_team_id: last_score}
        self.scores: dict[str, dict[str, int]] = {}
        self.seen_details: dict[str, set] = {}
        self._primed: set[str] = set()
        self._http = httpx.AsyncClient(
            headers={"User-Agent": UA, "Accept": "application/json"}, timeout=8.0
        )

    async def run(self) -> None:
        try:
            while True:
                try:
                    await self._poll()
                except Exception as e:
                    log.warning("espn poll error: %s", e)
                await asyncio.sleep(self.poll_s)
        finally:
            await self._http.aclose()

    async def _poll(self) -> None:
        r = await self._http.get(self.url)
        r.raise_for_status()
        for ev in r.json().get("events", []):
            await self._handle_event(ev)

    def _map_event(self, ev: dict) -> str | None:
        eid = ev["id"]
        comp = ev["competitions"][0]
        names = {c["team"]["id"]: c["team"].get("displayName") or c["team"].get("name", "")
                 for c in comp["competitors"]}
        for mk, match in self.matches.items():
            wanted = list(match.team_names.values())
            if len(wanted) < 2:
                continue
            got = list(names.values())
            if all(any(teams_match(w, g) for g in got) for w in wanted):
                codes = {}
                for tid, tname in names.items():
                    code = match.code_for_team_name(tname)
                    if code:
                        codes[tid] = code
                if len(codes) == 2:
                    self.event_match[eid] = mk
                    self.team_codes[eid] = codes
                    log.info("espn matched %s -> event %s (%s)", mk, eid, names)
                    return mk
        return None

    async def _handle_event(self, ev: dict) -> None:
        eid = ev["id"]
        state = ev.get("status", {}).get("type", {}).get("state")
        if state == "pre":
            return
        if eid not in self.event_match:
            if self._map_event(ev) is None:
                return
        match_key = self.event_match[eid]
        comp = ev["competitions"][0]
        period = ev.get("status", {}).get("period", 0)
        codes = self.team_codes[eid]

        cur_scores = {}
        for c in comp["competitors"]:
            try:
                cur_scores[c["team"]["id"]] = int(c.get("score") or 0)
            except (TypeError, ValueError):
                cur_scores[c["team"]["id"]] = 0

        details = comp.get("details", [])
        prev = self.scores.get(eid)
        self.scores[eid] = cur_scores

        if eid not in self._primed:
            # first sighting: baseline scores + mark existing plays seen, no signal
            self._primed.add(eid)
            self.seen_details[eid] = {self._detail_key(d) for d in details}
            return

        for tid, score in cur_scores.items():
            before = (prev or {}).get(tid, 0)
            bumps = score - before
            for _ in range(max(0, bumps)):
                await self._emit_goal(match_key, eid, tid, codes, details, period)

    async def _emit_goal(self, match_key, eid, tid, codes, details, period) -> None:
        team_code = codes.get(tid)
        enrich = self._newest_unseen_scoring_play(eid, details)
        player = own = pen = minute = None
        extra_time = period >= 3
        if enrich is not None:
            player = ", ".join(a.get("displayName", "") for a in enrich.get("athletesInvolved", []) or []) or None
            own = enrich.get("ownGoal")
            pen = enrich.get("penaltyKick")
            minute = enrich.get("clock", {}).get("displayValue")
        detail = f"min={minute} own={own} pen={pen} extra_time={extra_time}"
        await self.emit(SignalEvent(
            match_key=match_key, kind=SignalKind.GOAL_CONFIRMED, source=self.name,
            team_code=team_code, player=player,
            confidence=0.6 if extra_time else 0.99, detail=detail,
        ))

    def _newest_unseen_scoring_play(self, eid: str, details: list) -> dict | None:
        seen = self.seen_details.setdefault(eid, set())
        goals = [d for d in details if d.get("scoringPlay")]
        goals.sort(key=lambda d: d.get("clock", {}).get("value", 0))
        for d in reversed(goals):
            k = self._detail_key(d)
            if k not in seen:
                seen.add(k)
                return d
        return None

    @staticmethod
    def _detail_key(d: dict) -> tuple:
        return (
            d.get("type", {}).get("id"),
            d.get("clock", {}).get("value"),
            d.get("team", {}).get("id"),
            tuple(a.get("id") for a in d.get("athletesInvolved", []) or []),
        )
