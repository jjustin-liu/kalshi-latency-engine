"""MULTI-FEED RACE — the only lever left for the reaction snipe: is any PUBLIC feed
faster than Kalshi's own v1 at registering a goal? If one leads by ~0.5s+, we repoint
the trader's detection at it (like we did authed-v2 -> unauth-v1) and can beat Kalshi's
own market instead of chasing it.

Races, on one shared wall clock, two independent keep-alive loops:
  KALSHI  — api.elections.kalshi.com/v1 live_data (score + last_play), 0.1s.
  ESPN    — site.api.espn.com fifa.world scoreboard (score for our match), 1.0s
            (ESPN's own update granularity is coarse; 1s avoids its rate limit).

Each logs a row ONLY when its score (or Kalshi last_play) changes, stamped with wall
time. Post-goal: gap = (ESPN score-change wall) - (Kalshi score-change wall).
  gap > 0  -> Kalshi led (ESPN slower, no help — same as before).
  gap < 0  -> ESPN led Kalshi -> a faster public source EXISTS -> repoint detection.

  uv run python -m kalshi_speed.tools.feedrace MILESTONE_ID HOME ESPN_NAME_SUBSTR [MIN]
    e.g. feedrace d8a4c769-... FRA "France" 180   (HOME = 3-letter feed code side)
"""

from __future__ import annotations

import asyncio
import json
import sys
import time

import httpx

OUT = "data/feedrace.jsonl"
V1 = "https://api.elections.kalshi.com/v1/live_data/milestone"
ESPN = "https://site.api.espn.com/apis/site/v2/sports/soccer/fifa.world/scoreboard"
UA = {"User-Agent": "Mozilla/5.0"}

t0 = time.monotonic()
_fh = open(OUT, "a")


def rec(kind: str, **f) -> None:
    f.update(kind=kind, el=round(time.monotonic() - t0, 3), wall=time.time())
    _fh.write(json.dumps(f, default=str) + "\n")
    _fh.flush()


async def poll_kalshi(mid: str, stop_at: float) -> None:
    url = f"{V1}/{mid}"
    last = None
    errs = 0
    async with httpx.AsyncClient(timeout=5, headers=UA,
                                 limits=httpx.Limits(max_keepalive_connections=2)) as h:
        while time.monotonic() < stop_at:
            loop = time.monotonic()
            try:
                d = (await h.get(url)).json()["live_data"]["details"]
                errs = 0
                sig = (d.get("home_aggregate_score"), d.get("away_aggregate_score"), d.get("last_play"))
                if sig != last:
                    rec("KALSHI", home=d.get("home_aggregate_score"), away=d.get("away_aggregate_score"),
                        last_play=str(d.get("last_play"))[:120], status=d.get("status"))
                    last = sig
            except Exception as e:
                errs += 1
                if errs <= 3 or errs % 50 == 0:
                    rec("KALSHI_ERR", err=str(e)[:80])
                if errs > 3:
                    await asyncio.sleep(0.3)
            await asyncio.sleep(max(0.0, 0.1 - (time.monotonic() - loop)))


async def poll_espn(name_sub: str, stop_at: float) -> None:
    last = None
    errs = 0
    async with httpx.AsyncClient(timeout=8, headers=UA,
                                 limits=httpx.Limits(max_keepalive_connections=2)) as h:
        while time.monotonic() < stop_at:
            loop = time.monotonic()
            try:
                j = (await h.get(ESPN)).json()
                errs = 0
                ev = next((e for e in j.get("events", []) if name_sub in e.get("name", "")), None)
                if ev:
                    comp = ev["competitions"][0]["competitors"]
                    score = {c["team"]["abbreviation"]: c.get("score") for c in comp}
                    clock = ev.get("status", {}).get("displayClock")
                    sig = tuple(sorted(score.items()))
                    if sig != last:
                        rec("ESPN", score=score, clock=clock,
                            state=ev.get("status", {}).get("type", {}).get("state"))
                        last = sig
            except Exception as e:
                errs += 1
                if errs <= 3 or errs % 20 == 0:
                    rec("ESPN_ERR", err=str(e)[:80])
                if errs > 3:
                    await asyncio.sleep(2.0)
            await asyncio.sleep(max(0.0, 1.0 - (time.monotonic() - loop)))


async def main() -> None:
    mid, home, espn_name = sys.argv[1], sys.argv[2], sys.argv[3]
    minutes = float(sys.argv[4]) if len(sys.argv) > 4 else 180.0
    stop_at = time.monotonic() + minutes * 60
    rec("START", milestone=mid, home=home, espn_name=espn_name, minutes=minutes)
    print(f"FEED RACE up — Kalshi v1 @0.1s vs ESPN @1s ({espn_name}), {minutes}min -> {OUT}", flush=True)
    await asyncio.gather(poll_kalshi(mid, stop_at), poll_espn(espn_name, stop_at))
    rec("END")


if __name__ == "__main__":
    asyncio.run(main())
