"""RACE PROBE — the millisecond question: when our feed registers a goal, has the
market price ALREADY jumped, or not?

Two tight, independent, browser-free loops (no event-loop contention), each on a
keep-alive client (one DNS resolve, reused — robust to the transient DNS failures
that wiped capture_webfeed's tape):

  FEED   — Kalshi v1 live_data @ 0.05s. On ANY change logs which sub-field flipped
           (score / last_play / significant_events) with its wall time + occurence_ts,
           and marks GOAL the instant score ticks up OR last_play reads as a goal —
           whichever comes first (same logic the trader uses).
  PRICE  — all markets' yes bid/ask @ 0.08s. Logs each change with wall time.

Both stamp time.time() (wall) so FEED and PRICE rows align on one clock. After a
goal: gap = (first PRICE jump) - (our GOAL detect).
  gap > 0  -> we saw the goal BEFORE the price moved = a real window (execution/co-lo helps)
  gap <= 0 -> price moved first = we're FEED-BOUND (need a faster data source, not faster code)

  uv run python -m kalshi_speed.tools.race_probe MILESTONE_ID EVENTS [MINUTES]
    EVENTS = comma-separated, e.g. KXWCGAME-26JUL10ESPBEL,KXWCADVANCE-26JUL10ESPBEL
"""

from __future__ import annotations

import asyncio
import json
import sys
import time

import httpx

OUT = "data/race_probe.jsonl"
V1 = "https://api.elections.kalshi.com/v1"
UA = {"User-Agent": "Mozilla/5.0"}
NON_GOAL = ("goal kick", "goalkeep", "no goal", "disallow", "ruled out", "offside",
            "saved", "clear", "chance", "line", "post", "crossbar", "wide", "over the bar")

t0 = time.monotonic()
_fh = open(OUT, "a")


def rec(kind: str, **f) -> None:
    f.update(kind=kind, el=round(time.monotonic() - t0, 3), wall=time.time())
    _fh.write(json.dumps(f, default=str) + "\n")
    _fh.flush()


def is_goal_text(lp: str) -> bool:
    low = f" {lp.lower()} "
    return ((" goal " in low or "goal!" in low or "goal (" in low or " scores " in low or " scored " in low)
            and not any(x in low for x in NON_GOAL))


def occ_ts(lp) -> object:
    return lp.get("occurence_ts") if isinstance(lp, dict) else None


async def poll_feed(milestone_id: str, home: str, away: str, stop_at: float) -> None:
    url = f"{V1}/live_data/milestone/{milestone_id}"
    last_score = (None, None)
    last_lp = None
    last_sig = (None, None)
    acted = {"home": None, "away": None}   # last score we've GOAL-marked per side
    errs = 0
    async with httpx.AsyncClient(timeout=5, headers=UA,
                                 limits=httpx.Limits(max_keepalive_connections=4)) as h:
        while time.monotonic() < stop_at:
            loop = time.monotonic()
            try:
                d = (await h.get(url)).json()["live_data"]["details"]
                errs = 0
                hs, as_ = d.get("home_aggregate_score"), d.get("away_aggregate_score")
                lp = d.get("last_play")
                sig = (len(d.get("home_significant_events") or []),
                       len(d.get("away_significant_events") or []))
                # log each sub-field change separately, with occurence_ts if present
                if (hs, as_) != last_score:
                    rec("SCORE_CHANGE", home=hs, away=as_, prev=list(last_score))
                    last_score = (hs, as_)
                if lp != last_lp:
                    rec("LASTPLAY_CHANGE", last_play=str(lp)[:140], occ=occ_ts(lp),
                        is_goal=is_goal_text(str(lp)))
                    last_lp = lp
                if sig != last_sig:
                    rec("SIGEVENTS_CHANGE", home_n=sig[0], away_n=sig[1], prev=list(last_sig))
                    last_sig = sig
                # GOAL marker — earliest of score-tick or goal-text, per side, deduped
                for side, sc in (("home", hs), ("away", as_)):
                    if sc is None:
                        continue
                    text_goal = is_goal_text(str(lp)) and (home if side == "home" else away) in str(lp)
                    score_goal = acted[side] is not None and int(sc) > int(acted[side])
                    if acted[side] is None:
                        acted[side] = sc
                    elif score_goal or text_goal:
                        rec("GOAL_DETECT", side=side, source="score" if score_goal else "last_play",
                            score=f"{hs}-{as_}", occ=occ_ts(lp))
                        acted[side] = max(int(sc), int(acted[side]) + 1)
            except Exception as e:
                errs += 1
                if errs <= 3 or errs % 40 == 0:
                    rec("FEED_ERR", err=str(e)[:100], n=errs)
                if errs > 3:
                    await asyncio.sleep(0.2)   # brief backoff on sustained failure
            await asyncio.sleep(max(0.0, 0.05 - (time.monotonic() - loop)))


async def poll_prices(events_csv: str, stop_at: float) -> None:
    last: dict[str, tuple] = {}
    errs = 0
    async with httpx.AsyncClient(timeout=5, headers=UA,
                                 limits=httpx.Limits(max_keepalive_connections=4)) as h:
        while time.monotonic() < stop_at:
            loop = time.monotonic()
            try:
                r = await h.get(f"{V1}/events/",
                                params={"tickers": events_csv, "single_event_per_series": "false"})
                errs = 0
                for e in r.json().get("events", []):
                    for m in e.get("markets", []):
                        name = m.get("yes_sub_title")
                        cur = (m.get("yes_bid"), m.get("yes_ask"))
                        if last.get(name) != cur:
                            rec("PRICE_CHANGE", market=name, bid=cur[0], ask=cur[1],
                                prev=list(last.get(name) or (None, None)))
                            last[name] = cur
            except Exception as e:
                errs += 1
                if errs <= 3 or errs % 40 == 0:
                    rec("PRICE_ERR", err=str(e)[:100], n=errs)
                if errs > 3:
                    await asyncio.sleep(0.2)
            await asyncio.sleep(max(0.0, 0.08 - (time.monotonic() - loop)))


async def main() -> None:
    milestone_id, events_csv = sys.argv[1], sys.argv[2]
    minutes = float(sys.argv[3]) if len(sys.argv) > 3 else 120.0
    gamecode = events_csv.split(",")[0].split("-")[-1]
    home, away = gamecode[-6:-3], gamecode[-3:]
    stop_at = time.monotonic() + minutes * 60
    rec("START", milestone_id=milestone_id, events=events_csv, minutes=minutes, home=home, away=away)
    print(f"RACE PROBE up — feed@0.05s prices@0.08s, {home} vs {away}, {minutes}min -> {OUT}", flush=True)
    await asyncio.gather(poll_feed(milestone_id, home, away, stop_at),
                         poll_prices(events_csv, stop_at))
    rec("END")


if __name__ == "__main__":
    asyncio.run(main())
