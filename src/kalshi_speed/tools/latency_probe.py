"""In-run goal latency probe — the decisive test for the strategy.

Measures, per GOAL, the gap between when Kalshi's live_data feed reports the goal
(aggregate score change) and when the KXWCGAME moneyline orderbook actually
reprices. Positive lead = feed is AHEAD of the market = tradeable edge.

This is the goal analog of capture_pk.py. Point it at a match at kickoff:
  uv run python -m kalshi_speed.tools.latency_probe MILESTONE_ID KXWCGAME_EVENT_TICKER

Unlike penalties (feed lags — see progress.md), in-run goals are sudden and
unanticipated, so the orderbook has no reason to pre-move. This tool tells us
whether that's true, with numbers, before risking a dollar.
"""

from __future__ import annotations

import asyncio
import csv
import sys
import time
from decimal import Decimal

from dotenv import load_dotenv

from ..kalshi.client import KalshiAuth, KalshiClient
from ..kalshi.markets import parse_event_ticker

POLL_S = 0.3
REPRICE = Decimal("0.03")   # orderbook mid move that counts as "the market reacted"


def mid(b, a):
    return (Decimal(b) + Decimal(a)) / 2 if b and a else None


async def main() -> None:
    load_dotenv()
    milestone_id, event_ticker = sys.argv[1], sys.argv[2]
    parsed = parse_event_ticker(event_ticker)
    if not parsed:
        print(f"bad event ticker {event_ticker}"); return
    _, home_code, away_code = parsed
    c = KalshiClient(env="prod", auth=KalshiAuth.from_env())

    # market tickers for each side
    markets = await c.get_markets(event_ticker)
    side_ticker = {m["ticker"].rsplit("-", 1)[-1]: m["ticker"] for m in markets}
    print(f"home={home_code} away={away_code}  markets={side_ticker}\n")

    csv_path = f"data/goals_{event_ticker.split('-')[-1]}.csv"
    f = open(csv_path, "w", newline="")
    w = csv.writer(f)
    w.writerow(["wall_ts", "home_score", "away_score", "status", "time", "last_play",
                *(f"{code}_bid/{code}_ask" for code in side_ticker)])

    t0 = time.monotonic()
    scores = {"home": 0, "away": 0}
    primed = False
    # per pending goal: {"side","code","feed_t","baseline_mid","fired_price"}
    pending: list[dict] = []
    print(f"probing in-run goals -> {csv_path}\n{'time':>8}  event", flush=True)

    while time.monotonic() - t0 < 3 * 3600:
        loop = time.monotonic()
        try:
            ld, mkts = await asyncio.gather(
                c._request("GET", f"/live_data/milestone/{milestone_id}"),
                c.get_markets(event_ticker),
            )
        except Exception as e:
            print(f"+{time.monotonic()-t0:6.1f}s  poll error: {e}", flush=True)
            await asyncio.sleep(POLL_S); continue
        wall = time.time()
        d = ld["live_data"]["details"]
        tob = {m["ticker"].rsplit("-", 1)[-1]: (m.get("yes_bid_dollars"), m.get("yes_ask_dollars")) for m in mkts}
        cur = {"home": _int(d.get("home_aggregate_score")), "away": _int(d.get("away_aggregate_score"))}
        w.writerow([f"{wall:.3f}", cur["home"], cur["away"], d.get("status"), d.get("time"),
                    (d.get("last_play") or {}).get("description"),
                    *(f"{tob.get(code,(None,None))[0]}/{tob.get(code,(None,None))[1]}" for code in side_ticker)])
        f.flush()

        if not primed:
            scores = cur; primed = True
            await asyncio.sleep(POLL_S); continue

        # new goal detected via aggregate score delta
        for side in ("home", "away"):
            for _ in range(max(0, cur[side] - scores[side])):
                code = home_code if side == "home" else away_code
                base = mid(*tob.get(code, (None, None)))
                elapsed = time.monotonic() - t0
                pending.append({"side": side, "code": code, "feed_t": elapsed, "base": base})
                print(f"+{elapsed:6.1f}s  ⚽ FEED GOAL {code}  (score {cur['home']}-{cur['away']}, "
                      f"{d.get('time')})  baseline {code} mid={base}", flush=True)
        scores = cur

        # has the market repriced for any pending goal yet?
        for p in pending[:]:
            m = mid(*tob.get(p["code"], (None, None)))
            if m is None or p["base"] is None:
                continue
            if abs(m - p["base"]) >= REPRICE:
                lead = (time.monotonic() - t0) - p["feed_t"]
                tag = "FEED LED (edge!)" if lead > 0.5 else ("~simultaneous" if lead > -0.5 else "feed LAGGED")
                print(f"+{time.monotonic()-t0:6.1f}s  $$ {p['code']} repriced {p['base']}->{m:.2f}  "
                      f"| lead = {lead:+.1f}s  [{tag}]", flush=True)
                pending.remove(p)

        await asyncio.sleep(max(0.0, POLL_S - (time.monotonic() - loop)))

    f.close(); await c.aclose()


def _int(v):
    try:
        return int(v)
    except (TypeError, ValueError):
        return 0


if __name__ == "__main__":
    asyncio.run(main())
