"""LIVE soccer goal-momentum trader — REAL MONEY.

On a goal, buys the scoring team's regulation-winner line at ~$10 BEFORE the
spike (IOC, capped at pre-goal ask + chase so we never chase a spike that
already happened), then SELLS into the reprice (target), with a stop-loss for a
VAR overturn / reversal and a time-stop. This tests the momentum thesis: catch
part of a gradual reprice without needing to win a latency race.

  uv run python -m kalshi_speed.tools.goal_momentum_live MILESTONE_ID EVENT_TICKER

Hard caps: buy-only entry, <=$10/goal, entry price <= 0.90, IOC, one position at
a time, total spend cap. Prints the full round-trip.
"""

from __future__ import annotations

import asyncio
import sys
import time
from collections import deque
from decimal import ROUND_DOWN, Decimal

from dotenv import load_dotenv

from ..kalshi.client import KalshiAuth, KalshiClient
from ..kalshi.markets import parse_event_ticker

POLL_S = 0.35
TRADE_DOLLARS = Decimal("10")
CHASE = Decimal("0.05")        # willing to pay pre-goal ask + this to grab the early move
MAX_ENTRY = Decimal("0.90")    # never enter above this
TARGET = Decimal("0.06")       # sell when bid >= entry + this (capture the spike)
STOP = Decimal("0.06")         # sell if bid <= entry - this (VAR overturn / reversal)
MAX_HOLD = 90.0                # seconds, then exit regardless
TOTAL_CAP = Decimal("18")


def mid_ask(m):
    return m.get("yes_ask_dollars")


async def market_for(c, event, code):
    for m in await c.get_markets(event):
        if m["ticker"].rsplit("-", 1)[-1] == code:
            return m
    return None


async def main() -> None:
    load_dotenv()
    milestone_id, event = sys.argv[1], sys.argv[2]
    parsed = parse_event_ticker(event)
    home_code, away_code = parsed[1], parsed[2]
    c = KalshiClient(env="prod", auth=KalshiAuth.from_env())
    if c.auth is None:
        print("no auth — abort"); return

    bal_str = "?"
    for _ in range(10):  # tolerate transient API blips at startup
        try:
            bal_str = (await c.get_balance()).get("balance_dollars"); break
        except Exception as e:
            print(f"startup balance retry ({e})...", flush=True); await asyncio.sleep(3)
    print(f"LIVE goal-momentum — REAL MONEY. balance ${bal_str}. home={home_code} away={away_code}")
    print(f"caps: ${TRADE_DOLLARS}/goal, entry<=${MAX_ENTRY}, target +{TARGET}, stop -{STOP}, hold {MAX_HOLD}s\n", flush=True)

    tickers = {home_code: f"{event}-{home_code}", away_code: f"{event}-{away_code}"}
    t0 = time.monotonic()
    prev_score = None
    hist = {home_code: deque(), away_code: deque()}  # (mono_t, ask) rolling ~15s
    spent = Decimal("0")
    primed = False
    PREGOAL_LOOKBACK = 5.0  # use the ask from ~5s before goal detection as the pre-goal baseline

    def pregoal_ask(code):
        now = time.monotonic()
        older = [(t, a) for t, a in hist[code] if now - t >= PREGOAL_LOOKBACK]
        if older:
            return older[-1][1]  # most recent that's still >=5s old
        return hist[code][0][1] if hist[code] else None

    def stamp():
        return f"{time.monotonic() - t0:6.1f}s"

    async def snapshot():
        ld = await c._request("GET", f"/live_data/milestone/{milestone_id}")
        d = ld["live_data"]["details"]
        mkts = await asyncio.gather(*(c.get_market(tickers[cd]) for cd in (home_code, away_code)))
        return d, {home_code: mkts[0], away_code: mkts[1]}

    async def do_trade(code):
        nonlocal spent
        base = pregoal_ask(code) or Decimal("0.5")
        limit = min(base + CHASE, MAX_ENTRY)
        m = await c.get_market(tickers[code])
        ask = m.get("yes_ask_dollars")
        print(f"{stamp()}  GOAL {code}! pre-goal ask {base}, now ask {ask}. entering IOC @ <= {limit}", flush=True)
        if not ask:
            print("           no ask — skip"); return
        count = min((TRADE_DOLLARS / limit).quantize(Decimal("1"), ROUND_DOWN), Decimal("20"))
        if count < 1 or spent + TRADE_DOLLARS > TOTAL_CAP:
            print("           size<1 or total cap — skip"); return
        try:
            await c.create_order(ticker=tickers[code], side="bid", count=count, price=limit,
                                 time_in_force="immediate_or_cancel")
        except Exception as e:
            print(f"           BUY ERROR: {e}"); return
        await asyncio.sleep(0.6)
        fills = (await c.get_fills(ticker=tickers[code])).get("fills", [])
        got = sum(Decimal(str(f.get("count", 0))) for f in fills)
        entry = (sum(Decimal(str(f.get("count", 0))) * Decimal(str(f.get("yes_price_dollars", limit))) for f in fills) / got) if got else None
        if not got:
            print(f"           NO FILL — market already spiked past {limit} (no window). [confirms instant snap]", flush=True)
            return
        spent += entry * got
        print(f"           FILLED {got} @ {entry} (${entry*got:.2f}). BOUGHT BELOW THE SPIKE — now managing exit.", flush=True)
        # manage exit: target / stop / timeout
        ent_t = time.monotonic()
        while time.monotonic() - ent_t < MAX_HOLD:
            await asyncio.sleep(0.5)
            mm = await c.get_market(tickers[code])
            bid = mm.get("yes_bid_dollars")
            if not bid:
                continue
            bid = Decimal(bid)
            reason = None
            if bid >= entry + TARGET:
                reason = "target"
            elif bid <= entry - STOP:
                reason = "stop-loss"
            if reason:
                try:
                    await c.create_order(ticker=tickers[code], side="ask", count=got, price=bid,
                                         time_in_force="immediate_or_cancel", reduce_only=True)
                    pnl = (bid - entry) * got
                    print(f"{stamp()}  EXIT ({reason}) sold {got} @ ~{bid}. round-trip P&L ~= ${pnl:+.2f}", flush=True)
                except Exception as e:
                    print(f"           SELL ERROR: {e}")
                return
        # timeout exit
        mm = await c.get_market(tickers[code]); bid = mm.get("yes_bid_dollars")
        if bid:
            await c.create_order(ticker=tickers[code], side="ask", count=got, price=Decimal(bid),
                                 time_in_force="immediate_or_cancel", reduce_only=True)
            print(f"{stamp()}  EXIT (timeout) sold {got} @ ~{bid}. P&L ~= ${(Decimal(bid)-entry)*got:+.2f}", flush=True)

    while time.monotonic() - t0 < 4 * 3600:
        loop = time.monotonic()
        try:
            d, mkts = await snapshot()
        except Exception:
            await asyncio.sleep(POLL_S); continue
        status = d.get("status")
        hs, as_ = int(d.get("home_aggregate_score") or 0), int(d.get("away_aggregate_score") or 0)
        now = time.monotonic()
        for cd in (home_code, away_code):
            a = mkts[cd].get("yes_ask_dollars")
            if a:
                hist[cd].append((now, Decimal(a)))
                while hist[cd] and now - hist[cd][0][0] > 15:
                    hist[cd].popleft()
        if not primed:
            prev_score = (hs, as_); primed = True
            await asyncio.sleep(POLL_S); continue
        if (hs, as_) != prev_score:
            if hs > prev_score[0]:
                await do_trade(home_code)
            if as_ > prev_score[1]:
                await do_trade(away_code)
            prev_score = (hs, as_)
        await asyncio.sleep(max(0.0, POLL_S - (time.monotonic() - loop)))

    await c.aclose()


if __name__ == "__main__":
    asyncio.run(main())
