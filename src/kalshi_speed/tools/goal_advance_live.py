"""LIVE, buy-only: the instant a goal is ingested from Kalshi's play-by-play feed,
buy the SCORING team's markets as fast as possible, with REAL MONEY. No sell logic.

Trades BOTH markets for the scoring side on a goal:
  - KXWCADVANCE  (who advances — incl. extra time / penalties)
  - KXWCGAME     (regulation-time moneyline — reacts harder to a goal)
so we get real fills on each and can compare which offered the better window.

Speed: every cycle it polls the feed AND every target market's price together and
caches them, so when a goal fires it places the orders immediately (both markets
concurrently) — the only critical-path call is create_order.

  uv run python -m kalshi_speed.tools.goal_advance_live MILESTONE_ID GAMECODE
    GAMECODE = e.g. 26JUL10ESPBEL  (home=ESP, away=BEL)

Hard caps: buy-only, ~$5/market (~$10/goal across both), bid ceiling 0.99, IOC,
total spend cap.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from decimal import ROUND_DOWN, Decimal

import httpx
from dotenv import load_dotenv

from ..kalshi.client import KalshiAuth, KalshiClient

# Optional free phone push via ntfy.sh — set NTFY_TOPIC in .env to enable; empty = off.
NTFY_TOPIC = os.environ.get("NTFY_TOPIC", "")

# Structured, wall-clock event log so the goal-detect and order-fire moments in
# THIS process can be time-aligned with the recorder (capture_webfeed.py), which
# stamps the same time.time() wall clock on every PRICE row. Post-game, merge both
# JSONLs by `wall` to see: price change -> we-registered-goal -> order-fired.
# Purely additive + exception-proof: it must NEVER perturb the trading path.
EVENTS_OUT = "data/trader_events.jsonl"


def elog(kind: str, **fields) -> None:
    try:
        fields.update(kind=kind, wall=time.time(), mono=round(time.monotonic(), 3))
        with open(EVENTS_OUT, "a") as fh:
            fh.write(json.dumps(fields, default=str) + "\n")
    except Exception:
        pass


async def notify(msg: str, title: str = "WC trader") -> None:
    if not NTFY_TOPIC:
        return
    try:
        async with httpx.AsyncClient(timeout=5) as h:
            await h.post(f"https://ntfy.sh/{NTFY_TOPIC}", content=msg.encode(),
                         headers={"Title": title, "Priority": "high"})
    except Exception:
        pass


POLL_S = 0.2                    # price-cache loop cadence (decoupled from detection)
FEED_POLL = 0.05                # DETECTION loop cadence — as fast as the race probe
# Detection reads the UNAUTH v1 elections live_data — on the ESP-BEL winner this feed
# showed the goal ~4.8s BEFORE the authed v2 feed the old coupled loop polled. Orders
# still route through the authed v2 API (KalshiClient); only the goal SIGNAL moves to v1.
V1_FEED = "https://api.elections.kalshi.com/v1/live_data/milestone"
FEED_UA = {"User-Agent": "Mozilla/5.0"}
TRADE_DOLLARS = Decimal("1")    # target stake PER MARKET (tiny test bets)
MAX_PRICE = Decimal("0.99")     # bid the ceiling on a goal -> fills against whatever's on the book (no price gate)
MAX_COUNT = Decimal("1")        # 1 contract per market -> ~$0.25-$0.99/market (~$1-2/goal). Smallest real bet.
TOTAL_CAP = Decimal("5")        # never spend more than this across the whole game


def mkt_label(ticker: str) -> str:
    return "advance" if "ADVANCE" in ticker else ("moneyline" if "GAME" in ticker else "market")


async def main() -> None:
    load_dotenv()
    milestone_id, gamecode = sys.argv[1], sys.argv[2]
    home, away = gamecode[-6:-3], gamecode[-3:]
    events = [f"KXWCADVANCE-{gamecode}"]   # ADVANCE only (who advances) — no regulation moneyline
    c = KalshiClient(env="prod", auth=KalshiAuth.from_env())
    if c.auth is None:
        print("no auth — abort"); return

    async def retry(coro_fn, label=""):
        for _ in range(20):
            try:
                return await coro_fn()
            except Exception as e:
                print(f"startup retry {label} ({e})...", flush=True); await asyncio.sleep(3)
        return None

    bal = await retry(lambda: c.get_balance(), "balance")
    # tickers to buy when each side scores: [advance-SIDE, game-SIDE]
    side_tickers: dict[str, list[str]] = {"home": [], "away": []}
    for ev in events:
        mkts = await retry(lambda ev=ev: c.get_markets(ev), ev) or []
        by_suffix = {m["ticker"].rsplit("-", 1)[-1]: m["ticker"] for m in mkts}
        if home in by_suffix:
            side_tickers["home"].append(by_suffix[home])
        if away in by_suffix:
            side_tickers["away"].append(by_suffix[away])
    all_tickers = side_tickers["home"] + side_tickers["away"]
    print(f"LIVE goal->BUY (advance + moneyline) — REAL MONEY. balance ${bal.get('balance_dollars') if bal else '?'}.")
    print(f"  home={home} scores -> buy {side_tickers['home']}")
    print(f"  away={away} scores -> buy {side_tickers['away']}")
    print(f"  detect@{FEED_POLL}s (unauth v1 elections) | prices@{POLL_S}s (authed v2) | "
          f"caps ${TRADE_DOLLARS}/market (~${TRADE_DOLLARS*2}/goal), bid<=${MAX_PRICE}, total<=${TOTAL_CAP}\n", flush=True)

    t0 = time.monotonic()
    primed = False
    spent = Decimal("0")
    acted = {"home": 0, "away": 0}   # goals per side we've already fired on
    last_lp = ""
    cached_ask: dict[str, str | None] = {tk: None for tk in all_tickers}

    def stamp():
        return f"{time.monotonic() - t0:6.1f}s"

    async def refresh_prices():
        """Update the ask cache (authed v2), decoupled from detection so a slow price
        fetch never delays a goal — this coupling was the old loop's main bottleneck."""
        res = await asyncio.gather(*[c.get_market(tk) for tk in all_tickers],
                                   return_exceptions=True)
        for tk, m in zip(all_tickers, res):
            if not isinstance(m, Exception) and m:
                cached_ask[tk] = m.get("yes_ask_dollars")

    async def buy(tk: str):
        nonlocal spent
        label = mkt_label(tk)
        ask = cached_ask.get(tk)
        print(f"{stamp()}  GOAL -> {label} {tk}!! last-seen ask={ask} — BUYING (bid 0.99, no price gate)", flush=True)
        elog("ORDER_INTENT", market=label, ticker=tk, cached_ask=ask)
        if not tk or not ask:
            print(f"           [{label}] no market/ask — skip", flush=True); return
        price = MAX_PRICE   # bid the ceiling -> fills against whatever is on the book
        count = min((TRADE_DOLLARS / Decimal(ask)).quantize(Decimal("1"), ROUND_DOWN), MAX_COUNT)
        if count < 1:
            print(f"           [{label}] size<1 — skip", flush=True); return
        if spent + count * price > TOTAL_CAP:
            print(f"           [{label}] total cap — skip", flush=True); return
        # fire immediately; if the market is paused around the goal, keep retrying.
        # Log the market state each attempt so we can DIAGNOSE (pause vs already-repriced).
        placed = False
        for attempt in range(20):  # ~5s of retries through a goal-pause
            try:
                elog("ORDER_FIRED", market=label, ticker=tk, price=str(price), count=str(count), attempt=attempt)
                await c.create_order(ticker=tk, side="bid", count=count, price=price,
                                     time_in_force="immediate_or_cancel")
                placed = True
                elog("ORDER_ACCEPTED", market=label, ticker=tk, attempt=attempt)
                print(f"           [{label}] order accepted on attempt {attempt} ({stamp()})", flush=True)
                break
            except Exception as e:
                paused = "paus" in str(e).lower() or "409" in str(e)
                try:
                    dm = await c.get_market(tk)
                    state = f"status={dm.get('status')} bid/ask={dm.get('yes_bid_dollars')}/{dm.get('yes_ask_dollars')}"
                except Exception:
                    state = "market fetch failed"
                print(f"           [{label}] attempt {attempt} @{stamp()}: {'PAUSED' if paused else 'ERR'} — {state}", flush=True)
                if paused:
                    await asyncio.sleep(0.25)
                    continue
                print(f"           [{label}] BUY ERROR: {e}", flush=True)
                return
        if not placed:
            print(f"           [{label}] still paused after ~5s — could not enter.", flush=True)
            return
        # confirm (off critical path)
        await asyncio.sleep(0.5)
        try:
            fills = (await c.get_fills(ticker=tk)).get("fills", [])
        except Exception:
            fills = []
        got = sum(Decimal(str(f.get("count", 0))) for f in fills)
        cost = sum(Decimal(str(f.get("count", 0))) * Decimal(str(f.get("yes_price_dollars", price))) for f in fills)
        spent += cost
        avg = (cost / got) if got else None
        elog("FILL_RESULT", market=label, ticker=tk, filled=str(got), cost=str(round(cost, 4)),
           avg=str(avg) if avg else None)
        if got:
            print(f"           [{label}] FILLED {got} @ {avg} = ${cost:.2f}. spent ${spent:.2f}", flush=True)
            await notify(f"⚽ GOAL! BOUGHT {got} {label} @ {avg} = ${cost:.2f}.", title=f"{home}-{away}: {label} FILLED")
        else:
            print(f"           [{label}] NO FILL at {price} (paused or moved past {price}).", flush=True)
            await notify(f"⚽ GOAL! {label}: NO FILL at {price}.", title=f"{home}-{away}: {label} no fill")

    async def fire(side: str):
        # place both of the scoring side's markets concurrently (advance + moneyline)
        await asyncio.gather(*(buy(tk) for tk in side_tickers[side]))

    def goals(d, side):
        # earliest goal signal per side: aggregate score OR a new scorer event
        score = int(d.get(f"{side}_aggregate_score") or 0)
        evs = d.get(f"{side}_significant_events") or []
        ng = sum(1 for e in evs if str(e.get("event_type", "")).lower()
                 in ("score_change", "goal", "own_goal", "penalty", "penalty_goal", "goal_penalty"))
        return max(score, ng)

    # PRICE loop — keep asks fresh for order sizing (authed v2), fully decoupled from
    # detection so a slow price fetch can never delay a goal (the old loop's bottleneck).
    async def price_loop():
        while time.monotonic() - t0 < 5 * 3600:
            try:
                await refresh_prices()
            except Exception:
                pass
            await asyncio.sleep(POLL_S)

    # DETECTION loop — probe-fast: polls the UNAUTH v1 elections live_data at FEED_POLL
    # (0.05s), the same fast feed the race probe used. Nothing else runs in this loop, so
    # detection is never gated by price fetches or order round-trips.
    async def detect_loop():
        nonlocal primed, last_lp
        url = f"{V1_FEED}/{milestone_id}"
        errs = 0
        async with httpx.AsyncClient(timeout=5, headers=FEED_UA,
                                     limits=httpx.Limits(max_keepalive_connections=4)) as h:
            while time.monotonic() - t0 < 5 * 3600:
                loop = time.monotonic()
                try:
                    d = (await h.get(url)).json()["live_data"]["details"]
                    errs = 0
                except Exception:
                    errs += 1
                    await asyncio.sleep(0.2 if errs > 3 else max(0.0, FEED_POLL - (time.monotonic() - loop)))
                    continue
                ch, ca = goals(d, "home"), goals(d, "away")
                if not primed:
                    acted["home"], acted["away"] = ch, ca
                    last_lp = str(d.get("last_play") or "")
                    primed = True
                    elog("PRIMED", home=home, away=away, home_score=ch, away_score=ca, status=d.get("status"))
                    print(f"{stamp()}  PRIMED {home} {ch}-{ca} {away} (status {d.get('status')}); armed. asks: {cached_ask}", flush=True)
                    await notify(f"Armed for {home}-{away} (status {d.get('status')}). Buy advance+moneyline of scoring side on a goal.",
                                 title=f"{home}-{away}: armed")
                    await asyncio.sleep(FEED_POLL); continue
                # FASTEST signal: the "Last play" text. Fire on it.
                lp = str(d.get("last_play") or "")
                if lp != last_lp:
                    low = f" {lp.lower()} "
                    non_goal = ("goal kick", "goalkeep", "no goal", "disallow", "ruled out", "offside",
                                "saved", "clear", "chance", "line", "post", "crossbar", "wide", "over the bar")
                    is_goal = ((" goal " in low or "goal!" in low or "goal (" in low or " scores " in low or " scored " in low)
                               and not any(x in low for x in non_goal))
                    if is_goal:
                        side = "home" if home in lp else ("away" if away in lp else None)
                        print(f"{stamp()}  [PLAY-TEXT GOAL log-only] {lp[:70]} -> {side or '?'}", flush=True)
                        elog("GOAL_DETECTED", source="last_play", side=side, last_play=lp[:120],
                             home_score=ch, away_score=ca)
                    last_lp = lp
                # FIRE on score increase ONLY -> exactly one order round per goal (no double-fire)
                if ch > acted["home"]:
                    elog("GOAL_DETECTED", source="score", side="home", home_score=ch, away_score=ca)
                    acted["home"] = ch; await fire("home")
                if ca > acted["away"]:
                    elog("GOAL_DETECTED", source="score", side="away", home_score=ch, away_score=ca)
                    acted["away"] = ca; await fire("away")
                await asyncio.sleep(max(0.0, FEED_POLL - (time.monotonic() - loop)))

    # seed the ask cache once so an early goal can size correctly, then run both loops
    try:
        await refresh_prices()
    except Exception:
        pass
    await asyncio.gather(price_loop(), detect_loop())
    await c.aclose()


if __name__ == "__main__":
    asyncio.run(main())
