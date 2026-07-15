"""Capture, head-to-head with timestamps, everything we need to answer:
"when a goal happens, was there a snipeable window on EITHER the game-winner
(KXWCGAME) or the to-advance (KXWCADVANCE) market, and did our feed lead it?"

Three streams, all logged to one JSONL with wall+monotonic timestamps:
  1. BROWSER  — every websocket frame + XHR the Kalshi game page makes (to catch
     any faster live-score push the app uses that we don't).
  2. FEED     — our goal signal: unauth v1 live_data poll (last_play / score).
  3. PRICE    — the bid/ask TAPE of all 5 markets (Reg-Time Spain/Belgium/Tie +
     Spain/Belgium advance), logged on every change.

All the polling hits the UNAUTHENTICATED api.elections.kalshi.com/v1 endpoints
(IP-bucketed) so it does NOT consume the live trader's signed rate-limit budget.

Around a goal: find the FEED row where the score ticks, then read the PRICE rows
after it — the gap between "we saw the goal" and "market X moved" is the window
(or lack of one), and comparing KXWCGAME vs KXWCADVANCE shows which is snipeable.

  uv run python -m kalshi_speed.tools.capture_webfeed WEB_URL MILESTONE_ID EVENTS [MINUTES]
    EVENTS = comma-separated event tickers to tape, e.g.
             KXWCGAME-26JUL10ESPBEL,KXWCADVANCE-26JUL10ESPBEL
"""

from __future__ import annotations

import asyncio
import json
import sys
import time

import httpx
from playwright.async_api import async_playwright

OUT = "data/webfeed_capture.jsonl"
V1 = "https://api.elections.kalshi.com/v1"
UA = {"User-Agent": "Mozilla/5.0"}
SCORE_HINTS = ("score", "goal", "esp", "bel", "spain", "belgium", "half", "period",
               "minute", "aggregate", "last_play", "significant", "runningball", "sport_event")
URL_HINTS = ("live", "score", "data", "milestone", "sport", "game", "event")

t0 = time.monotonic()
_fh = open(OUT, "a")


def rec(kind: str, **fields) -> None:
    fields.update(kind=kind, el=round(time.monotonic() - t0, 3), wall=time.time())
    _fh.write(json.dumps(fields, default=str) + "\n")
    _fh.flush()


NON_GOAL = ("goal kick", "goalkeep", "no goal", "disallow", "ruled out", "offside",
            "saved", "clear", "chance", "line", "post", "crossbar", "wide", "over the bar")


def _is_goal_text(lp: str) -> bool:
    low = f" {lp.lower()} "
    return ((" goal " in low or "goal!" in low or "goal (" in low or " scores " in low or " scored " in low)
            and not any(x in low for x in NON_GOAL))


async def poll_feed(milestone_id: str, home: str, away: str, stop_at: float) -> None:
    """Our goal signal — unauth v1 live_data. Logs each last_play / score change,
    AND marks an explicit GOAL_DETECTED (mirroring the trader's detection) the moment
    the play-text reads as a goal or an aggregate score ticks up — so the recording
    itself timestamps "when we registered the goal", not just raw field changes."""
    url = f"{V1}/live_data/milestone/{milestone_id}"
    last = None
    last_lp = ""
    last_h = last_a = None
    async with httpx.AsyncClient(timeout=8, headers=UA) as h:
        while time.monotonic() < stop_at:
            try:
                d = (await h.get(url)).json()["live_data"]["details"]
                lp = str(d.get("last_play") or "")
                hs, as_ = d.get("home_aggregate_score"), d.get("away_aggregate_score")
                sig = (lp, hs, as_)
                if sig != last:
                    rec("FEED", last_play=d.get("last_play"), home=hs, away=as_,
                        status=d.get("status"), half=d.get("half"), time=d.get("time"))
                    last = sig
                # explicit goal markers (same clock as PRICE + the trader's events)
                if lp != last_lp and _is_goal_text(lp):
                    side = "home" if home in lp else ("away" if away in lp else None)
                    rec("GOAL_DETECTED", source="last_play", side=side, last_play=lp[:120],
                        home=hs, away=as_)
                last_lp = lp
                try:
                    if last_h is not None and hs is not None and int(hs) > int(last_h):
                        rec("GOAL_DETECTED", source="score", side="home", home=hs, away=as_)
                    if last_a is not None and as_ is not None and int(as_) > int(last_a):
                        rec("GOAL_DETECTED", source="score", side="away", home=hs, away=as_)
                    last_h, last_a = hs, as_
                except (TypeError, ValueError):
                    pass
            except Exception as e:
                rec("FEED_ERR", err=str(e)[:120])
            await asyncio.sleep(0.25)


async def poll_prices(events_csv: str, stop_at: float) -> None:
    """Bid/ask tape of every market in the given events (one unauth call/cycle).
    Logs a PRICE row only when a market's bid or ask changes."""
    last: dict[str, tuple] = {}
    async with httpx.AsyncClient(timeout=8, headers=UA) as h:
        while time.monotonic() < stop_at:
            try:
                r = await h.get(f"{V1}/events/",
                                params={"tickers": events_csv, "single_event_per_series": "false"})
                for e in r.json().get("events", []):
                    ev = e.get("event_ticker") or e.get("ticker")
                    for m in e.get("markets", []):
                        name = m.get("yes_sub_title")
                        cur = (m.get("yes_bid"), m.get("yes_ask"))
                        if last.get(name) != cur:
                            rec("PRICE", event=ev, market=name, bid=cur[0], ask=cur[1])
                            last[name] = cur
            except Exception as e:
                rec("PRICE_ERR", err=str(e)[:120])
            await asyncio.sleep(0.25)


async def run_browser(web_url: str, stop_at: float) -> None:
    async with async_playwright() as pw:
        browser = await pw.chromium.launch(headless=True)
        page = await browser.new_page()

        def on_ws(ws):
            rec("WS_OPEN", url=ws.url)

            def frame(payload, direction):
                text = payload if isinstance(payload, str) else f"<binary {len(payload)}b>"
                low = text.lower()
                if any(hint in low for hint in SCORE_HINTS):
                    rec("WS_FRAME", dir=direction, url=ws.url[:60], text=text[:600])
                else:
                    rec("WS_TICK", dir=direction, url=ws.url[:60], n=len(text))

            ws.on("framereceived", lambda p: frame(p, "recv"))
            ws.on("framesent", lambda p: frame(p, "sent"))

        def on_response(resp):
            u = resp.url.lower()
            if any(hint in u for hint in URL_HINTS) and "orderbook" not in u:
                rec("XHR", status=resp.status, url=resp.url[:140])

        page.on("websocket", on_ws)
        page.on("response", on_response)
        try:
            await page.goto(web_url, wait_until="domcontentloaded", timeout=30000)
            rec("PAGE_LOADED", url=page.url)
        except Exception as e:
            rec("PAGE_ERR", err=str(e)[:200])
        while time.monotonic() < stop_at:
            await asyncio.sleep(1.0)
        await browser.close()


async def main() -> None:
    web_url, milestone_id, events_csv = sys.argv[1], sys.argv[2], sys.argv[3]
    minutes = float(sys.argv[4]) if len(sys.argv) > 4 else 185.0
    # gamecode from the first event ticker (e.g. KXWCGAME-26JUL10ESPBEL -> home=ESP, away=BEL)
    gamecode = events_csv.split(",")[0].split("-")[-1]
    home, away = gamecode[-6:-3], gamecode[-3:]
    stop_at = time.monotonic() + minutes * 60
    rec("START", web_url=web_url, milestone_id=milestone_id, events=events_csv,
        minutes=minutes, home=home, away=away)
    await asyncio.gather(
        poll_feed(milestone_id, home, away, stop_at),
        poll_prices(events_csv, stop_at),
        run_browser(web_url, stop_at),
    )
    rec("END")


if __name__ == "__main__":
    asyncio.run(main())
