"""Entry point.

  uv run python -m kalshi_speed.main --mode record   # M1: log ticks + signals only
  uv run python -m kalshi_speed.main --mode paper    # full loop, simulated fills
  uv run python -m kalshi_speed.main --mode live     # real orders (caps enforced)
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import signal

import yaml
from dotenv import load_dotenv

from .engine.bus import SignalEvent
from .engine.execution import LiveExecutor, PaperExecutor, RiskManager
from .engine.journal import Journal
from .engine.strategy import Strategy
from .feeds.espn import ESPNFeed
from .feeds.kalshi_live import KalshiLiveFeed
from .feeds.polymarket import PolymarketFeed
from .feeds.real_notif import RealNotifFeed
from .feeds.sofascore import SofascoreFeed
from .kalshi.client import KalshiAuth, KalshiClient
from .kalshi.markets import discover_matches
from .kalshi.rest_md import RestMarketData
from .kalshi.ws import MarketDataWS

log = logging.getLogger("kalshi_speed")

FEED_CLASSES = {
    "kalshi_live": KalshiLiveFeed,   # primary: Kalshi's RunningBall/Sportradar feed (needs auth)
    "espn": ESPNFeed,                # cross-check / backup (public)
    "polymarket": PolymarketFeed,    # fast hint
    "sofascore": SofascoreFeed,      # backup (often 403)
    "real_notif": RealNotifFeed,     # experimental
}


async def run(cfg: dict, mode: str) -> None:
    auth = KalshiAuth.from_env()
    env = os.environ.get("KALSHI_ENV", "prod")
    if mode == "live" and auth is None:
        raise SystemExit("live mode requires KALSHI_KEY_ID / KALSHI_PRIVATE_KEY_PATH in .env")
    if auth is None:
        log.warning("no Kalshi credentials — using public ticker channel (no book depth)")
    client = KalshiClient(env=env, auth=auth)

    journal = Journal(cfg["journal"]["db_path"])
    await journal.open()

    matches = {
        m.match_key: m
        for m in await discover_matches(
            client, cfg["kalshi"]["series_ticker"], cfg["kalshi"]["event_tickers"] or None
        )
    }
    if not matches:
        raise SystemExit("no matches discovered — check kalshi.series_ticker / event_tickers")
    log.info("tracking %d matches: %s", len(matches), list(matches))

    tickers = [t for m in matches.values() for t in m.all_tickers()]
    queue: asyncio.Queue[SignalEvent] = asyncio.Queue()

    strategy: Strategy | None = None
    if mode != "record":
        risk = RiskManager.from_config(cfg)
        if mode == "paper":
            executor = PaperExecutor(None, journal, risk)  # md wired below
        else:
            executor = LiveExecutor(client, journal, risk)
        strategy = Strategy(cfg, None, matches, journal, executor, risk)  # md wired below

    async def on_tick(tob):
        await journal.tick(tob)
        if strategy:
            await strategy.on_tick(tob)

    async def on_lifecycle(msg):
        await journal.decision(0, 0.0, "-", "lifecycle", "kalshi lifecycle event", msg)

    # Kalshi WS requires auth (even the public ticker channel returns 401).
    # Without credentials, fall back to public REST orderbook polling.
    if auth is not None:
        md = MarketDataWS(client, tickers, on_tick, on_lifecycle)
        md_task_name = "kalshi_ws"
    else:
        event_tickers = [m.event_ticker for m in matches.values()]
        md = RestMarketData(client, event_tickers, on_tick)
        md_task_name = "kalshi_rest_md"
        log.warning("using REST market-data polling (~1s); authenticate for orderbook_delta WS")
    if strategy:
        strategy.md = md
        if mode == "paper":
            executor.md = md

    async def consume() -> None:
        while True:
            ev = await queue.get()
            await journal.signal(ev)
            if strategy:
                await strategy.on_signal(ev)

    tasks = [asyncio.create_task(md.run(), name=md_task_name),
             asyncio.create_task(consume(), name="signal_consumer")]
    for name, cls in FEED_CLASSES.items():
        fcfg = cfg["feeds"].get(name, {})
        if not fcfg.get("enabled"):
            continue
        feed = cls(queue, matches, fcfg, client) if name == "kalshi_live" else cls(queue, matches, fcfg)
        tasks.append(asyncio.create_task(feed.run(), name=f"feed_{name}"))
        log.info("feed enabled: %s", name)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    log.info("engine running in %s mode (ctrl-c to stop)", mode.upper())
    await stop.wait()

    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await journal.close()
    await client.aclose()
    log.info("shutdown complete")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="config.yaml")
    parser.add_argument("--mode", choices=["record", "paper", "live"], default=None)
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s.%(msecs)03d %(levelname).1s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )
    load_dotenv()
    with open(args.config) as f:
        cfg = yaml.safe_load(f)
    mode = args.mode or cfg.get("mode", "paper")
    if mode == "live":
        confirm = input("LIVE mode — real orders will be placed. Type 'live' to continue: ")
        if confirm.strip() != "live":
            raise SystemExit("aborted")
    asyncio.run(run(cfg, mode))


if __name__ == "__main__":
    main()
