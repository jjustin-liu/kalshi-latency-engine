"""REST market-data poller — same interface as MarketDataWS.

Used when unauthenticated (the Kalshi WS rejects even the public `ticker`
channel with 401) and as a fallback if the WS is unavailable. Polls the public
`GET /markets?event_ticker=` endpoint (one call returns all three markets for a
match) and republishes top-of-book on change.

Latency is poll-bounded (~1s), coarser than orderbook_delta — fine for M1 edge
measurement, but authenticate and use MarketDataWS for live trading.
"""

from __future__ import annotations

import asyncio
import logging
import time
from decimal import Decimal

from .client import KalshiClient
from .ws import TopOfBook

log = logging.getLogger(__name__)


class RestMarketData:
    def __init__(self, client: KalshiClient, event_tickers: list[str], on_tick, poll_secs: float = 1.0):
        self.client = client
        self.event_tickers = event_tickers
        self.on_tick = on_tick
        self.poll_secs = poll_secs
        self.tops: dict[str, TopOfBook] = {}

    def top(self, ticker: str) -> TopOfBook | None:
        return self.tops.get(ticker)

    async def run(self) -> None:
        log.info("REST market data polling %d events every %.1fs", len(self.event_tickers), self.poll_secs)
        while True:
            t0 = time.monotonic()
            try:
                await asyncio.gather(*(self._poll_event(et) for et in self.event_tickers))
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("rest md poll error: %s", e)
            await asyncio.sleep(max(0.0, self.poll_secs - (time.monotonic() - t0)))

    async def _poll_event(self, event_ticker: str) -> None:
        markets = await self.client.get_markets(event_ticker)
        mono, wall = time.monotonic_ns(), time.time()
        for m in markets:
            tob = TopOfBook(
                ticker=m["ticker"],
                yes_bid=_dec(m.get("yes_bid_dollars")),
                yes_ask=_dec(m.get("yes_ask_dollars")),
                yes_bid_size=_dec(m.get("yes_bid_size_fp")) or Decimal(0),
                yes_ask_size=_dec(m.get("yes_ask_size_fp")) or Decimal(0),
                mono_ns=mono, wall_ts=wall,
            )
            prev = self.tops.get(tob.ticker)
            self.tops[tob.ticker] = tob
            if prev is None or (prev.yes_bid, prev.yes_ask, prev.yes_bid_size, prev.yes_ask_size) != (
                tob.yes_bid, tob.yes_ask, tob.yes_bid_size, tob.yes_ask_size
            ):
                await self.on_tick(tob)


def _dec(v):
    return Decimal(str(v)) if v not in (None, "") else None
