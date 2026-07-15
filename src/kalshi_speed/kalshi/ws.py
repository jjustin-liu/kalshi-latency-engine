"""Kalshi websocket market-data maintainer.

Keeps live orderbooks (snapshot + delta with seq-gap recovery) for tracked
tickers and publishes top-of-book ticks with monotonic receive timestamps.
Falls back to the public `ticker` channel when unauthenticated.

Book semantics: Kalshi books list resting YES bids and NO bids separately.
Best YES ask = 1.00 - best NO bid.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Awaitable, Callable

import websockets

from .client import KalshiClient

log = logging.getLogger(__name__)

ONE = Decimal("1")


@dataclass
class TopOfBook:
    ticker: str
    yes_bid: Decimal | None
    yes_ask: Decimal | None
    yes_bid_size: Decimal
    yes_ask_size: Decimal
    mono_ns: int
    wall_ts: float

    @property
    def mid(self) -> Decimal | None:
        if self.yes_bid is None or self.yes_ask is None:
            return None
        return (self.yes_bid + self.yes_ask) / 2


@dataclass
class Book:
    yes: dict[Decimal, Decimal] = field(default_factory=dict)  # price -> qty (YES bids)
    no: dict[Decimal, Decimal] = field(default_factory=dict)   # price -> qty (NO bids)
    seq: int = 0
    sid: int | None = None

    def top(self, ticker: str, mono_ns: int, wall_ts: float) -> TopOfBook:
        yb = max((p for p, q in self.yes.items() if q > 0), default=None)
        nb = max((p for p, q in self.no.items() if q > 0), default=None)
        return TopOfBook(
            ticker=ticker,
            yes_bid=yb,
            yes_ask=(ONE - nb) if nb is not None else None,
            yes_bid_size=self.yes.get(yb, Decimal(0)) if yb is not None else Decimal(0),
            yes_ask_size=self.no.get(nb, Decimal(0)) if nb is not None else Decimal(0),
            mono_ns=mono_ns,
            wall_ts=wall_ts,
        )


TickCallback = Callable[[TopOfBook], Awaitable[None]]
LifecycleCallback = Callable[[dict], Awaitable[None]]


class MarketDataWS:
    def __init__(
        self,
        client: KalshiClient,
        tickers: list[str],
        on_tick: TickCallback,
        on_lifecycle: LifecycleCallback | None = None,
    ):
        self.client = client
        self.tickers = tickers
        self.on_tick = on_tick
        self.on_lifecycle = on_lifecycle
        self.books: dict[str, Book] = {t: Book() for t in tickers}
        self.tops: dict[str, TopOfBook] = {}
        self._authed = client.auth is not None
        self._msg_id = 0

    def top(self, ticker: str) -> TopOfBook | None:
        return self.tops.get(ticker)

    async def run(self) -> None:
        backoff = 1.0
        while True:
            try:
                await self._session()
                backoff = 1.0
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("kalshi ws error: %s; reconnecting in %.1fs", e, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30.0)

    def _next_id(self) -> int:
        self._msg_id += 1
        return self._msg_id

    async def _session(self) -> None:
        headers = self.client.ws_headers()
        channels = ["orderbook_delta"] if self._authed else ["ticker"]
        channels.append("market_lifecycle_v2")
        # seq is per-subscription (per sid), shared across all markets on that
        # sid, not per market_ticker. Track continuity per sid; a real gap means
        # we dropped a message and must resubscribe.
        self._sid_seq: dict[int, int] = {}
        async with websockets.connect(
            self.client.ws_url, additional_headers=headers, ping_interval=10, ping_timeout=10
        ) as ws:
            sub = {
                "id": self._next_id(),
                "cmd": "subscribe",
                "params": {"channels": channels, "market_tickers": self.tickers},
            }
            await ws.send(json.dumps(sub))
            log.info("kalshi ws subscribed: %s on %d tickers", channels, len(self.tickers))
            async for raw in ws:
                mono_ns = time.monotonic_ns()
                wall_ts = time.time()
                msg = json.loads(raw)
                self._check_seq(msg)
                await self._handle(msg, mono_ns, wall_ts, ws)

    def _check_seq(self, msg: dict) -> None:
        sid, seq = msg.get("sid"), msg.get("seq")
        if sid is None or seq is None:
            return
        last = self._sid_seq.get(sid)
        if last is not None and seq != last + 1:
            log.warning("seq gap on sid %s (%s -> %s); resubscribing", sid, last, seq)
            raise ConnectionResetError("orderbook seq gap")
        self._sid_seq[sid] = seq

    async def _handle(self, msg: dict, mono_ns: int, wall_ts: float, ws) -> None:
        mtype = msg.get("type")
        m = msg.get("msg", {})
        if mtype == "orderbook_snapshot":
            ticker = m["market_ticker"]
            book = Book(sid=msg.get("sid"), seq=msg.get("seq", 0))
            for price, qty in m.get("yes_dollars_fp") or m.get("yes") or []:
                book.yes[Decimal(str(price))] = Decimal(str(qty))
            for price, qty in m.get("no_dollars_fp") or m.get("no") or []:
                book.no[Decimal(str(price))] = Decimal(str(qty))
            self.books[ticker] = book
            await self._emit(ticker, mono_ns, wall_ts)
        elif mtype == "orderbook_delta":
            ticker = m["market_ticker"]
            book = self.books.get(ticker)
            if book is None:
                return
            side = book.yes if m.get("side") == "yes" else book.no
            price = Decimal(str(m.get("price_dollars", m.get("price"))))
            delta = Decimal(str(m.get("delta_fp", m.get("delta"))))
            side[price] = side.get(price, Decimal(0)) + delta
            if side[price] <= 0:
                side.pop(price, None)
            await self._emit(ticker, mono_ns, wall_ts)
        elif mtype == "ticker":
            ticker = m.get("market_ticker")
            if not ticker:
                return
            tob = TopOfBook(
                ticker=ticker,
                yes_bid=_dec(m.get("yes_bid_dollars", m.get("yes_bid"))),
                yes_ask=_dec(m.get("yes_ask_dollars", m.get("yes_ask"))),
                yes_bid_size=Decimal(0),
                yes_ask_size=Decimal(0),
                mono_ns=mono_ns,
                wall_ts=wall_ts,
            )
            self.tops[ticker] = tob
            await self.on_tick(tob)
        elif mtype in ("market_lifecycle_v2", "multivariate_market_lifecycle"):
            log.info("lifecycle: %s", json.dumps(msg)[:400])
            if self.on_lifecycle:
                await self.on_lifecycle(msg)
        elif mtype == "error":
            log.error("kalshi ws error message: %s", msg)

    async def _emit(self, ticker: str, mono_ns: int, wall_ts: float) -> None:
        tob = self.books[ticker].top(ticker, mono_ns, wall_ts)
        prev = self.tops.get(ticker)
        self.tops[ticker] = tob
        # Only publish when top-of-book actually changed (books churn deeper too)
        if prev is None or (prev.yes_bid, prev.yes_ask, prev.yes_bid_size, prev.yes_ask_size) != (
            tob.yes_bid, tob.yes_ask, tob.yes_bid_size, tob.yes_ask_size
        ):
            await self.on_tick(tob)


def _dec(v) -> Decimal | None:
    return Decimal(str(v)) if v not in (None, "") else None
