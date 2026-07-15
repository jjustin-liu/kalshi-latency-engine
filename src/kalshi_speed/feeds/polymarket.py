"""Polymarket cross-market trigger (free, public, no auth).

Role: FAST HINT. Polymarket's soccer books are moved by traders on fast feeds;
a sharp upward move in a team's token = likely goal (or red card/penalty) for
that team. Emits goal_hint only — never confirms.

Discovery: gamma-api public search -> match event -> markets -> clobTokenIds.
Stream:    wss://ws-subscriptions-clob.polymarket.com/ws/market
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections import deque
from decimal import Decimal

import httpx
import websockets

from ..engine.bus import SignalEvent, SignalKind
from ..kalshi.markets import normalize_team, teams_match
from .base import FeedAdapter

log = logging.getLogger(__name__)

GAMMA = "https://gamma-api.polymarket.com"
WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
CENT = Decimal("0.01")


class PolymarketFeed(FeedAdapter):
    name = "polymarket"

    def __init__(self, queue, matches, cfg):
        super().__init__(queue, matches, cfg)
        self.trigger_move = Decimal(str(cfg.get("trigger_move_cents", 6))) * CENT
        self.window_secs = float(cfg.get("trigger_window_secs", 8))
        # token_id -> (match_key, team_code)
        self.token_map: dict[str, tuple[str, str]] = {}
        # token_id -> deque[(mono_s, price)]
        self.history: dict[str, deque] = {}
        # token_id -> mono_s of last hint (debounce)
        self.last_hint: dict[str, float] = {}

    async def run(self) -> None:
        try:
            await self._discover()
        except Exception as e:
            log.warning("polymarket discovery failed: %s", e)
        if not self.token_map:
            log.warning("polymarket: no tokens mapped; adapter idle")
            return
        backoff = 1.0
        while True:
            try:
                await self._stream()
                backoff = 1.0
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("polymarket ws error: %s; reconnect in %.0fs", e, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30)

    async def _discover(self) -> None:
        async with httpx.AsyncClient(timeout=10.0) as http:
            for mk, match in self.matches.items():
                names = list(match.team_names.values())
                if len(names) < 2:
                    continue
                q = f"{names[0]} {names[1]}"
                try:
                    r = await http.get(f"{GAMMA}/public-search", params={"q": q, "limit_per_type": 5})
                    r.raise_for_status()
                    events = r.json().get("events", [])
                except Exception as e:
                    log.warning("polymarket search failed for %s: %s", q, e)
                    continue
                event = next(
                    (e for e in events
                     if all(any(teams_match(n, w) for w in (e.get("title") or "").replace(" vs. ", " vs ").split(" vs "))
                            for n in names)),
                    None,
                )
                if not event:
                    log.info("polymarket: no market found for %s", q)
                    continue
                for m in event.get("markets", []):
                    question = (m.get("question") or m.get("groupItemTitle") or "")
                    qnorm = normalize_team(question)
                    if "draw" in qnorm or "tie" in qnorm:
                        continue
                    # require exactly one team in the question ("Will X win ...")
                    present = [code for code, full in match.team_names.items()
                               if normalize_team(full) in qnorm]
                    if len(present) != 1:
                        continue
                    team_code = present[0]
                    try:
                        tokens = json.loads(m.get("clobTokenIds") or "[]")
                    except json.JSONDecodeError:
                        continue
                    if tokens:
                        # first token = YES side by Polymarket convention
                        self.token_map[tokens[0]] = (mk, team_code)
                        log.info("polymarket mapped %s/%s -> token %s (%s)",
                                 mk, team_code, tokens[0][:16], question[:60])

    async def _stream(self) -> None:
        assets = list(self.token_map.keys())
        async with websockets.connect(WS_URL, ping_interval=10, ping_timeout=10) as ws:
            await ws.send(json.dumps({"type": "market", "assets_ids": assets}))
            log.info("polymarket ws subscribed to %d tokens", len(assets))
            async for raw in ws:
                now = time.monotonic()
                try:
                    msgs = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                if isinstance(msgs, dict):
                    msgs = [msgs]
                for msg in msgs:
                    await self._handle(msg, now)

    async def _handle(self, msg: dict, now: float) -> None:
        et = msg.get("event_type")
        token = msg.get("asset_id")
        price: Decimal | None = None
        if et == "book":
            bids = msg.get("bids") or msg.get("buys") or []
            asks = msg.get("asks") or msg.get("sells") or []
            best_bid = max((Decimal(b["price"]) for b in bids), default=None)
            best_ask = min((Decimal(a["price"]) for a in asks), default=None)
            if best_bid is not None and best_ask is not None:
                price = (best_bid + best_ask) / 2
        elif et == "last_trade_price":
            price = Decimal(str(msg.get("price")))
        elif et == "price_change":
            # level deltas without full book context; book/last_trade_price
            # messages carry enough signal for the lurch detector
            return
        if token is None or price is None or token not in self.token_map:
            return
        hist = self.history.setdefault(token, deque())
        hist.append((now, price))
        cutoff = now - self.window_secs
        while hist and hist[0][0] < cutoff:
            hist.popleft()
        oldest = hist[0][1]
        move = price - oldest
        if move >= self.trigger_move and now - self.last_hint.get(token, 0) > 60:
            self.last_hint[token] = now
            mk, team_code = self.token_map[token]
            await self.emit(SignalEvent(
                match_key=mk, kind=SignalKind.GOAL_HINT, source=self.name,
                team_code=team_code, confidence=0.7,
                detail=f"{oldest}->{price} in {self.window_secs}s",
            ))
