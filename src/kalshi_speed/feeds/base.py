"""Feed adapter interface. Each adapter runs as its own asyncio task and pushes
SignalEvents onto the shared queue; the engine consumer journals and routes them.
"""

from __future__ import annotations

import asyncio
import logging
from abc import ABC, abstractmethod

from ..engine.bus import SignalEvent
from ..kalshi.markets import MatchMarkets

log = logging.getLogger(__name__)


class FeedAdapter(ABC):
    name: str = "base"

    def __init__(self, queue: asyncio.Queue, matches: dict[str, MatchMarkets], cfg: dict):
        self.queue = queue
        self.matches = matches
        self.cfg = cfg

    async def emit(self, ev: SignalEvent) -> None:
        log.info("[%s] %s %s team=%s player=%s (%s)",
                 self.name, ev.match_key, ev.kind.value, ev.team_code, ev.player, ev.detail[:120])
        await self.queue.put(ev)

    @abstractmethod
    async def run(self) -> None:
        """Run forever; raise nothing fatal — reconnect/backoff internally."""
