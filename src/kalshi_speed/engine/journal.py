"""SQLite journal. Every signal, top-of-book tick, decision, order and fill is
recorded with both wall-clock and monotonic timestamps — latency measurement is
the point of M1, so this is a first-class component, not debug logging.
"""

from __future__ import annotations

import asyncio
import json
import logging
from decimal import Decimal
from pathlib import Path

import aiosqlite

from .bus import SignalEvent

log = logging.getLogger(__name__)

SCHEMA = """
CREATE TABLE IF NOT EXISTS signals (
  id INTEGER PRIMARY KEY,
  mono_ns INTEGER NOT NULL, wall_ts REAL NOT NULL,
  source TEXT NOT NULL, match_key TEXT NOT NULL, kind TEXT NOT NULL,
  team_code TEXT, player TEXT, confidence REAL, detail TEXT
);
CREATE TABLE IF NOT EXISTS ticks (
  id INTEGER PRIMARY KEY,
  mono_ns INTEGER NOT NULL, wall_ts REAL NOT NULL,
  ticker TEXT NOT NULL,
  yes_bid TEXT, yes_ask TEXT, yes_bid_size TEXT, yes_ask_size TEXT
);
CREATE TABLE IF NOT EXISTS decisions (
  id INTEGER PRIMARY KEY,
  mono_ns INTEGER NOT NULL, wall_ts REAL NOT NULL,
  match_key TEXT NOT NULL, action TEXT NOT NULL, reason TEXT, detail TEXT
);
CREATE TABLE IF NOT EXISTS orders (
  id INTEGER PRIMARY KEY,
  mono_ns INTEGER NOT NULL, wall_ts REAL NOT NULL,
  mode TEXT NOT NULL, ticker TEXT NOT NULL, side TEXT NOT NULL,
  count TEXT NOT NULL, price TEXT NOT NULL, tif TEXT NOT NULL,
  client_order_id TEXT, status TEXT, response TEXT
);
CREATE TABLE IF NOT EXISTS fills (
  id INTEGER PRIMARY KEY,
  order_row_id INTEGER REFERENCES orders(id),
  mono_ns INTEGER NOT NULL, wall_ts REAL NOT NULL,
  ticker TEXT NOT NULL, side TEXT NOT NULL,
  count TEXT NOT NULL, price TEXT NOT NULL, fee TEXT NOT NULL, is_paper INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_ticks_ticker_ts ON ticks(ticker, wall_ts);
CREATE INDEX IF NOT EXISTS idx_signals_match ON signals(match_key, wall_ts);
"""


class Journal:
    def __init__(self, db_path: str):
        self.db_path = db_path
        self._db: aiosqlite.Connection | None = None
        self._lock = asyncio.Lock()

    async def open(self) -> None:
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._db = await aiosqlite.connect(self.db_path)
        await self._db.execute("PRAGMA journal_mode=WAL")
        await self._db.executescript(SCHEMA)
        await self._db.commit()

    async def close(self) -> None:
        if self._db:
            await self._db.commit()
            await self._db.close()

    async def _exec(self, sql: str, params: tuple) -> int:
        assert self._db is not None, "journal not opened"
        async with self._lock:
            cur = await self._db.execute(sql, params)
            await self._db.commit()
            return cur.lastrowid or 0

    async def signal(self, ev: SignalEvent) -> None:
        await self._exec(
            "INSERT INTO signals (mono_ns, wall_ts, source, match_key, kind, team_code, player, confidence, detail)"
            " VALUES (?,?,?,?,?,?,?,?,?)",
            (ev.mono_ns, ev.wall_ts, ev.source, ev.match_key, ev.kind.value,
             ev.team_code, ev.player, ev.confidence, ev.detail),
        )

    async def tick(self, tob) -> None:  # TopOfBook
        await self._exec(
            "INSERT INTO ticks (mono_ns, wall_ts, ticker, yes_bid, yes_ask, yes_bid_size, yes_ask_size)"
            " VALUES (?,?,?,?,?,?,?)",
            (tob.mono_ns, tob.wall_ts, tob.ticker, _s(tob.yes_bid), _s(tob.yes_ask),
             _s(tob.yes_bid_size), _s(tob.yes_ask_size)),
        )

    async def decision(self, mono_ns: int, wall_ts: float, match_key: str, action: str,
                       reason: str, detail: dict | None = None) -> None:
        await self._exec(
            "INSERT INTO decisions (mono_ns, wall_ts, match_key, action, reason, detail) VALUES (?,?,?,?,?,?)",
            (mono_ns, wall_ts, match_key, action, reason, json.dumps(detail or {}, default=str)),
        )

    async def order(self, mono_ns: int, wall_ts: float, mode: str, ticker: str, side: str,
                    count: Decimal, price: Decimal, tif: str, client_order_id: str,
                    status: str, response: dict | None = None) -> int:
        return await self._exec(
            "INSERT INTO orders (mono_ns, wall_ts, mode, ticker, side, count, price, tif, client_order_id, status, response)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (mono_ns, wall_ts, mode, ticker, side, str(count), str(price), tif,
             client_order_id, status, json.dumps(response or {}, default=str)),
        )

    async def fill(self, order_row_id: int, mono_ns: int, wall_ts: float, ticker: str, side: str,
                   count: Decimal, price: Decimal, fee: Decimal, is_paper: bool) -> None:
        await self._exec(
            "INSERT INTO fills (order_row_id, mono_ns, wall_ts, ticker, side, count, price, fee, is_paper)"
            " VALUES (?,?,?,?,?,?,?,?,?)",
            (order_row_id, mono_ns, wall_ts, ticker, side, str(count), str(price), str(fee), int(is_paper)),
        )


def _s(v) -> str | None:
    return None if v is None else str(v)
