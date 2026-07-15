"""Replay a recorded journal through the strategy for deterministic what-ifs.

  uv run python -m kalshi_speed.tools.replay --db data/journal.sqlite [--config config.yaml]

Reads signals + ticks in wall-clock order, drives Strategy with a PaperExecutor
against the reconstructed top-of-book, prints resulting decisions/fills. Uses a
throwaway in-memory journal so the source db is untouched.
"""

from __future__ import annotations

import argparse
import asyncio
import sqlite3
from decimal import Decimal

import yaml

from ..engine.bus import SignalEvent, SignalKind
from ..engine.execution import PaperExecutor, RiskManager
from ..engine.journal import Journal
from ..engine.strategy import Strategy
from ..kalshi.markets import MatchMarkets, parse_event_ticker
from ..kalshi.ws import TopOfBook


class ReplayMD:
    def __init__(self):
        self.tops: dict[str, TopOfBook] = {}

    def top(self, ticker: str) -> TopOfBook | None:
        return self.tops.get(ticker)


def rebuild_matches(db: sqlite3.Connection) -> dict[str, MatchMarkets]:
    """Reconstruct MatchMarkets from tickers seen in the journal."""
    matches: dict[str, MatchMarkets] = {}
    for (ticker,) in db.execute("SELECT DISTINCT ticker FROM ticks"):
        event_ticker, code = ticker.rsplit("-", 1)
        parsed = parse_event_ticker(event_ticker)
        if not parsed:
            continue
        d, home, away = parsed
        mm = next((m for m in matches.values() if m.event_ticker == event_ticker), None)
        if mm is None:
            mm = MatchMarkets(event_ticker=event_ticker, match_date=d, title=event_ticker)
            matches[f"tmp:{event_ticker}"] = mm
        mm.outcome_tickers[code] = ticker
        if code != "TIE":
            mm.team_names[code] = code
    return {m.match_key: m for m in matches.values()}


async def replay(db_path: str, cfg: dict) -> None:
    db = sqlite3.connect(db_path)
    matches = rebuild_matches(db)
    print(f"replaying {len(matches)} matches: {list(matches)}")

    md = ReplayMD()
    journal = Journal(":memory:")
    await journal.open()
    risk = RiskManager.from_config(cfg)
    executor = PaperExecutor(md, journal, risk)
    strategy = Strategy(cfg, md, matches, journal, executor, risk)
    # timers don't make sense against recorded time; exits happen via on_tick
    strategy._spawn = lambda coro: coro.close()

    rows = []
    for r in db.execute("SELECT wall_ts, mono_ns, 'tick', ticker, yes_bid, yes_ask, yes_bid_size, yes_ask_size, NULL, NULL, NULL FROM ticks"):
        rows.append(r)
    for r in db.execute("SELECT wall_ts, mono_ns, 'signal', match_key, kind, team_code, player, confidence, source, detail, NULL FROM signals"):
        rows.append(r)
    rows.sort(key=lambda r: r[0])

    for r in rows:
        if r[2] == "tick":
            tob = TopOfBook(
                ticker=r[3],
                yes_bid=Decimal(r[4]) if r[4] else None,
                yes_ask=Decimal(r[5]) if r[5] else None,
                yes_bid_size=Decimal(r[6] or 0),
                yes_ask_size=Decimal(r[7] or 0),
                mono_ns=r[1], wall_ts=r[0],
            )
            md.tops[tob.ticker] = tob
            await strategy.on_tick(tob)
        else:
            ev = SignalEvent(
                match_key=r[3], kind=SignalKind(r[4]), team_code=r[5], player=r[6],
                confidence=r[7] or 1.0, source=r[8], detail=r[9] or "",
                mono_ns=r[1], wall_ts=r[0],
            )
            await strategy.on_signal(ev)

    print("\n--- replay decisions ---")
    async with journal._lock:
        cur = await journal._db.execute("SELECT wall_ts, match_key, action, reason, detail FROM decisions")
        for row in await cur.fetchall():
            print(row)
        cur = await journal._db.execute("SELECT ticker, side, count, price, fee FROM fills")
        print("\n--- replay fills ---")
        for row in await cur.fetchall():
            print(row)
    print(f"\nrealized pnl: ${risk.realized_pnl}")
    await journal.close()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default="data/journal.sqlite")
    ap.add_argument("--config", default="config.yaml")
    args = ap.parse_args()
    with open(args.config) as f:
        cfg = yaml.safe_load(f)
    asyncio.run(replay(args.db, cfg))


if __name__ == "__main__":
    main()
