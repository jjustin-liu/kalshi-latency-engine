r"""Goal -> match-winner momentum strategy.

Per-match state machine:

  IDLE --goal_hint--> ARMED --2nd source / goal_confirmed--> ENTERED --exit--> COOLDOWN --> IDLE
                        \--confirm timeout--> IDLE

Entry: IOC buy YES on the scoring team's moneyline at (pre-goal ask + chase).
Exit: IOC sell when bid >= entry + target, at the hard time stop, or instantly
on a VAR/disallowed signal.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from decimal import ROUND_DOWN, Decimal
from enum import Enum

from ..kalshi.markets import MatchMarkets
from ..kalshi.ws import TopOfBook
from .bus import SignalEvent, SignalKind
from .execution import ExecResult, OrderIntent
from .journal import Journal

log = logging.getLogger(__name__)

CENT = Decimal("0.01")
MAX_LIMIT = Decimal("0.97")


class MatchState(Enum):
    IDLE = "idle"
    ARMED = "armed"
    ENTERED = "entered"
    COOLDOWN = "cooldown"


@dataclass
class MatchContext:
    state: MatchState = MatchState.IDLE
    team_code: str | None = None
    sources: set[str] = field(default_factory=set)
    armed_mono_ns: int = 0
    pre_goal_ask: Decimal | None = None
    entry_price: Decimal | None = None
    entry_count: Decimal = Decimal(0)
    entry_fee: Decimal = Decimal(0)
    entry_mono_ns: int = 0
    entry_ticker: str | None = None
    peak_bid: Decimal | None = None   # best bid seen since entry (for the trailing stop)


class Strategy:
    def __init__(self, cfg: dict, market_data, matches: dict[str, MatchMarkets],
                 journal: Journal, executor, risk):
        s = cfg["strategy"]
        self.trade_on_single_hint: bool = bool(s["trade_on_single_hint"])
        self.confirm_timeout = float(s["confirm_timeout_secs"])
        self.max_entry_price = Decimal(str(s["max_entry_price"]))
        self.max_chase = Decimal(str(s["max_chase_cents"])) * CENT
        self.min_depth = Decimal(str(s["min_book_depth_contracts"]))
        # Adaptive exit: goals reprice 20-70c and momentum can reverse, so ride
        # the move with a trailing stop rather than a fixed target, cut reversals
        # fast, and bail if the expected reprice never comes.
        ex = s.get("exit", {})
        self.arm_trail = Decimal(str(ex.get("arm_trail_cents", 4))) * CENT       # profit needed before trailing arms
        self.trail_stop = Decimal(str(ex.get("trail_stop_cents", 4))) * CENT     # give-back from peak that triggers the sell
        self.stop_loss = Decimal(str(ex.get("stop_loss_cents", 6))) * CENT       # bid below entry that triggers the sell
        self.no_reprice_secs = float(ex.get("no_reprice_secs", 45))              # bail if never up arm_trail by now
        self.max_hold_secs = float(ex.get("max_hold_secs", 300))                 # hard safety exit
        self.per_trade_dollars = Decimal(str(cfg["risk"]["per_trade_dollars"]))
        self.cooldown_secs = 120.0

        self.md = market_data
        self.matches = matches
        self.journal = journal
        self.executor = executor
        self.risk = risk
        self.ctx: dict[str, MatchContext] = {}
        self._timers: set[asyncio.Task] = set()

    def _ctx(self, match_key: str) -> MatchContext:
        return self.ctx.setdefault(match_key, MatchContext())

    async def on_signal(self, ev: SignalEvent) -> None:
        match = self.matches.get(ev.match_key)
        if match is None:
            return
        c = self._ctx(ev.match_key)

        if ev.kind in (SignalKind.VAR_REVIEW, SignalKind.GOAL_DISALLOWED):
            # Only react if it's our team's goal under threat (team unknown -> react,
            # conservatively). A disallowed goal for the opponent helps our position.
            relevant = ev.team_code is None or ev.team_code == c.team_code
            if c.state is MatchState.ENTERED and relevant:
                await self._exit(ev.match_key, match, c, f"{ev.kind.value} from {ev.source}")
            elif c.state is MatchState.ARMED and relevant:
                await self._stand_down(ev.match_key, c, f"{ev.kind.value} while armed")
            return

        if ev.team_code is None or ev.team_code not in match.outcome_tickers:
            await self.journal.decision(ev.mono_ns, ev.wall_ts, ev.match_key, "ignore",
                                        "signal without usable team", {"source": ev.source})
            return

        if c.state is MatchState.IDLE:
            c.state = MatchState.ARMED
            c.team_code = ev.team_code
            c.sources = {ev.source}
            c.armed_mono_ns = ev.mono_ns
            tob = self.md.top(match.outcome_tickers[ev.team_code])
            c.pre_goal_ask = tob.yes_ask if tob else None
            await self.journal.decision(ev.mono_ns, ev.wall_ts, ev.match_key, "arm",
                                        f"{ev.kind.value} from {ev.source}",
                                        {"team": ev.team_code, "pre_goal_ask": str(c.pre_goal_ask)})
            confirmed = ev.kind is SignalKind.GOAL_CONFIRMED
            if confirmed or (self.trade_on_single_hint and ev.confidence >= 0.9):
                await self._enter(ev, match, c)
            else:
                self._spawn(self._confirm_timeout_watch(ev.match_key))
        elif c.state is MatchState.ARMED:
            if ev.team_code != c.team_code:
                # conflicting team attribution -> trust an explicit confirm, drop hints
                if ev.kind is SignalKind.GOAL_CONFIRMED:
                    c.team_code = ev.team_code
                    c.sources = {ev.source}
                else:
                    await self.journal.decision(ev.mono_ns, ev.wall_ts, ev.match_key, "ignore",
                                                "conflicting team while armed",
                                                {"armed": c.team_code, "got": ev.team_code})
                    return
            c.sources.add(ev.source)
            if ev.kind is SignalKind.GOAL_CONFIRMED or len(c.sources) >= 2:
                await self._enter(ev, match, c)
        elif c.state is MatchState.ENTERED:
            # confirmation of the goal we already traded: nothing to do
            return

    async def on_tick(self, tob: TopOfBook) -> None:
        for match_key, c in self.ctx.items():
            if c.state is not MatchState.ENTERED or c.entry_ticker != tob.ticker:
                continue
            match = self.matches[match_key]
            bid = tob.yes_bid
            if bid is None or c.entry_price is None:
                continue
            c.peak_bid = bid if c.peak_bid is None else max(c.peak_bid, bid)
            elapsed = (time.monotonic_ns() - c.entry_mono_ns) / 1e9
            best_profit = c.peak_bid - c.entry_price   # best unrealized gain seen
            give_back = c.peak_bid - bid               # retrace from the peak

            if bid <= c.entry_price - self.stop_loss:
                # reversal or disallowed goal — cut it
                await self._exit(match_key, match, c, f"stop-loss (bid {bid} vs entry {c.entry_price})")
            elif best_profit >= self.arm_trail and give_back >= self.trail_stop:
                # rode the reprice; lock it in as it rolls over
                await self._exit(match_key, match, c,
                                 f"trailing stop (peak {c.peak_bid}, bid {bid}, +{best_profit} then -{give_back})")
            elif elapsed >= self.no_reprice_secs and best_profit < self.arm_trail:
                # the expected reprice never came — edge didn't materialize
                await self._exit(match_key, match, c, f"no reprice in {elapsed:.0f}s (best +{best_profit})")
            elif elapsed >= self.max_hold_secs:
                await self._exit(match_key, match, c, f"max hold {elapsed:.0f}s")

    async def _enter(self, ev: SignalEvent, match: MatchMarkets, c: MatchContext) -> None:
        assert c.team_code is not None
        ticker = match.outcome_tickers[c.team_code]
        tob = self.md.top(ticker)
        mono, wall = time.monotonic_ns(), time.time()
        if tob is None or tob.yes_ask is None:
            await self._stand_down(ev.match_key, c, "no market data at entry")
            return
        baseline = c.pre_goal_ask or tob.yes_ask
        if baseline > self.max_entry_price:
            await self._stand_down(ev.match_key, c, f"pre-goal ask {baseline} > cap {self.max_entry_price}")
            return
        if Decimal(0) < tob.yes_ask_size < self.min_depth:
            await self._stand_down(ev.match_key, c, f"depth {tob.yes_ask_size} < {self.min_depth}")
            return
        limit = min(baseline + self.max_chase, MAX_LIMIT)
        if tob.yes_ask > limit:
            await self._stand_down(ev.match_key, c, f"ask {tob.yes_ask} already beyond limit {limit} (repriced)")
            return
        count = (self.per_trade_dollars / limit).quantize(Decimal("1"), rounding=ROUND_DOWN)
        if count < 1:
            await self._stand_down(ev.match_key, c, "size rounds to zero")
            return
        intent = OrderIntent(ev.match_key, ticker, "bid", Decimal(count), limit,
                             f"goal {c.team_code} via {sorted(c.sources)}")
        await self.journal.decision(mono, wall, ev.match_key, "enter",
                                    intent.reason, {"limit": str(limit), "count": str(count)})
        res: ExecResult = await self.executor.execute(intent)
        if res.ok and res.filled_count > 0:
            self.risk.record_entry(intent, res.filled_count, res.avg_price)
            c.state = MatchState.ENTERED
            c.entry_price = res.avg_price
            c.entry_count = res.filled_count
            c.entry_fee = res.fee
            c.entry_mono_ns = time.monotonic_ns()
            c.entry_ticker = ticker
            c.peak_bid = res.avg_price
            self._spawn(self._max_hold_watch(ev.match_key))
        else:
            await self._stand_down(ev.match_key, c, f"entry failed: {res.reason}")

    async def _exit(self, match_key: str, match: MatchMarkets, c: MatchContext, reason: str) -> None:
        if c.state is not MatchState.ENTERED or c.entry_ticker is None:
            return
        c.state = MatchState.COOLDOWN  # guard against re-entrant exits
        ticker = c.entry_ticker
        tob = self.md.top(ticker)
        mono, wall = time.monotonic_ns(), time.time()
        limit = (tob.yes_bid if tob and tob.yes_bid else CENT)
        intent = OrderIntent(match_key, ticker, "ask", c.entry_count, limit,
                             f"exit: {reason}", reduce_only=True)
        await self.journal.decision(mono, wall, match_key, "exit", reason,
                                    {"limit": str(limit), "count": str(c.entry_count)})
        res = await self.executor.execute(intent)
        if res.ok and res.avg_price is not None and c.entry_price is not None:
            pnl = (res.avg_price - c.entry_price) * res.filled_count - res.fee - c.entry_fee
            self.risk.record_exit(ticker, pnl)
            log.info("closed %s: pnl $%s (%s)", ticker, pnl, reason)
            await self.journal.decision(time.monotonic_ns(), time.time(), match_key,
                                        "closed", reason, {"pnl": str(pnl)})
        else:
            # IOC sell missed — retry shortly rather than sit unhedged
            log.warning("exit IOC missed on %s (%s); retrying in 2s", ticker, res.reason)
            c.state = MatchState.ENTERED
            self._spawn(self._retry_exit(match_key, reason))
            return
        self._spawn(self._cooldown(match_key))

    async def _stand_down(self, match_key: str, c: MatchContext, reason: str) -> None:
        await self.journal.decision(time.monotonic_ns(), time.time(), match_key, "stand_down", reason)
        log.info("stand down %s: %s", match_key, reason)
        self.ctx[match_key] = MatchContext()

    # ---- timers ----

    def _spawn(self, coro) -> None:
        t = asyncio.create_task(coro)
        self._timers.add(t)
        t.add_done_callback(self._timers.discard)

    async def _confirm_timeout_watch(self, match_key: str) -> None:
        await asyncio.sleep(self.confirm_timeout)
        c = self.ctx.get(match_key)
        if c and c.state is MatchState.ARMED:
            await self._stand_down(match_key, c, f"no confirmation within {self.confirm_timeout}s")

    async def _max_hold_watch(self, match_key: str) -> None:
        # safety net if ticks stop flowing (on_tick normally handles exits)
        await asyncio.sleep(self.max_hold_secs + 2)
        c = self.ctx.get(match_key)
        if c and c.state is MatchState.ENTERED:
            await self._exit(match_key, self.matches[match_key], c, "max hold (timer)")

    async def _retry_exit(self, match_key: str, reason: str) -> None:
        await asyncio.sleep(2)
        c = self.ctx.get(match_key)
        if c and c.state is MatchState.ENTERED:
            await self._exit(match_key, self.matches[match_key], c, f"retry: {reason}")

    async def _cooldown(self, match_key: str) -> None:
        await asyncio.sleep(self.cooldown_secs)
        self.ctx[match_key] = MatchContext()
