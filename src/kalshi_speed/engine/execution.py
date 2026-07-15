"""Order execution: paper simulator and live IOC executor, behind one interface,
plus the risk manager that gates every order in both modes.
"""

from __future__ import annotations

import logging
import os
import time
import uuid
from dataclasses import dataclass, field
from decimal import Decimal

from ..kalshi.client import KalshiApiError, KalshiClient, taker_fee
from .journal import Journal

log = logging.getLogger(__name__)


@dataclass
class OrderIntent:
    match_key: str
    ticker: str
    side: str            # "bid" (buy YES) | "ask" (sell YES)
    count: Decimal
    limit_price: Decimal  # dollars
    reason: str
    reduce_only: bool = False


@dataclass
class ExecResult:
    ok: bool
    filled_count: Decimal = Decimal(0)
    avg_price: Decimal | None = None
    fee: Decimal = Decimal(0)
    reason: str = ""


@dataclass
class RiskManager:
    per_trade_dollars: Decimal
    per_match_dollars: Decimal
    daily_loss_limit_dollars: Decimal
    max_concurrent_positions: int
    kill_switch_file: str
    match_spend: dict[str, Decimal] = field(default_factory=dict)
    realized_pnl: Decimal = Decimal(0)
    open_positions: set[str] = field(default_factory=set)

    def check(self, intent: OrderIntent) -> tuple[bool, str]:
        if os.path.exists(self.kill_switch_file):
            return False, "kill switch engaged"
        if intent.side == "ask" or intent.reduce_only:
            return True, ""  # always allow exits
        cost = intent.count * intent.limit_price
        if cost > self.per_trade_dollars:
            return False, f"per-trade cap: ${cost} > ${self.per_trade_dollars}"
        spent = self.match_spend.get(intent.match_key, Decimal(0))
        if spent + cost > self.per_match_dollars:
            return False, f"per-match cap: ${spent + cost} > ${self.per_match_dollars}"
        if self.realized_pnl <= -self.daily_loss_limit_dollars:
            return False, f"daily loss limit hit (${self.realized_pnl})"
        if intent.ticker not in self.open_positions and len(self.open_positions) >= self.max_concurrent_positions:
            return False, "max concurrent positions"
        return True, ""

    def record_entry(self, intent: OrderIntent, filled: Decimal, price: Decimal) -> None:
        self.match_spend[intent.match_key] = self.match_spend.get(intent.match_key, Decimal(0)) + filled * price
        if filled > 0:
            self.open_positions.add(intent.ticker)

    def record_exit(self, ticker: str, pnl: Decimal) -> None:
        self.realized_pnl += pnl
        self.open_positions.discard(ticker)

    @classmethod
    def from_config(cls, cfg: dict) -> "RiskManager":
        r = cfg["risk"]
        return cls(
            per_trade_dollars=Decimal(str(r["per_trade_dollars"])),
            per_match_dollars=Decimal(str(r["per_match_dollars"])),
            daily_loss_limit_dollars=Decimal(str(r["daily_loss_limit_dollars"])),
            max_concurrent_positions=int(r["max_concurrent_positions"]),
            kill_switch_file=r["kill_switch_file"],
        )


class PaperExecutor:
    """Simulates IOC fills against the live top-of-book. Conservative: buys fill
    at the ask (never inside the spread), sells at the bid, taker fee applied,
    size capped by displayed depth when depth is known."""

    mode = "paper"

    def __init__(self, market_data, journal: Journal, risk: RiskManager,
                 fee_coefficient: Decimal = Decimal("0.07")):
        self.md = market_data
        self.journal = journal
        self.risk = risk
        self.fee_coefficient = fee_coefficient

    async def execute(self, intent: OrderIntent) -> ExecResult:
        mono, wall = time.monotonic_ns(), time.time()
        ok, why = self.risk.check(intent)
        coid = str(uuid.uuid4())
        if not ok:
            await self.journal.order(mono, wall, self.mode, intent.ticker, intent.side,
                                     intent.count, intent.limit_price, "ioc", coid, "risk_blocked",
                                     {"reason": why})
            return ExecResult(ok=False, reason=why)

        tob = self.md.top(intent.ticker)
        if tob is None:
            return await self._reject(intent, coid, mono, wall, "no market data")

        if intent.side == "bid":
            px, depth = tob.yes_ask, tob.yes_ask_size
            crosses = px is not None and px <= intent.limit_price
        else:
            px, depth = tob.yes_bid, tob.yes_bid_size
            crosses = px is not None and px >= intent.limit_price
        if not crosses:
            return await self._reject(intent, coid, mono, wall, f"IOC no cross (top={px})")

        filled = intent.count if depth <= 0 else min(intent.count, depth)
        fee = taker_fee(px, filled, self.fee_coefficient)
        row = await self.journal.order(mono, wall, self.mode, intent.ticker, intent.side,
                                       intent.count, intent.limit_price, "ioc", coid, "filled",
                                       {"sim_price": str(px), "sim_depth": str(depth)})
        await self.journal.fill(row, mono, wall, intent.ticker, intent.side, filled, px, fee, True)
        log.info("PAPER %s %s %s @ %s (filled %s, fee %s) [%s]",
                 intent.side, intent.count, intent.ticker, px, filled, fee, intent.reason)
        return ExecResult(ok=True, filled_count=filled, avg_price=px, fee=fee)

    async def _reject(self, intent: OrderIntent, coid: str, mono: int, wall: float, why: str) -> ExecResult:
        await self.journal.order(mono, wall, self.mode, intent.ticker, intent.side,
                                 intent.count, intent.limit_price, "ioc", coid, "no_fill", {"reason": why})
        return ExecResult(ok=False, reason=why)


class LiveExecutor:
    mode = "live"

    def __init__(self, client: KalshiClient, journal: Journal, risk: RiskManager,
                 fee_coefficient: Decimal = Decimal("0.07")):
        self.client = client
        self.journal = journal
        self.risk = risk
        self.fee_coefficient = fee_coefficient

    async def execute(self, intent: OrderIntent) -> ExecResult:
        mono, wall = time.monotonic_ns(), time.time()
        ok, why = self.risk.check(intent)
        coid = str(uuid.uuid4())
        if not ok:
            await self.journal.order(mono, wall, self.mode, intent.ticker, intent.side,
                                     intent.count, intent.limit_price, "ioc", coid, "risk_blocked",
                                     {"reason": why})
            log.warning("risk blocked %s: %s", intent.ticker, why)
            return ExecResult(ok=False, reason=why)
        try:
            res = await self.client.create_order(
                ticker=intent.ticker, side=intent.side, count=intent.count,
                price=intent.limit_price, time_in_force="immediate_or_cancel",
                reduce_only=intent.reduce_only, client_order_id=coid,
            )
        except KalshiApiError as e:
            await self.journal.order(mono, wall, self.mode, intent.ticker, intent.side,
                                     intent.count, intent.limit_price, "ioc", coid, "api_error",
                                     {"error": str(e)})
            log.error("order failed: %s", e)
            return ExecResult(ok=False, reason=str(e))
        row = await self.journal.order(mono, wall, self.mode, intent.ticker, intent.side,
                                       intent.count, intent.limit_price, "ioc", coid,
                                       res.status, res.raw)
        filled, avg = res.filled_count, res.avg_fill_price
        fee = taker_fee(avg, filled, self.fee_coefficient) if (avg and filled > 0) else Decimal(0)
        if filled > 0 and avg is not None:
            await self.journal.fill(row, time.monotonic_ns(), time.time(), intent.ticker,
                                    intent.side, filled, avg, fee, False)
        log.info("LIVE %s %s %s @ <=%s -> %s filled %s @ %s [%s]",
                 intent.side, intent.count, intent.ticker, intent.limit_price,
                 res.status, filled, avg, intent.reason)
        return ExecResult(ok=filled > 0, filled_count=filled, avg_price=avg, fee=fee,
                          reason=res.status)
