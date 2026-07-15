import asyncio
from datetime import date
from decimal import Decimal

import pytest

from kalshi_speed.engine.bus import SignalEvent, SignalKind
from kalshi_speed.engine.execution import ExecResult, OrderIntent, RiskManager
from kalshi_speed.engine.journal import Journal
from kalshi_speed.engine.strategy import MatchState, Strategy
from kalshi_speed.kalshi.markets import MatchMarkets
from kalshi_speed.kalshi.ws import TopOfBook

CFG = {
    "strategy": {
        "trade_on_single_hint": False,
        "confirm_timeout_secs": 20,
        "max_entry_price": 0.85,
        "max_chase_cents": 5,
        "min_book_depth_contracts": 50,
        "exit": {
            "arm_trail_cents": 4,
            "trail_stop_cents": 4,
            "stop_loss_cents": 6,
            "no_reprice_secs": 45,
            "max_hold_secs": 300,
        },
    },
    "risk": {
        "per_trade_dollars": 25,
        "per_match_dollars": 50,
        "daily_loss_limit_dollars": 100,
        "max_concurrent_positions": 2,
        "kill_switch_file": "/nonexistent/KILL",
    },
}


class FakeMD:
    def __init__(self):
        self.tops = {}

    def set(self, ticker, bid, ask, bid_sz="500", ask_sz="500"):
        self.tops[ticker] = TopOfBook(
            ticker=ticker, yes_bid=Decimal(bid), yes_ask=Decimal(ask),
            yes_bid_size=Decimal(bid_sz), yes_ask_size=Decimal(ask_sz),
            mono_ns=0, wall_ts=0.0,
        )

    def top(self, ticker):
        return self.tops.get(ticker)


class FakeExecutor:
    def __init__(self, md):
        self.md = md
        self.intents: list[OrderIntent] = []

    async def execute(self, intent: OrderIntent) -> ExecResult:
        self.intents.append(intent)
        tob = self.md.top(intent.ticker)
        px = tob.yes_ask if intent.side == "bid" else tob.yes_bid
        return ExecResult(ok=True, filled_count=intent.count, avg_price=px, fee=Decimal("0.10"))


def match_fixture() -> MatchMarkets:
    mm = MatchMarkets(event_ticker="KXWCGAME-26JUL09FRAMAR", match_date=date(2026, 7, 9), title="FRA vs MAR")
    mm.outcome_tickers = {"FRA": "KXWCGAME-26JUL09FRAMAR-FRA",
                          "MAR": "KXWCGAME-26JUL09FRAMAR-MAR",
                          "TIE": "KXWCGAME-26JUL09FRAMAR-TIE"}
    mm.team_names = {"FRA": "France", "MAR": "Morocco"}
    return mm


@pytest.fixture
async def setup():
    md = FakeMD()
    md.set("KXWCGAME-26JUL09FRAMAR-FRA", "0.55", "0.57")
    md.set("KXWCGAME-26JUL09FRAMAR-MAR", "0.20", "0.22")
    mm = match_fixture()
    journal = Journal(":memory:")
    await journal.open()
    risk = RiskManager.from_config(CFG)
    executor = FakeExecutor(md)
    strat = Strategy(CFG, md, {mm.match_key: mm}, journal, executor, risk)
    yield strat, executor, md, mm
    await journal.close()


def sig(mm, kind, team, source, conf=1.0):
    return SignalEvent(match_key=mm.match_key, kind=kind, source=source,
                       team_code=team, confidence=conf)


async def test_confirmed_goal_enters_immediately(setup):
    strat, ex, md, mm = setup
    await strat.on_signal(sig(mm, SignalKind.GOAL_CONFIRMED, "FRA", "sofascore"))
    assert len(ex.intents) == 1
    intent = ex.intents[0]
    assert intent.ticker == "KXWCGAME-26JUL09FRAMAR-FRA"
    assert intent.side == "bid"
    assert intent.limit_price == Decimal("0.62")  # ask 0.57 + 5c chase
    assert strat.ctx[mm.match_key].state is MatchState.ENTERED


async def test_single_hint_arms_without_trading(setup):
    strat, ex, md, mm = setup
    await strat.on_signal(sig(mm, SignalKind.GOAL_HINT, "FRA", "polymarket", conf=0.7))
    assert ex.intents == []
    assert strat.ctx[mm.match_key].state is MatchState.ARMED


async def test_two_sources_trigger_entry(setup):
    strat, ex, md, mm = setup
    await strat.on_signal(sig(mm, SignalKind.GOAL_HINT, "FRA", "polymarket", conf=0.7))
    await strat.on_signal(sig(mm, SignalKind.GOAL_HINT, "FRA", "real_notif", conf=0.85))
    assert len(ex.intents) == 1
    assert strat.ctx[mm.match_key].state is MatchState.ENTERED


async def test_confirm_overrides_conflicting_hint_team(setup):
    strat, ex, md, mm = setup
    await strat.on_signal(sig(mm, SignalKind.GOAL_HINT, "FRA", "polymarket", conf=0.7))
    await strat.on_signal(sig(mm, SignalKind.GOAL_CONFIRMED, "MAR", "sofascore"))
    assert len(ex.intents) == 1
    assert ex.intents[0].ticker == "KXWCGAME-26JUL09FRAMAR-MAR"


async def test_trailing_stop_rides_move_then_locks_profit(setup):
    strat, ex, md, mm = setup
    t = "KXWCGAME-26JUL09FRAMAR-FRA"
    await strat.on_signal(sig(mm, SignalKind.GOAL_CONFIRMED, "FRA", "sofascore"))  # entry at ask 0.57
    assert strat.ctx[mm.match_key].state is MatchState.ENTERED
    # reprice up: bid 0.63 -> arms the trail (+6c > arm 4c), no exit yet
    md.set(t, "0.63", "0.65")
    await strat.on_tick(md.top(t))
    assert len(ex.intents) == 1
    # small pullback within the trail -> keep holding
    md.set(t, "0.60", "0.62")
    await strat.on_tick(md.top(t))
    assert len(ex.intents) == 1
    # give back >= trail_stop from peak 0.63 (to 0.59) -> lock it in
    md.set(t, "0.59", "0.61")
    await strat.on_tick(md.top(t))
    assert len(ex.intents) == 2
    assert ex.intents[1].side == "ask"
    assert strat.risk.realized_pnl > 0


async def test_stop_loss_cuts_reversal(setup):
    strat, ex, md, mm = setup
    t = "KXWCGAME-26JUL09FRAMAR-FRA"
    await strat.on_signal(sig(mm, SignalKind.GOAL_CONFIRMED, "FRA", "sofascore"))  # entry at ask 0.57
    # bid collapses >=6c below entry (goal chalked off / momentum reversed)
    md.set(t, "0.50", "0.52")
    await strat.on_tick(md.top(t))
    assert len(ex.intents) == 2
    assert ex.intents[1].side == "ask"


async def test_disallowed_goal_exits(setup):
    strat, ex, md, mm = setup
    await strat.on_signal(sig(mm, SignalKind.GOAL_CONFIRMED, "FRA", "sofascore"))
    await strat.on_signal(sig(mm, SignalKind.GOAL_DISALLOWED, "FRA", "sofascore"))
    assert len(ex.intents) == 2
    assert ex.intents[1].side == "ask"


async def test_disallowed_for_other_team_does_not_exit(setup):
    strat, ex, md, mm = setup
    await strat.on_signal(sig(mm, SignalKind.GOAL_CONFIRMED, "FRA", "kalshi_live"))  # holding FRA
    assert strat.ctx[mm.match_key].state is MatchState.ENTERED
    # Morocco's goal gets overturned — good for our FRA position, must NOT exit
    await strat.on_signal(sig(mm, SignalKind.GOAL_DISALLOWED, "MAR", "kalshi_live"))
    assert len(ex.intents) == 1
    assert strat.ctx[mm.match_key].state is MatchState.ENTERED


async def test_price_cap_stands_down(setup):
    strat, ex, md, mm = setup
    md.set("KXWCGAME-26JUL09FRAMAR-FRA", "0.90", "0.92")  # already near certain
    await strat.on_signal(sig(mm, SignalKind.GOAL_CONFIRMED, "FRA", "sofascore"))
    assert ex.intents == []
    assert strat.ctx[mm.match_key].state is MatchState.IDLE


async def test_repriced_market_stands_down(setup):
    strat, ex, md, mm = setup
    await strat.on_signal(sig(mm, SignalKind.GOAL_HINT, "FRA", "polymarket", conf=0.7))
    # market already jumped past our chase limit before confirmation
    md.set("KXWCGAME-26JUL09FRAMAR-FRA", "0.68", "0.70")
    await strat.on_signal(sig(mm, SignalKind.GOAL_CONFIRMED, "FRA", "sofascore"))
    assert ex.intents == []
    assert strat.ctx[mm.match_key].state is MatchState.IDLE


async def test_risk_kill_switch_blocks(tmp_path):
    md = FakeMD()
    md.set("T-A", "0.50", "0.52")
    kill = tmp_path / "KILL"
    kill.write_text("stop")
    risk = RiskManager(Decimal(25), Decimal(50), Decimal(100), 2, str(kill))
    ok, why = risk.check(OrderIntent("m", "T-A", "bid", Decimal(10), Decimal("0.52"), "test"))
    assert not ok and "kill switch" in why
