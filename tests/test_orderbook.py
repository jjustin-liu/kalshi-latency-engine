from decimal import Decimal

import pytest

from kalshi_speed.kalshi.client import KalshiClient, taker_fee
from kalshi_speed.kalshi.ws import MarketDataWS


def make_ws(ticks):
    client = KalshiClient(env="prod", auth=None)

    async def on_tick(tob):
        ticks.append(tob)

    return MarketDataWS(client, ["T-A"], on_tick)


async def test_snapshot_and_delta_top_of_book():
    ticks = []
    ws = make_ws(ticks)
    await ws._handle({
        "type": "orderbook_snapshot", "sid": 1, "seq": 10,
        "msg": {"market_ticker": "T-A",
                "yes_dollars_fp": [["0.40", "100"], ["0.39", "50"]],
                "no_dollars_fp": [["0.58", "200"]]},
    }, 1, 1.0, None)
    top = ws.top("T-A")
    assert top.yes_bid == Decimal("0.40")
    assert top.yes_ask == Decimal("0.42")  # 1 - best no bid 0.58
    assert top.yes_ask_size == Decimal("200")

    # delta: no bid at 0.59 appears -> ask improves to 0.41
    await ws._handle({
        "type": "orderbook_delta", "seq": 11,
        "msg": {"market_ticker": "T-A", "side": "no", "price_dollars": "0.59", "delta_fp": "75"},
    }, 2, 2.0, None)
    assert ws.top("T-A").yes_ask == Decimal("0.41")
    assert len(ticks) == 2

    # removing that level restores ask
    await ws._handle({
        "type": "orderbook_delta", "seq": 12,
        "msg": {"market_ticker": "T-A", "side": "no", "price_dollars": "0.59", "delta_fp": "-75"},
    }, 3, 3.0, None)
    assert ws.top("T-A").yes_ask == Decimal("0.42")


def test_seq_is_per_sid_not_per_market():
    # 9 markets share one sid: snapshots take seq 1..9, first delta is seq 10.
    # That must NOT look like a gap (the old per-market bug).
    ws = make_ws([])
    ws._sid_seq = {}
    for s in range(1, 10):
        ws._check_seq({"sid": 1, "seq": s})  # snapshots
    ws._check_seq({"sid": 1, "seq": 10})     # first delta — contiguous, no raise
    # a different subscription (lifecycle) has its own seq counter
    ws._check_seq({"sid": 2, "seq": 1})


def test_seq_gap_raises_for_resubscribe():
    ws = make_ws([])
    ws._sid_seq = {}
    ws._check_seq({"sid": 1, "seq": 1})
    ws._check_seq({"sid": 1, "seq": 2})
    with pytest.raises(ConnectionResetError):
        ws._check_seq({"sid": 1, "seq": 4})  # missed seq 3


def test_taker_fee_rounds_up_per_contract_formula():
    assert taker_fee(Decimal("0.50"), Decimal(100)) == Decimal("1.75")
    assert taker_fee(Decimal("0.56"), Decimal(1)) == Decimal("0.02")   # 0.0172 -> ceil
    assert taker_fee(Decimal("0.99"), Decimal(1)) == Decimal("0.01")
    # higher special-event coefficient path
    assert taker_fee(Decimal("0.50"), Decimal(100), Decimal("0.14")) == Decimal("3.50")
