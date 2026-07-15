import asyncio
from datetime import date

from kalshi_speed.engine.bus import SignalKind
from kalshi_speed.feeds.kalshi_live import KalshiLiveFeed
from kalshi_speed.kalshi.markets import MatchMarkets


def match_fixture() -> MatchMarkets:
    mm = MatchMarkets(
        event_ticker="KXWCGAME-26JUL07SUICOL", match_date=date(2026, 7, 7),
        title="Switzerland vs Colombia", home_code="SUI", away_code="COL",
        milestone_id="mid-1",
    )
    mm.outcome_tickers = {"SUI": "KXWCGAME-26JUL07SUICOL-SUI",
                          "COL": "KXWCGAME-26JUL07SUICOL-COL",
                          "TIE": "KXWCGAME-26JUL07SUICOL-TIE"}
    mm.team_names = {"SUI": "Switzerland", "COL": "Colombia"}
    return mm


def ld(home, away, half="2nd", home_events=None, away_events=None, status="live"):
    return {"milestone_id": "mid-1", "type": "soccer_tournament_multi_leg", "details": {
        "home_aggregate_score": home, "away_aggregate_score": away, "half": half,
        "status": status, "widget_status": "live", "time": "50'",
        "home_significant_events": home_events or [], "away_significant_events": away_events or [],
        "last_play": {"description": "goal", "occurence_ts": 123},
    }}


def make_feed():
    mm = match_fixture()
    q = asyncio.Queue()
    return KalshiLiveFeed(q, {mm.match_key: mm}, {"poll_secs": 2}, client=None), q


async def test_primes_without_firing_then_detects_home_goal():
    feed, q = make_feed()
    await feed._handle(ld(0, 0))            # prime: no signal
    assert q.empty()
    await feed._handle(ld(1, 0, home_events=[{"event_type": "goal", "player": "Embolo", "time": "50'"}]))
    ev = q.get_nowait()
    assert ev.kind is SignalKind.GOAL_CONFIRMED
    assert ev.team_code == "SUI"
    assert ev.player == "Embolo"
    assert ev.confidence == 0.99


async def test_away_goal_maps_to_away_code():
    feed, q = make_feed()
    await feed._handle(ld(0, 0))
    await feed._handle(ld(0, 1, away_events=[{"event_type": "penalty_goal", "player": "James", "time": "70'"}]))
    ev = q.get_nowait()
    assert ev.team_code == "COL"
    assert ev.player == "James"


async def test_own_goal_credited_by_score_delta_not_event():
    # Own goal by COL benefits SUI: home aggregate rises -> SUI, regardless of events
    feed, q = make_feed()
    await feed._handle(ld(0, 0))
    await feed._handle(ld(1, 0, away_events=[{"event_type": "own_goal", "player": "Own"}]))
    ev = q.get_nowait()
    assert ev.team_code == "SUI"


async def test_extra_time_goal_flagged_low_confidence():
    feed, q = make_feed()
    await feed._handle(ld(0, 0, half="OT"))
    await feed._handle(ld(1, 0, half="OT"))
    ev = q.get_nowait()
    assert ev.confidence == 0.6
    assert "extra_time=True" in ev.detail


async def test_ignores_non_live_status():
    feed, q = make_feed()
    await feed._handle(ld(0, 0))
    await feed._handle({"milestone_id": "mid-1", "details": {
        "home_aggregate_score": 1, "away_aggregate_score": 0, "status": "post", "widget_status": "post"}})
    assert q.empty()


async def test_var_overturn_emits_disallowed_on_score_drop():
    feed, q = make_feed()
    await feed._handle(ld(0, 0))  # prime
    await feed._handle(ld(1, 0, home_events=[{"event_type": "goal", "player": "Embolo", "time": "50'"}]))
    assert q.get_nowait().kind is SignalKind.GOAL_CONFIRMED
    # VAR overturns: aggregate score falls back
    await feed._handle(ld(0, 0))
    ev = q.get_nowait()
    assert ev.kind is SignalKind.GOAL_DISALLOWED
    assert ev.team_code == "SUI"


async def test_var_review_hint_from_last_play():
    feed, q = make_feed()
    await feed._handle(ld(0, 0))  # prime
    data = ld(0, 0)
    data["details"]["last_play"] = {"description": "Goal ruled out by VAR (offside)", "occurence_ts": 555}
    await feed._handle(data)
    ev = q.get_nowait()
    assert ev.kind is SignalKind.VAR_REVIEW
