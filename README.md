# Kalshi Latency Engine

A low-latency, event-driven trading system that attempts to exploit **information latency** in live-sports prediction markets on [Kalshi](https://kalshi.com), and the empirical research that measured whether that edge is actually reachable.

> **TL;DR** — Real-time data feeds register a goal seconds before the broadcast (and, in theory, before the market fully reacts). This engine detects a scoring event and fires an order in milliseconds to buy the scoring team's rising win-probability before the market reprices. The infrastructure works; the **edge does not** — and this repo documents exactly *why*, measured to the millisecond.

---

## The thesis

When a team scores, its probability of advancing jumps. If we can detect the goal from a fast feed and buy the scoring side **before the market prices it in**, we capture a mispriced contract for near-certain profit. The whole project is a test of whether that latency gap is large enough — and accessible enough — to trade.

## Architecture

```
data feeds ──► detection ──► strategy ──► execution ──► Kalshi
(Kalshi v1,     (async,       (goal →      (RSA-PSS-signed
 ESPN, ...)      <10ms)        buy side)    REST orders)
                    │
                    └──► instrumentation (ms-resolution event logs)
```

| Component | What it does |
|---|---|
| `kalshi/` | Authenticated API client (RSA-PSS request signing), REST market data, order execution, WebSocket order-book maintainer |
| `feeds/` | Real-time goal-detection adapters (Kalshi's own RunningBall/Sportradar feed, ESPN, Polymarket) |
| `engine/` | Event bus, goal→trade strategy state machine, paper + live executors, risk caps, kill-switch, SQLite journal |
| `tools/` | The research harness — latency probes, the multi-feed race, market-tape recorders, and the live trader |

## The engineering: cutting detection latency 4.8 s → <10 ms

The first working version detected goals ~5 s late. Profiling the pipeline with millisecond-resolution logging surfaced two fixable bottlenecks:

1. **Wrong feed.** Detection read Kalshi's *authenticated* v2 endpoint, which served a goal ~**4.8 s staler** than the *unauthenticated* v1 endpoint (discovered by reverse-engineering the web client's traffic with a headless-Chromium capture). Repointing detection at v1 recovered that gap.
2. **Coupled event loop.** One `asyncio.gather` fetched the feed *and* four market prices together, so goal detection waited on the slowest of five signed requests. Splitting detection into its own tight 0.05 s loop removed the coupling.

Result: the trader now detects a goal within **~10 ms** of a dedicated reference probe (verified live), vs 4,800 ms before.

## The research: does the edge exist?

Instrumented experiments across **five live knockout matches** answered it conclusively:

| Question | Finding |
|---|---|
| Can we detect the goal before the price moves? | **No.** The market reprices ~1 s before the public feed even *shows* the goal. |
| How fast does the market react? | It reprices its **entire 68-market book** (moneyline, spreads, totals, correct-score, **and every player prop**) **atomically within ~50 ms**. |
| Do less-liquid markets (props) lag? | **No** — even the scorer's *own* player prop repriced simultaneously. |
| Is there a faster public feed to switch to? | **No** — ESPN registered goals **33 s *after*** Kalshi's own feed; Kalshi's v1 is the fastest public source reachable. |
| Does buying at the post-goal price still profit? | Only *directionally* (buying a favorite that wins) — never from a speed/stale-price edge. |

**Conclusion:** the strategy is **feed-bound**. Detection is already at the public-data floor (~1 s behind the real event), and the market makers operate on a faster, direct data feed unreachable without co-located, enterprise-tier infrastructure. Faster code cannot close the gap — the bottleneck is the data source itself. The engine was validated live with tiny real-money bets; it is *correct*, just pointed at an edge that public data can't reach.

## Tech stack

Python · `asyncio` · `httpx` · `cryptography` (RSA-PSS) · `playwright` (feed reverse-engineering) · SQLite · `uv`

## Running it

```bash
uv sync
cp .env.example .env          # add your Kalshi key id + private-key path
uv run pytest                 # unit tests

# record feeds + prices during a live match (no orders)
uv run python -m kalshi_speed.tools.race_probe   <MILESTONE_ID> <EVENT_TICKERS>

# race two public feeds head-to-head on each goal
uv run python -m kalshi_speed.tools.feedrace     <MILESTONE_ID> <HOME> <ESPN_NAME>

# paper / live trading loop (risk caps + kill-switch enforced)
uv run python -m kalshi_speed.main --mode paper
```

## Disclaimer

Personal research project. Not financial advice and not a profitable strategy — the whole point is that it demonstrably isn't one on public data. Use at your own risk.
