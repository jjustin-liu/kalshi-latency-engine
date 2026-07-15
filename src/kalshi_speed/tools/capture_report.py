"""Analyze a webfeed_capture.jsonl and answer THE question:
for each goal, how long AFTER our feed showed it did each market's price move?

  positive gap  -> price moved AFTER we saw the goal  = a window we could hit
  ~zero / negative -> the market moved with/before our feed = we're too late

For every goal it prints, per market (both game-winner and advance sides):
  - the pre-goal price, when it first moved (>= MOVE_CENTS), the GAP vs our feed,
    and the size of the move.
It also flags whether the app's own websocket (if any) carried the goal earlier
than our REST feed did.

  uv run python -m kalshi_speed.tools.capture_report [path-to-webfeed_capture.jsonl]
"""

from __future__ import annotations

import json
import sys

MOVE_CENTS = 2   # a price has "moved" once bid or ask shifts this many cents from pre-goal


def load(path):
    rows = []
    for line in open(path, encoding="utf-8"):
        line = line.strip()
        if line:
            try:
                rows.append(json.loads(line))
            except Exception:
                pass
    return rows


def find_goals(feed_rows):
    """A goal = the first FEED row where a side's aggregate score increases.
    Also record the earliest FEED row whose last_play already read as that goal
    (so we can see which of our OWN fields was first)."""
    goals = []
    ph = pa = None
    for r in feed_rows:
        try:
            h = int(r.get("home") or 0); a = int(r.get("away") or 0)
        except Exception:
            continue
        if ph is None:
            ph, pa = h, a
            continue
        if h > ph:
            goals.append({"side": "home", "score_t": r["el"], "wall": r.get("wall")})
        if a > pa:
            goals.append({"side": "away", "score_t": r["el"], "wall": r.get("wall")})
        ph, pa = h, a
    return goals


def lastplay_hint_time(feed_rows, side, score_t):
    """Earliest FEED time (<= score tick) whose last_play text reads as a goal."""
    best = None
    for r in feed_rows:
        if r["el"] > score_t:
            break
        lp = str(r.get("last_play") or "").lower()
        if (" goal" in lp or "scores" in lp or "scored" in lp) and \
           not any(x in lp for x in ("goal kick", "no goal", "disallow", "offside", "saved")):
            best = r["el"] if best is None else min(best, r["el"])
    return best


def price_series(price_rows):
    series = {}
    for r in price_rows:
        m = r.get("market")
        if m is None:
            continue
        series.setdefault(m, []).append((r["el"], r.get("bid"), r.get("ask")))
    for m in series:
        series[m].sort()
    return series


def price_at(series_m, t):
    """last (bid, ask) at or before time t"""
    last = None
    for el, b, a in series_m:
        if el <= t:
            last = (b, a)
        else:
            break
    return last


def first_move_after(series_m, t, base):
    if base is None:
        return None
    bb, ba = base
    for el, b, a in series_m:
        if el <= t:
            continue
        moved = (b is not None and bb is not None and abs(b - bb) >= MOVE_CENTS) or \
                (a is not None and ba is not None and abs(a - ba) >= MOVE_CENTS)
        if moved:
            return (el, b, a)
    return None


def main():
    path = sys.argv[1] if len(sys.argv) > 1 else "data/webfeed_capture.jsonl"
    rows = load(path)
    feed = [r for r in rows if r.get("kind") == "FEED"]
    price = [r for r in rows if r.get("kind") == "PRICE"]
    wsf = [r for r in rows if r.get("kind") == "WS_FRAME"]
    ws_open = [r for r in rows if r.get("kind") == "WS_OPEN"]

    print(f"capture: {path}")
    print(f"  FEED rows {len(feed)} | PRICE rows {len(price)} | markets {len({r.get('market') for r in price})}"
          f" | app websockets opened {len(ws_open)} | score-ish WS frames {len(wsf)}\n")

    goals = find_goals(feed)
    if not goals:
        print("No goals detected in this capture (score never increased). Nothing to measure yet.")
        return

    series = price_series(price)
    for i, g in enumerate(goals, 1):
        side, t = g["side"], g["score_t"]
        hint = lastplay_hint_time(feed, side, t)
        our_t = min([x for x in (hint, t) if x is not None])  # earliest our feed knew
        print(f"=== GOAL {i}: {side} side ===")
        print(f"  our feed first showed it at el={our_t:.2f}s"
              + (f"  (last_play hint {hint:.2f}s, score tick {t:.2f}s)" if hint is not None else f"  (score tick {t:.2f}s; no last_play hint)"))
        # did the app's websocket carry it earlier?
        near_ws = [w for w in wsf if our_t - 5 <= w["el"] <= our_t + 5]
        if near_ws:
            first = min(w["el"] for w in near_ws)
            lead = our_t - first
            print(f"  app websocket had a score-ish frame at el={first:.2f}s"
                  f"  ({'LEADS our feed by %.2fs' % lead if lead > 0 else 'no lead'})")
        print(f"  {'market':22} {'pre-goal':>9} {'moved@':>9} {'GAP vs feed':>12} {'move':>14}")
        for m in sorted(series):
            base = price_at(series[m], our_t)
            mv = first_move_after(series[m], our_t, base)
            if base is None:
                print(f"  {m:22} {'n/a':>9}")
                continue
            if mv is None:
                print(f"  {m:22} {str(base[1])+'c':>9} {'(no move)':>9}")
                continue
            gap = mv[0] - our_t
            tag = "  <-- window!" if gap > 0.34 else ("  <-- market led us" if gap <= 0.05 else "")
            print(f"  {m:22} {str(base[1])+'c':>9} {mv[0]:8.2f}s {gap:>+11.2f}s "
                  f"{str(base[1])+'->'+str(mv[2])+'c':>14}{tag}")
        print()

    print("KEY: GAP = seconds the price moved AFTER our feed saw the goal.")
    print("     > +0.34s => a window our ~0.34s pipeline could have hit.  <= +0.05s => market beat us.")


if __name__ == "__main__":
    main()
