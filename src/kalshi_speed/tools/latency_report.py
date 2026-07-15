"""Latency report: for each goal, when did each source fire vs. when did the
Kalshi market actually reprice? The gap is our tradeable edge.

  uv run python -m kalshi_speed.tools.latency_report [--db data/journal.sqlite]

Method: goals are clustered from signals within a 90s window per match. The
Kalshi reprice moment is the first tick of the relevant market after the
cluster started where the mid moved >= 4c from its pre-cluster baseline.
"""

from __future__ import annotations

import argparse
import sqlite3
from datetime import datetime, timezone
from decimal import Decimal

CLUSTER_WINDOW = 90.0
REPRICE_CENTS = Decimal("0.04")


def fmt_ts(wall: float) -> str:
    return datetime.fromtimestamp(wall, tz=timezone.utc).strftime("%H:%M:%S.%f")[:-3]


def mid(row) -> Decimal | None:
    bid, ask = row
    if bid is None or ask is None:
        return None
    return (Decimal(bid) + Decimal(ask)) / 2


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default="data/journal.sqlite")
    args = ap.parse_args()
    db = sqlite3.connect(args.db)

    signals = db.execute(
        "SELECT wall_ts, source, match_key, kind, team_code, player, detail FROM signals "
        "WHERE kind IN ('goal_hint','goal_confirmed') ORDER BY wall_ts"
    ).fetchall()
    if not signals:
        print("no goal signals in journal")
        return

    # cluster signals into goals
    clusters: list[list] = []
    for s in signals:
        if clusters and s[0] - clusters[-1][0][0] < CLUSTER_WINDOW and s[2] == clusters[-1][0][2]:
            clusters[-1].append(s)
        else:
            clusters.append([s])

    for ci, cluster in enumerate(clusters, 1):
        t0, _, match_key, _, team, player, _ = cluster[0]
        print(f"\n=== Goal cluster {ci}: {match_key} team={team} player={player or '?'} ===")
        for wall_ts, source, _, kind, tc, pl, detail in cluster:
            print(f"  +{wall_ts - t0:6.2f}s  {source:<12} {kind:<15} team={tc} {detail[:60]}")

        # find the repricing of any ticker for this match
        tickers = [r[0] for r in db.execute(
            "SELECT DISTINCT ticker FROM ticks WHERE wall_ts BETWEEN ? AND ?", (t0 - 300, t0 + 300)
        )]
        for ticker in tickers:
            base_row = db.execute(
                "SELECT yes_bid, yes_ask FROM ticks WHERE ticker=? AND wall_ts < ? "
                "ORDER BY wall_ts DESC LIMIT 1", (ticker, t0)
            ).fetchone()
            baseline = mid(base_row) if base_row else None
            if baseline is None:
                continue
            for wall_ts, bid, ask in db.execute(
                "SELECT wall_ts, yes_bid, yes_ask FROM ticks WHERE ticker=? AND wall_ts >= ? "
                "AND wall_ts < ? ORDER BY wall_ts", (ticker, t0 - 30, t0 + 180)
            ):
                m = mid((bid, ask))
                if m is not None and abs(m - baseline) >= REPRICE_CENTS:
                    lead = wall_ts - t0
                    tag = "KALSHI MOVED FIRST" if lead < 0 else "our lead"
                    print(f"  {ticker}: baseline {baseline} -> {m} at {lead:+6.2f}s vs first signal ({tag})")
                    break


if __name__ == "__main__":
    main()
