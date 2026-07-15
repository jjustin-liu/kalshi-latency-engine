"""World Cup market discovery and fixture <-> ticker mapping.

Event ticker convention (verified live): KXWCGAME-26JUL07SUICOL
  = series KXWCGAME, 2026 Jul 07, SUI vs COL.
Each event holds three binary markets suffixed -SUI / -COL / -TIE.
Team full names come from each market's yes_sub_title ("Reg Time: Colombia").
"""

from __future__ import annotations

import logging
import re
import unicodedata
from dataclasses import dataclass, field
from datetime import date

from .client import KalshiClient

log = logging.getLogger(__name__)

_MONTHS = {m: i + 1 for i, m in enumerate(
    ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"]
)}

_EVENT_RE = re.compile(r"^(?P<series>[A-Z]+)-(?P<yy>\d{2})(?P<mon>[A-Z]{3})(?P<dd>\d{2})(?P<teams>[A-Z]{6})$")

# Cross-source team-name aliases (Kalshi name -> also-known-as). Extend as needed.
TEAM_ALIASES: dict[str, list[str]] = {
    "usa": ["united states", "us", "usmnt"],
    "south korea": ["korea republic"],
    "iran": ["ir iran"],
    "ivory coast": ["cote d'ivoire"],
}


def normalize_team(name: str) -> str:
    s = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode().lower().strip()
    return re.sub(r"[^a-z0-9 ]", "", s)


def teams_match(a: str, b: str) -> bool:
    na, nb = normalize_team(a), normalize_team(b)
    if na == nb or na in nb or nb in na:
        return True
    for canon, aliases in TEAM_ALIASES.items():
        group = {canon, *aliases}
        if (na in group or any(x in na for x in group)) and (nb in group or any(x in nb for x in group)):
            return True
    return False


@dataclass
class MatchMarkets:
    event_ticker: str
    match_date: date
    title: str
    home_code: str | None = None   # first team in the ticker (home side)
    away_code: str | None = None   # second team in the ticker (away side)
    milestone_id: str | None = None  # Kalshi live_data milestone (RunningBall feed)
    # team code (e.g. "SUI") -> market ticker; "TIE" included
    outcome_tickers: dict[str, str] = field(default_factory=dict)
    # team code -> full team name from yes_sub_title
    team_names: dict[str, str] = field(default_factory=dict)

    @property
    def match_key(self) -> str:
        codes = sorted(c for c in self.outcome_tickers if c != "TIE")
        return f"{self.match_date.isoformat()}:{'-'.join(codes)}"

    def side_code(self, side: str) -> str | None:
        """'home' | 'away' -> Kalshi team code."""
        return self.home_code if side == "home" else self.away_code

    def all_tickers(self) -> list[str]:
        return list(self.outcome_tickers.values())

    def code_for_team_name(self, name: str) -> str | None:
        for code, full in self.team_names.items():
            if teams_match(full, name):
                return code
        return None

    def other_team(self, code: str) -> str | None:
        others = [c for c in self.outcome_tickers if c not in ("TIE", code)]
        return others[0] if len(others) == 1 else None


def parse_event_ticker(event_ticker: str) -> tuple[date, str, str] | None:
    m = _EVENT_RE.match(event_ticker)
    if not m:
        return None
    d = date(2000 + int(m["yy"]), _MONTHS[m["mon"]], int(m["dd"]))
    teams = m["teams"]
    return d, teams[:3], teams[3:]


async def discover_matches(
    client: KalshiClient, series_ticker: str, event_tickers: list[str] | None = None
) -> list[MatchMarkets]:
    all_events, milestones = await client.get_events_with_milestones(series_ticker, status="open")
    # event_ticker -> milestone_id (a milestone spans many series for one match)
    ms_by_event: dict[str, str] = {}
    for m in milestones:
        for et in m.get("related_event_tickers", []):
            ms_by_event[et] = m.get("id")
    events = [{"event_ticker": et} for et in event_tickers] if event_tickers else all_events
    out: list[MatchMarkets] = []
    for ev in events:
        et = ev["event_ticker"]
        parsed = parse_event_ticker(et)
        if not parsed:
            log.warning("unparseable event ticker %s; skipping", et)
            continue
        d, home, away = parsed
        markets = await client.get_markets(et)
        mm = MatchMarkets(event_ticker=et, match_date=d, title=ev.get("title", et),
                          home_code=home, away_code=away, milestone_id=ms_by_event.get(et))
        for mkt in markets:
            ticker = mkt["ticker"]
            code = ticker.rsplit("-", 1)[-1]
            mm.outcome_tickers[code] = ticker
            sub = mkt.get("yes_sub_title", "")
            name = sub.split(":", 1)[-1].strip() if ":" in sub else sub.strip()
            if code != "TIE" and name and name.lower() != "tie":
                mm.team_names[code] = name
        if mm.outcome_tickers:
            out.append(mm)
            log.info("discovered %s: %s (%s) milestone=%s", et, mm.team_names, mm.match_key,
                     mm.milestone_id)
    return out
