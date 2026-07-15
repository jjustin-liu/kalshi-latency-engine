"""Experimental: capture the Real sports app's push notifications on this Mac.

Setup (user actions required):
  1. macOS Sequoia iPhone Mirroring with "Allow notifications from iPhone" on,
     OR the Real iPad/Catalyst app installed locally with notifications enabled.
  2. Grant the terminal Full Disk Access (the notification store is protected).
  3. Run once with discovery=true to learn Real's bundle id from live traffic,
     then set feeds.real_notif.bundle_id in config.yaml.

Reads the user's OWN device notifications from the macOS notification store —
no MITM, no app-traffic interception.

Store: ~/Library/Group Containers/group.com.apple.usernoted/db2/db (sqlite)
  table record(rec_id, app_id, uuid, data BLOB binary-plist, delivered_date
  REAL seconds since 2001-01-01), table app(app_id, identifier).
"""

from __future__ import annotations

import asyncio
import datetime as dt
import logging
import plistlib
import re
import sqlite3
from pathlib import Path

from ..engine.bus import SignalEvent, SignalKind
from ..kalshi.markets import teams_match
from .base import FeedAdapter

log = logging.getLogger(__name__)

DB_PATH = Path.home() / "Library/Group Containers/group.com.apple.usernoted/db2/db"
APPLE_EPOCH = dt.datetime(2001, 1, 1, tzinfo=dt.timezone.utc).timestamp()

GOAL_RE = re.compile(r"(goal|score[sd]?|⚽|golazo)", re.IGNORECASE)


class RealNotifFeed(FeedAdapter):
    name = "real_notif"

    def __init__(self, queue, matches, cfg):
        super().__init__(queue, matches, cfg)
        self.poll_s = float(cfg.get("poll_ms", 500)) / 1000
        self.bundle_id = cfg.get("bundle_id", "")
        self.discovery = not self.bundle_id
        self.last_rec_id = -1

    async def run(self) -> None:
        if not DB_PATH.exists():
            log.warning("real_notif: notification store not found/readable at %s "
                        "(needs Full Disk Access); adapter idle", DB_PATH)
            return
        if self.discovery:
            log.info("real_notif: DISCOVERY mode — logging all notification bundle ids; "
                     "set feeds.real_notif.bundle_id once you spot the Real app")
        # baseline: skip everything already delivered
        self.last_rec_id = await asyncio.to_thread(self._max_rec_id)
        while True:
            try:
                rows = await asyncio.to_thread(self._new_rows)
                for rec_id, bundle, data in rows:
                    self.last_rec_id = max(self.last_rec_id, rec_id)
                    await self._process(bundle, data)
            except Exception as e:
                log.warning("real_notif error: %s", e)
            await asyncio.sleep(self.poll_s)

    def _connect(self) -> sqlite3.Connection:
        return sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True, timeout=1.0)

    def _max_rec_id(self) -> int:
        with self._connect() as db:
            row = db.execute("SELECT COALESCE(MAX(rec_id), -1) FROM record").fetchone()
            return row[0]

    def _new_rows(self) -> list[tuple[int, str, bytes]]:
        with self._connect() as db:
            return db.execute(
                "SELECT r.rec_id, a.identifier, r.data FROM record r "
                "JOIN app a ON a.app_id = r.app_id WHERE r.rec_id > ? ORDER BY r.rec_id",
                (self.last_rec_id,),
            ).fetchall()

    async def _process(self, bundle: str, data: bytes) -> None:
        title, body = self._parse_payload(data)
        text = f"{title} {body}".strip()
        if self.discovery:
            log.info("real_notif discovery: [%s] %s", bundle, text[:160])
        if self.bundle_id and bundle != self.bundle_id:
            return
        if not self.bundle_id or not text or not GOAL_RE.search(text):
            return
        for mk, match in self.matches.items():
            for code, full in match.team_names.items():
                if teams_match(full, text) or full.lower() in text.lower():
                    await self.emit(SignalEvent(
                        match_key=mk, kind=SignalKind.GOAL_HINT, source=self.name,
                        team_code=code, confidence=0.85, detail=text[:200],
                    ))
                    return

    @staticmethod
    def _parse_payload(data: bytes) -> tuple[str, str]:
        try:
            plist = plistlib.loads(data)
        except Exception:
            return "", ""
        req = plist.get("req", plist) if isinstance(plist, dict) else {}
        title = str(req.get("titl", "") or "")
        body = str(req.get("body", "") or "")
        return title, body
