"""Thin async Kalshi client: RSA-PSS request signing + the REST calls we need.

Deliberately not the codegen SDK — the order path should be one signed httpx
call on a persistent connection pool.
"""

from __future__ import annotations

import base64
import logging
import os
import time
import uuid
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

import httpx
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPrivateKey

log = logging.getLogger(__name__)

API_PATH = "/trade-api/v2"

HOSTS = {
    "prod": {
        "rest": "https://external-api.kalshi.com",
        "ws": "wss://external-api-ws.kalshi.com/trade-api/ws/v2",
    },
    "demo": {
        "rest": "https://external-api.demo.kalshi.co",
        "ws": "wss://external-api-ws.demo.kalshi.co/trade-api/ws/v2",
    },
}


class KalshiAuth:
    """Signs requests per Kalshi's scheme.

    String to sign: timestamp_ms + METHOD + path (path includes /trade-api/v2,
    excludes the query string). RSA-PSS, SHA-256, MGF1-SHA256, salt = digest len.
    """

    def __init__(self, key_id: str, private_key: RSAPrivateKey):
        self.key_id = key_id
        self._key = private_key

    @classmethod
    def from_env(cls) -> "KalshiAuth | None":
        key_id = os.environ.get("KALSHI_KEY_ID", "").strip()
        key_path = os.environ.get("KALSHI_PRIVATE_KEY_PATH", "").strip()
        if not key_id or not key_path:
            return None
        with open(os.path.expanduser(key_path), "rb") as f:
            key = serialization.load_pem_private_key(f.read(), password=None)
        return cls(key_id, key)

    def headers(self, method: str, path: str) -> dict[str, str]:
        ts = str(int(time.time() * 1000))
        msg = f"{ts}{method.upper()}{path}".encode()
        sig = self._key.sign(
            msg,
            padding.PSS(
                mgf=padding.MGF1(hashes.SHA256()),
                salt_length=padding.PSS.DIGEST_LENGTH,
            ),
            hashes.SHA256(),
        )
        return {
            "KALSHI-ACCESS-KEY": self.key_id,
            "KALSHI-ACCESS-TIMESTAMP": ts,
            "KALSHI-ACCESS-SIGNATURE": base64.b64encode(sig).decode(),
        }


@dataclass
class OrderResult:
    order_id: str | None
    status: str
    filled_count: Decimal
    avg_fill_price: Decimal | None
    raw: dict[str, Any]


class KalshiClient:
    def __init__(self, env: str = "prod", auth: KalshiAuth | None = None):
        self.env = env
        self.auth = auth
        self.ws_url = HOSTS[env]["ws"]
        self._http = httpx.AsyncClient(
            base_url=HOSTS[env]["rest"],
            timeout=httpx.Timeout(10.0, connect=5.0),
            limits=httpx.Limits(max_keepalive_connections=10),
        )

    async def aclose(self) -> None:
        await self._http.aclose()

    def ws_headers(self) -> dict[str, str]:
        if not self.auth:
            return {}
        return self.auth.headers("GET", "/trade-api/ws/v2")

    async def _request(
        self, method: str, path: str, *, params: dict | None = None, json: dict | None = None
    ) -> dict[str, Any]:
        full_path = API_PATH + path
        headers = self.auth.headers(method, full_path) if self.auth else {}
        r = await self._http.request(method, full_path, params=params, json=json, headers=headers)
        if r.status_code >= 400:
            raise KalshiApiError(r.status_code, r.text, path)
        return r.json()

    # ---- market data (public) ----

    async def get_events(self, series_ticker: str, status: str | None = "open", limit: int = 200) -> list[dict]:
        params: dict[str, Any] = {"series_ticker": series_ticker, "limit": limit}
        if status:
            params["status"] = status
        out = await self._request("GET", "/events", params=params)
        return out.get("events", [])

    async def get_events_with_milestones(
        self, series_ticker: str, status: str | None = "open", limit: int = 200
    ) -> tuple[list[dict], list[dict]]:
        params: dict[str, Any] = {"series_ticker": series_ticker, "limit": limit, "with_milestones": "true"}
        if status:
            params["status"] = status
        out = await self._request("GET", "/events", params=params)
        return out.get("events", []), out.get("milestones", [])

    async def get_live_datas(self, milestone_ids: list[str]) -> list[dict]:
        """Kalshi's own live game feed (RunningBall/Sportradar) for many games at
        once. Returns a list of LiveData objects; `details` holds score,
        significant events, and last_play. Requires auth."""
        if not milestone_ids:
            return []
        out = await self._request("GET", "/live_data/batch", params={"milestone_ids": milestone_ids})
        return out.get("live_datas", [])

    async def get_markets(self, event_ticker: str) -> list[dict]:
        out = await self._request("GET", "/markets", params={"event_ticker": event_ticker})
        return out.get("markets", [])

    async def get_market(self, ticker: str) -> dict:
        out = await self._request("GET", f"/markets/{ticker}")
        return out.get("market", out)

    async def get_orderbook(self, ticker: str, depth: int = 10) -> dict:
        out = await self._request("GET", f"/markets/{ticker}/orderbook", params={"depth": depth})
        return out.get("orderbook", out)

    # ---- portfolio (auth required) ----

    async def get_balance(self) -> dict:
        return await self._request("GET", "/portfolio/balance")

    async def get_positions(self) -> dict:
        return await self._request("GET", "/portfolio/positions")

    async def get_fills(self, ticker: str | None = None) -> dict:
        params = {"ticker": ticker} if ticker else None
        return await self._request("GET", "/portfolio/fills", params=params)

    async def create_order(
        self,
        *,
        ticker: str,
        side: str,  # "bid" (buy YES) | "ask" (sell YES)
        count: Decimal,
        price: Decimal,  # dollars, e.g. Decimal("0.56")
        time_in_force: str = "immediate_or_cancel",
        reduce_only: bool = False,
        client_order_id: str | None = None,
    ) -> OrderResult:
        body: dict[str, Any] = {
            "ticker": ticker,
            "side": side,
            "count": f"{count:.2f}",
            "price": f"{price:.4f}",
            "time_in_force": time_in_force,
            "self_trade_prevention_type": "taker_at_cross",
            "client_order_id": client_order_id or str(uuid.uuid4()),
        }
        if reduce_only:
            body["reduce_only"] = True
        raw = await self._request("POST", "/portfolio/events/orders", json=body)
        order = raw.get("order", raw)
        filled = order.get("fill_count", order.get("filled_count_fp", order.get("filled_count", "0")))
        return OrderResult(
            order_id=order.get("order_id"),
            status=order.get("status", "submitted"),  # create response omits status; confirm via fills
            filled_count=Decimal(str(filled or "0")),
            avg_fill_price=_dec_or_none(order.get("average_fill_price_dollars")
                                        or order.get("avg_fill_price_dollars")),
            raw=raw,
        )

    async def cancel_order(self, order_id: str) -> dict:
        return await self._request("DELETE", f"/portfolio/events/orders/{order_id}")


class KalshiApiError(Exception):
    def __init__(self, status: int, body: str, path: str):
        self.status = status
        self.body = body
        self.path = path
        super().__init__(f"Kalshi API {status} on {path}: {body[:300]}")


def _dec_or_none(v: Any) -> Decimal | None:
    return Decimal(str(v)) if v not in (None, "") else None


def taker_fee(price: Decimal, count: Decimal, coefficient: Decimal = Decimal("0.07")) -> Decimal:
    """Kalshi taker fee per order: ceil_to_cent(coef * p * (1-p) * count).

    World Cup markets may use a higher coefficient — verify against the fee
    schedule before live trading (see progress.md open items).
    """
    raw = coefficient * price * (Decimal(1) - price) * count
    cents = (raw * 100).to_integral_value(rounding="ROUND_CEILING")
    return cents / Decimal(100)
