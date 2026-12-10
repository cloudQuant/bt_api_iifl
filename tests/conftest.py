"""Shared golden fixture loaders and deterministic `httpx.MockTransport` router."""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx

from bt_api_iifl.feeds.stock import IiflRequestDataStock

GOLDEN_DIR = Path(__file__).resolve().parent / "golden"

DEMO_INTERACTIVE_JWT = (
    "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9."
    "eyJzdWIiOiJJSUZMMDAwMSIsImV4cCI6NDEwMjQ0NDgwMH0.sig_interactive_demo"
)
DEMO_MARKET_JWT = (
    "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9."
    "eyJzdWIiOiJJSUZMMDAwMV9NRCIsImV4cCI6NDEwMjQ0NDgwMH0.sig_marketdata_demo"
)

__all__ = [
    "DEMO_INTERACTIVE_JWT",
    "DEMO_MARKET_JWT",
    "GOLDEN_DIR",
    "build_golden_mock_feed",
    "load_golden_json",
]


def load_golden_json(filename: str) -> dict[str, Any]:
    """Load a desensitized official IIFL Blaze XTS golden JSON fixture."""
    data = json.loads((GOLDEN_DIR / filename).read_text(encoding="utf-8"))
    assert isinstance(data, dict)
    return data


def build_golden_mock_feed(
    *,
    custom_handler: Callable[[httpx.Request], httpx.Response | None] | None = None,
    recorded_requests: list[httpx.Request] | None = None,
    environment: str = "live",
    is_investor_client: bool = True,
) -> IiflRequestDataStock:
    """Build an `IiflRequestDataStock` wired to golden XTS responses via `httpx.MockTransport`."""
    hostlookup = load_golden_json("hostlookup.json")
    int_login = load_golden_json("interactive_login.json")
    mkt_login = load_golden_json("marketdata_login.json")
    profile = load_golden_json("profile.json")
    balance = load_golden_json("balance.json")
    quotes_1502 = load_golden_json("quotes_1502.json")
    ohlc = load_golden_json("ohlc.json")
    master_nsecm = load_golden_json("master_nsecm.json")
    place_ack = load_golden_json("place_order_ack.json")
    modify_ack = load_golden_json("modify_order_ack.json")
    cancel_ack = load_golden_json("cancel_order_ack.json")
    order_book = load_golden_json("order_book.json")
    trade_book = load_golden_json("trade_book.json")
    positions = load_golden_json("positions.json")
    holdings = load_golden_json("holdings.json")

    def _router(request: httpx.Request) -> httpx.Response:
        if recorded_requests is not None:
            recorded_requests.append(request)
        if custom_handler is not None:
            override = custom_handler(request)
            if override is not None:
                return override

        method = request.method.upper()
        path = request.url.path

        if path == "/hostlookup" and method == "POST":
            return httpx.Response(200, json=hostlookup)
        if path == "/interactive/user/session" and method == "POST":
            return httpx.Response(200, json=int_login)
        if path == "/interactive/user/session" and method == "DELETE":
            return httpx.Response(
                200,
                json={
                    "type": "success",
                    "code": "s-user-0001",
                    "description": "logout",
                    "result": "",
                },
            )
        if path == "/apimarketdata/auth/login" and method == "POST":
            return httpx.Response(200, json=mkt_login)
        if path == "/apimarketdata/auth/logout" and method == "DELETE":
            return httpx.Response(
                200,
                json={"type": "success", "code": "s-response-0001", "description": "logout"},
            )
        if path == "/interactive/user/profile" and method == "GET":
            return httpx.Response(200, json=profile)
        if path == "/interactive/user/balance" and method == "GET":
            return httpx.Response(200, json=balance)
        if path == "/interactive/portfolio/positions" and method == "GET":
            return httpx.Response(200, json=positions)
        if path == "/interactive/portfolio/holdings" and method == "GET":
            return httpx.Response(200, json=holdings)
        if path == "/interactive/orders" and method == "GET":
            return httpx.Response(200, json=order_book)
        if path == "/interactive/orders/trades" and method == "GET":
            return httpx.Response(200, json=trade_book)
        if path == "/interactive/orders" and method == "POST":
            return httpx.Response(200, json=place_ack)
        if path == "/interactive/orders" and method == "PUT":
            return httpx.Response(200, json=modify_ack)
        if path == "/interactive/orders" and method == "DELETE":
            return httpx.Response(200, json=cancel_ack)
        if path == "/interactive/orders/cancelall" and method == "POST":
            return httpx.Response(
                200,
                json={"type": "success", "code": "s-user-0001", "description": "CancelAll sent"},
            )
        if path == "/apimarketdata/instruments/master" and method == "POST":
            return httpx.Response(200, json=master_nsecm)
        if path == "/apimarketdata/instruments/quotes" and method == "POST":
            return httpx.Response(200, json=quotes_1502)
        if path == "/apimarketdata/instruments/ohlc" and method == "GET":
            return httpx.Response(200, json=ohlc)
        if path == "/apimarketdata/instruments/subscription" and method in {"POST", "PUT"}:
            return httpx.Response(200, json=quotes_1502)

        return httpx.Response(
            404,
            json={
                "type": "error",
                "code": "e-request-0001",
                "description": f"Unmapped {method} {path}",
            },
        )

    return IiflRequestDataStock(
        environment=environment,
        api_key="demo_int_key",
        api_secret="demo_int_secret",
        access_token=DEMO_INTERACTIVE_JWT,
        market_api_key="demo_mkt_key",
        market_api_secret="demo_mkt_secret",
        market_access_token=DEMO_MARKET_JWT,
        client_code="IIFL0001",
        is_investor_client=is_investor_client,
        transport=httpx.MockTransport(_router),
    )
