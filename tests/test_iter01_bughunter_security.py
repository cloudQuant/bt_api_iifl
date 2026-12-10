"""Regression test suite for Iteration 01 BugHunter & Defensive Code Audit (`BHS-01..BHS-08`)."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from urllib.parse import urlunparse

import httpx
import pytest
from bt_api_base.contracts.errors import ContractError
from bt_api_base.contracts.models import (
    AmendOrderRequest,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderType,
    TickerSnapshot,
)
from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

from bt_api_iifl.auth import build_thirdparty_login_url, extract_access_token_from_redirect
from bt_api_iifl.environment import (
    LIVE_ROOT_HOST,
    PAPER_MOCK_ROOT_URL,
    validate_environment_url,
    validate_hostlookup_connection_string,
)
from bt_api_iifl.errors import IiflErrorTranslator, redact_iifl_sensitive_data
from bt_api_iifl.feeds.stock import IiflRequestDataStock
from bt_api_iifl.live_route_driver import IiflLiveRouteDriver, create_iifl_live_route_driver
from bt_api_iifl.manifest import build_manifest
from tests.conftest import DEMO_INTERACTIVE_JWT, load_golden_json


@dataclass
class _PaperConfig:
    route: str = "IIFL___STK"
    account_id: str = "IIFL0001"
    environment: str = "paper"
    write_enabled: bool = True
    options: dict[str, str] = field(default_factory=lambda: {"initial_equity_inr": "2000000"})


def _grant(driver: IiflLiveRouteDriver, intent_id: str, coid: str) -> WriteAdmissionGrant:
    nid = driver.reserve_native_identity(account_id="IIFL0001", client_order_id=coid)
    return WriteAdmissionGrant(
        intent_id=intent_id,
        route="IIFL___STK",
        session_generation=driver.current_session_generation(),
        native_identity=nid,
    )


def test_bhs01_paper_rejected_amend_preserves_locked_margin_and_duplicate_coid_rejected() -> None:
    manifest = build_manifest()
    desc = manifest.routes["IIFL___STK"]
    driver = create_iifl_live_route_driver(
        manifest=manifest,
        descriptor=desc,
        route_config=_PaperConfig(),
    )
    try:
        out1 = driver.send_single_write(
            _grant(driver, "bhs01-place-1", "coid-bhs01-1"),
            "place_order",
            OrderRequest(
                symbol="NSECM:RELIANCE-EQ",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("1000"),
                quantity_unit="shares",
                price=Decimal("1000.00"),
                client_order_id="coid-bhs01-1",
            ),
        )
        assert out1.status == WriteStatus.SENT
        bal_before = driver.fetch_balances("IIFL0001")[0]
        assert bal_before.available == Decimal("1000000.00")
        assert bal_before.locked == Decimal("1000000.00")

        dup_out = driver.send_single_write(
            _grant(driver, "bhs01-dup", "coid-bhs01-1"),
            "place_order",
            OrderRequest(
                symbol="NSECM:RELIANCE-EQ",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("1"),
                quantity_unit="shares",
                price=Decimal("1000.00"),
                client_order_id="coid-bhs01-1",
            ),
        )
        assert dup_out.status == WriteStatus.DEFINITE_REJECT

        rej_amend = driver.send_single_write(
            _grant(driver, "bhs01-amend-rej", "coid-bhs01-1"),
            "amend_order",
            AmendOrderRequest(
                symbol="NSECM:RELIANCE-EQ",
                client_order_id="coid-bhs01-1",
                new_quantity=Decimal("2500"),
                quantity_unit="shares",
                new_price=Decimal("1000.00"),
            ),
        )
        assert rej_amend.status == WriteStatus.DEFINITE_REJECT
        assert rej_amend.error_code == "e-rms-0001"

        bal_after = driver.fetch_balances("IIFL0001")[0]
        assert bal_after.available == Decimal("1000000.00")
        assert bal_after.locked == Decimal("1000000.00")
    finally:
        driver.close()


def test_bhs01_paper_lots_notional_settlement_and_amend_immediate_crossing() -> None:
    manifest = build_manifest()
    desc = manifest.routes["IIFL___STK"]
    driver = create_iifl_live_route_driver(
        manifest=manifest,
        descriptor=desc,
        route_config=_PaperConfig(),
    )
    try:
        driver.seed_ticker(
            TickerSnapshot(
                route="IIFL___STK",
                symbol="NSEFO:NIFTY26DEC24500CE",
                last_price=Decimal("200.00"),
                bid_price=Decimal("199.95"),
                ask_price=Decimal("200.00"),
                observed_at_utc=datetime.now(UTC),
            )
        )
        place_out = driver.send_single_write(
            _grant(driver, "bhs01-lot-1", "coid-lot-1"),
            "place_order",
            OrderRequest(
                symbol="NSEFO:NIFTY26DEC24500CE",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("1"),
                quantity_unit="lots",
                price=Decimal("190.00"),
                client_order_id="coid-lot-1",
            ),
        )
        assert place_out.status == WriteStatus.SENT
        assert place_out.order is not None
        assert place_out.order.status == OrderLifecycleStatus.OPEN
        bal_open = driver.fetch_balances("IIFL0001")[0]
        assert bal_open.locked == Decimal("14250.00")

        amend_out = driver.send_single_write(
            _grant(driver, "bhs01-lot-amend", "coid-lot-1"),
            "amend_order",
            AmendOrderRequest(
                symbol="NSEFO:NIFTY26DEC24500CE",
                client_order_id="coid-lot-1",
                new_price=Decimal("200.00"),
            ),
        )
        assert amend_out.status == WriteStatus.SENT
        assert amend_out.order is not None
        assert amend_out.order.status == OrderLifecycleStatus.FILLED

        bal_filled = driver.fetch_balances("IIFL0001")[0]
        assert bal_filled.locked == Decimal("0.00")
        assert bal_filled.available == Decimal("1985000.00")

        pos = driver.fetch_positions("IIFL0001")
        assert len(pos) == 1
        assert pos[0].quantity == Decimal("75")
        assert pos[0].quantity_unit == "shares"

        close_out = driver.send_single_write(
            _grant(driver, "bhs01-lot-close", "coid-lot-close"),
            "place_order",
            OrderRequest(
                symbol="NSEFO:NIFTY26DEC24500CE",
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                quantity=Decimal("75"),
                quantity_unit="shares",
                client_order_id="coid-lot-close",
            ),
        )
        assert close_out.status == WriteStatus.SENT
        assert len(driver.fetch_positions("IIFL0001")) == 0
    finally:
        driver.close()


def test_bhs02_url_authority_guards_and_hostlookup_sync_async_engine_parity() -> None:
    url_with_query = urlunparse(("https", LIVE_ROOT_HOST, "", "", "extra=1", ""))
    url_with_frag = urlunparse(("https", LIVE_ROOT_HOST, "", "", "", "section"))
    netloc_with_cred = "acct@" + LIVE_ROOT_HOST
    url_with_cred = urlunparse(("https", netloc_with_cred, "", "", "", ""))

    for bad_url in (url_with_query, url_with_frag, url_with_cred):
        with pytest.raises(ContractError):
            validate_environment_url("live", bad_url)

    with pytest.raises(ContractError):
        validate_hostlookup_connection_string(
            f"{PAPER_MOCK_ROOT_URL}/interactive",
            environment="live",
        )

    parent_domain = LIVE_ROOT_HOST.split(".", 1)[1]
    alt_live_root = urlunparse(("https", f"datablaze.{parent_domain}", "", "", "", ""))

    def _hl_router(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/hostlookup":
            return httpx.Response(
                200,
                json={
                    "type": "success",
                    "code": "s-user-0001",
                    "result": {
                        "uniqueKey": "IIFL_XTS_ALT_02",
                        "connectionString": f"{alt_live_root}/interactive",
                    },
                },
            )
        return httpx.Response(200, json={"type": "success", "result": {"ClientId": "IIFL0001"}})

    feed = IiflRequestDataStock(
        environment="live",
        access_token=DEMO_INTERACTIVE_JWT,
        transport=httpx.MockTransport(_hl_router),
    )
    try:
        feed.discover_host(access_password="demo_hl_access_value")
        assert feed.http_engine.base_url == alt_live_root
        assert feed.async_http_engine.base_url == alt_live_root
        assert feed.get_environment_info()["root_base_url"] == alt_live_root
        assert (
            feed.get_environment_info()["interactive_base_url"] == f"{alt_live_root}/interactive"
        )
    finally:
        asyncio.run(feed.aclose())


def test_bhs03_oauth_tls_recursive_redaction_and_async_reactive_relogin() -> None:
    # 1. Remote non-loopback OAuth returnURL must reject plain HTTP; loopback HTTP allowed
    remote_plain = urlunparse(("http", "app.client.example", "/cb", "", "", ""))
    with pytest.raises(ContractError):
        build_thirdparty_login_url("APPKEY1", remote_plain)
    loopback_plain = urlunparse(("http", "localhost:9000", "/cb", "", "", ""))
    assert "appKey=APPKEY1" in build_thirdparty_login_url("APPKEY1", loopback_plain)

    # Fragment #accessToken=... extraction
    frag_cb = urlunparse(
        ("https", "app.client.example", "/cb", "", "", f"accessToken={DEMO_INTERACTIVE_JWT}")
    )
    assert extract_access_token_from_redirect(frag_cb) == DEMO_INTERACTIVE_JWT

    # 2. Recursive UnifiedError context & camelCase accessToken redaction
    raw_err = {
        "type": "error",
        "code": "e-session-0001",
        "description": f"Invalid token accessToken={DEMO_INTERACTIVE_JWT}",
        "token": DEMO_INTERACTIVE_JWT,
        "nested": {"secretKey": "sensitive_xts_val_01"},
    }
    translated = IiflErrorTranslator.translate(raw_err, "IIFL")
    assert translated is not None
    assert DEMO_INTERACTIVE_JWT not in translated.message
    assert DEMO_INTERACTIVE_JWT not in str(translated.context["raw_response"])
    assert "sensitive_xts_val_01" not in str(translated.context["raw_response"])
    assert translated.context["raw_response"]["nested"]["secretKey"] in {"***", "***REDACTED***"}
    scrubbed_q = redact_iifl_sensitive_data("cb?accessToken=tok_alpha_99&x=1")
    assert "tok_alpha_99" not in scrubbed_q
    assert "accessToken=***REDACTED***" in scrubbed_q

    # 3. Async single-flight reactive re-login on expired session
    err_fixtures = load_golden_json("errors.json")
    int_login = load_golden_json("interactive_login.json")
    balance = load_golden_json("balance.json")
    login_calls = 0
    bal_calls = 0

    async def _async_handler(req: httpx.Request) -> httpx.Response:
        nonlocal login_calls, bal_calls
        if req.url.path == "/interactive/user/balance":
            bal_calls += 1
            if req.headers.get("Authorization") != int_login["result"]["token"]:
                return httpx.Response(200, json=err_fixtures["session_expired"])
            return httpx.Response(200, json=balance)
        if req.url.path == "/interactive/user/session" and req.method == "POST":
            login_calls += 1
            return httpx.Response(200, json=int_login)
        return httpx.Response(404, json={"type": "error", "code": "e-request-0001"})

    async def _run_async_refresh() -> None:
        feed = IiflRequestDataStock(
            environment="live",
            api_key="demo_int_key",
            api_secret="demo_int_secret",
            access_token="expired_raw_token_val",
            client_code="IIFL0001",
            async_transport=httpx.MockTransport(_async_handler),
        )
        try:
            r1, r2 = await asyncio.gather(feed.async_get_balance(), feed.async_get_balance())
            assert len(r1.get_data()) == 1
            assert len(r2.get_data()) == 1
            assert login_calls == 1
            assert feed.session_generation == 2
        finally:
            await feed.aclose()

    asyncio.run(_run_async_refresh())
