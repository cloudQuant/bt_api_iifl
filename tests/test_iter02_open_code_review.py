"""Regression test suite for Iteration 02 Alibaba Open Code Review Delegate (`OCR-01..OCR-08`)."""

from __future__ import annotations

import asyncio
import json
from decimal import Decimal

import httpx
import pytest
from bt_api_base.contracts.errors import ContractError
from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    OrderLifecycleStatus,
    OrderSide,
    OrderSnapshot,
    OrderType,
)
from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

from bt_api_iifl.direct_write_provider import IiflDirectWriteProvider
from bt_api_iifl.symbol_codec import build_default_iifl_specs
from tests.conftest import build_golden_mock_feed


def _make_grant(writer: IiflDirectWriteProvider, intent_id: str, coid: str) -> WriteAdmissionGrant:
    nid = writer.reserve_native_identity(account_id="IIFL0001", client_order_id=coid)
    return WriteAdmissionGrant(
        intent_id=intent_id,
        route="IIFL___STK",
        session_generation=writer.current_session_generation(),
        native_identity=nid,
    )


def test_ocr01_untracked_lots_amend_no_75x_inflation_terminal_guards_and_bool_traps() -> None:
    recorded: list[httpx.Request] = []
    specs = build_default_iifl_specs("STK")

    def _router(req: httpx.Request) -> httpx.Response | None:
        if req.url.path == "/interactive/orders" and req.method == "GET":
            oid_param = req.url.params.get("appOrderID")
            if oid_param == "77001":
                return httpx.Response(
                    200,
                    json={
                        "type": "success",
                        "result": [
                            {
                                "AppOrderID": 77001,
                                "ExchangeSegment": "NSEFO",
                                "ExchangeInstrumentID": 54125,
                                "TradingSymbol": "NIFTY26DEC24500CE",
                                "OrderSide": "BUY",
                                "OrderType": "Limit",
                                "ProductType": "NRML",
                                "TimeInForce": "DAY",
                                "OrderQuantity": 75,
                                "OrderPrice": 210.0,
                                "CumulativeQuantity": 0,
                                "OrderStatus": "Open",
                            }
                        ],
                    },
                )
            if oid_param == "77002":
                return httpx.Response(
                    200,
                    json={
                        "type": "success",
                        "result": [
                            {
                                "AppOrderID": 77002,
                                "ExchangeSegment": "NSECM",
                                "ExchangeInstrumentID": 2885,
                                "TradingSymbol": "RELIANCE-EQ",
                                "OrderSide": "BUY",
                                "OrderType": "Limit",
                                "OrderQuantity": 10,
                                "OrderPrice": 1280.0,
                                "CumulativeQuantity": 10,
                                "OrderStatus": "Filled",
                            }
                        ],
                    },
                )
        if req.url.path == "/interactive/orders" and req.method == "PUT":
            return httpx.Response(
                200,
                json={"type": "success", "result": {"AppOrderID": 77001}},
            )
        return None

    feed = build_golden_mock_feed(
        custom_handler=_router,
        recorded_requests=recorded,
        is_investor_client=False,
    )
    try:
        writer = IiflDirectWriteProvider(
            feed,
            route="IIFL___STK",
            spec_resolver=specs.get,
        )

        # 1. Untracked amend with quantity_unit='lots' and new_quantity=None MUST preserve 75 shares
        am_out = writer.send_single_write(
            _make_grant(writer, "ocr01-am-77001", "coid-77001"),
            "amend_order",
            AmendOrderRequest(
                symbol="NSEFO:NIFTY26DEC24500CE",
                order_id="77001",
                quantity_unit="lots",
                new_price=Decimal("212.50"),
            ),
        )
        assert am_out.status == WriteStatus.SENT
        put_req = next(
            r for r in recorded if r.url.path == "/interactive/orders" and r.method == "PUT"
        )
        put_body = json.loads(put_req.content.decode("utf-8"))
        assert put_body["modifiedOrderQuantity"] == 75
        assert put_body["modifiedLimitPrice"] == pytest.approx(212.5)

        # 2. Remote terminal FILLED order 77002 rejects amend before wire PUT
        recorded.clear()
        term_remote_am = writer.send_single_write(
            _make_grant(writer, "ocr01-am-77002", "coid-77002"),
            "amend_order",
            AmendOrderRequest(
                symbol="NSECM:RELIANCE-EQ",
                order_id="77002",
                new_price=Decimal("1290.00"),
            ),
        )
        assert term_remote_am.status == WriteStatus.DEFINITE_REJECT
        assert not any(r.method == "PUT" for r in recorded)

        # 3. Locally tracked FILLED order rejects both amend and cancel without overwriting status
        from datetime import UTC, datetime

        filled_snap = OrderSnapshot(
            route="IIFL___STK",
            account_id="IIFL0001",
            symbol="NSECM:RELIANCE-EQ",
            order_id="77003",
            client_order_id="coid-77003",
            side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            status=OrderLifecycleStatus.FILLED,
            quantity=Decimal("10"),
            filled_quantity=Decimal("10"),
            quantity_unit="shares",
            price=Decimal("1280.00"),
            avg_fill_price=Decimal("1280.00"),
            updated_at_utc=datetime.now(UTC),
        )
        writer._record_tracked_order(
            oid_str="77003",
            coid_str="coid-77003",
            uniq_str="coid-77003",
            snap=filled_snap,
            strategy_id=None,
        )
        recorded.clear()
        can_term = writer.send_single_write(
            _make_grant(writer, "ocr01-can-77003", "coid-77003"),
            "cancel_order",
            CancelOrderRequest(symbol="NSECM:RELIANCE-EQ", order_id="77003"),
        )
        assert can_term.status == WriteStatus.DEFINITE_REJECT
        assert not any(r.method == "DELETE" for r in recorded)
        tracked_after = writer.lookup_tracked_order(order_id="77003", account_id="IIFL0001")
        assert tracked_after is not None
        assert tracked_after.status == OrderLifecycleStatus.FILLED

        # 4. Boolean-as-int traps and async_get_tick message code validation in stock.py
        with pytest.raises(ContractError):
            feed.convert_position(
                symbol="NSECM:RELIANCE-EQ",
                old_product_type="MIS",
                new_product_type="CNC",
                target_qty=True,
            )
        with pytest.raises(ContractError):
            feed.get_kline("NSECM:RELIANCE-EQ", "1m", count=True)
        with pytest.raises(ContractError):
            feed.make_order("NSECM:RELIANCE-EQ", 10, 1280, "buy-limit", disclosed_qty=True)
        with pytest.raises(ContractError):
            feed.get_tick("NSECM:RELIANCE-EQ", xts_message_code=True)
        with pytest.raises(ContractError):
            asyncio.run(feed.async_get_tick("NSECM:RELIANCE-EQ", xts_message_code=9999))
    finally:
        asyncio.run(feed.aclose())


def test_ocr02_paper_partial_fill_stop_margin_stateful_stop_limit_ioc_fok_and_bounded() -> None:
    from dataclasses import dataclass, field
    from datetime import UTC, datetime

    from bt_api_base.contracts.errors import CapabilityNotSupportedError
    from bt_api_base.contracts.models import OrderRequest, TickerSnapshot, TimeInForce

    from bt_api_iifl.live_route_driver import create_iifl_live_route_driver
    from bt_api_iifl.manifest import build_manifest

    @dataclass
    class _PaperCfg:
        route: str = "IIFL___STK"
        account_id: str = "IIFL0001"
        environment: str = "paper"
        write_enabled: bool = True
        options: dict[str, str] = field(
            default_factory=lambda: {"initial_equity_inr": "100000"}
        )

    manifest = build_manifest()
    driver = create_iifl_live_route_driver(
        manifest=manifest,
        descriptor=manifest.routes["IIFL___STK"],
        route_config=_PaperCfg(),
    )
    driver._max_paper_history = 16
    try:
        def _pgrant(intent: str, coid: str) -> WriteAdmissionGrant:
            nid = driver.reserve_native_identity(account_id="IIFL0001", client_order_id=coid)
            return WriteAdmissionGrant(
                intent_id=intent,
                route="IIFL___STK",
                session_generation=driver.current_session_generation(),
                native_identity=nid,
            )

        # 1. FOK rejected with CapabilityNotSupportedError BEFORE consuming grant
        fok_grant = _pgrant("ocr02-fok", "coid-fok")
        with pytest.raises(CapabilityNotSupportedError):
            driver.send_single_write(
                fok_grant,
                "place_order",
                OrderRequest(
                    symbol="NSECM:RELIANCE-EQ",
                    side=OrderSide.BUY,
                    order_type=OrderType.LIMIT,
                    quantity=Decimal("1"),
                    quantity_unit="shares",
                    price=Decimal("1280.00"),
                    time_in_force=TimeInForce.FOK,
                    client_order_id="coid-fok",
                ),
            )
        assert (
            fok_grant.consume(expected_generation=driver.current_session_generation())
            == fok_grant.native_identity
        )

        # 2. Uncrossed IOC order expires immediately and releases all locked margin
        driver.seed_ticker(
            TickerSnapshot(
                route="IIFL___STK",
                symbol="NSECM:RELIANCE-EQ",
                last_price=Decimal("1285.00"),
                bid_price=Decimal("1284.95"),
                ask_price=Decimal("1285.05"),
                observed_at_utc=datetime.now(UTC),
            )
        )
        ioc_out = driver.send_single_write(
            _pgrant("ocr02-ioc", "coid-ioc"),
            "place_order",
            OrderRequest(
                symbol="NSECM:RELIANCE-EQ",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("1270.00"),
                time_in_force=TimeInForce.IOC,
                client_order_id="coid-ioc",
            ),
        )
        assert ioc_out.status == WriteStatus.SENT
        assert ioc_out.order is not None
        assert ioc_out.order.status == OrderLifecycleStatus.EXPIRED
        assert driver.fetch_balances("IIFL0001")[0].locked == Decimal("0")
        assert len(driver.fetch_open_orders("IIFL0001")) == 0

        # 3. Oversized BUY STOP_MARKET order cannot bypass INR margin check
        stop_rej = driver.send_single_write(
            _pgrant("ocr02-stop-rej", "coid-stop-rej"),
            "place_order",
            OrderRequest(
                symbol="NSECM:RELIANCE-EQ",
                side=OrderSide.BUY,
                order_type=OrderType.STOP_MARKET,
                quantity=Decimal("1000"),
                quantity_unit="shares",
                stop_price=Decimal("1300.00"),
                client_order_id="coid-stop-rej",
            ),
        )
        assert stop_rej.status == WriteStatus.DEFINITE_REJECT
        assert stop_rej.error_code == "e-rms-0001"

        # 4. Stateful STOP_LIMIT triggers on spike (1301) and fills on pullback to limit (1295)
        sl_out = driver.send_single_write(
            _pgrant("ocr02-sl", "coid-sl"),
            "place_order",
            OrderRequest(
                symbol="NSECM:RELIANCE-EQ",
                side=OrderSide.BUY,
                order_type=OrderType.STOP_LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("1295.00"),
                stop_price=Decimal("1300.00"),
                client_order_id="coid-sl",
            ),
        )
        assert sl_out.status == WriteStatus.SENT
        driver.seed_ticker(
            TickerSnapshot(
                route="IIFL___STK",
                symbol="NSECM:RELIANCE-EQ",
                last_price=Decimal("1301.00"),
                bid_price=Decimal("1300.95"),
                ask_price=Decimal("1301.05"),
                observed_at_utc=datetime.now(UTC),
            )
        )
        still_open = driver.get_order("IIFL0001", "NSECM:RELIANCE-EQ", client_order_id="coid-sl")
        assert still_open is not None and still_open.status == OrderLifecycleStatus.OPEN
        driver.seed_ticker(
            TickerSnapshot(
                route="IIFL___STK",
                symbol="NSECM:RELIANCE-EQ",
                last_price=Decimal("1294.50"),
                bid_price=Decimal("1294.45"),
                ask_price=Decimal("1294.55"),
                observed_at_utc=datetime.now(UTC),
            )
        )
        now_filled = driver.get_order("IIFL0001", "NSECM:RELIANCE-EQ", client_order_id="coid-sl")
        assert now_filled is not None and now_filled.status == OrderLifecycleStatus.FILLED
        assert now_filled.filled_quantity == Decimal("10")

        # 5. Partial fill + crossing amend only executes remaining quantity (not total quantity!)
        part_out = driver.send_single_write(
            _pgrant("ocr02-part", "coid-part"),
            "place_order",
            OrderRequest(
                symbol="NSECM:SBIN-EQ",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("800.00"),
                client_order_id="coid-part",
            ),
        )
        assert part_out.order is not None
        p_oid = part_out.order.order_id
        with driver._lock:
            driver._apply_paper_fill_locked(
                order=driver._paper_orders[p_oid],
                fill_price=Decimal("800.00"),
                fill_qty=Decimal("4"),
                now_utc=datetime.now(UTC),
            )
        driver.seed_ticker(
            TickerSnapshot(
                route="IIFL___STK",
                symbol="NSECM:SBIN-EQ",
                last_price=Decimal("810.00"),
                bid_price=Decimal("809.95"),
                ask_price=Decimal("810.00"),
                observed_at_utc=datetime.now(UTC),
            )
        )
        am_part = driver.send_single_write(
            _pgrant("ocr02-part-am", "coid-part"),
            "amend_order",
            AmendOrderRequest(
                symbol="NSECM:SBIN-EQ",
                order_id=p_oid,
                new_price=Decimal("810.00"),
            ),
        )
        assert am_part.status == WriteStatus.SENT
        assert am_part.order is not None
        assert am_part.order.status == OrderLifecycleStatus.FILLED
        assert am_part.order.filled_quantity == Decimal("10")
        assert am_part.order.avg_fill_price == Decimal("806.00")
        sbin_pos = [p for p in driver.fetch_positions("IIFL0001") if p.symbol == "NSECM:SBIN-EQ"]
        assert len(sbin_pos) == 1 and sbin_pos[0].quantity == Decimal("10")

        # 6. Bounded paper history eviction keeps _paper_orders <= _max_paper_history (16)
        for i in range(22):
            cid = f"coid-cap-{i:02d}"
            driver.send_single_write(
                _pgrant(f"ocr02-cap-{i}", cid),
                "place_order",
                OrderRequest(
                    symbol="NSECM:IDEA-EQ",
                    side=OrderSide.BUY,
                    order_type=OrderType.MARKET,
                    quantity=Decimal("1"),
                    quantity_unit="shares",
                    client_order_id=cid,
                ),
            )
        assert len(driver._paper_orders) <= 16
        assert len(driver._paper_fills) <= 16
    finally:
        driver.close()


def test_ocr03_pre_strip_control_chars_ip_endpoint_guards_and_raw_decode_errors() -> None:
    from urllib.parse import urlunparse

    from bt_api_base.error import UnifiedErrorCode
    from bt_api_base.exceptions import RequestFailedError

    from bt_api_iifl.auth import (
        build_hostlookup_payload,
        build_thirdparty_login_url,
        build_xts_login_payload,
        extract_iifl_credentials,
        normalize_raw_xts_token,
    )
    from bt_api_iifl.environment import parse_iifl_environment, validate_environment_url
    from bt_api_iifl.errors import extract_iifl_error_from_exception

    # 1. Trailing/leading CR/LF/TAB must NOT be silently stripped before control-char rejection
    with pytest.raises(ContractError):
        normalize_raw_xts_token("tok_abc\r\n")
    with pytest.raises(ContractError):
        extract_iifl_credentials({"api_key": "key123\n", "api_secret": "sec123"})
    binding = extract_iifl_credentials({"api_key": "k1", "api_secret": "s1"})
    with pytest.raises(ContractError):
        build_xts_login_payload(binding, source="WEBAPI\r")
    with pytest.raises(ContractError):
        build_hostlookup_payload(binding, access_password="pwd\t")
    cb_url = urlunparse(("https", "localhost:8443", "/cb", "", "", ""))
    with pytest.raises(ContractError):
        build_thirdparty_login_url("app\n", cb_url)
    with pytest.raises(ContractError):
        parse_iifl_environment("live\n")

    feed = build_golden_mock_feed()
    try:
        with pytest.raises(ContractError):
            feed.search_instruments("RELIANCE\r\n")
        with pytest.raises(ContractError):
            feed.cancel_order("NSECM:RELIANCE-EQ", "1200048109\n")
        with pytest.raises(ContractError):
            feed.get_order_book(app_order_id="1200048109\r")
        with pytest.raises(ContractError):
            feed.get_profile(client_id="IIFL0001\n")
    finally:
        asyncio.run(feed.aclose())

    # 2. Raw IP literals forbidden in live; non-loopback private/link-local IPs forbidden everywhere
    live_loopback = urlunparse(("https", "127.0.0.1:8443", "", "", "", ""))
    link_local = urlunparse(("https", "169.254.169.254", "", "", "", ""))
    private_lan = urlunparse(("https", "192.168.1.25:8443", "", "", "", ""))
    ipv6_loopback = urlunparse(("http", "[::1]:9001", "", "", "", ""))
    trailing_crlf_url = urlunparse(("https", "mock.iifl.local", "", "", "", "")) + "\r\n"

    with pytest.raises(ContractError):
        validate_environment_url("live", live_loopback)
    with pytest.raises(ContractError):
        validate_environment_url("live", link_local)
    with pytest.raises(ContractError):
        validate_environment_url("paper", link_local)
    with pytest.raises(ContractError):
        validate_environment_url("paper", private_lan)
    with pytest.raises(ContractError):
        validate_environment_url("paper", trailing_crlf_url)
    assert validate_environment_url("paper", ipv6_loopback) == ipv6_loopback

    # 3. extract_iifl_error_from_exception parses JSON envelope followed by trailing status text
    exc = RequestFailedError(
        'HTTP 401 [context={invalid}] {"type":"error","code":"e-session-0001",'
        '"description":"Invalid Token"} (retries=0, status=401)'
    )
    classified = extract_iifl_error_from_exception(exc)
    assert classified is not None
    assert classified.code == "e-session-0001"
    assert classified.unified_code == UnifiedErrorCode.SESSION_EXPIRED
    assert classified.is_auth_error is True


def test_ocr04_cross_loop_async_refresh_prewire_write_refresh_expired_cutoff_and_retired() -> None:
    from datetime import UTC, datetime, timedelta
    from urllib.parse import urlunparse

    from bt_api_iifl.feeds.stock import IiflRequestDataStock
    from tests.conftest import DEMO_INTERACTIVE_JWT, load_golden_json

    int_login = load_golden_json("interactive_login.json")
    place_ack = load_golden_json("place_order_ack.json")
    balance_doc = load_golden_json("balance.json")
    stale_issued = datetime.now(UTC) - timedelta(days=2)
    alt_host_url = urlunparse(("https", "datablaze.iifl.com", "/interactive", "", "", ""))

    async_calls: list[tuple[str, str, str]] = []

    async def _async_handler(req: httpx.Request) -> httpx.Response:
        async_calls.append((req.method, req.url.path, req.headers.get("Authorization", "")))
        if req.url.path == "/interactive/user/session":
            return httpx.Response(200, json=int_login)
        if req.url.path == "/interactive/user/balance":
            return httpx.Response(200, json=balance_doc)
        if req.url.path == "/interactive/orders" and req.method == "POST":
            return httpx.Response(200, json=place_ack)
        return httpx.Response(404, json={"type": "error", "code": "e-request-0001"})

    def _sync_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/hostlookup":
            return httpx.Response(
                200,
                json={
                    "type": "success",
                    "result": {
                        "connectionString": alt_host_url,
                        "uniqueKey": "K2",
                    },
                },
            )
        if req.url.path == "/interactive/user/session":
            return httpx.Response(200, json=int_login)
        if req.url.path == "/interactive/orders" and req.method == "POST":
            return httpx.Response(200, json=place_ack)
        return httpx.Response(404, json={"type": "error", "code": "e-request-0001"})

    # 1. Cross-event-loop sequential asyncio.run() refreshes + pre-wire write refresh
    feed = IiflRequestDataStock(
        environment="live",
        api_key="demo_int_key",
        api_secret="demo_int_secret",
        access_token=DEMO_INTERACTIVE_JWT,
        access_token_issued_at_utc=stale_issued,
        client_code="IIFL0001",
        transport=httpx.MockTransport(_sync_handler),
        async_transport=httpx.MockTransport(_async_handler),
    )
    try:
        ord_resp = asyncio.run(
            feed.async_make_order("NSECM:RELIANCE-EQ", 10, 1280.0, "buy-limit")
        )
        assert ord_resp.get_data()[0].get_order_id() == str(place_ack["result"]["AppOrderID"])
        assert async_calls[0][1] == "/interactive/user/session"
        assert async_calls[1][1] == "/interactive/orders"
        assert async_calls[1][2] == int_login["result"]["token"]

        feed._interactive_token_issued_at_utc = stale_issued
        bal_resp = asyncio.run(feed.async_get_balance())
        assert len(bal_resp.get_data()) == 1

        # 2. discover_host() does not accumulate uninitialized _retired_async_engines
        fresh_sync_feed = IiflRequestDataStock(
            environment="live",
            api_key="demo_int_key",
            api_secret="demo_int_secret",
            access_token=DEMO_INTERACTIVE_JWT,
            hostlookup_password="2021HostLookUpAccess",
            transport=httpx.MockTransport(_sync_handler),
            async_transport=httpx.MockTransport(_async_handler),
        )
        try:
            fresh_sync_feed.discover_host()
            assert len(fresh_sync_feed._retired_async_engines) == 0
        finally:
            asyncio.run(fresh_sync_feed.aclose())
    finally:
        asyncio.run(feed.aclose())

    # 3. Locally expired token without refresh credentials fails closed BEFORE entering the wire
    sent_wire: list[str] = []

    def _never_hit(req: httpx.Request) -> httpx.Response:
        sent_wire.append(req.url.path)
        return httpx.Response(200, json=place_ack)

    no_refresh_feed = IiflRequestDataStock(
        environment="live",
        access_token=DEMO_INTERACTIVE_JWT,
        access_token_issued_at_utc=stale_issued,
        auto_refresh_token=False,
        transport=httpx.MockTransport(_never_hit),
    )
    try:
        with (
            no_refresh_feed.track_wire_entry() as tracker,
            pytest.raises(ContractError, match="expired"),
        ):
            no_refresh_feed.place_order(
                symbol="NSECM:RELIANCE-EQ",
                side="BUY",
                qty=10,
                order_type="LIMIT",
                limit_price="1280.00",
            )
        assert tracker.entered is False
        assert sent_wire == []
    finally:
        asyncio.run(no_refresh_feed.aclose())


def test_ocr05_decimal_exponent_bounds_and_same_second_natural_fill_cursor_monotonicity() -> None:
    from dataclasses import dataclass

    from bt_api_base.contracts.models import OrderRequest

    from bt_api_iifl.live_route_driver import IiflLiveRouteDriver
    from bt_api_iifl.manifest import build_manifest
    from bt_api_iifl.normalization import (
        derive_xts_order_unique_id,
        natural_fill_id_key,
        parse_iifl_fills_cursor,
        to_decimal,
    )

    # 1. Astronomical Decimal exponents & oversized strings fail closed in O(1)
    with pytest.raises(ContractError):
        to_decimal("1e9999999")
    with pytest.raises(ContractError):
        to_decimal("9" * 100)
    with pytest.raises(ContractError):
        to_decimal(Decimal("1E+1000000"))
    with pytest.raises(ContractError):
        parse_iifl_fills_cursor("1700000000000:99\r\n")
    with pytest.raises(ContractError):
        derive_xts_order_unique_id("coid\n1")

    assert natural_fill_id_key("99") < natural_fill_id_key("100")
    assert natural_fill_id_key("EXEC9") < natural_fill_id_key("EXEC10")

    # 2. Pre-built huge-exponent Decimal in OrderRequest rejected cleanly without CPU hang
    feed_w = build_golden_mock_feed()
    try:
        writer = IiflDirectWriteProvider(
            feed_w,
            route="IIFL___STK",
            spec_resolver=build_default_iifl_specs("STK").get,
        )
        bad_qty = writer.send_single_write(
            _make_grant(writer, "ocr05-qty", "coid-huge-qty"),
            "place_order",
            OrderRequest(
                symbol="NSECM:RELIANCE-EQ",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("1E+80"),
                quantity_unit="shares",
                price=Decimal("1280.00"),
            ),
        )
        assert bad_qty.status == WriteStatus.DEFINITE_REJECT

        bad_px = writer.send_single_write(
            _make_grant(writer, "ocr05-px", "coid-huge-px"),
            "place_order",
            OrderRequest(
                symbol="NSECM:RELIANCE-EQ",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("1E+80"),
            ),
        )
        assert bad_px.status == WriteStatus.DEFINITE_REJECT
    finally:
        asyncio.run(feed_w.aclose())

    # 3. Same-second fills ("99", "100", "EXEC9", "EXEC10") sort & paginate without loop/duplication
    def _trades_router(req: httpx.Request) -> httpx.Response | None:
        if req.url.path == "/interactive/orders/trades":
            return httpx.Response(
                200,
                json={
                    "type": "success",
                    "result": [
                        {
                            "AppOrderID": 9001,
                            "ExchangeSegment": "NSECM",
                            "ExchangeInstrumentID": 2885,
                            "TradingSymbol": "RELIANCE-EQ",
                            "OrderSide": "BUY",
                            "ExecutionID": "100",
                            "LastTradedPrice": 1281.0,
                            "LastTradedQuantity": 5,
                            "LastExecutionTransactTime": "10-12-2026 10:15:30",
                        },
                        {
                            "AppOrderID": 9001,
                            "ExchangeSegment": "NSECM",
                            "ExchangeInstrumentID": 2885,
                            "TradingSymbol": "RELIANCE-EQ",
                            "OrderSide": "BUY",
                            "ExecutionID": "99",
                            "LastTradedPrice": 1280.0,
                            "LastTradedQuantity": 5,
                            "LastExecutionTransactTime": "10-12-2026 10:15:30",
                        },
                        {
                            "AppOrderID": 9002,
                            "ExchangeSegment": "NSECM",
                            "ExchangeInstrumentID": 2885,
                            "TradingSymbol": "RELIANCE-EQ",
                            "OrderSide": "SELL",
                            "ExecutionID": "EXEC10",
                            "LastTradedPrice": 1283.0,
                            "LastTradedQuantity": 5,
                            "LastExecutionTransactTime": "10-12-2026 10:15:31",
                        },
                        {
                            "AppOrderID": 9002,
                            "ExchangeSegment": "NSECM",
                            "ExchangeInstrumentID": 2885,
                            "TradingSymbol": "RELIANCE-EQ",
                            "OrderSide": "SELL",
                            "ExecutionID": "EXEC9",
                            "LastTradedPrice": 1282.0,
                            "LastTradedQuantity": 5,
                            "LastExecutionTransactTime": "10-12-2026 10:15:31",
                        },
                    ],
                },
            )
        return None

    @dataclass
    class _LiveMockCfg:
        route: str = "IIFL___STK"
        account_id: str = "IIFL0001"
        environment: str = "live"
        write_enabled: bool = False

    manifest = build_manifest()
    t_feed = build_golden_mock_feed(custom_handler=_trades_router)
    drv = IiflLiveRouteDriver(
        manifest=manifest,
        descriptor=manifest.routes["IIFL___STK"],
        route_config=_LiveMockCfg(),
        feed=t_feed,
    )
    try:
        fills, cur1 = drv.fetch_fills("IIFL0001")
        assert [f.fill_id for f in fills] == ["99", "100", "EXEC9", "EXEC10"]
        assert cur1 is not None and cur1.endswith(":EXEC10")

        # Re-polling with terminal cursor returns 0 duplicate fills
        fills_again, cur2 = drv.fetch_fills("IIFL0001", cursor=cur1)
        assert fills_again == ()
        assert cur2 == cur1

        # Mid-second cursor ":99" yields ["100", "EXEC9", "EXEC10"] without skipping "100"
        first_ms = int(fills[0].occurred_at_utc.timestamp() * 1000)
        after_99, _ = drv.fetch_fills("IIFL0001", cursor=f"{first_ms}:99")
        assert [f.fill_id for f in after_99] == ["100", "EXEC9", "EXEC10"]
    finally:
        drv.close()
        asyncio.run(t_feed.aclose())


def test_ocr06_carryforward_position_avg_ohlc_envelope_flat_mtm_and_typed_ports_dealer() -> None:
    from dataclasses import dataclass

    from bt_api_base.contracts.errors import MalformedPayloadError, SnapshotUnavailableError

    from bt_api_iifl.containers import IiflBarData, IiflPositionData
    from bt_api_iifl.feeds.stock import IiflRequestDataStock
    from bt_api_iifl.live_route_driver import IiflLiveRouteDriver, fetch_iifl_history_bars
    from bt_api_iifl.manifest import build_manifest
    from bt_api_iifl.typed_ports import (
        IiflExecutionIdentityAssuranceAdapter,
        IiflOrderPositionEvidenceAdapter,
    )
    from bt_api_iifl.ws_stream import IiflSocketIoStreamAdapter, parse_xts_marketdata_event
    from tests.conftest import DEMO_INTERACTIVE_JWT, load_golden_json

    # 1. Carry-forward NRML position with BuyAveragePrice="0.00" falls back to NetAveragePrice
    carry_row = {
        "ExchangeSegment": "NSEFO",
        "ExchangeInstrumentID": 54120,
        "TradingSymbol": "NIFTY26DECFUT",
        "ProductType": "NRML",
        "Quantity": "75",
        "BuyAveragePrice": "0.00",
        "SellAveragePrice": "0.00",
        "NetAveragePrice": "24510.50",
        "LastTradedPrice": "24580.00",
        "UnrealizedMTM": "5212.50",
    }
    pos_container = IiflPositionData(carry_row, "NSEFO:NIFTY26DECFUT", "STK", True).init_data()
    assert pos_container.avg_price == pytest.approx(24510.50)

    stream = IiflSocketIoStreamAdapter("IIFL___STK", account_id="IIFL0001")
    stream.start()
    try:
        envs = stream.ingest_interactive_event("position", carry_row)
        assert len(envs) == 1
        ws_pos = envs[0].payload
        assert getattr(ws_pos, "avg_entry_price", None) == Decimal("24510.50")
    finally:
        stream.stop()

    # 2. Corrupt OHLC envelopes (high < low / high < open) rejected across REST, container & 1505 WS
    with pytest.raises(MalformedPayloadError):
        IiflBarData(
            "1733802300|1280.00|1270.00|1278.00|1275.00|1000|0|",
            "NSECM:RELIANCE-EQ",
        ).init_data()

    assert (
        parse_xts_marketdata_event(
            "1505-json-full",
            {
                "ExchangeSegment": 1,
                "ExchangeInstrumentID": 2885,
                "BarTime": 1733802300,
                "Open": 1280.0,
                "High": 1275.0,
                "Low": 1279.0,
                "Close": 1278.0,
                "BarVolume": 100,
            },
        )
        is None
    )

    positions_hits = 0
    recorded: list[httpx.Request] = []

    def _router(req: httpx.Request) -> httpx.Response | None:
        nonlocal positions_hits
        if req.url.path == "/apimarketdata/instruments/ohlc":
            return httpx.Response(
                200,
                json={
                    "type": "success",
                    "result": {"dataReponse": "1733802300|1280.0|1260.0|1275.0|1278.0|500|0|"},
                },
            )
        if req.url.path == "/interactive/user/balance":
            return httpx.Response(
                200,
                json={
                    "type": "success",
                    "result": {
                        "BalanceList": [
                            {
                                "limitHeader": "ALL|ALL|ALL",
                                "limitObject": {
                                    "RMSSubLimits": {
                                        "cashAvailable": "100000.00",
                                        "collateral": "0.00",
                                        "marginUtilized": "0.00",
                                        "netMarginAvailable": "100000.00",
                                        "unrealizedMTM": "0.00",
                                        "realizedMTM": "0.00",
                                    }
                                },
                            }
                        ]
                    },
                },
            )
        if req.url.path == "/interactive/portfolio/positions":
            positions_hits += 1
            return httpx.Response(
                200,
                json={"type": "success", "result": {"positionList": [carry_row]}},
            )
        return None

    @dataclass
    class _LiveCfg:
        route: str = "IIFL___STK"
        account_id: str = "IIFL0001"
        environment: str = "live"
        write_enabled: bool = False

    manifest = build_manifest()
    feed = build_golden_mock_feed(
        custom_handler=_router,
        recorded_requests=recorded,
        is_investor_client=False,
    )
    drv = IiflLiveRouteDriver(
        manifest=manifest,
        descriptor=manifest.routes["IIFL___STK"],
        route_config=_LiveCfg(),
        feed=feed,
    )
    try:
        with pytest.raises(SnapshotUnavailableError):
            fetch_iifl_history_bars(feed, "NSECM:RELIANCE-EQ", "1m", limit=5)

        # 3. Flat balance with explicit unrealizedMTM="0.00" skips extra /positions round-trip
        positions_hits = 0
        summary = drv.get_account_summary("IIFL0001")
        assert summary.equity == Decimal("100000.00")
        assert positions_hits == 0

        # fetch_positions preserves NetAveragePrice when BuyAveragePrice=="0.00"
        pos_list = drv.fetch_positions("IIFL0001")
        assert len(pos_list) == 1
        assert pos_list[0].avg_entry_price == Decimal("24510.50")

        # 4. typed_ports dealer clientID propagation & post-login identity mismatch rejection
        recorded.clear()
        ev_port = IiflOrderPositionEvidenceAdapter(feed, account_id="IIFL0001")
        assert ev_port.has_authoritative_cut("IIFL0001") is True
        assert any(
            r.url.path == "/interactive/orders" and r.url.params.get("clientID") == "IIFL0001"
            for r in recorded
        )
        assert any(
            r.url.path == "/interactive/portfolio/positions"
            and r.url.params.get("clientID") == "IIFL0001"
            for r in recorded
        )
    finally:
        drv.close()
        asyncio.run(feed.aclose())

    # Pre-login identity adapter constructed before login_interactive() still rejects wrong ClientId
    int_login = load_golden_json("interactive_login.json")

    def _mismatch_profile_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/interactive/user/session":
            return httpx.Response(200, json=int_login)
        if req.url.path == "/interactive/user/profile":
            return httpx.Response(
                200,
                json={"type": "success", "result": {"ClientId": "OTHER9999"}},
            )
        return httpx.Response(404, json={"type": "error", "code": "e-request-0001"})

    prelogin_feed = IiflRequestDataStock(
        environment="live",
        api_key="demo_int_key",
        api_secret="demo_int_secret",
        is_investor_client=False,
        transport=httpx.MockTransport(_mismatch_profile_handler),
    )
    try:
        assert prelogin_feed.client_code == ""
        id_port = IiflExecutionIdentityAssuranceAdapter(prelogin_feed, account_id="IIFL0001")
        assert id_port.verify_account_identity("IIFL0001", "live") is False
        assert DEMO_INTERACTIVE_JWT
    finally:
        asyncio.run(prelogin_feed.aclose())


def test_ocr07_bounded_lru_instrument_registry_hyphenated_nse_equities_and_control_chars() -> None:
    from bt_api_iifl.symbol_codec import (
        _SEG_TOKEN_TO_SYMBOL,
        _SYMBOL_TO_TOKEN,
        IiflSymbolCodec,
        lookup_symbol_by_segment_and_id,
        parse_iifl_symbol,
        register_iifl_instrument_token,
    )

    codec = IiflSymbolCodec("STK")

    # 1. Hyphenated NSE cash equities normalize deterministically to -EQ with base_ccy preserved
    assert parse_iifl_symbol("NSE:BAJAJ-AUTO") == ("NSECM", "BAJAJ-AUTO-EQ")
    assert codec.to_canonical_symbol("NSECM:BAJAJ-AUTO") == "NSECM:BAJAJ-AUTO-EQ"
    assert codec.to_canonical_symbol("NSECM:BAJAJ-AUTO-EQ") == "NSECM:BAJAJ-AUTO-EQ"
    assert codec.to_canonical_symbol("NSECM:BAJAJ-AUTO-BE") == "NSECM:BAJAJ-AUTO-BE"
    inst_id = codec.to_instrument_id("NSE:BAJAJ-AUTO")
    assert inst_id.canonical_symbol == "NSECM:BAJAJ-AUTO-EQ"
    assert inst_id.base_ccy == "BAJAJ-AUTO"

    # Hint normalization on lookup_symbol_by_segment_and_id for hyphenated equities
    reg_sym = lookup_symbol_by_segment_and_id("NSECM", 16669, trading_symbol_hint="BAJAJ-AUTO")
    assert reg_sym == "NSECM:BAJAJ-AUTO-EQ"

    # 2. Raw control characters before .strip() rejected fail-closed
    with pytest.raises(ContractError):
        parse_iifl_symbol("NSECM:RELIANCE-EQ\r\n")
    with pytest.raises(ContractError):
        register_iifl_instrument_token("NSECM", "TESTSYM-EQ\n", 991111)

    # 3. Bounded LRU cap evicts oldest dynamic symbols while protecting baseline defaults
    cap = 20
    for idx in range(30):
        register_iifl_instrument_token(
            "NSEFO",
            f"TMPOPT26DEC{20000 + idx}CE",
            910000 + idx,
            max_entries=cap,
        )
    assert len(_SYMBOL_TO_TOKEN) <= cap
    assert len(_SEG_TOKEN_TO_SYMBOL) <= cap
    # Baseline RELIANCE-EQ (2885) and NIFTY26DECFUT (54120) remain protected
    assert _SYMBOL_TO_TOKEN["NSECM:RELIANCE-EQ"] == 2885
    assert _SYMBOL_TO_TOKEN["NSEFO:NIFTY26DECFUT"] == 54120
    # Oldest dynamic symbol evicted while newest dynamic symbols remain
    assert "NSEFO:TMPOPT26DEC20000CE" not in _SYMBOL_TO_TOKEN
    assert _SYMBOL_TO_TOKEN["NSEFO:TMPOPT26DEC20029CE"] == 910029


def test_ocr08_ci_release_workflows_and_readme_contract_alignment() -> None:
    from pathlib import Path

    repo_root = Path(__file__).resolve().parents[1]
    ci_text = (repo_root / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    rel_text = (repo_root / ".github" / "workflows" / "release.yml").read_text(encoding="utf-8")
    readme_text = (repo_root / "README.md").read_text(encoding="utf-8")

    assert "bt_api_base>=1.0.0,<2.0.0" in ci_text
    assert "bt_api_base>=0.15,<1.0" not in ci_text
    assert "ruff check --no-cache src tests" in ci_text
    assert "ruff check bt_api_iifl" not in ci_text
    assert "mypy --config-file pyproject.toml src/bt_api_iifl tests" in ci_text
    assert "-W error::ResourceWarning" in ci_text
    assert "dev" in ci_text
    assert "permissions:\n  contents: read" in ci_text

    assert "permissions:\n  contents: read" in rel_text
    assert "mypy --config-file pyproject.toml src/bt_api_iifl tests" in rel_text

    assert "IiflSocketIoStreamAdapter" in readme_text
    assert "IiflMarketDataSocketStream" not in readme_text







