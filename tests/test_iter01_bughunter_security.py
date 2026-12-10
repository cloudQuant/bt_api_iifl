"""Regression test suite for Iteration 01 BugHunter & Defensive Code Audit (`BHS-01..BHS-08`)."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from urllib.parse import urlunparse

import httpx
import pytest
from bt_api_base.contracts.errors import ContractError, MalformedPayloadError
from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderType,
    TickerSnapshot,
)
from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

from bt_api_iifl.auth import build_thirdparty_login_url, extract_access_token_from_redirect
from bt_api_iifl.containers import IiflBarData, IiflPositionData, IiflSymbolData, IiflTickerData
from bt_api_iifl.containers._helpers import parse_epoch_seconds
from bt_api_iifl.direct_write_provider import IiflDirectWriteProvider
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
from bt_api_iifl.ws_stream import IiflSocketIoStreamAdapter
from tests.conftest import DEMO_INTERACTIVE_JWT, build_golden_mock_feed, load_golden_json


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


def test_bhs04_zero_price_amend_guard_bounded_uniq_lru_and_cancel_validation() -> None:
    recorded: list[httpx.Request] = []
    feed = build_golden_mock_feed(recorded_requests=recorded)
    try:
        # Direct modify_order rejects zero limitPrice on LIMIT
        with pytest.raises(ContractError):
            feed.modify_order(1200043151, modified_order_quantity=10, modified_limit_price=0)
        # disclosedQuantity > orderQuantity rejected
        with pytest.raises(ContractError):
            feed.place_order(
                symbol="NSECM:RELIANCE-EQ",
                side="BUY",
                qty=10,
                limit_price=1280,
                disclosed_qty=20,
            )
        # squareoff_position rejects boolean / non-positive qty
        with pytest.raises(ContractError):
            feed.squareoff_position(symbol="NSECM:RELIANCE-EQ", squareoff_qty_value=0)

        writer = IiflDirectWriteProvider(feed, route="IIFL___STK", max_tracked_orders=16)

        # 1. Untracked LIMIT amend without new_price when remote lookup has no price -> REJECT
        nid_am = writer.reserve_native_identity(account_id="IIFL0001", client_order_id="am-zero")
        grant_am = WriteAdmissionGrant(
            intent_id="bhs04-am-zero",
            route="IIFL___STK",
            session_generation=writer.current_session_generation(),
            native_identity=nid_am,
        )
        am_out = writer.send_single_write(
            grant_am,
            "amend_order",
            AmendOrderRequest(
                symbol="NSECM:RELIANCE-EQ",
                order_id="9999999999",
                new_quantity=Decimal("10"),
                quantity_unit="shares",
            ),
        )
        assert am_out.status == WriteStatus.DEFINITE_REJECT
        assert not any(r.method == "PUT" and r.url.path == "/interactive/orders" for r in recorded)

        # 2. Untracked cancel with empty symbol rejects instead of inventing NSECM:RELIANCE-EQ
        nid_can = writer.reserve_native_identity(account_id="IIFL0001", client_order_id="can-empty")
        grant_can = WriteAdmissionGrant(
            intent_id="bhs04-can-empty",
            route="IIFL___STK",
            session_generation=writer.current_session_generation(),
            native_identity=nid_can,
        )
        can_out = writer.send_single_write(
            grant_can,
            "cancel_order",
            CancelOrderRequest(symbol="", order_id="9999999999"),
        )
        assert can_out.status == WriteStatus.DEFINITE_REJECT

        # 3. Bounded LRU eviction cleans _order_id_by_uniq across 25 distinct AppOrderIDs
        seq_oid = 1200043000

        def _distinct_place_handler(req: httpx.Request) -> httpx.Response | None:
            nonlocal seq_oid
            if req.url.path == "/interactive/orders" and req.method == "POST":
                seq_oid += 1
                return httpx.Response(
                    200,
                    json={
                        "type": "success",
                        "code": "s-order-0001",
                        "result": {"AppOrderID": seq_oid},
                    },
                )
            return None

        lru_feed = IiflRequestDataStock(
            environment="live",
            access_token=DEMO_INTERACTIVE_JWT,
            rate_limiter=None,
            transport=httpx.MockTransport(
                lambda req: (
                    _distinct_place_handler(req)
                    or httpx.Response(200, json={"type": "success", "result": []})
                )
            ),
        )
        lru_feed.http_engine.rate_limiter = None
        try:
            lru_writer = IiflDirectWriteProvider(
                lru_feed, route="IIFL___STK", max_tracked_orders=16
            )
            for idx in range(25):
                coid_i = f"coid_lru_{idx:02d}"
                nid_i = lru_writer.reserve_native_identity(
                    account_id="IIFL0001", client_order_id=coid_i
                )
                grant_i = WriteAdmissionGrant(
                    intent_id=f"bhs04-lru-{idx}",
                    route="IIFL___STK",
                    session_generation=lru_writer.current_session_generation(),
                    native_identity=nid_i,
                )
                out_i = lru_writer.send_single_write(
                    grant_i,
                    "place_order",
                    OrderRequest(
                        symbol="NSECM:RELIANCE-EQ",
                        side=OrderSide.BUY,
                        order_type=OrderType.LIMIT,
                        quantity=Decimal("1"),
                        quantity_unit="shares",
                        price=Decimal("1280.00"),
                        client_order_id=coid_i,
                    ),
                )
                assert out_i.status == WriteStatus.SENT
            assert len(lru_writer._coid_by_order_id) == 16
            assert len(lru_writer._order_id_by_uniq) == 16
            assert len(lru_writer._uniq_by_order_id) == 16
            assert lru_writer.lookup_venue_order_id("coid_lru_00", account_id="IIFL0001") is None
            assert (
                lru_writer.lookup_venue_order_id("coid_lru_24", account_id="IIFL0001")
                == "1200043025"
            )
        finally:
            lru_feed.disconnect()
    finally:
        feed.disconnect()


def test_bhs05_bse_string_zero_holding_fractional_epoch_and_none_fallbacks() -> None:
    # 1. BSE-only holding with string "0" ExchangeNSEInstrumentId must resolve to BSECM
    bse_holding_payload = {
        "type": "success",
        "result": {
            "RMSHoldings": {
                "Holdings": [
                    {
                        "ISIN": "INE062A01020",
                        "ExchangeNSEInstrumentId": "0",
                        "ExchangeBSEInstrumentId": "500112",
                        "TradingSymbol": "SBIN",
                        "HoldingQuantity": 15,
                        "BuyAvgPrice": None,
                        "buyAvgPrice": "840.25",
                    }
                ]
            }
        },
    }
    pos = IiflPositionData(bse_holding_payload, "", "STK", True)
    pos.init_data()
    assert pos.position_symbol_name == "BSECM:SBIN-A"
    assert pos.avg_price == pytest.approx(840.25)

    # 2. Fractional epoch string & unparseable string returning None (no fabricated wall-clock)
    assert parse_epoch_seconds("1733802300.5") == pytest.approx(1733802300.5)
    assert parse_epoch_seconds("unparseable-timestamp") is None

    # 3. None-key fallback on SymbolData & TickerData
    sym = IiflSymbolData(
        {
            "ExchangeSegment": "NSECM",
            "ExchangeInstrumentID": 2885,
            "NameWithSeries": "RELIANCE-EQ",
            "TickSize": None,
            "tickSize": "0.01",
            "LotSize": None,
            "lotSize": "5",
        },
        True,
    )
    sym.init_data()
    assert sym.price_unit == pytest.approx(0.01)
    assert sym.qty_unit == pytest.approx(5.0)

    tk = IiflTickerData(
        {
            "ExchangeSegment": 1,
            "ExchangeInstrumentID": 2885,
            "Touchline": {"LastTradedPrice": None},
            "LastTradedPrice": "1291.25",
        },
        "NSECM:RELIANCE-EQ",
        "STK",
        True,
    )
    assert tk.get_last_price() == pytest.approx(1291.25)

    # 4. Empty dataReponse must fail closed with MalformedPayloadError
    empty_bar = IiflBarData(
        {"type": "success", "result": {"dataReponse": ""}},
        "NSECM:2885",
        "STK",
        True,
    )
    with pytest.raises(MalformedPayloadError):
        empty_bar.init_data()


def test_bhs06_socketio_partial_startup_rollback_and_intrasecond_tick_dedup() -> None:
    feed = build_golden_mock_feed()
    try:
        attempts = 0

        class _FlakySioClient:
            def __init__(self, **_kwargs: object) -> None:
                self.disconnected = False

            def on(self, _event: str, _handler: object) -> None:
                return None

            def connect(
                self,
                _url: str,
                *,
                socketio_path: str,
                transports: list[str],
            ) -> None:
                nonlocal attempts
                del socketio_path, transports
                attempts += 1
                if attempts == 1:
                    raise RuntimeError("simulated Socket.IO handshake failure")

            def disconnect(self) -> None:
                self.disconnected = True

        stream = IiflSocketIoStreamAdapter(
            "IIFL___STK",
            feed=feed,
            connect_network=True,
            socketio_client_factory=_FlakySioClient,
        )
        with pytest.raises(RuntimeError):
            stream.start()
        assert stream.is_healthy is False

        stream.start()
        try:
            assert stream.is_healthy is True

            t1 = {
                "ExchangeSegment": 1,
                "ExchangeInstrumentID": 2885,
                "ExchangeTimeStamp": 1733802300,
                "Touchline": {
                    "LastTradedPrice": 1285.50,
                    "LastUpdateTime": 1733802300,
                    "BidInfo": {"Price": 1285.45, "Size": 100},
                    "AskInfo": {"Price": 1285.55, "Size": 100},
                },
            }
            t2 = {
                "ExchangeSegment": 1,
                "ExchangeInstrumentID": 2885,
                "ExchangeTimeStamp": 1733802300,
                "Touchline": {
                    "LastTradedPrice": 1286.10,
                    "LastUpdateTime": 1733802300,
                    "BidInfo": {"Price": 1286.05, "Size": 120},
                    "AskInfo": {"Price": 1286.15, "Size": 90},
                },
            }
            ev1 = stream.ingest_marketdata_event("1501-json-full", t1)
            ev2 = stream.ingest_marketdata_event("1501-json-full", t2)
            ev2_dup = stream.ingest_marketdata_event("1501-json-full", t2)
            assert ev1 is not None
            assert ev2 is not None
            assert ev2_dup is None
            assert ev1.dedup_key != ev2.dedup_key
            assert ev2.sequence > ev1.sequence
            page = stream.poll_events(after_sequence=0, limit=10)
            assert len(page.events) == 2
        finally:
            stream.stop()
    finally:
        feed.disconnect()


def test_bhs07_container_freeze_multidepth_borrowed_feed_and_dealer_routing() -> None:
    import json

    feed = build_golden_mock_feed()
    try:
        # 1. Every normalized container family returned by RequestData.get_data() MUST be frozen
        batches = [
            feed.get_profile().get_data(),
            feed.get_balance().get_data(),
            feed.get_master(("NSECM",)).get_data(),
            feed.get_quotes(["NSECM:RELIANCE-EQ"], xts_message_code=1501).get_data(),
            feed.get_market_depth("NSECM:RELIANCE-EQ").get_data(),
            feed.get_ohlc(
                "NSECM:RELIANCE-EQ",
                "1m",
                start_time="Dec 10 2024 091500",
                end_time="Dec 10 2024 153000",
            ).get_data(),
            feed.get_order_book().get_data(),
            feed.get_trade_book().get_data(),
            feed.get_positions().get_data(),
            feed.get_holdings().get_data(),
        ]
        for batch in batches:
            assert len(batch) >= 1
            for item in batch:
                assert item.is_frozen() is True

        # 2. Multi-instrument 1502 depth normalization & borrowed-feed close ownership
        depth_fixture = load_golden_json("quotes_1502.json")
        first_quote = json.loads(depth_fixture["result"]["listQuotes"][0])
        second_quote = dict(first_quote)
        second_quote["ExchangeInstrumentID"] = 11536
        multi_depth_payload = {
            "type": "success",
            "code": "s-quotes-0001",
            "result": {
                "mdp": 1502,
                "listQuotes": [json.dumps(first_quote), json.dumps(second_quote)],
            },
        }

        dealer_reqs: list[httpx.Request] = []

        def _dealer_router(req: httpx.Request) -> httpx.Response:
            dealer_reqs.append(req)
            if req.url.path == "/apimarketdata/instruments/quotes":
                return httpx.Response(200, json=multi_depth_payload)
            if req.url.path == "/interactive/user/balance":
                return httpx.Response(200, json=load_golden_json("balance.json"))
            if req.url.path == "/interactive/portfolio/positions":
                return httpx.Response(200, json=load_golden_json("positions.json"))
            if req.url.path == "/interactive/portfolio/holdings":
                return httpx.Response(200, json=load_golden_json("holdings.json"))
            if req.url.path == "/interactive/orders/trades":
                return httpx.Response(
                    200,
                    json={
                        "type": "success",
                        "result": [
                            {
                                "ExecutionID": "EXEC777",
                                "appOrderID": 1200043151,
                                "ExchangeSegment": "NSECM",
                                "ExchangeInstrumentID": 2885,
                                "TradingSymbol": "RELIANCE-EQ",
                                "OrderSide": "BUY",
                                "LastTradedPrice": 1285.0,
                                "LastTradedQuantity": 5,
                                "LastExecutionTransactTime": "10-12-2024 09:20:01",
                            }
                        ],
                    },
                )
            if req.url.path == "/interactive/orders" and req.method == "GET":
                return httpx.Response(
                    200,
                    json={
                        "type": "success",
                        "result": [
                            {
                                "appOrderID": 1200043151,
                                "ExchangeSegment": "NSECM",
                                "ExchangeInstrumentID": 2885,
                                "TradingSymbol": "RELIANCE-EQ",
                                "OrderSide": "BUY",
                                "OrderType": "LIMIT",
                                "OrderStatus": "New",
                                "OrderQuantity": 10,
                                "OrderPrice": 1280.0,
                                "CumulativeQuantity": 0,
                            }
                        ],
                    },
                )
            if req.url.path == "/interactive/orders":
                return httpx.Response(
                    200,
                    json={"type": "success", "result": {"appOrderID": 1200043151}},
                )
            return httpx.Response(200, json={"type": "success", "result": []})

        dealer_feed = IiflRequestDataStock(
            environment="live",
            access_token=DEMO_INTERACTIVE_JWT,
            market_access_token=DEMO_INTERACTIVE_JWT,
            is_investor_client=False,
            client_code="DEALER01",
            transport=httpx.MockTransport(_dealer_router),
        )
        try:
            books = dealer_feed.get_market_depth(["NSECM:RELIANCE-EQ", "NSECM:TCS-EQ"]).get_data()
            assert len(books) == 2
            assert books[0].is_frozen() is True
            assert books[1].is_frozen() is True
            assert books[0].symbol_name == "NSECM:RELIANCE-EQ"
            assert books[1].symbol_name == "NSECM:TCS-EQ"

            @dataclass
            class _LiveDealerCfg:
                route: str = "IIFL___STK"
                account_id: str = "SUBCLIENT99"
                environment: str = "live"
                write_enabled: bool = True
                options: dict[str, str] = field(default_factory=dict)

            manifest = build_manifest()
            driver = IiflLiveRouteDriver(
                manifest=manifest,
                descriptor=manifest.routes["IIFL___STK"],
                route_config=_LiveDealerCfg(),
                feed=dealer_feed,
            )
            dealer_reqs.clear()
            driver.fetch_balances("SUBCLIENT99")
            driver.fetch_positions("SUBCLIENT99")
            driver.fetch_holdings("SUBCLIENT99")
            driver.fetch_open_orders("SUBCLIENT99")
            fills, _cur = driver.fetch_fills("SUBCLIENT99")
            assert len(fills) == 1
            assert fills[0].order_id == "1200043151"
            ord_snap = driver.get_order("SUBCLIENT99", "NSECM:RELIANCE-EQ", order_id="1200043151")
            assert ord_snap is not None
            assert ord_snap.order_id == "1200043151"

            for r in dealer_reqs:
                assert r.url.params.get("clientID") == "SUBCLIENT99"

            dealer_reqs.clear()
            nid = driver.reserve_native_identity(account_id="SUBCLIENT99", client_order_id="dlr1")
            grant_p = WriteAdmissionGrant(
                intent_id="bhs07-dlr-place",
                route="IIFL___STK",
                session_generation=driver.current_session_generation(),
                native_identity=nid,
            )
            p_out = driver.send_single_write(
                grant_p,
                "place_order",
                OrderRequest(
                    symbol="NSECM:RELIANCE-EQ",
                    side=OrderSide.BUY,
                    order_type=OrderType.LIMIT,
                    quantity=Decimal("10"),
                    quantity_unit="shares",
                    price=Decimal("1280.00"),
                    client_order_id="dlr1",
                ),
            )
            assert p_out.status == WriteStatus.SENT
            placed_body = json.loads(dealer_reqs[-1].content.decode("utf-8"))
            assert placed_body["clientID"] == "SUBCLIENT99"

            # Borrowed feed must remain connected when driver.close() runs
            driver.close()
            assert dealer_feed.is_connected() is True
        finally:
            dealer_feed.disconnect()
    finally:
        feed.disconnect()


def test_bhs08_payload_bounds_streaming_ohlc_and_gitignore_hygiene() -> None:
    from pathlib import Path

    from bt_api_iifl.containers._helpers import decode_iifl_json
    from bt_api_iifl.instrument_rules import parse_xts_master_pipe_lines
    from bt_api_iifl.normalization import parse_xts_ohlc_data_response

    # 1. decode_iifl_json rejects oversized str/bytes and invalid UTF-8 cleanly
    with pytest.raises(MalformedPayloadError):
        decode_iifl_json(b"{" + b" " * 128 + b"}", container_name="Test", max_bytes=64)
    with pytest.raises(MalformedPayloadError):
        decode_iifl_json("{" + " " * 128 + "}", container_name="Test", max_bytes=64)
    with pytest.raises(MalformedPayloadError):
        decode_iifl_json(b"\xff\xfe", container_name="Test")

    # 2. Streaming OHLC parsing preserves multi-line + comma candles & enforces bounds
    sample_ohlc = (
        "1733802300|1280|1285|1279|1284|1000|0|,1733802360|1284|1287|1283|1286|900|0|\n"
        "1733802420|1286|1289|1285|1288|1100|0|"
    )
    parsed = parse_xts_ohlc_data_response(sample_ohlc, max_candles=3)
    assert len(parsed) == 3
    assert parsed[2][4] == "1288"
    with pytest.raises(MalformedPayloadError):
        parse_xts_ohlc_data_response(sample_ohlc, max_candles=2)
    with pytest.raises(MalformedPayloadError):
        parse_xts_ohlc_data_response(sample_ohlc, max_bytes=32)

    # 3. Streaming Master dump parsing enforces max_rows & max_bytes
    master_line = (
        "NSECM|2885|8|RELIANCE|RELIANCE-EQ|EQ|RELIANCE-EQ|1100100002885|1415|1155|50000|0.05|1|1"
    )
    two_rows = f"{master_line}\n{master_line.replace('2885', '11536').replace('RELIANCE', 'TCS')}"
    assert len(parse_xts_master_pipe_lines(two_rows, max_rows=2)) == 2
    with pytest.raises(MalformedPayloadError):
        parse_xts_master_pipe_lines(two_rows, max_rows=1)
    with pytest.raises(MalformedPayloadError):
        parse_xts_master_pipe_lines(two_rows, max_bytes=32)

    # 4. Repository .gitignore covers secret/key/env & mypy/coverage patterns
    gitignore_text = (Path(__file__).resolve().parents[1] / ".gitignore").read_text(
        encoding="utf-8"
    )
    for required_pattern in (
        ".env",
        ".env.*",
        "*.pem",
        "*.key",
        "*credentials*.json",
        ".mypy_cache/",
        ".coverage",
        "htmlcov/",
    ):
        assert required_pattern in gitignore_text


