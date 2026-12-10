"""DirectWriteProvider, LiveRouteDriver, isolated local_paper, and L2 BtApi tests."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import httpx
import pytest
from bt_api_base.contracts.errors import ContractError, WriteAdmissionDeniedError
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

from bt_api_iifl.direct_write_provider import IiflDirectWriteProvider
from bt_api_iifl.feeds.stock import IiflRequestDataStock
from bt_api_iifl.live_route_driver import IiflLiveRouteDriver, create_iifl_live_route_driver
from bt_api_iifl.manifest import build_manifest
from bt_api_iifl.typed_ports import (
    create_iifl_account_session_port,
    create_iifl_identity_assurance_port,
    create_iifl_market_session_port,
    create_iifl_order_position_evidence_port,
    create_iifl_symbol_codec,
)
from tests.conftest import DEMO_INTERACTIVE_JWT, build_golden_mock_feed, load_golden_json


@dataclass
class _StubRouteConfig:
    route: str = "IIFL___STK"
    account_id: str = "IIFL0001"
    environment: str = "paper"
    write_enabled: bool = True
    options: dict[str, str] = field(default_factory=dict)


def test_direct_write_single_grant_submitted_amend_cancel_and_unknown() -> None:
    feed = build_golden_mock_feed()
    try:
        writer = IiflDirectWriteProvider(feed, route="IIFL___STK")
        gen = writer.current_session_generation()
        nid = writer.reserve_native_identity(account_id="IIFL0001", client_order_id="stratAlpha01")
        grant = WriteAdmissionGrant(
            intent_id="intent-001",
            route="IIFL___STK",
            session_generation=gen,
            native_identity=nid,
        )

        place_req = OrderRequest(
            symbol="NSE:RELIANCE",
            side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            quantity=Decimal("10"),
            quantity_unit="shares",
            price=Decimal("1280.00"),
            client_order_id="stratAlpha01",
            strategy_id="alpha",
        )
        out = writer.send_single_write(grant, "place_order", place_req)
        assert out.status == WriteStatus.SENT
        assert out.order is not None
        assert out.order.order_id == "1200043151"
        assert out.order.symbol == "NSECM:RELIANCE-EQ"
        # Placement ACK must NEVER fake FILLED!
        assert out.order.status == OrderLifecycleStatus.SUBMITTED
        assert out.order.filled_quantity == Decimal("0")

        # Re-using the same WriteAdmissionGrant MUST fail closed!
        with pytest.raises(WriteAdmissionDeniedError):
            writer.send_single_write(grant, "place_order", place_req)

        # Atomic Amend via client_order_id lookup
        nid2 = writer.reserve_native_identity(account_id="IIFL0001", client_order_id="stratAlpha01")
        grant2 = WriteAdmissionGrant(
            intent_id="intent-002",
            route="IIFL___STK",
            session_generation=gen,
            native_identity=nid2,
        )
        amend_out = writer.send_single_write(
            grant2,
            "amend_order",
            AmendOrderRequest(
                symbol="NSECM:RELIANCE-EQ",
                client_order_id="stratAlpha01",
                new_quantity=Decimal("12"),
                quantity_unit="shares",
                new_price=Decimal("1281.50"),
            ),
        )
        assert amend_out.status == WriteStatus.SENT
        assert amend_out.order is not None
        assert amend_out.order.quantity == Decimal("12")
        assert amend_out.order.price == Decimal("1281.50")

        # Cancel via client_order_id lookup
        nid3 = writer.reserve_native_identity(account_id="IIFL0001", client_order_id="stratAlpha01")
        grant3 = WriteAdmissionGrant(
            intent_id="intent-003",
            route="IIFL___STK",
            session_generation=gen,
            native_identity=nid3,
        )
        cancel_out = writer.send_single_write(
            grant3,
            "cancel_order",
            CancelOrderRequest(symbol="NSECM:RELIANCE-EQ", client_order_id="stratAlpha01"),
        )
        assert cancel_out.status == WriteStatus.SENT
        assert cancel_out.order is not None
        assert cancel_out.order.status == OrderLifecycleStatus.CANCELED
    finally:
        feed.disconnect()


def test_direct_write_post_send_timeout_and_ambiguous_payload_never_retry() -> None:
    wire_attempts = 0

    def _timeout_handler(request: httpx.Request) -> httpx.Response:
        nonlocal wire_attempts
        wire_attempts += 1
        raise httpx.ReadTimeout("post-send timeout", request=request)

    feed = IiflRequestDataStock(
        environment="live",
        access_token=DEMO_INTERACTIVE_JWT,
        transport=httpx.MockTransport(_timeout_handler),
    )
    try:
        writer = IiflDirectWriteProvider(feed, route="IIFL___STK")
        nid = writer.reserve_native_identity(account_id="IIFL0001", client_order_id="coid-amb-1")
        grant = WriteAdmissionGrant(
            intent_id="intent-timeout",
            route="IIFL___STK",
            session_generation=writer.current_session_generation(),
            native_identity=nid,
        )
        out = writer.send_single_write(
            grant,
            "place_order",
            OrderRequest(
                symbol="NSECM:RELIANCE-EQ",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("1"),
                quantity_unit="shares",
                price=Decimal("1280.00"),
                client_order_id="coid-amb-1",
            ),
        )
        assert wire_attempts == 1
        assert out.status == WriteStatus.EXECUTION_UNKNOWN
        assert out.execution_unknown is True
    finally:
        feed.disconnect()

    # Also test XTS e-gateway-timeout JSON payload -> EXECUTION_UNKNOWN
    errors = load_golden_json("errors.json")
    amb_feed = build_golden_mock_feed(
        custom_handler=lambda req: (
            httpx.Response(200, json=errors["gateway_timeout_ambiguous"])
            if req.url.path == "/interactive/orders" and req.method == "POST"
            else None
        )
    )
    try:
        writer2 = IiflDirectWriteProvider(amb_feed, route="IIFL___STK")
        nid2 = writer2.reserve_native_identity(account_id="IIFL0001", client_order_id="coid-amb-2")
        grant2 = WriteAdmissionGrant(
            intent_id="intent-gw-amb",
            route="IIFL___STK",
            session_generation=writer2.current_session_generation(),
            native_identity=nid2,
        )
        out2 = writer2.send_single_write(
            grant2,
            "place_order",
            OrderRequest(
                symbol="NSECM:RELIANCE-EQ",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("1"),
                quantity_unit="shares",
                price=Decimal("1280.00"),
            ),
        )
        assert out2.status == WriteStatus.EXECUTION_UNKNOWN
        assert out2.execution_unknown is True
    finally:
        amb_feed.disconnect()


def test_live_route_driver_remote_reads_and_typed_ports() -> None:
    manifest = build_manifest()
    desc = manifest.routes["IIFL___STK"]
    feed = build_golden_mock_feed()
    driver = IiflLiveRouteDriver(
        manifest=manifest,
        descriptor=desc,
        route_config=_StubRouteConfig(environment="live", write_enabled=True),
        feed=feed,
    )
    try:
        spec = driver.get_instrument_spec("NSEFO:NIFTY26DEC24500CE", force_refresh=True)
        assert spec.lot_size == Decimal("75")
        assert spec.max_qty == Decimal("1800")

        tk = driver.get_ticker("NSE:RELIANCE")
        assert tk.last_price == Decimal("1285.50")
        assert tk.bid_price == Decimal("1285.45")
        assert tk.ask_price == Decimal("1285.55")

        ob = driver.get_orderbook("NSECM:RELIANCE-EQ", depth=3)
        assert len(ob.bids) == 3
        assert len(ob.asks) == 3

        bars = driver.get_bars("NSECM:RELIANCE-EQ", "1m", limit=2)
        assert len(bars) == 2
        assert bars[0].open == Decimal("1280.00")

        bals = driver.fetch_balances("IIFL0001")
        assert len(bals) == 1
        assert bals[0].available == Decimal("350000.25")
        assert bals[0].locked == Decimal("50000.25")
        assert "simulated" not in bals[0].venue_extensions

        acct = driver.get_account_summary("IIFL0001")
        assert acct.valuation_currency == "INR"
        assert acct.available_margin == Decimal("350000.25")

        positions = driver.fetch_positions("IIFL0001")
        assert len(positions) == 2
        assert positions[0].position_side == "LONG"
        assert positions[1].position_side == "SHORT"

        holdings = driver.fetch_holdings("IIFL0001")
        assert len(holdings) == 1
        assert holdings[0].symbol == "NSECM:SBIN-EQ"

        open_orders = driver.fetch_open_orders("IIFL0001")
        assert len(open_orders) == 1
        assert open_orders[0].order_id == "1200043151"

        fills, cursor = driver.fetch_fills("IIFL0001")
        assert len(fills) == 1
        assert fills[0].fill_id == "1320599196383056"
        assert cursor is not None
        fills_after, _ = driver.fetch_fills("IIFL0001", cursor=cursor)
        assert len(fills_after) == 0

        found_ord = driver.get_order(
            "IIFL0001",
            "NSECM:RELIANCE-EQ",
            client_order_id="stratAlpha01",
        )
        assert found_ord is not None
        assert found_ord.order_id == "1200043151"

        # Verify typed ports
        codec = create_iifl_symbol_codec()
        native_rel = codec.to_native_symbol("NSE:RELIANCE")
        assert codec.to_canonical_symbol(native_rel) == "NSECM:RELIANCE-EQ"

        acct_port = create_iifl_account_session_port(feed)
        assert acct_port.verify_once() is True
        assert acct_port.is_ready() is True

        mkt_port = create_iifl_market_session_port(feed)
        assert mkt_port.is_market_ready() is True

        id_port = create_iifl_identity_assurance_port(
            feed,
            account_id="IIFL0001",
            expected_client_code="IIFL0001",
        )
        assert id_port.verify_account_identity("IIFL0001", "live") is True
        assert id_port.verify_account_identity("IIFL0001", "paper") is False

        ev_port = create_iifl_order_position_evidence_port(feed, account_id="IIFL0001")
        assert ev_port.has_authoritative_cut("IIFL0001") is True
    finally:
        driver.close()


def test_production_write_gate_and_isolated_local_paper_ledger() -> None:
    manifest = build_manifest()
    desc = manifest.routes["IIFL___STK"]

    # Real network live driver with write_enabled=True MUST reject without allow_production_write
    with pytest.raises(ContractError):
        create_iifl_live_route_driver(
            manifest=manifest,
            descriptor=desc,
            route_config=_StubRouteConfig(environment="live", write_enabled=True),
        )

    # Local paper driver is strictly isolated and marks every snapshot simulated=True
    emitted: list[Any] = []
    driver = create_iifl_live_route_driver(
        manifest=manifest,
        descriptor=desc,
        route_config=_StubRouteConfig(environment="paper", write_enabled=True),
        event_sink=lambda **kw: emitted.append(kw["payload"]),
    )
    try:
        assert driver.active_backend == "local_paper"
        bal = driver.fetch_balances("IIFL0001")[0]
        assert bal.venue_extensions["simulated"] is True
        assert bal.venue_extensions["execution_backend"] == "local_paper"

        # Resting LIMIT order stays OPEN until crossed by seed_ticker (never fake immediate fill!)
        nid = driver.reserve_native_identity(account_id="IIFL0001", client_order_id="paper-coid-1")
        grant = WriteAdmissionGrant(
            intent_id="paper-intent-1",
            route="IIFL___STK",
            session_generation=driver.current_session_generation(),
            native_identity=nid,
        )
        out = driver.send_single_write(
            grant,
            "place_order",
            OrderRequest(
                symbol="NSECM:SBIN-EQ",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("840.00"),
                client_order_id="paper-coid-1",
            ),
        )
        assert out.status == WriteStatus.SENT
        assert out.order is not None
        assert out.order.status == OrderLifecycleStatus.OPEN
        assert out.order.venue_extensions["simulated"] is True

        # Cross resting buy limit via seeded ticker ask <= 840.00
        driver.seed_ticker(
            TickerSnapshot(
                route="IIFL___STK",
                symbol="NSECM:SBIN-EQ",
                last_price=Decimal("839.50"),
                bid_price=Decimal("839.45"),
                ask_price=Decimal("839.55"),
                observed_at_utc=datetime.now(UTC),
            )
        )
        filled = driver.get_order("IIFL0001", "NSECM:SBIN-EQ", client_order_id="paper-coid-1")
        assert filled is not None
        assert filled.status == OrderLifecycleStatus.FILLED
        assert len(driver.fetch_positions("IIFL0001")) == 1
    finally:
        driver.close()


def test_l2_bt_api_discovery_and_session_integration() -> None:
    bt_api_py = pytest.importorskip("bt_api_py")
    from bt_api_py.config import BtApiConfig, RouteConfig
    from bt_api_py.discovery import PluginCatalog

    manifest = build_manifest()
    catalog = PluginCatalog([manifest])
    assert catalog.get_manifest("IIFL").venue == "IIFL"
    assert "IIFL___STK" in catalog.list_routes()

    cfg = BtApiConfig(
        write_enabled=True,
        routes=(
            RouteConfig(
                route="IIFL___STK",
                account_id="IIFL0001",
                environment="paper",
                driver_mode="live",
                write_enabled=True,
            ),
        ),
    )
    with bt_api_py.BtApi(cfg, catalog=catalog) as api:
        summary = api.get_account_summary("IIFL___STK")
        assert summary.valuation_currency == "INR"
        assert summary.venue_extensions["simulated"] is True

        outcome = api.place_order(
            "IIFL___STK",
            OrderRequest(
                symbol="NSE:RELIANCE",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("5"),
                quantity_unit="shares",
                price=Decimal("1250.00"),
                client_order_id="btapi-coid-01",
                strategy_id="strat-1",
            ),
        )
        assert outcome.status == WriteStatus.SENT
        open_batch = api.list_open_orders("IIFL___STK", strategy_id="strat-1")
        assert len(open_batch.unwrap_verified()) == 1

        cancel_outs = api.cancel_all_orders("IIFL___STK", strategy_id="strat-1")
        assert len(cancel_outs) == 1
        assert cancel_outs[0].status == WriteStatus.SENT
