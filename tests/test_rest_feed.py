"""Real HTTP REST wire method, payload, XTS pipe/quote quirk, and error translator tests."""

from __future__ import annotations

import json

import httpx
import pytest
from bt_api_base.error import UnifiedErrorCode

from bt_api_iifl.errors import IiflErrorTranslator, classify_iifl_error
from tests.conftest import (
    DEMO_INTERACTIVE_JWT,
    DEMO_MARKET_JWT,
    build_golden_mock_feed,
    load_golden_json,
)


def test_rest_feed_wire_methods_and_domain_headers() -> None:
    recorded: list[httpx.Request] = []
    feed = build_golden_mock_feed(recorded_requests=recorded)
    try:
        # 1. Account & Balance (GET with Interactive JWT)
        bal_resp = feed.get_balance()
        bal_list = bal_resp.get_data()
        assert len(bal_list) == 1
        assert bal_list[0].available_margin == pytest.approx(350000.25)

        # 2. Positions & Holdings (GET ?dayOrNet=NetWise)
        pos_resp = feed.get_positions(day_or_net="NetWise")
        pos_list = pos_resp.get_data()
        assert len(pos_list) == 2

        hld_resp = feed.get_holdings()
        hld_list = hld_resp.get_data()
        assert len(hld_list) == 1
        assert hld_list[0].position_id == "INE062A01020"

        # 3. Market Data Master, Quotes (1501/1502) & OHLC (Market Data JWT)
        master_resp = feed.get_master(("NSECM", "NSEFO"))
        assert len(master_resp.get_data()) == 2

        tick_resp = feed.get_tick("NSE:RELIANCE")
        ticks = tick_resp.get_data()
        assert len(ticks) == 1
        assert ticks[0].get_last_price() == pytest.approx(1285.50)

        depth_resp = feed.get_depth("NSECM:RELIANCE-EQ")
        books = depth_resp.get_data()
        assert len(books) == 1
        assert len(books[0].bid_price_list) == 5

        kline_resp = feed.get_kline("NSECM:RELIANCE-EQ", "1m", count=2)
        bars = kline_resp.get_data()
        assert len(bars) == 2
        assert bars[0].open_price == pytest.approx(1280.00)
        assert bars[1].close_price == pytest.approx(1289.75)

        # 4. Orders: POST, PUT, DELETE (?appOrderID=... query param!)
        place_resp = feed.make_order(
            "NSECM:RELIANCE-EQ",
            10,
            1280.00,
            "buy-limit",
            client_order_id="stratAlpha01",
        )
        assert place_resp.get_data()[0].order_id == "1200043151"

        mod_resp = feed.modify_order(
            1200043151,
            modified_order_quantity=12,
            modified_limit_price=1281.00,
            order_unique_identifier="stratAlpha01",
            symbol="NSECM:RELIANCE-EQ",
        )
        assert mod_resp.get_data()[0].order_id == "1200043151"

        can_resp = feed.cancel_order(
            "NSECM:RELIANCE-EQ",
            "1200043151",
            order_unique_identifier="stratAlpha01",
        )
        assert can_resp.get_data()[0].order_id == "1200043151"

        # Verify wire HTTP methods, paths, query params, and separate domain tokens
        by_op = [
            (r.method, r.url.path, dict(r.url.params), r.headers.get("Authorization"))
            for r in recorded
        ]
        assert ("GET", "/interactive/user/balance", {}, DEMO_INTERACTIVE_JWT) in by_op
        assert (
            "GET",
            "/interactive/portfolio/positions",
            {"dayOrNet": "NetWise"},
            DEMO_INTERACTIVE_JWT,
        ) in by_op
        assert ("POST", "/apimarketdata/instruments/quotes", {}, DEMO_MARKET_JWT) in by_op

        ohlc_req = next(r for r in recorded if r.url.path == "/apimarketdata/instruments/ohlc")
        assert ohlc_req.method == "GET"
        assert ohlc_req.url.params["exchangeSegment"] == "1"
        assert ohlc_req.url.params["exchangeInstrumentID"] == "2885"
        assert ohlc_req.url.params["compressionValue"] == "60"

        place_req = next(
            r for r in recorded if r.url.path == "/interactive/orders" and r.method == "POST"
        )
        place_body = json.loads(place_req.content.decode("utf-8"))
        assert place_body["exchangeSegment"] == "NSECM"
        assert place_body["exchangeInstrumentID"] == 2885
        assert place_body["orderSide"] == "BUY"
        assert place_body["orderType"] == "LIMIT"
        assert place_body["orderQuantity"] == 10
        assert place_body["orderUniqueIdentifier"] == "stratAlpha01"

        del_req = next(
            r for r in recorded if r.url.path == "/interactive/orders" and r.method == "DELETE"
        )
        assert del_req.url.params["appOrderID"] == "1200043151"
        assert del_req.url.params["orderUniqueIdentifier"] == "stratAlpha01"
    finally:
        feed.disconnect()


def test_dealer_mode_propagates_client_id_param() -> None:
    recorded: list[httpx.Request] = []
    feed = build_golden_mock_feed(recorded_requests=recorded, is_investor_client=False)
    try:
        feed.get_order_book()
        req = recorded[-1]
        assert req.url.params["clientID"] == "IIFL0001"
    finally:
        feed.disconnect()


def test_official_xts_error_translator_mappings() -> None:
    errors = load_golden_json("errors.json")

    e_sess = IiflErrorTranslator.translate(errors["session_expired"])
    assert e_sess is not None and e_sess.code == UnifiedErrorCode.SESSION_EXPIRED

    e_ip = IiflErrorTranslator.translate(errors["untrusted_ip"])
    assert e_ip is not None and e_ip.code == UnifiedErrorCode.PERMISSION_DENIED

    e_rms = IiflErrorTranslator.translate(errors["margin_shortfall"])
    assert e_rms is not None and e_rms.code == UnifiedErrorCode.INSUFFICIENT_MARGIN

    e_not_found = IiflErrorTranslator.translate(errors["order_not_found"])
    assert e_not_found is not None and e_not_found.code == UnifiedErrorCode.ORDER_NOT_FOUND

    amb = classify_iifl_error(errors["gateway_timeout_ambiguous"], operation_kind="write")
    assert amb is not None
    assert amb.execution_unknown is True
    assert amb.definite_reject is False
