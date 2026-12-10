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
