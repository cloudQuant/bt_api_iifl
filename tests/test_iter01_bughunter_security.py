"""Regression test suite for Iteration 01 BugHunter & Defensive Code Audit (`BHS-01..BHS-08`)."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal

from bt_api_base.contracts.models import (
    AmendOrderRequest,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderType,
    TickerSnapshot,
)
from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

from bt_api_iifl.live_route_driver import IiflLiveRouteDriver, create_iifl_live_route_driver
from bt_api_iifl.manifest import build_manifest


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
        # Place resting BUY LIMIT locking 1,000,000 INR out of 2,000,000 INR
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

        # Duplicate active client_order_id must be rejected cleanly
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

        # Attempt upward amend requiring 2,500,000 INR (> 2,000,000 total equity) -> REJECT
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

        # Original resting order's 1,000,000 INR lock MUST still be intact!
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
        # 1 lot of NIFTY option = 75 shares; resting buy @ 190.00 locks 75 * 190 = 14,250 INR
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

        # Amend limit price up to 200.00 -> crosses seeded ask 200.00 -> immediate fill!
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

        # Full 75 * 200 = 15,000 INR must be deducted (free = 2,000,000 - 15,000 = 1,985,000)
        bal_filled = driver.fetch_balances("IIFL0001")[0]
        assert bal_filled.locked == Decimal("0.00")
        assert bal_filled.available == Decimal("1985000.00")

        # Net position is 75 shares; selling 75 shares closes position flat to 0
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
