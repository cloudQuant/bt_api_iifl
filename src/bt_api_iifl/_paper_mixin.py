"""Explicitly isolated local paper simulation mixin for `IiflLiveRouteDriver`.

IMPORTANT EVIDENCE BOUNDARY:
- Official IIFL Blaze XTS provides NO public sandbox or paper-trading server.
- This module is ONLY active when `execution_backend == "local_paper"` (`environment == "paper"`).
- Every snapshot emitted here carries `venue_extensions["execution_backend"] = "local_paper"` and
  `venue_extensions["simulated"] = True` so local paper state is NEVER mistaken for real broker I/O.
- Resting `LIMIT` / `STOP_LIMIT` / `STOP_MARKET` orders remain `OrderLifecycleStatus.OPEN` until
  their price crosses/triggers against an explicitly seeded `TickerSnapshot` (`seed_ticker`), and
  all XTS tick/lot/freeze/`orderUniqueIdentifier`/productType rules are enforced identically.
"""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from bt_api_base.contracts.errors import ContractError, UnsupportedQuantityConversionError
from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    FillSnapshot,
    InstrumentSpec,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderSnapshot,
    OrderType,
    PositionSnapshot,
    QuantityUnit,
    TickerSnapshot,
)
from bt_api_base.contracts.plugins import RouteDescriptor
from bt_api_base.contracts.write_safety import (
    NativeOrderIdentity,
    WriteAdmissionGrant,
    WriteOutcome,
    WriteStatus,
)

from bt_api_iifl.feeds.stock import VALID_IIFL_PRODUCT_TYPES
from bt_api_iifl.normalization import (
    ALLOWED_IIFL_QUANTITY_UNITS,
    derive_xts_order_unique_id,
    resolve_iifl_order_qty,
    validate_iifl_quantity_unit,
)

__all__ = [
    "ACTIVE_PAPER_STATUSES",
    "DEFAULT_PAPER_REF_PRICES_INR",
    "IiflPaperExecutionMixin",
]

ACTIVE_PAPER_STATUSES: frozenset[OrderLifecycleStatus] = frozenset(
    {
        OrderLifecycleStatus.SUBMITTED,
        OrderLifecycleStatus.OPEN,
        OrderLifecycleStatus.PARTIALLY_FILLED,
    }
)

DEFAULT_PAPER_REF_PRICES_INR: dict[str, str] = {
    "NSECM:RELIANCE-EQ": "1285.50",
    "NSECM:SBIN-EQ": "842.55",
    "NSECM:INFY-EQ": "1890.00",
    "NSECM:TCS-EQ": "4120.00",
    "NSECM:HDFCBANK-EQ": "1685.00",
    "NSECM:ICICIBANK-EQ": "1310.00",
    "NSECM:ITC-EQ": "472.50",
    "NSECM:IDEA-EQ": "12.50",
    "NSEFO:NIFTY26DECFUT": "24525.00",
    "NSEFO:NIFTY26DEC24500CE": "215.50",
    "BSECM:SBIN-A": "842.50",
    "MCXFO:CRUDEOIL26DECFUT": "5840.00",
}


class IiflPaperExecutionMixin:
    """Deterministic INR local paper ledger strictly isolated from `venue_live`."""

    descriptor: RouteDescriptor
    _lock: Any
    _initial_inr: Decimal
    _paper_balances: dict[str, dict[str, Decimal]]
    _paper_locked_by_oid: dict[str, tuple[str, Decimal]]
    _paper_orders: OrderedDict[str, OrderSnapshot]
    _paper_order_id_by_coid: dict[tuple[str, str], str]
    _paper_fills: list[FillSnapshot]
    _paper_positions: dict[tuple[str, str], PositionSnapshot]
    _paper_seq: int
    _tickers: OrderedDict[str, TickerSnapshot]
    canonical_symbol: Callable[[str], str]
    get_instrument_spec: Callable[[str], InstrumentSpec]
    _emit_event: Callable[..., None]

    def _ensure_paper_account_locked(self, account_id: str) -> dict[str, Decimal]:
        if account_id not in self._paper_balances:
            self._paper_balances[account_id] = {
                "free": self._initial_inr,
                "locked": Decimal("0"),
            }
        return self._paper_balances[account_id]

    def _to_wire_shares(
        self,
        symbol: str,
        qty: Decimal,
        quantity_unit: QuantityUnit | str,
    ) -> Decimal:
        """Normalize order quantity into canonical share/contract units via `spec.lot_size`."""
        if str(quantity_unit) != "lots":
            return qty
        spec = self.get_instrument_spec(symbol)
        lot_size = spec.lot_size if spec.lot_size > Decimal("0") else Decimal("1")
        return qty * lot_size

    def _release_paper_order_lock_locked(self, order_id: str) -> None:
        locked_entry = self._paper_locked_by_oid.pop(order_id, None)
        if locked_entry is None:
            return
        acct_id, locked_amt = locked_entry
        bal = self._ensure_paper_account_locked(acct_id)
        release = min(bal["locked"], locked_amt)
        bal["locked"] -= release
        bal["free"] += release

    def _apply_paper_fill_locked(
        self,
        *,
        order: OrderSnapshot,
        fill_price: Decimal,
        fill_qty: Decimal,
        now_utc: datetime,
    ) -> tuple[OrderSnapshot, FillSnapshot, PositionSnapshot]:
        self._paper_seq += 1
        bal = self._ensure_paper_account_locked(order.account_id)
        wire_fill_qty = self._to_wire_shares(order.symbol, fill_qty, order.quantity_unit)
        notional = (fill_price * wire_fill_qty).quantize(Decimal("0.01"))

        if order.side == OrderSide.BUY:
            locked_entry = self._paper_locked_by_oid.pop(order.order_id, None)
            if locked_entry is not None:
                _acct, reserved = locked_entry
                bal["locked"] = max(Decimal("0"), bal["locked"] - reserved)
                bal["free"] += reserved - notional
            else:
                bal["free"] -= notional
        else:
            self._release_paper_order_lock_locked(order.order_id)
            bal["free"] += notional

        pos_key = (order.account_id, order.symbol)
        existing_pos = self._paper_positions.get(pos_key)
        signed_existing = Decimal("0")
        prev_avg = fill_price
        if existing_pos is not None:
            prev_avg = existing_pos.avg_entry_price or fill_price
            existing_shares = self._to_wire_shares(
                order.symbol,
                existing_pos.quantity,
                existing_pos.quantity_unit,
            )
            signed_existing = (
                existing_shares
                if existing_pos.position_side != "SHORT"
                else -existing_shares
            )
        delta = wire_fill_qty if order.side == OrderSide.BUY else -wire_fill_qty
        new_signed = signed_existing + delta

        if new_signed == Decimal("0"):
            new_side = "NET"
            new_avg = Decimal("0")
        elif (signed_existing >= Decimal("0") and delta > Decimal("0")) or (
            signed_existing <= Decimal("0") and delta < Decimal("0")
        ):
            new_side = "LONG" if new_signed > Decimal("0") else "SHORT"
            total_abs = abs(signed_existing) + abs(delta)
            new_avg = ((abs(signed_existing) * prev_avg) + (abs(delta) * fill_price)) / total_abs
        else:
            new_side = "LONG" if new_signed > Decimal("0") else "SHORT"
            new_avg = prev_avg if (signed_existing * new_signed) > Decimal("0") else fill_price

        pos_snap = PositionSnapshot(
            route=self.descriptor.route_key,
            account_id=order.account_id,
            symbol=order.symbol,
            position_side=new_side,  # type: ignore[arg-type]
            quantity=abs(new_signed),
            quantity_unit="shares",
            avg_entry_price=new_avg if new_signed != Decimal("0") else None,
            mark_price=fill_price,
            unrealized_pnl=Decimal("0"),
            strategy_id=order.strategy_id,
            observed_at_utc=now_utc,
            venue_extensions={
                "exchange": "IIFL",
                "execution_backend": "local_paper",
                "simulated": True,
            },
        )
        if new_signed == Decimal("0"):
            self._paper_positions.pop(pos_key, None)
        else:
            self._paper_positions[pos_key] = pos_snap

        filled_order = OrderSnapshot(
            route=order.route,
            account_id=order.account_id,
            symbol=order.symbol,
            order_id=order.order_id,
            client_order_id=order.client_order_id,
            side=order.side,
            order_type=order.order_type,
            status=OrderLifecycleStatus.FILLED,
            quantity=order.quantity,
            filled_quantity=fill_qty,
            quantity_unit=order.quantity_unit,
            price=order.price,
            avg_fill_price=fill_price,
            position_effect=order.position_effect,
            strategy_id=order.strategy_id,
            updated_at_utc=now_utc,
            venue_extensions={
                **dict(order.venue_extensions),
                "execution_backend": "local_paper",
                "simulated": True,
            },
        )
        self._paper_orders[filled_order.order_id] = filled_order

        fill_snap = FillSnapshot(
            route=self.descriptor.route_key,
            account_id=order.account_id,
            symbol=order.symbol,
            fill_id=f"PAPER-TRD-{self._paper_seq:08d}",
            order_id=order.order_id,
            client_order_id=order.client_order_id,
            side=order.side,
            price=fill_price,
            quantity=fill_qty,
            quantity_unit=order.quantity_unit,
            fee=Decimal("0"),
            fee_currency="INR",
            strategy_id=order.strategy_id,
            occurred_at_utc=now_utc,
            venue_extensions={
                "exchange": "IIFL",
                "execution_backend": "local_paper",
                "simulated": True,
            },
        )
        self._paper_fills.append(fill_snap)
        return filled_order, fill_snap, pos_snap

    def _match_resting_paper_orders_locked(
        self,
        canon_symbol: str,
        ticker: TickerSnapshot,
    ) -> list[tuple[str | None, object]]:
        events: list[tuple[str | None, object]] = []
        now_utc = ticker.observed_at_utc
        last_px = ticker.last_price
        ask_px = ticker.ask_price or last_px
        bid_px = ticker.bid_price or last_px

        for _oid, order in list(self._paper_orders.items()):
            if order.symbol != canon_symbol or order.status not in ACTIVE_PAPER_STATUSES:
                continue
            stop_str = order.venue_extensions.get("stop_price")
            stop_px = Decimal(str(stop_str)) if stop_str else None
            ref_trigger = last_px or (ask_px if order.side == OrderSide.BUY else bid_px)

            if (
                order.order_type == OrderType.STOP_MARKET
                and stop_px is not None
                and ref_trigger is not None
            ):
                triggered = (
                    ref_trigger >= stop_px
                    if order.side == OrderSide.BUY
                    else ref_trigger <= stop_px
                )
                exec_px = ask_px if order.side == OrderSide.BUY else bid_px
                if triggered and exec_px is not None:
                    f_ord, f_fill, _ = self._apply_paper_fill_locked(
                        order=order,
                        fill_price=exec_px,
                        fill_qty=order.quantity,
                        now_utc=now_utc,
                    )
                    events.extend([(f_ord.strategy_id, f_ord), (f_fill.strategy_id, f_fill)])
                continue

            if (
                order.order_type == OrderType.STOP_LIMIT
                and stop_px is not None
                and ref_trigger is not None
            ):
                triggered = (
                    ref_trigger >= stop_px
                    if order.side == OrderSide.BUY
                    else ref_trigger <= stop_px
                )
                if not triggered:
                    continue

            if order.price is None:
                continue
            if order.side == OrderSide.BUY and ask_px is not None and order.price >= ask_px:
                f_ord, f_fill, _ = self._apply_paper_fill_locked(
                    order=order,
                    fill_price=min(order.price, ask_px),
                    fill_qty=order.quantity,
                    now_utc=now_utc,
                )
                events.extend([(f_ord.strategy_id, f_ord), (f_fill.strategy_id, f_fill)])
            elif order.side == OrderSide.SELL and bid_px is not None and order.price <= bid_px:
                f_ord, f_fill, _ = self._apply_paper_fill_locked(
                    order=order,
                    fill_price=max(order.price, bid_px),
                    fill_qty=order.quantity,
                    now_utc=now_utc,
                )
                events.extend([(f_ord.strategy_id, f_ord), (f_fill.strategy_id, f_fill)])
        return events

    def _paper_place_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: OrderRequest,
    ) -> WriteOutcome:
        ext = request.venue_extensions
        if request.post_only or request.order_type == OrderType.POST_ONLY:
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="UNSUPPORTED_ORDER_TYPE",
                error_message="IIFL Blaze XTS does not support post_only orders",
            )
        prod = str(ext.get("product_type") or ext.get("productType") or "NRML").strip().upper()
        if prod not in VALID_IIFL_PRODUCT_TYPES:
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="e-request-0001",
                error_message=f"Unsupported IIFL XTS productType {prod!r}",
            )

        try:
            validate_iifl_quantity_unit(self.descriptor.route_key, request)
            canon = self.canonical_symbol(request.symbol)
            spec = self.get_instrument_spec(canon)
            _wire_int, wire_qty_dec = resolve_iifl_order_qty(request, spec)
            coid = request.client_order_id or native_id.client_order_id
            raw_uniq = (
                ext.get("order_unique_identifier")
                if ext.get("order_unique_identifier") is not None
                else ext.get("orderUniqueIdentifier")
            )
            explicit_uniq = str(raw_uniq).strip() if raw_uniq is not None else None
            uniq_str = derive_xts_order_unique_id(coid, explicit_unique_id=explicit_uniq)
        except (UnsupportedQuantityConversionError, ContractError) as exc:
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="e-request-0001",
                error_message=str(exc),
            )

        if request.order_type in {OrderType.LIMIT, OrderType.STOP_LIMIT} and (
            request.price is None or request.price <= Decimal("0")
        ):
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="e-request-0001",
                error_message=f"{request.order_type.value} order requires price > 0",
            )
        if request.order_type in {OrderType.STOP_MARKET, OrderType.STOP_LIMIT} and (
            request.stop_price is None or request.stop_price <= Decimal("0")
        ):
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="e-request-0001",
                error_message=f"{request.order_type.value} order requires stop_price > 0",
            )
        if request.price is not None and (request.price % spec.tick_size) != Decimal("0"):
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="e-request-0001",
                error_message=f"Price {request.price} not aligned to TickSize {spec.tick_size}",
            )
        if request.stop_price is not None and (request.stop_price % spec.tick_size) != Decimal("0"):
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="e-request-0001",
                error_message=(
                    f"Stop price {request.stop_price} not aligned to TickSize {spec.tick_size}"
                ),
            )

        with self._lock:
            existing_oid = self._paper_order_id_by_coid.get((native_id.account_id, coid))
            if existing_oid is not None:
                existing_ord = self._paper_orders.get(existing_oid)
                if existing_ord is not None and existing_ord.status in ACTIVE_PAPER_STATUSES:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="e-order-0001",
                        error_message=f"Duplicate active client_order_id {coid!r}",
                    )

            now_utc = datetime.now(UTC)
            bal = self._ensure_paper_account_locked(native_id.account_id)
            eff_qty = wire_qty_dec if request.quantity_unit != "lots" else request.quantity

            seeded_tk = self._tickers.get(canon)
            est_px = request.price
            if est_px is None and request.order_type == OrderType.MARKET:
                if seeded_tk is not None:
                    est_px = (
                        seeded_tk.ask_price or seeded_tk.last_price
                        if request.side == OrderSide.BUY
                        else seeded_tk.bid_price or seeded_tk.last_price
                    )
                else:
                    est_px = Decimal(DEFAULT_PAPER_REF_PRICES_INR.get(canon, "100.00"))

            required_lock: Decimal | None = None
            if request.side == OrderSide.BUY and est_px is not None:
                required_lock = (est_px * wire_qty_dec).quantize(Decimal("0.01"))
                if bal["free"] < required_lock:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="e-rms-0001",
                        error_message=(
                            f"Insufficient paper INR margin: free={bal['free']} < {required_lock}"
                        ),
                    )

            self._paper_seq += 1
            oid = f"PAPER-{self._paper_seq:08d}"
            if required_lock is not None:
                bal["free"] -= required_lock
                bal["locked"] += required_lock
                self._paper_locked_by_oid[oid] = (native_id.account_id, required_lock)

            ext_out: dict[str, Any] = {
                "exchange": "IIFL",
                "product_type": prod,
                "execution_backend": "local_paper",
                "simulated": True,
                "order_unique_identifier": uniq_str,
            }
            if request.stop_price is not None:
                ext_out["stop_price"] = str(request.stop_price)

            snap = OrderSnapshot(
                route=self.descriptor.route_key,
                account_id=native_id.account_id,
                symbol=canon,
                order_id=oid,
                client_order_id=coid,
                side=request.side,
                order_type=request.order_type,
                status=OrderLifecycleStatus.OPEN,
                quantity=eff_qty,
                filled_quantity=Decimal("0"),
                quantity_unit=request.quantity_unit,
                price=request.price,
                avg_fill_price=None,
                position_effect=request.position_effect,
                strategy_id=request.strategy_id,
                updated_at_utc=now_utc,
                venue_extensions=ext_out,
            )
            self._paper_orders[oid] = snap
            self._paper_order_id_by_coid[(native_id.account_id, coid)] = oid

            fill_ev: FillSnapshot | None = None
            if request.order_type == OrderType.MARKET and est_px is not None:
                snap, fill_ev, _ = self._apply_paper_fill_locked(
                    order=snap,
                    fill_price=est_px,
                    fill_qty=eff_qty,
                    now_utc=now_utc,
                )
            elif (
                seeded_tk is not None
                and request.order_type == OrderType.LIMIT
                and request.price is not None
            ):
                ask_px = seeded_tk.ask_price or seeded_tk.last_price
                bid_px = seeded_tk.bid_price or seeded_tk.last_price
                if request.side == OrderSide.BUY and ask_px is not None and request.price >= ask_px:
                    snap, fill_ev, _ = self._apply_paper_fill_locked(
                        order=snap,
                        fill_price=min(request.price, ask_px),
                        fill_qty=eff_qty,
                        now_utc=now_utc,
                    )
                elif (
                    request.side == OrderSide.SELL
                    and bid_px is not None
                    and request.price <= bid_px
                ):
                    snap, fill_ev, _ = self._apply_paper_fill_locked(
                        order=snap,
                        fill_price=max(request.price, bid_px),
                        fill_qty=eff_qty,
                        now_utc=now_utc,
                    )

        if fill_ev is not None:
            self._emit_event(
                strategy_scope=fill_ev.strategy_id, payload=fill_ev, allow_coalesce=False
            )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.descriptor.route_key,
            native_identity=native_id,
            order=snap,
        )

    def _paper_amend_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: AmendOrderRequest,
    ) -> WriteOutcome:
        fill_ev: FillSnapshot | None = None
        with self._lock:
            oid = request.order_id or self._paper_order_id_by_coid.get(
                (native_id.account_id, request.client_order_id or "")
            )
            existing = self._paper_orders.get(oid or "")
            if existing is None or existing.account_id != native_id.account_id:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="e-order-0002",
                    error_message="Target paper order not found for amend",
                )
            if existing.status not in ACTIVE_PAPER_STATUSES:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="e-order-0001",
                    error_message=(
                        f"Paper order {existing.order_id} is already {existing.status.value}"
                    ),
                )

            q_unit: QuantityUnit = (
                request.quantity_unit
                if request.quantity_unit is not None
                else existing.quantity_unit
            )
            if q_unit not in ALLOWED_IIFL_QUANTITY_UNITS:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="e-request-0001",
                    error_message=f"Unsupported quantity_unit {q_unit!r}",
                )

            new_px = request.new_price if request.new_price is not None else existing.price
            new_qty = (
                request.new_quantity if request.new_quantity is not None else existing.quantity
            )
            if new_qty <= Decimal("0") or new_qty != new_qty.to_integral_value():
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="e-request-0001",
                    error_message=f"Amended quantity must be a positive integer, got {new_qty}",
                )
            if existing.order_type in {OrderType.LIMIT, OrderType.STOP_LIMIT} and (
                new_px is None or new_px <= Decimal("0")
            ):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="e-request-0001",
                    error_message=f"Amended {existing.order_type.value} price must be > 0",
                )

            spec = self.get_instrument_spec(existing.symbol)
            lot_size = spec.lot_size if spec.lot_size > Decimal("0") else Decimal("1")
            wire_new_qty = (new_qty * lot_size) if q_unit == "lots" else new_qty
            wire_filled_qty = self._to_wire_shares(
                existing.symbol,
                existing.filled_quantity,
                existing.quantity_unit,
            )

            if (wire_new_qty % lot_size) != Decimal("0"):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="e-request-0001",
                    error_message=(
                        f"Amended quantity {wire_new_qty} is not a multiple of LotSize {lot_size}"
                    ),
                )
            if wire_new_qty < wire_filled_qty:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="e-request-0001",
                    error_message=(
                        f"Amended quantity {wire_new_qty} cannot be < filled {wire_filled_qty}"
                    ),
                )
            if new_px is not None and (new_px % spec.tick_size) != Decimal("0"):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="e-request-0001",
                    error_message=(
                        f"Amended price {new_px} not aligned to TickSize {spec.tick_size}"
                    ),
                )
            if spec.max_qty is not None and wire_new_qty > spec.max_qty:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="e-request-0001",
                    error_message=(
                        f"Amended quantity {wire_new_qty} exceeds FreezeQty {spec.max_qty}"
                    ),
                )

            # ATOMIC margin check BEFORE mutating existing order lock
            if existing.side == OrderSide.BUY and new_px is not None:
                bal = self._ensure_paper_account_locked(existing.account_id)
                prev_entry = self._paper_locked_by_oid.get(existing.order_id)
                prev_locked = prev_entry[1] if prev_entry is not None else Decimal("0")
                required = (new_px * wire_new_qty).quantize(Decimal("0.01"))
                if (bal["free"] + prev_locked) < required:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="e-rms-0001",
                        error_message="Insufficient paper INR margin for amended order",
                    )
                release = min(bal["locked"], prev_locked)
                bal["locked"] = bal["locked"] - release + required
                bal["free"] = bal["free"] + release - required
                self._paper_locked_by_oid[existing.order_id] = (existing.account_id, required)

            now_utc = datetime.now(UTC)
            amended = OrderSnapshot(
                route=existing.route,
                account_id=existing.account_id,
                symbol=existing.symbol,
                order_id=existing.order_id,
                client_order_id=existing.client_order_id,
                side=existing.side,
                order_type=existing.order_type,
                status=existing.status,
                quantity=new_qty,
                filled_quantity=existing.filled_quantity,
                quantity_unit=q_unit,
                price=new_px,
                avg_fill_price=existing.avg_fill_price,
                position_effect=existing.position_effect,
                strategy_id=existing.strategy_id,
                updated_at_utc=now_utc,
                venue_extensions=dict(existing.venue_extensions),
            )
            self._paper_orders[amended.order_id] = amended

            seeded_tk = self._tickers.get(amended.symbol)
            am_px = amended.price
            if (
                seeded_tk is not None
                and amended.order_type == OrderType.LIMIT
                and am_px is not None
            ):
                ask_px = seeded_tk.ask_price or seeded_tk.last_price
                bid_px = seeded_tk.bid_price or seeded_tk.last_price
                if amended.side == OrderSide.BUY and ask_px is not None and am_px >= ask_px:
                    amended, fill_ev, _ = self._apply_paper_fill_locked(
                        order=amended,
                        fill_price=min(am_px, ask_px),
                        fill_qty=amended.quantity,
                        now_utc=now_utc,
                    )
                elif (
                    amended.side == OrderSide.SELL
                    and bid_px is not None
                    and am_px <= bid_px
                ):
                    amended, fill_ev, _ = self._apply_paper_fill_locked(
                        order=amended,
                        fill_price=max(am_px, bid_px),
                        fill_qty=amended.quantity,
                        now_utc=now_utc,
                    )

        if fill_ev is not None:
            self._emit_event(
                strategy_scope=fill_ev.strategy_id, payload=fill_ev, allow_coalesce=False
            )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.descriptor.route_key,
            native_identity=native_id,
            order=amended,
        )

    def _paper_cancel_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: CancelOrderRequest,
    ) -> WriteOutcome:
        with self._lock:
            oid = request.order_id or self._paper_order_id_by_coid.get(
                (native_id.account_id, request.client_order_id or "")
            )
            existing = self._paper_orders.get(oid or "")
            if existing is None or existing.account_id != native_id.account_id:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="e-order-0002",
                    error_message="Target paper order not found for cancel",
                )
            if existing.status not in ACTIVE_PAPER_STATUSES:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="e-order-0001",
                    error_message=(
                        f"Paper order {existing.order_id} is already {existing.status.value}"
                    ),
                )

            self._release_paper_order_lock_locked(existing.order_id)
            canceled = OrderSnapshot(
                route=existing.route,
                account_id=existing.account_id,
                symbol=existing.symbol,
                order_id=existing.order_id,
                client_order_id=existing.client_order_id,
                side=existing.side,
                order_type=existing.order_type,
                status=OrderLifecycleStatus.CANCELED,
                quantity=existing.quantity,
                filled_quantity=existing.filled_quantity,
                quantity_unit=existing.quantity_unit,
                price=existing.price,
                avg_fill_price=existing.avg_fill_price,
                position_effect=existing.position_effect,
                strategy_id=existing.strategy_id,
                updated_at_utc=datetime.now(UTC),
                venue_extensions=dict(existing.venue_extensions),
            )
            self._paper_orders[canceled.order_id] = canceled
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.descriptor.route_key,
            native_identity=native_id,
            order=canceled,
        )
