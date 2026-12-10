"""Explicitly isolated local paper simulation mixin for `IiflLiveRouteDriver`.

IMPORTANT EVIDENCE BOUNDARY:
- Official IIFL Blaze XTS provides NO public sandbox or paper-trading server.
- This module is ONLY active when `execution_backend == "local_paper"` (`environment == "paper"`).
- Every snapshot emitted here carries `venue_extensions["execution_backend"] = "local_paper"` and
  `venue_extensions["simulated"] = True` so local paper state is NEVER mistaken for real broker I/O.
- Resting `LIMIT` / `STOP_LIMIT` / `STOP_MARKET` orders remain `OrderLifecycleStatus.OPEN` until
  their price crosses/triggers against an explicitly seeded `TickerSnapshot` (`seed_ticker`), and
  all XTS tick/lot/freeze/`orderUniqueIdentifier`/productType/DAY+IOC rules apply identically.
"""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from bt_api_base.contracts.errors import (
    CapabilityNotSupportedError,
    ContractError,
    UnsupportedQuantityConversionError,
)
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
    TimeInForce,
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
    to_decimal,
    validate_iifl_quantity_unit,
)

__all__ = [
    "ACTIVE_PAPER_STATUSES",
    "DEFAULT_PAPER_REF_PRICES_INR",
    "IiflPaperExecutionMixin",
    "MAX_PAPER_HISTORY",
]

MAX_PAPER_HISTORY = 10_000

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
    _max_paper_history: int = MAX_PAPER_HISTORY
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

    def _prune_paper_history_locked(self) -> None:
        cap = max(16, int(getattr(self, "_max_paper_history", MAX_PAPER_HISTORY)))
        while len(self._paper_orders) > cap:
            evict_oid = next(
                (
                    oid
                    for oid, snap in self._paper_orders.items()
                    if snap.status not in ACTIVE_PAPER_STATUSES
                ),
                None,
            )
            if evict_oid is None:
                break
            evicted = self._paper_orders.pop(evict_oid)
            self._paper_locked_by_oid.pop(evict_oid, None)
            if evicted.client_order_id:
                coid_key = (evicted.account_id, evicted.client_order_id)
                if self._paper_order_id_by_coid.get(coid_key) == evict_oid:
                    self._paper_order_id_by_coid.pop(coid_key, None)

        if len(self._paper_fills) > cap:
            del self._paper_fills[: len(self._paper_fills) - cap]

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

        prev_filled = order.filled_quantity
        new_filled = prev_filled + fill_qty
        is_complete = new_filled >= order.quantity

        if order.side == OrderSide.BUY:
            if is_complete:
                locked_entry = self._paper_locked_by_oid.pop(order.order_id, None)
                if locked_entry is not None:
                    _acct, reserved = locked_entry
                    release = min(bal["locked"], reserved)
                    bal["locked"] -= release
                    bal["free"] += release - notional
                else:
                    bal["free"] -= notional
            else:
                locked_entry = self._paper_locked_by_oid.get(order.order_id)
                if locked_entry is not None:
                    _acct, reserved = locked_entry
                    rem_qty = max(Decimal("0"), order.quantity - new_filled)
                    rem_wire = self._to_wire_shares(order.symbol, rem_qty, order.quantity_unit)
                    ref_px = order.price or to_decimal(
                        order.venue_extensions.get("stop_price"), str(fill_price)
                    )
                    new_lock = (ref_px * rem_wire).quantize(Decimal("0.01"))
                    delta_lock = max(Decimal("0"), reserved - new_lock)
                    release = min(bal["locked"], delta_lock)
                    bal["locked"] -= release
                    bal["free"] += release - notional
                    self._paper_locked_by_oid[order.order_id] = (order.account_id, new_lock)
                else:
                    bal["free"] -= notional
        else:
            if is_complete:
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
                existing_shares if existing_pos.position_side != "SHORT" else -existing_shares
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

        if (
            prev_filled > Decimal("0")
            and order.avg_fill_price is not None
            and order.avg_fill_price > Decimal("0")
        ):
            eff_avg_fill = ((prev_filled * order.avg_fill_price) + (fill_qty * fill_price)) / (
                new_filled
            )
        else:
            eff_avg_fill = fill_price

        new_status = (
            OrderLifecycleStatus.FILLED if is_complete else OrderLifecycleStatus.PARTIALLY_FILLED
        )
        updated_order = OrderSnapshot(
            route=order.route,
            account_id=order.account_id,
            symbol=order.symbol,
            order_id=order.order_id,
            client_order_id=order.client_order_id,
            side=order.side,
            order_type=order.order_type,
            status=new_status,
            quantity=order.quantity,
            filled_quantity=new_filled,
            quantity_unit=order.quantity_unit,
            price=order.price,
            avg_fill_price=eff_avg_fill,
            position_effect=order.position_effect,
            strategy_id=order.strategy_id,
            updated_at_utc=now_utc,
            venue_extensions={
                **dict(order.venue_extensions),
                "execution_backend": "local_paper",
                "simulated": True,
            },
        )
        self._paper_orders[updated_order.order_id] = updated_order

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
        self._prune_paper_history_locked()
        return updated_order, fill_snap, pos_snap

    def _try_execute_paper_order_locked(
        self,
        order: OrderSnapshot,
        ticker: TickerSnapshot,
        *,
        now_utc: datetime | None = None,
    ) -> tuple[OrderSnapshot, FillSnapshot | None]:
        rem_qty = order.quantity - order.filled_quantity
        if rem_qty <= Decimal("0") or order.status not in ACTIVE_PAPER_STATUSES:
            return order, None

        eff_now = now_utc or ticker.observed_at_utc
        last_px = ticker.last_price
        ask_px = ticker.ask_price or last_px
        bid_px = ticker.bid_price or last_px
        ref_trigger = last_px or (ask_px if order.side == OrderSide.BUY else bid_px)

        stop_str = order.venue_extensions.get("stop_price")
        stop_px = to_decimal(stop_str, "0") if stop_str else Decimal("0")
        already_triggered = bool(order.venue_extensions.get("stop_triggered"))

        if order.order_type == OrderType.STOP_MARKET:
            if stop_px <= Decimal("0") or ref_trigger is None:
                return order, None
            triggered = already_triggered or (
                ref_trigger >= stop_px if order.side == OrderSide.BUY else ref_trigger <= stop_px
            )
            exec_px = ask_px if order.side == OrderSide.BUY else bid_px
            if triggered and exec_px is not None:
                f_ord, f_fill, _ = self._apply_paper_fill_locked(
                    order=order,
                    fill_price=exec_px,
                    fill_qty=rem_qty,
                    now_utc=eff_now,
                )
                return f_ord, f_fill
            return order, None

        if order.order_type == OrderType.STOP_LIMIT and not already_triggered:
            if stop_px <= Decimal("0") or ref_trigger is None:
                return order, None
            newly_triggered = (
                ref_trigger >= stop_px
                if order.side == OrderSide.BUY
                else ref_trigger <= stop_px
            )
            if not newly_triggered:
                return order, None
            order = OrderSnapshot(
                route=order.route,
                account_id=order.account_id,
                symbol=order.symbol,
                order_id=order.order_id,
                client_order_id=order.client_order_id,
                side=order.side,
                order_type=order.order_type,
                status=order.status,
                quantity=order.quantity,
                filled_quantity=order.filled_quantity,
                quantity_unit=order.quantity_unit,
                price=order.price,
                avg_fill_price=order.avg_fill_price,
                position_effect=order.position_effect,
                strategy_id=order.strategy_id,
                updated_at_utc=eff_now,
                venue_extensions={**dict(order.venue_extensions), "stop_triggered": True},
            )
            self._paper_orders[order.order_id] = order

        if order.price is None:
            return order, None
        if order.side == OrderSide.BUY and ask_px is not None and order.price >= ask_px:
            f_ord, f_fill, _ = self._apply_paper_fill_locked(
                order=order,
                fill_price=min(order.price, ask_px),
                fill_qty=rem_qty,
                now_utc=eff_now,
            )
            return f_ord, f_fill
        if order.side == OrderSide.SELL and bid_px is not None and order.price <= bid_px:
            f_ord, f_fill, _ = self._apply_paper_fill_locked(
                order=order,
                fill_price=max(order.price, bid_px),
                fill_qty=rem_qty,
                now_utc=eff_now,
            )
            return f_ord, f_fill
        return order, None

    def _match_resting_paper_orders_locked(
        self,
        canon_symbol: str,
        ticker: TickerSnapshot,
    ) -> list[tuple[str | None, object]]:
        events: list[tuple[str | None, object]] = []
        for _oid, order in list(self._paper_orders.items()):
            if order.symbol != canon_symbol or order.status not in ACTIVE_PAPER_STATUSES:
                continue
            updated, fill_ev = self._try_execute_paper_order_locked(order, ticker)
            if fill_ev is not None:
                events.extend([(updated.strategy_id, updated), (fill_ev.strategy_id, fill_ev)])
        return events

    def _paper_place_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: OrderRequest,
    ) -> WriteOutcome:
        if request.time_in_force == TimeInForce.FOK:
            raise CapabilityNotSupportedError(
                "[IIFL___STK] Official IIFL XTS timeInForce supports DAY and IOC only (no FOK)"
            )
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

        stop_px = request.stop_price
        if stop_px is None and ext.get("stop_price") is not None:
            stop_px = to_decimal(ext.get("stop_price"), "0")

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
            stop_px is None or stop_px <= Decimal("0")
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
        if stop_px is not None and (stop_px % spec.tick_size) != Decimal("0"):
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="e-request-0001",
                error_message=(
                    f"Stop price {stop_px} not aligned to TickSize {spec.tick_size}"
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
            elif est_px is None and request.order_type == OrderType.STOP_MARKET:
                est_px = stop_px
                if seeded_tk is not None and request.side == OrderSide.BUY:
                    cand_ask = seeded_tk.ask_price or seeded_tk.last_price
                    if cand_ask is not None and stop_px is not None:
                        est_px = max(stop_px, cand_ask)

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

            tif_str = "IOC" if request.time_in_force == TimeInForce.IOC else "DAY"
            ext_out: dict[str, Any] = {
                "exchange": "IIFL",
                "product_type": prod,
                "time_in_force": tif_str,
                "execution_backend": "local_paper",
                "simulated": True,
                "order_unique_identifier": uniq_str,
            }
            if stop_px is not None:
                ext_out["stop_price"] = str(stop_px)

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
            elif seeded_tk is not None:
                snap, fill_ev = self._try_execute_paper_order_locked(
                    snap,
                    seeded_tk,
                    now_utc=now_utc,
                )

            if request.time_in_force == TimeInForce.IOC and snap.status in ACTIVE_PAPER_STATUSES:
                self._release_paper_order_lock_locked(snap.order_id)
                snap = OrderSnapshot(
                    route=snap.route,
                    account_id=snap.account_id,
                    symbol=snap.symbol,
                    order_id=snap.order_id,
                    client_order_id=snap.client_order_id,
                    side=snap.side,
                    order_type=snap.order_type,
                    status=OrderLifecycleStatus.EXPIRED,
                    quantity=snap.quantity,
                    filled_quantity=snap.filled_quantity,
                    quantity_unit=snap.quantity_unit,
                    price=snap.price,
                    avg_fill_price=snap.avg_fill_price,
                    position_effect=snap.position_effect,
                    strategy_id=snap.strategy_id,
                    updated_at_utc=now_utc,
                    venue_extensions=dict(snap.venue_extensions),
                )
                self._paper_orders[snap.order_id] = snap

            self._prune_paper_history_locked()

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
            ext = request.venue_extensions
            raw_new_stop = ext.get("new_stop_price")
            new_stop_px = (
                to_decimal(raw_new_stop, "0")
                if raw_new_stop is not None
                else (
                    to_decimal(existing.venue_extensions.get("stop_price"), "0")
                    if existing.venue_extensions.get("stop_price") is not None
                    else None
                )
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
            if existing.order_type in {OrderType.STOP_MARKET, OrderType.STOP_LIMIT} and (
                new_stop_px is None or new_stop_px <= Decimal("0")
            ):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="e-request-0001",
                    error_message=f"Amended {existing.order_type.value} stop_price must be > 0",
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
            if new_stop_px is not None and (new_stop_px % spec.tick_size) != Decimal("0"):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="e-request-0001",
                    error_message=(
                        f"Amended stop price {new_stop_px} not aligned to TickSize {spec.tick_size}"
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

            eff_filled = (
                (wire_filled_qty / lot_size)
                if q_unit == "lots"
                else wire_filled_qty
            )
            rem_wire_qty = max(Decimal("0"), wire_new_qty - wire_filled_qty)
            lock_ref_px = new_px if new_px is not None else new_stop_px

            # ATOMIC margin check BEFORE mutating existing order lock
            if existing.side == OrderSide.BUY and lock_ref_px is not None:
                bal = self._ensure_paper_account_locked(existing.account_id)
                prev_entry = self._paper_locked_by_oid.get(existing.order_id)
                prev_locked = prev_entry[1] if prev_entry is not None else Decimal("0")
                required = (lock_ref_px * rem_wire_qty).quantize(Decimal("0.01"))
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
                if required > Decimal("0"):
                    self._paper_locked_by_oid[existing.order_id] = (existing.account_id, required)
                else:
                    self._paper_locked_by_oid.pop(existing.order_id, None)

            now_utc = datetime.now(UTC)
            ext_amended = dict(existing.venue_extensions)
            if new_stop_px is not None:
                ext_amended["stop_price"] = str(new_stop_px)

            amended = OrderSnapshot(
                route=existing.route,
                account_id=existing.account_id,
                symbol=existing.symbol,
                order_id=existing.order_id,
                client_order_id=existing.client_order_id,
                side=existing.side,
                order_type=existing.order_type,
                status=(
                    OrderLifecycleStatus.FILLED
                    if rem_wire_qty == Decimal("0")
                    else existing.status
                ),
                quantity=new_qty,
                filled_quantity=eff_filled,
                quantity_unit=q_unit,
                price=new_px,
                avg_fill_price=existing.avg_fill_price,
                position_effect=existing.position_effect,
                strategy_id=existing.strategy_id,
                updated_at_utc=now_utc,
                venue_extensions=ext_amended,
            )
            self._paper_orders[amended.order_id] = amended

            seeded_tk = self._tickers.get(amended.symbol)
            if seeded_tk is not None and amended.status in ACTIVE_PAPER_STATUSES:
                amended, fill_ev = self._try_execute_paper_order_locked(
                    amended,
                    seeded_tk,
                    now_utc=now_utc,
                )
            self._prune_paper_history_locked()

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
            self._prune_paper_history_locked()
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.descriptor.route_key,
            native_identity=native_id,
            order=canceled,
        )
