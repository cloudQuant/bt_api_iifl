"""Single-attempt `DirectWriteProviderPort` for IIFL Blaze XTS (`IIFL___STK`).

Enforces L0 write-safety and official IIFL Blaze XTS Interactive execution invariants:
1. Atomically consumes `WriteAdmissionGrant.consume(expected_generation=...)` ONCE before wire I/O,
   synchronized with `IiflRequestDataStock.session_generation`.
2. Proactively checks/refreshes an expired Interactive XTS JWT via `POST /interactive/user/session`
   BEFORE `grant.consume()` / write wire entry, while NEVER retrying a write once wire I/O starts.
3. Never auto-fills `POST /interactive/orders` responses: official XTS order placement returns
   `{"type": "success", "result": {"AppOrderID": 1200043151, "OrderUniqueIdentifier": "..."}}`,
   which projects strictly to `OrderLifecycleStatus.SUBMITTED` (`filled_quantity=0`).
4. Maps `AmbiguousWriteError`, post-send timeouts, HTTP 5xx/408, and `e-gateway-*` / `e-oms-timeout`
   responses to `WriteStatus.EXECUTION_UNKNOWN` (`execution_unknown=True`) with 0 retries.
5. Supports atomic order modification via `PUT /interactive/orders`
   (`amend_semantics="amend_atomic"`).
"""

from __future__ import annotations

import inspect
import json
import threading
from collections import OrderedDict
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from bt_api_base.contracts.errors import (
    AmbiguousWriteError,
    CapabilityNotSupportedError,
    ContractError,
    UnsupportedQuantityConversionError,
    WriteAdmissionDeniedError,
)
from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    InstrumentSpec,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderSnapshot,
    OrderType,
    PositionEffect,
    QuantityUnit,
    TimeInForce,
)
from bt_api_base.contracts.write_safety import (
    NativeOrderIdentity,
    WriteAdmissionGrant,
    WriteOutcome,
    WriteStatus,
)
from bt_api_base.error import UnifiedRateLimitError
from bt_api_base.exceptions import RequestFailedError

from bt_api_iifl.containers import (
    extract_iifl_order_row,
    resolve_row_canonical_symbol,
)
from bt_api_iifl.errors import (
    classify_iifl_error,
    extract_iifl_error_from_exception,
    is_iifl_ambiguous_write_payload,
    is_iifl_payload_success,
    redact_iifl_sensitive_data,
)
from bt_api_iifl.feeds.stock import (
    VALID_IIFL_PRODUCT_TYPES,
    IiflRequestDataStock,
)
from bt_api_iifl.normalization import (
    ALLOWED_IIFL_QUANTITY_UNITS,
    derive_xts_order_unique_id,
    parse_iifl_timestamp_utc,
    resolve_iifl_order_qty,
    to_decimal,
    validate_iifl_decimal_bounds,
    validate_iifl_quantity_unit,
)
from bt_api_iifl.symbol_codec import IiflSymbolCodec

__all__ = [
    "IIFL_MAX_CLIENT_ORDER_ID_LEN",
    "IIFL_MAX_TRACKED_ORDERS",
    "IiflDirectWriteProvider",
    "create_iifl_direct_write_provider",
    "map_iifl_lifecycle_status",
    "project_iifl_order_snapshot",
]

IIFL_MAX_CLIENT_ORDER_ID_LEN = 128
IIFL_MAX_TRACKED_ORDERS = 10_000

_ACTIVE_STATUSES: frozenset[OrderLifecycleStatus] = frozenset(
    {
        OrderLifecycleStatus.SUBMITTED,
        OrderLifecycleStatus.OPEN,
        OrderLifecycleStatus.PARTIALLY_FILLED,
    }
)
_TERMINAL_STATUSES: frozenset[OrderLifecycleStatus] = frozenset(
    {
        OrderLifecycleStatus.FILLED,
        OrderLifecycleStatus.CANCELED,
        OrderLifecycleStatus.REJECTED,
        OrderLifecycleStatus.EXPIRED,
    }
)
_ALLOWED_RAW_WRITES: frozenset[str] = frozenset(
    {
        "place_order",
        "make_order",
        "modify_order",
        "cancel_order",
        "cancel_all_segment",
        "place_bracket_order",
        "modify_bracket_order",
        "cancel_bracket_order",
        "place_cover_order",
        "exit_cover_order",
        "convert_position",
        "squareoff_position",
    }
)


def _clean_id(raw: object) -> str | None:
    if raw is None or isinstance(raw, bool):
        return None
    text = str(raw).strip()
    return text if text else None


def map_iifl_lifecycle_status(
    raw_status: Any,
    *,
    filled_qty: Decimal,
    orig_qty: Decimal,
    is_place_ack: bool = False,
) -> OrderLifecycleStatus:
    """Map official XTS `OrderStatus` string into `OrderLifecycleStatus`."""
    if raw_status is None or str(raw_status).strip() == "":
        return (
            OrderLifecycleStatus.SUBMITTED
            if is_place_ack
            else OrderLifecycleStatus.EXECUTION_UNKNOWN
        )

    key = str(raw_status).strip().upper().replace(" ", "").replace("_", "")
    if key in {"CANCELLED", "CANCELED"}:
        return OrderLifecycleStatus.CANCELED
    if key in {"FILLED", "COMPLETE", "COMPLETED", "TRADED"}:
        return OrderLifecycleStatus.FILLED
    if key in {"PARTIALLYFILLED", "PARTIAL"}:
        return OrderLifecycleStatus.PARTIALLY_FILLED
    if key in {"REJECTED", "CANCELREJECTED", "REPLACEREJECTED"}:
        return OrderLifecycleStatus.REJECTED
    if key in {"EXPIRED"}:
        return OrderLifecycleStatus.EXPIRED
    if key in {
        "PENDINGNEW",
        "SUBMITTED",
        "TRANSIT",
        "INITIATED",
        "PENDINGREPLACE",
        "PENDINGCANCEL",
    }:
        return (
            OrderLifecycleStatus.PARTIALLY_FILLED
            if filled_qty > Decimal("0")
            else OrderLifecycleStatus.SUBMITTED
        )
    if key in {"NEW", "OPEN", "REPLACED", "TRIGGERPENDING", "ACCEPTED"}:
        if filled_qty > Decimal("0"):
            if orig_qty > Decimal("0") and filled_qty >= orig_qty:
                return OrderLifecycleStatus.FILLED
            return OrderLifecycleStatus.PARTIALLY_FILLED
        return OrderLifecycleStatus.OPEN
    return OrderLifecycleStatus.SUBMITTED if is_place_ack else OrderLifecycleStatus.OPEN


def _map_iifl_order_type(raw_type: Any, fallback: OrderType | None = None) -> OrderType:
    key = str(raw_type or "").strip().upper().replace("_", "").replace("-", "")
    if key == "LIMIT":
        return OrderType.LIMIT
    if key == "MARKET":
        return OrderType.MARKET
    if key in {"STOPMARKET", "SLM", "STOP"}:
        return OrderType.STOP_MARKET
    if key in {"STOPLIMIT", "SL", "SLL"}:
        return OrderType.STOP_LIMIT
    return fallback if fallback is not None else OrderType.LIMIT


def project_iifl_order_snapshot(
    payload: Mapping[str, Any],
    *,
    route: str,
    account_id: str,
    codec: IiflSymbolCodec,
    symbol_fallback: str,
    fallback_order_id: str | None = None,
    client_order_id: str | None = None,
    strategy_id: str | None = None,
    fallback_side: OrderSide = OrderSide.BUY,
    fallback_order_type: OrderType | None = None,
    fallback_qty: Decimal | None = None,
    fallback_quantity_unit: QuantityUnit = "shares",
    fallback_price: Decimal | None = None,
    fallback_filled_qty: Decimal | None = None,
    fallback_avg_fill_price: Decimal | None = None,
    position_effect: PositionEffect = PositionEffect.AUTO,
    force_status: OrderLifecycleStatus | None = None,
    is_place_ack: bool = False,
) -> OrderSnapshot:
    """Project an official XTS placement/modify/cancel ACK, OrderBook row, or Socket.IO `order`."""
    row = extract_iifl_order_row(payload, target_order_id=fallback_order_id)
    resolved_sym = resolve_row_canonical_symbol(row, fallback_symbol=symbol_fallback)
    try:
        canon_sym = codec.to_canonical_symbol(resolved_sym or symbol_fallback)
    except Exception:
        canon_sym = codec.to_canonical_symbol(symbol_fallback)

    oid = (
        _clean_id(row.get("AppOrderID"))
        or _clean_id(row.get("appOrderID"))
        or _clean_id(fallback_order_id)
        or ""
    )

    uniq_tag = _clean_id(row.get("OrderUniqueIdentifier")) or _clean_id(
        row.get("orderUniqueIdentifier")
    )
    eff_coid = client_order_id or uniq_tag

    side_raw = str(row.get("OrderSide") or row.get("orderSide") or "").strip().upper()
    if side_raw == "SELL":
        side = OrderSide.SELL
    elif side_raw == "BUY":
        side = OrderSide.BUY
    else:
        side = fallback_side

    o_type = _map_iifl_order_type(
        row.get("OrderType") if row.get("OrderType") is not None else row.get("orderType"),
        fallback_order_type,
    )

    qty_raw = (
        row.get("OrderQuantity")
        if row.get("OrderQuantity") is not None
        else row.get("orderQuantity")
    )
    orig_qty = (
        to_decimal(qty_raw, "0")
        if qty_raw is not None
        else (fallback_qty if fallback_qty is not None else Decimal("0"))
    )

    cum_raw = row.get("CumulativeQuantity")
    leaves_raw = row.get("LeavesQuantity")
    if cum_raw is not None and str(cum_raw).strip() != "":
        filled_qty = to_decimal(cum_raw, "0")
    elif qty_raw is not None and leaves_raw is not None and str(leaves_raw).strip() != "":
        filled_qty = max(Decimal("0"), orig_qty - to_decimal(leaves_raw, "0"))
    else:
        filled_qty = fallback_filled_qty if fallback_filled_qty is not None else Decimal("0")

    price: Decimal | None = None
    lim_raw = row.get("OrderPrice") if row.get("OrderPrice") is not None else row.get("limitPrice")
    if lim_raw is not None and str(lim_raw).strip() != "":
        px_dec = to_decimal(lim_raw, "0")
        if px_dec > Decimal("0"):
            price = px_dec
    if price is None and fallback_price is not None and fallback_price > Decimal("0"):
        price = fallback_price

    avg_fill_px: Decimal | None = None
    avg_raw = row.get("OrderAverageTradedPrice")
    if avg_raw is not None and str(avg_raw).strip() != "":
        avg_dec = to_decimal(avg_raw, "0")
        if avg_dec > Decimal("0"):
            avg_fill_px = avg_dec
    if (
        avg_fill_px is None
        and fallback_avg_fill_price is not None
        and fallback_avg_fill_price > Decimal("0")
    ):
        avg_fill_px = fallback_avg_fill_price

    raw_status = row.get("OrderStatus")
    status = (
        force_status
        if force_status is not None
        else map_iifl_lifecycle_status(
            raw_status,
            filled_qty=filled_qty,
            orig_qty=orig_qty,
            is_place_ack=is_place_ack,
        )
    )

    ts_raw = (
        row.get("LastUpdateDateTime")
        or row.get("ExchangeTransactTime")
        or row.get("OrderGeneratedDateTime")
    )
    updated_at = parse_iifl_timestamp_utc(ts_raw) if ts_raw is not None else datetime.now(UTC)

    extensions: dict[str, Any] = {"exchange": "IIFL"}
    prod = str(row.get("ProductType") or row.get("productType") or "").strip().upper()
    if prod:
        extensions["product_type"] = prod
    tif = str(row.get("TimeInForce") or row.get("timeInForce") or "").strip().upper()
    if tif:
        extensions["time_in_force"] = tif
    stp_raw = (
        row.get("OrderStopPrice") if row.get("OrderStopPrice") is not None else row.get("stopPrice")
    )
    if (
        stp_raw is not None
        and str(stp_raw).strip() != ""
        and to_decimal(stp_raw, "0") > Decimal("0")
    ):
        extensions["stop_price"] = str(to_decimal(stp_raw, "0"))
    if row.get("ExchangeOrderID"):
        extensions["exchange_order_id"] = str(row["ExchangeOrderID"]).strip()
    if uniq_tag:
        extensions["order_unique_identifier"] = uniq_tag
    if row.get("CancelRejectReason"):
        extensions["reject_reason"] = str(row["CancelRejectReason"]).strip()

    return OrderSnapshot(
        route=route,
        account_id=account_id,
        symbol=canon_sym,
        order_id=oid,
        client_order_id=eff_coid,
        side=side,
        order_type=o_type,
        status=status,
        quantity=orig_qty,
        filled_quantity=filled_qty,
        quantity_unit=fallback_quantity_unit,
        price=price,
        avg_fill_price=avg_fill_px,
        position_effect=position_effect,
        strategy_id=strategy_id,
        updated_at_utc=updated_at,
        venue_extensions=extensions,
    )


class IiflDirectWriteProvider:
    """Single-attempt IIFL Blaze XTS writer implementing L0 `DirectWriteProviderPort`."""

    def __init__(
        self,
        feed: IiflRequestDataStock | None = None,
        *,
        route: str = "IIFL___STK",
        max_tracked_orders: int = IIFL_MAX_TRACKED_ORDERS,
        spec_resolver: Callable[[str], InstrumentSpec | None] | None = None,
    ) -> None:
        self.route = str(route or "IIFL___STK").strip().upper()
        self._feed = feed if feed is not None else IiflRequestDataStock(exchange_name=self.route)
        self.execution_ids_trading_day_scoped: bool = False
        self._codec = IiflSymbolCodec("STK")
        self._spec_resolver = spec_resolver
        self._lock = threading.RLock()
        self._manual_generation_offset = 0
        self._seq = 0
        self._max_tracked_orders = max(16, int(max_tracked_orders))
        self._order_id_by_coid: OrderedDict[str, str] = OrderedDict()
        self._order_id_by_acct_coid: OrderedDict[tuple[str, str], str] = OrderedDict()
        self._order_id_by_uniq: OrderedDict[tuple[str, str], str] = OrderedDict()
        self._uniq_by_order_id: OrderedDict[str, tuple[str, str]] = OrderedDict()
        self._coid_by_order_id: OrderedDict[str, str] = OrderedDict()
        self._strategy_by_order_id: OrderedDict[str, str | None] = OrderedDict()
        self._last_order_by_id: OrderedDict[str, OrderSnapshot] = OrderedDict()

    @property
    def feed(self) -> IiflRequestDataStock:
        return self._feed

    def current_session_generation(self) -> int:
        with self._lock:
            return self._feed.session_generation + self._manual_generation_offset

    def bump_session_generation(self) -> int:
        with self._lock:
            self._manual_generation_offset += 1
            return self._feed.session_generation + self._manual_generation_offset

    def reserve_native_identity(
        self,
        *,
        account_id: str,
        client_order_id: str | None = None,
    ) -> NativeOrderIdentity:
        acct = str(account_id or "").strip()
        if not acct:
            raise ContractError("[IIFL] account_id must not be empty or whitespace")
        with self._lock:
            self._seq += 1
            coid = client_order_id or f"IIFL{self._seq:08d}"
            return NativeOrderIdentity(
                route=self.route,
                account_id=acct,
                client_order_id=coid,
                execution_ids_trading_day_scoped=False,
            )

    def lookup_venue_order_id(
        self,
        client_order_id: str,
        *,
        account_id: str | None = None,
    ) -> str | None:
        with self._lock:
            if account_id is not None:
                found = self._order_id_by_acct_coid.get((account_id, client_order_id))
                if found is not None:
                    return found
                uniq = derive_xts_order_unique_id(client_order_id)
                return self._order_id_by_uniq.get((account_id, uniq))
            return self._order_id_by_coid.get(client_order_id)

    def lookup_client_order_id(
        self,
        venue_order_id: str,
        *,
        unique_id: str | None = None,
        account_id: str | None = None,
    ) -> str | None:
        clean_uniq = _clean_id(unique_id)
        with self._lock:
            coid = self._coid_by_order_id.get(str(venue_order_id))
            if coid is not None:
                return coid
            if clean_uniq and account_id:
                oid = self._order_id_by_uniq.get((account_id, clean_uniq))
                if oid is not None:
                    return self._coid_by_order_id.get(oid)
            return clean_uniq

    def lookup_strategy_id(self, venue_order_id: str) -> str | None:
        with self._lock:
            return self._strategy_by_order_id.get(str(venue_order_id))

    def lookup_tracked_order(
        self,
        *,
        order_id: str | None = None,
        client_order_id: str | None = None,
        account_id: str | None = None,
    ) -> OrderSnapshot | None:
        oid_clean = _clean_id(order_id)
        with self._lock:
            found: OrderSnapshot | None = None
            if oid_clean is not None and oid_clean in self._last_order_by_id:
                found = self._last_order_by_id[oid_clean]
            elif client_order_id:
                oid = self.lookup_venue_order_id(client_order_id, account_id=account_id)
                if oid is not None:
                    found = self._last_order_by_id.get(oid)
            if found is not None and account_id is not None and found.account_id != account_id:
                return None
            return found

    def _record_tracked_order(
        self,
        *,
        oid_str: str,
        coid_str: str,
        uniq_str: str,
        snap: OrderSnapshot,
        strategy_id: str | None,
    ) -> None:
        acct_key = (snap.account_id, coid_str)
        with self._lock:
            self._order_id_by_coid[coid_str] = oid_str
            self._order_id_by_coid.move_to_end(coid_str)
            self._order_id_by_acct_coid[acct_key] = oid_str
            self._order_id_by_acct_coid.move_to_end(acct_key)
            if uniq_str:
                uniq_key = (snap.account_id, uniq_str)
                prev_uniq_key = self._uniq_by_order_id.get(oid_str)
                if (
                    prev_uniq_key is not None
                    and prev_uniq_key != uniq_key
                    and self._order_id_by_uniq.get(prev_uniq_key) == oid_str
                ):
                    self._order_id_by_uniq.pop(prev_uniq_key, None)
                self._order_id_by_uniq[uniq_key] = oid_str
                self._order_id_by_uniq.move_to_end(uniq_key)
                self._uniq_by_order_id[oid_str] = uniq_key
                self._uniq_by_order_id.move_to_end(oid_str)
            self._coid_by_order_id[oid_str] = coid_str
            self._coid_by_order_id.move_to_end(oid_str)
            self._last_order_by_id[oid_str] = snap
            self._last_order_by_id.move_to_end(oid_str)
            if strategy_id is not None:
                self._strategy_by_order_id[oid_str] = strategy_id
                self._strategy_by_order_id.move_to_end(oid_str)

            while len(self._coid_by_order_id) > self._max_tracked_orders:
                evict_oid = next(
                    (
                        cand
                        for cand in self._coid_by_order_id
                        if (s := self._last_order_by_id.get(cand)) is None
                        or s.status not in _ACTIVE_STATUSES
                    ),
                    None,
                )
                if evict_oid is not None:
                    evicted_oid = evict_oid
                    evicted_coid = self._coid_by_order_id.pop(evicted_oid)
                else:
                    evicted_oid, evicted_coid = self._coid_by_order_id.popitem(last=False)
                evicted_snap = self._last_order_by_id.pop(evicted_oid, None)
                self._strategy_by_order_id.pop(evicted_oid, None)
                ev_uniq_key = self._uniq_by_order_id.pop(evicted_oid, None)
                if (
                    ev_uniq_key is not None
                    and self._order_id_by_uniq.get(ev_uniq_key) == evicted_oid
                ):
                    self._order_id_by_uniq.pop(ev_uniq_key, None)
                if self._order_id_by_coid.get(evicted_coid) == evicted_oid:
                    self._order_id_by_coid.pop(evicted_coid, None)
                if evicted_snap is not None:
                    ev_acct = (evicted_snap.account_id, evicted_coid)
                    if self._order_id_by_acct_coid.get(ev_acct) == evicted_oid:
                        self._order_id_by_acct_coid.pop(ev_acct, None)

    def _redact(self, msg: object) -> str:
        return redact_iifl_sensitive_data(str(msg), self._feed.credential_binding)

    def _reject(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        code: str,
        message: object,
    ) -> WriteOutcome:
        return WriteOutcome(
            status=WriteStatus.DEFINITE_REJECT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            error_code=code,
            error_message=self._redact(message),
        )

    def _unknown(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        code: str,
        message: object,
    ) -> WriteOutcome:
        return WriteOutcome(
            status=WriteStatus.EXECUTION_UNKNOWN,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            error_code=code,
            error_message=self._redact(message),
            execution_unknown=True,
        )

    def _classify_exception(
        self,
        exc: Exception,
        *,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
    ) -> WriteOutcome:
        if isinstance(exc, WriteAdmissionDeniedError):
            raise exc
        if isinstance(exc, AmbiguousWriteError):
            return self._unknown(grant, native_id, "EXECUTION_UNKNOWN", exc)
        if isinstance(exc, UnifiedRateLimitError):
            return self._reject(grant, native_id, "IIFL_XTS_10_OPS_RATE_LIMIT", exc)
        if isinstance(exc, RequestFailedError):
            extracted = extract_iifl_error_from_exception(
                exc,
                binding=self._feed.credential_binding,
                operation_kind="write",
            )
            if extracted is not None:
                if extracted.execution_unknown:
                    return self._unknown(grant, native_id, extracted.code, extracted.message)
                return self._reject(grant, native_id, extracted.code, extracted.message)
            sc = getattr(exc, "status_code", None)
            if sc is not None and (int(sc) >= 500 or int(sc) == 408):
                return self._unknown(grant, native_id, f"HTTP_{sc}", exc)
            return self._reject(
                grant,
                native_id,
                f"HTTP_{sc}" if sc else "WRITE_NOT_SENT",
                exc,
            )
        return self._unknown(grant, native_id, type(exc).__name__, exc)

    def _classify_payload(
        self,
        resp: Any,
        *,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
    ) -> tuple[Mapping[str, Any] | None, WriteOutcome | None]:
        payload = resp.get_input_data() if hasattr(resp, "get_input_data") else resp
        if not isinstance(payload, Mapping):
            return None, self._unknown(
                grant,
                native_id,
                "MALFORMED_WRITE_RESPONSE",
                "Non-mapping JSON payload returned by IIFL XTS write endpoint",
            )
        if is_iifl_ambiguous_write_payload(payload):
            msg = str(
                payload.get("description")
                or "XTS gateway timeout without OMS acknowledgement; verify order book"
            )
            return None, self._unknown(
                grant, native_id, str(payload.get("code", "EXECUTION_UNKNOWN")), msg
            )
        if not is_iifl_payload_success(payload, operation_kind="write"):
            classified = classify_iifl_error(
                payload,
                binding=self._feed.credential_binding,
                operation_kind="write",
            )
            if classified is not None and classified.definite_reject:
                return None, self._reject(grant, native_id, classified.code, classified.message)
            return None, self._unknown(
                grant,
                native_id,
                classified.code if classified else "EXECUTION_UNKNOWN",
                classified.message if classified else "Unconfirmed IIFL XTS write response",
            )
        return payload, None

    def _precheck(
        self,
        grant: WriteAdmissionGrant,
        operation: str,
        request: object,
    ) -> None:
        if grant.route != self.route:
            raise WriteAdmissionDeniedError(
                f"[{self.route}] WriteAdmissionGrant route mismatch: {grant.route!r}"
            )
        if not self._feed.is_connected():
            raise WriteAdmissionDeniedError(
                f"[{self.route}] IIFL XTS feed is disconnected; cannot execute {operation!r}"
            )
        if not self._feed.has_credentials(api_domain="interactive") and (
            not self._feed.ensure_valid_session(api_domain="interactive")
        ):
            raise WriteAdmissionDeniedError(
                f"[{self.route}] Missing or expired IIFL Interactive XTS session for {operation!r}"
            )
        if operation in {"cancel_all", "cancel_all_orders"}:
            raise CapabilityNotSupportedError(
                "[IIFL___STK] Official IIFL XTS POST /interactive/orders/cancelall is "
                "single-segment scoped rather than atomic account-wide"
            )
        if operation == "place_order":
            if not isinstance(request, OrderRequest):
                raise ContractError(f"[{self.route}] place_order requires OrderRequest")
            if request.time_in_force == TimeInForce.FOK:
                raise CapabilityNotSupportedError(
                    "[IIFL___STK] Official IIFL XTS timeInForce supports DAY and IOC only (no FOK)"
                )
            return
        if operation == "cancel_order":
            if not isinstance(request, CancelOrderRequest):
                raise ContractError(f"[{self.route}] cancel_order requires CancelOrderRequest")
            return
        if operation == "amend_order":
            if not isinstance(request, AmendOrderRequest):
                raise ContractError(f"[{self.route}] amend_order requires AmendOrderRequest")
            return
        if operation.startswith("raw:"):
            raw_method = operation[4:].strip()
            if raw_method not in _ALLOWED_RAW_WRITES:
                raise CapabilityNotSupportedError(
                    f"[{self.route}] Unsupported IIFL XTS raw write method {raw_method!r}"
                )
            return
        raise CapabilityNotSupportedError(
            f"[{self.route}] Unsupported IIFL XTS write operation {operation!r}"
        )

    def send_single_write(
        self,
        grant: WriteAdmissionGrant,
        operation: str,
        request: object,
    ) -> WriteOutcome:
        self._precheck(grant, operation, request)
        native_id = grant.consume(expected_generation=self.current_session_generation())

        if len(native_id.client_order_id) > IIFL_MAX_CLIENT_ORDER_ID_LEN:
            return self._reject(
                grant,
                native_id,
                "CLIENT_ORDER_ID_TOO_LONG",
                f"client_order_id exceeds {IIFL_MAX_CLIENT_ORDER_ID_LEN} characters",
            )

        if operation == "place_order" and isinstance(request, OrderRequest):
            return self._send_place_order(grant, native_id, request)
        if operation == "cancel_order" and isinstance(request, CancelOrderRequest):
            return self._send_cancel_order(grant, native_id, request)
        if operation == "amend_order" and isinstance(request, AmendOrderRequest):
            return self._send_amend_order(grant, native_id, request)
        if operation.startswith("raw:"):
            return self._send_raw_write(grant, native_id, operation[4:].strip(), request)

        raise CapabilityNotSupportedError(
            f"[{self.route}] Unsupported IIFL XTS write operation {operation!r}"
        )

    def _resolve_dealer_client_id(
        self,
        native_id: NativeOrderIdentity,
        ext: Mapping[str, Any],
    ) -> str | None:
        raw_cid = ext.get("client_id") if ext.get("client_id") is not None else ext.get("clientID")
        if raw_cid is not None and str(raw_cid).strip():
            return str(raw_cid).strip()
        if not self._feed.is_investor_client and native_id.account_id.strip():
            return native_id.account_id.strip()
        return None

    @staticmethod
    def _validate_price_against_spec(
        price: Decimal | None,
        stop_price: Decimal | None,
        spec: InstrumentSpec | None,
    ) -> tuple[str, str] | None:
        try:
            if price is not None:
                validate_iifl_decimal_bounds(price, raw=price)
            if stop_price is not None:
                validate_iifl_decimal_bounds(stop_price, raw=stop_price)
        except ContractError as exc:
            return ("e-request-0001", str(exc))
        if spec is None or spec.tick_size <= Decimal("0"):
            return None
        if price is not None and price > Decimal("0") and (price % spec.tick_size) != Decimal("0"):
            return (
                "e-request-0001",
                f"Order limitPrice {price} is not aligned to TickSize {spec.tick_size}",
            )
        if (
            stop_price is not None
            and stop_price > Decimal("0")
            and (stop_price % spec.tick_size) != Decimal("0")
        ):
            return (
                "e-request-0001",
                f"Order stopPrice {stop_price} is not aligned to TickSize {spec.tick_size}",
            )
        return None

    def _send_place_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: OrderRequest,
    ) -> WriteOutcome:
        ext = request.venue_extensions
        if request.post_only or request.order_type == OrderType.POST_ONLY:
            return self._reject(
                grant,
                native_id,
                "UNSUPPORTED_ORDER_TYPE",
                "[IIFL___STK] IIFL Blaze XTS does not support post_only orders",
            )

        prod = str(ext.get("product_type") or ext.get("productType") or "NRML").strip().upper()
        if prod not in VALID_IIFL_PRODUCT_TYPES:
            return self._reject(
                grant,
                native_id,
                "e-request-0001",
                f"Unsupported IIFL XTS productType {prod!r}",
            )

        try:
            validate_iifl_quantity_unit(self.route, request)
            canon_sym = self._codec.to_canonical_symbol(request.symbol)
        except (UnsupportedQuantityConversionError, ContractError) as exc:
            return self._reject(grant, native_id, "e-instrument-0001", exc)

        spec = self._spec_resolver(canon_sym) if self._spec_resolver is not None else None
        try:
            wire_qty_int, wire_qty_dec = resolve_iifl_order_qty(request, spec)
            coid = request.client_order_id or native_id.client_order_id
            raw_uniq = (
                ext.get("order_unique_identifier")
                if ext.get("order_unique_identifier") is not None
                else ext.get("orderUniqueIdentifier")
            )
            explicit_uniq = str(raw_uniq).strip() if raw_uniq is not None else None
            uniq_str = derive_xts_order_unique_id(coid, explicit_unique_id=explicit_uniq)
        except ContractError as exc:
            return self._reject(grant, native_id, "e-request-0001", exc)

        stop_px = request.stop_price
        if stop_px is None and ext.get("stop_price") is not None:
            stop_px = to_decimal(ext.get("stop_price"), "0")

        px_err = self._validate_price_against_spec(request.price, stop_px, spec)
        if px_err is not None:
            return self._reject(grant, native_id, px_err[0], px_err[1])

        if request.order_type == OrderType.STOP_MARKET:
            xts_otype = "STOPMARKET"
            if stop_px is None or stop_px <= Decimal("0"):
                return self._reject(
                    grant, native_id, "e-request-0001", "STOP_MARKET requires stop_price > 0"
                )
            lim_px = Decimal("0")
        elif request.order_type == OrderType.STOP_LIMIT:
            xts_otype = "STOPLIMIT"
            if (
                stop_px is None
                or stop_px <= Decimal("0")
                or request.price is None
                or request.price <= Decimal("0")
            ):
                return self._reject(
                    grant,
                    native_id,
                    "e-request-0001",
                    "STOP_LIMIT requires both price > 0 and stop_price > 0",
                )
            lim_px = request.price
        elif request.order_type == OrderType.MARKET:
            xts_otype = "MARKET"
            lim_px = Decimal("0")
            stop_px = Decimal("0")
        else:
            xts_otype = "LIMIT"
            if request.price is None or request.price <= Decimal("0"):
                return self._reject(
                    grant,
                    native_id,
                    "e-request-0001",
                    "LIMIT order requires price > 0",
                )
            lim_px = request.price
            stop_px = Decimal("0")

        tif = "IOC" if request.time_in_force == TimeInForce.IOC else "DAY"
        raw_disc = ext.get("disclosed_qty", ext.get("disclosedQuantity", 0))
        explicit_inst_id = ext.get("exchange_instrument_id", ext.get("exchangeInstrumentID"))
        try:
            if isinstance(raw_disc, bool):
                raise ValueError("disclosed_qty must not be a boolean")
            disc_int = int(raw_disc)
            if isinstance(explicit_inst_id, bool):
                raise ValueError("exchange_instrument_id must not be a boolean")
            inst_int = int(explicit_inst_id) if explicit_inst_id is not None else None
        except (TypeError, ValueError) as ext_exc:
            return self._reject(grant, native_id, "e-request-0001", ext_exc)

        dealer_cid = self._resolve_dealer_client_id(native_id, ext)

        with self._feed.track_wire_entry() as wire_state:
            try:
                resp = self._feed.place_order(
                    symbol=canon_sym,
                    side=request.side.value,
                    qty=wire_qty_int,
                    order_type=xts_otype,
                    product_type=prod,
                    limit_price=lim_px,
                    stop_price=stop_px if stop_px is not None else Decimal("0"),
                    time_in_force=tif,
                    disclosed_qty=disc_int,
                    order_unique_identifier=uniq_str,
                    api_order_source=(
                        str(ext["api_order_source"])
                        if ext.get("api_order_source") is not None
                        else None
                    ),
                    exchange_instrument_id=inst_int,
                    client_id=dealer_cid,
                    client_order_id=coid,
                )
            except (WriteAdmissionDeniedError, CapabilityNotSupportedError):
                raise
            except AmbiguousWriteError as amb_exc:
                return self._classify_exception(amb_exc, grant=grant, native_id=native_id)
            except (TypeError, ValueError, ContractError) as val_exc:
                if wire_state.entered:
                    return self._classify_exception(val_exc, grant=grant, native_id=native_id)
                return self._reject(grant, native_id, "e-request-0001", val_exc)
            except Exception as exc:
                return self._classify_exception(exc, grant=grant, native_id=native_id)

        payload, err_out = self._classify_payload(resp, grant=grant, native_id=native_id)
        if err_out is not None or payload is None:
            return (
                err_out
                if err_out is not None
                else self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", "Empty payload")
            )

        row = extract_iifl_order_row(payload)
        oid = _clean_id(row.get("AppOrderID")) or _clean_id(row.get("appOrderID"))
        if oid is None:
            return self._unknown(
                grant,
                native_id,
                "MISSING_APP_ORDER_ID",
                "IIFL XTS POST /interactive/orders response omitted AppOrderID",
            )

        # CRITICAL: XTS placement ACK means submitted to OMS, NEVER fake FILLED!
        snap = project_iifl_order_snapshot(
            payload,
            route=self.route,
            account_id=native_id.account_id,
            codec=self._codec,
            symbol_fallback=canon_sym,
            fallback_order_id=oid,
            client_order_id=coid,
            strategy_id=request.strategy_id,
            fallback_side=request.side,
            fallback_order_type=request.order_type,
            fallback_qty=wire_qty_dec if request.quantity_unit != "lots" else request.quantity,
            fallback_quantity_unit=request.quantity_unit,
            fallback_price=request.price,
            fallback_filled_qty=Decimal("0"),
            position_effect=request.position_effect,
            force_status=OrderLifecycleStatus.SUBMITTED,
            is_place_ack=True,
        )
        self._record_tracked_order(
            oid_str=oid,
            coid_str=coid,
            uniq_str=uniq_str,
            snap=snap,
            strategy_id=request.strategy_id,
        )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            order=snap,
        )

    def _send_amend_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: AmendOrderRequest,
    ) -> WriteOutcome:
        target_oid = _clean_id(request.order_id) or (
            self.lookup_venue_order_id(request.client_order_id, account_id=native_id.account_id)
            if request.client_order_id
            else None
        )
        if target_oid is None:
            return self._reject(
                grant,
                native_id,
                "e-order-0002",
                "IIFL XTS PUT /interactive/orders requires order_id (or tracked client_order_id)",
            )

        try:
            canon_sym = self._codec.to_canonical_symbol(request.symbol)
        except ContractError as exc:
            return self._reject(grant, native_id, "e-instrument-0001", exc)

        prior = self.lookup_tracked_order(
            order_id=target_oid,
            client_order_id=request.client_order_id,
            account_id=native_id.account_id,
        )
        if prior is not None and prior.status in _TERMINAL_STATUSES:
            return self._reject(
                grant,
                native_id,
                "e-order-0001",
                f"Order {target_oid} is already in terminal status {prior.status.value}",
            )
        if (
            request.quantity_unit is not None
            and request.quantity_unit not in ALLOWED_IIFL_QUANTITY_UNITS
        ):
            return self._reject(
                grant,
                native_id,
                "e-request-0001",
                f"Unsupported quantity_unit {request.quantity_unit!r}",
            )
        ext = request.venue_extensions
        dealer_cid = self._resolve_dealer_client_id(native_id, ext)

        remote_row: Mapping[str, Any] = {}
        if prior is None:
            try:
                detail_resp = self._feed.get_order_book(
                    app_order_id=target_oid,
                    client_id=dealer_cid,
                )
                detail_raw = detail_resp.get_input_data()
                if is_iifl_payload_success(detail_raw, operation_kind="read"):
                    remote_row = extract_iifl_order_row(detail_raw, target_order_id=target_oid)
            except Exception:
                remote_row = {}
            if remote_row and remote_row.get("OrderStatus") is not None:
                rem_status = map_iifl_lifecycle_status(
                    remote_row.get("OrderStatus"),
                    filled_qty=to_decimal(remote_row.get("CumulativeQuantity"), "0"),
                    orig_qty=to_decimal(remote_row.get("OrderQuantity"), "0"),
                )
                if rem_status in _TERMINAL_STATUSES:
                    return self._reject(
                        grant,
                        native_id,
                        "e-order-0001",
                        f"Order {target_oid} is already in terminal status {rem_status.value}",
                    )

        eff_otype = _map_iifl_order_type(
            ext.get("new_order_type") or remote_row.get("OrderType"),
            prior.order_type if prior is not None else OrderType.LIMIT,
        )
        xts_type_map = {
            OrderType.LIMIT: "LIMIT",
            OrderType.MARKET: "MARKET",
            OrderType.STOP_MARKET: "STOPMARKET",
            OrderType.STOP_LIMIT: "STOPLIMIT",
        }
        xts_otype = xts_type_map.get(eff_otype, "LIMIT")

        prod = (
            str(
                ext.get("product_type")
                or (prior.venue_extensions.get("product_type") if prior else None)
                or remote_row.get("ProductType")
                or "NRML"
            )
            .strip()
            .upper()
        )
        tif = (
            str(
                ext.get("time_in_force")
                or (prior.venue_extensions.get("time_in_force") if prior else None)
                or remote_row.get("TimeInForce")
                or "DAY"
            )
            .strip()
            .upper()
        )

        eff_price = (
            request.new_price
            if request.new_price is not None
            else (
                prior.price
                if prior is not None and prior.price is not None
                else to_decimal(remote_row.get("OrderPrice"), "0")
            )
        )
        spec = self._spec_resolver(canon_sym) if self._spec_resolver is not None else None
        lot_size = (
            spec.lot_size if spec is not None and spec.lot_size > Decimal("0") else Decimal("1")
        )
        if request.new_quantity is not None:
            eff_qty = request.new_quantity
            q_unit: QuantityUnit = (
                request.quantity_unit
                if request.quantity_unit is not None
                else (prior.quantity_unit if prior is not None else "shares")
            )
            wire_qty_dec = (eff_qty * lot_size) if q_unit == "lots" else eff_qty
        elif prior is not None:
            eff_qty = prior.quantity
            q_unit = prior.quantity_unit
            wire_qty_dec = (eff_qty * lot_size) if q_unit == "lots" else eff_qty
        else:
            # Remote XTS OrderBook rows always report OrderQuantity in wire shares
            eff_qty = to_decimal(remote_row.get("OrderQuantity"), "0")
            q_unit = "shares"
            wire_qty_dec = eff_qty

        if eff_qty <= Decimal("0") or eff_qty != eff_qty.to_integral_value():
            return self._reject(
                grant,
                native_id,
                "e-request-0001",
                f"Amended quantity must be a positive integer, got {eff_qty}",
            )

        if prior is not None:
            filled_so_far = prior.filled_quantity
            filled_wire_shares = (
                (prior.filled_quantity * lot_size)
                if prior.quantity_unit == "lots"
                else prior.filled_quantity
            )
        else:
            filled_so_far = to_decimal(remote_row.get("CumulativeQuantity"), "0")
            filled_wire_shares = filled_so_far
        if (wire_qty_dec % lot_size) != Decimal("0"):
            return self._reject(
                grant,
                native_id,
                "e-request-0001",
                f"Amended quantity {wire_qty_dec} is not a multiple of LotSize {lot_size}",
            )
        if spec is not None and spec.max_qty is not None and wire_qty_dec > spec.max_qty:
            return self._reject(
                grant,
                native_id,
                "e-request-0001",
                f"Amended quantity {wire_qty_dec} exceeds FreezeQty {spec.max_qty}",
            )
        if wire_qty_dec < filled_wire_shares:
            return self._reject(
                grant,
                native_id,
                "e-request-0001",
                f"Amended quantity {wire_qty_dec} cannot be < filled_quantity {filled_wire_shares}",
            )

        new_stop_px = (
            to_decimal(ext.get("new_stop_price"), "0")
            if ext.get("new_stop_price") is not None
            else to_decimal(
                (prior.venue_extensions.get("stop_price") if prior else None)
                or remote_row.get("OrderStopPrice"),
                "0",
            )
        )
        if eff_otype in {OrderType.LIMIT, OrderType.STOP_LIMIT} and (
            eff_price is None or eff_price <= Decimal("0")
        ):
            return self._reject(
                grant,
                native_id,
                "e-request-0001",
                f"Amended {eff_otype.value} order requires positive limit price",
            )
        if eff_otype in {OrderType.STOP_MARKET, OrderType.STOP_LIMIT} and (
            new_stop_px <= Decimal("0")
        ):
            return self._reject(
                grant,
                native_id,
                "e-request-0001",
                f"Amended {eff_otype.value} order requires positive stop price",
            )
        px_err = self._validate_price_against_spec(eff_price, new_stop_px, spec)
        if px_err is not None:
            return self._reject(grant, native_id, px_err[0], px_err[1])

        raw_new_disc = ext.get("new_disclosed_qty", 0)
        try:
            if isinstance(raw_new_disc, bool):
                raise ValueError("new_disclosed_qty must not be a boolean")
            new_disc_int = int(raw_new_disc)
        except (TypeError, ValueError) as disc_exc:
            return self._reject(grant, native_id, "e-request-0001", disc_exc)

        coid_out = (
            request.client_order_id
            or (prior.client_order_id if prior is not None else None)
            or self.lookup_client_order_id(target_oid)
        )
        uniq_str = derive_xts_order_unique_id(coid_out or native_id.client_order_id)

        with self._feed.track_wire_entry() as wire_state:
            try:
                resp = self._feed.modify_order(
                    target_oid,
                    modified_product_type=prod,
                    modified_order_type=xts_otype,
                    modified_order_quantity=int(wire_qty_dec),
                    modified_limit_price=eff_price
                    if eff_otype in {OrderType.LIMIT, OrderType.STOP_LIMIT}
                    else Decimal("0"),
                    modified_stop_price=new_stop_px
                    if eff_otype in {OrderType.STOP_MARKET, OrderType.STOP_LIMIT}
                    else Decimal("0"),
                    modified_disclosed_quantity=new_disc_int,
                    modified_time_in_force=tif,
                    order_unique_identifier=uniq_str,
                    symbol=canon_sym,
                    client_id=dealer_cid,
                )
            except (WriteAdmissionDeniedError, CapabilityNotSupportedError):
                raise
            except AmbiguousWriteError as amb_exc:
                return self._classify_exception(amb_exc, grant=grant, native_id=native_id)
            except (TypeError, ValueError, ContractError) as val_exc:
                if wire_state.entered:
                    return self._classify_exception(val_exc, grant=grant, native_id=native_id)
                return self._reject(grant, native_id, "e-request-0001", val_exc)
            except Exception as exc:
                return self._classify_exception(exc, grant=grant, native_id=native_id)

        payload, err_out = self._classify_payload(resp, grant=grant, native_id=native_id)
        if err_out is not None or payload is None:
            return (
                err_out
                if err_out is not None
                else self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", "Empty payload")
            )

        strat_out = (
            request.strategy_id
            or (prior.strategy_id if prior is not None else None)
            or self.lookup_strategy_id(target_oid)
        )
        snap = project_iifl_order_snapshot(
            payload,
            route=self.route,
            account_id=native_id.account_id,
            codec=self._codec,
            symbol_fallback=canon_sym,
            fallback_order_id=target_oid,
            client_order_id=coid_out,
            strategy_id=strat_out,
            fallback_side=prior.side if prior is not None else OrderSide.BUY,
            fallback_order_type=eff_otype,
            fallback_qty=eff_qty,
            fallback_quantity_unit=q_unit,
            fallback_price=eff_price,
            fallback_filled_qty=filled_so_far,
            fallback_avg_fill_price=prior.avg_fill_price if prior is not None else None,
            position_effect=prior.position_effect if prior is not None else PositionEffect.AUTO,
            force_status=prior.status if prior is not None else OrderLifecycleStatus.OPEN,
        )
        self._record_tracked_order(
            oid_str=target_oid,
            coid_str=coid_out or native_id.client_order_id,
            uniq_str=uniq_str,
            snap=snap,
            strategy_id=strat_out,
        )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            order=snap,
        )

    def _send_cancel_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: CancelOrderRequest,
    ) -> WriteOutcome:
        target_oid = _clean_id(request.order_id) or (
            self.lookup_venue_order_id(request.client_order_id, account_id=native_id.account_id)
            if request.client_order_id
            else None
        )
        if target_oid is None:
            return self._reject(
                grant,
                native_id,
                "e-order-0002",
                "IIFL XTS DELETE /interactive/orders requires order_id or tracked client_order_id",
            )

        prior = self.lookup_tracked_order(
            order_id=target_oid,
            client_order_id=request.client_order_id,
            account_id=native_id.account_id,
        )
        if prior is not None and prior.status in _TERMINAL_STATUSES:
            return self._reject(
                grant,
                native_id,
                "e-order-0001",
                f"Order {target_oid} is already in terminal status {prior.status.value}",
            )
        cancel_canon: str
        if request.symbol and request.symbol.strip():
            try:
                cancel_canon = self._codec.to_canonical_symbol(request.symbol)
            except ContractError as exc:
                return self._reject(grant, native_id, "e-instrument-0001", exc)
            if prior is not None and cancel_canon != prior.symbol:
                return self._reject(
                    grant,
                    native_id,
                    "ORDER_SYMBOL_MISMATCH",
                    f"Cancel symbol {cancel_canon!r} != tracked order symbol {prior.symbol!r}",
                )
        elif prior is not None:
            cancel_canon = prior.symbol
        else:
            return self._reject(
                grant,
                native_id,
                "e-instrument-0001",
                "CancelOrderRequest requires valid symbol when order is not tracked locally",
            )

        coid_out = (
            request.client_order_id
            or (prior.client_order_id if prior is not None else None)
            or self.lookup_client_order_id(target_oid)
        )
        uniq_opt = derive_xts_order_unique_id(coid_out) if coid_out else None
        raw_ext = getattr(request, "venue_extensions", None)
        dealer_cid = self._resolve_dealer_client_id(
            native_id,
            raw_ext if isinstance(raw_ext, Mapping) else {},
        )

        with self._feed.track_wire_entry() as wire_state:
            try:
                resp = self._feed.cancel_order(
                    cancel_canon,
                    target_oid,
                    order_unique_identifier=uniq_opt,
                    client_id=dealer_cid,
                )
            except (WriteAdmissionDeniedError, CapabilityNotSupportedError):
                raise
            except AmbiguousWriteError as amb_exc:
                return self._classify_exception(amb_exc, grant=grant, native_id=native_id)
            except (TypeError, ValueError, ContractError) as val_exc:
                if wire_state.entered:
                    return self._classify_exception(val_exc, grant=grant, native_id=native_id)
                return self._reject(grant, native_id, "e-order-0002", val_exc)
            except Exception as exc:
                return self._classify_exception(exc, grant=grant, native_id=native_id)

        payload, err_out = self._classify_payload(resp, grant=grant, native_id=native_id)
        if err_out is not None or payload is None:
            return (
                err_out
                if err_out is not None
                else self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", "Empty payload")
            )

        strat_out = (
            request.strategy_id
            or (prior.strategy_id if prior is not None else None)
            or self.lookup_strategy_id(target_oid)
        )
        sym_fb = cancel_canon
        snap = project_iifl_order_snapshot(
            payload,
            route=self.route,
            account_id=native_id.account_id,
            codec=self._codec,
            symbol_fallback=sym_fb,
            fallback_order_id=target_oid,
            client_order_id=coid_out,
            strategy_id=strat_out,
            fallback_side=prior.side if prior is not None else OrderSide.BUY,
            fallback_order_type=prior.order_type if prior is not None else OrderType.LIMIT,
            fallback_qty=prior.quantity if prior is not None else Decimal("0"),
            fallback_quantity_unit=prior.quantity_unit if prior is not None else "shares",
            fallback_price=prior.price if prior is not None else None,
            fallback_filled_qty=prior.filled_quantity if prior is not None else Decimal("0"),
            fallback_avg_fill_price=prior.avg_fill_price if prior is not None else None,
            position_effect=prior.position_effect if prior is not None else PositionEffect.AUTO,
            force_status=OrderLifecycleStatus.CANCELED,
        )
        self._record_tracked_order(
            oid_str=target_oid,
            coid_str=coid_out or native_id.client_order_id,
            uniq_str=uniq_opt or "",
            snap=snap,
            strategy_id=strat_out,
        )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            order=snap,
        )

    def _send_raw_write(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        raw_method: str,
        request: object,
    ) -> WriteOutcome:
        target_fn = getattr(self._feed, raw_method, None)
        if not callable(target_fn):
            raise CapabilityNotSupportedError(
                f"[{self.route}] Raw write method {raw_method!r} is not available"
            )
        call_args: tuple[Any, ...] = ()
        call_kwargs: dict[str, Any] = {}
        if isinstance(request, tuple) and len(request) == 3:
            _name, raw_args, raw_kwargs = request
            if not isinstance(raw_args, tuple | list) or not isinstance(raw_kwargs, Mapping):
                return self._reject(
                    grant, native_id, "INVALID_RAW_WRITE_REQUEST", "Malformed 3-tuple envelope"
                )
            call_args = tuple(raw_args)
            call_kwargs = {str(k): v for k, v in raw_kwargs.items()}
        elif isinstance(request, tuple) and len(request) == 2:
            raw_args, raw_kwargs = request
            if not isinstance(raw_args, tuple | list) or not isinstance(raw_kwargs, Mapping):
                return self._reject(
                    grant, native_id, "INVALID_RAW_WRITE_REQUEST", "Malformed 2-tuple envelope"
                )
            call_args = tuple(raw_args)
            call_kwargs = {str(k): v for k, v in raw_kwargs.items()}
        elif isinstance(request, Mapping):
            call_kwargs = {str(k): v for k, v in request.items()}
        elif request is not None:
            return self._reject(
                grant, native_id, "INVALID_RAW_WRITE_REQUEST", "Unsupported raw request type"
            )

        try:
            inspect.signature(target_fn).bind(*call_args, **call_kwargs)
        except TypeError as sig_exc:
            return self._reject(grant, native_id, "INVALID_RAW_WRITE_REQUEST", sig_exc)

        with self._feed.track_wire_entry() as wire_state:
            try:
                resp = target_fn(*call_args, **call_kwargs)
            except (WriteAdmissionDeniedError, CapabilityNotSupportedError):
                raise
            except AmbiguousWriteError as amb_exc:
                return self._classify_exception(amb_exc, grant=grant, native_id=native_id)
            except (json.JSONDecodeError, UnicodeError) as dec_exc:
                if wire_state.entered:
                    return self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", dec_exc)
                return self._reject(grant, native_id, "INVALID_RAW_WRITE_REQUEST", dec_exc)
            except (TypeError, ValueError, ContractError) as val_exc:
                if wire_state.entered:
                    return self._classify_exception(val_exc, grant=grant, native_id=native_id)
                return self._reject(grant, native_id, "INVALID_RAW_WRITE_REQUEST", val_exc)
            except Exception as exc:
                return self._classify_exception(exc, grant=grant, native_id=native_id)

        payload, err_out = self._classify_payload(resp, grant=grant, native_id=native_id)
        if err_out is not None or payload is None:
            return (
                err_out
                if err_out is not None
                else self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", "Empty payload")
            )

        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            order=None,
        )


def create_iifl_direct_write_provider(
    feed: IiflRequestDataStock | None = None,
    *,
    route: str = "IIFL___STK",
    spec_resolver: Callable[[str], InstrumentSpec | None] | None = None,
) -> IiflDirectWriteProvider:
    """Factory bound to `RouteDescriptor.direct_write_provider_ref`."""
    return IiflDirectWriteProvider(feed, route=route, spec_resolver=spec_resolver)
