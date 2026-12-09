"""Frozen-safe IIFL Blaze XTS Order container (`/interactive/orders` & Interactive Socket.IO).

Grounded verbatim in official IIFL Blaze XTS Interactive API documentation:
- `https://ttblaze.iifl.com/doc/interactive/`
- `https://symphonyfintech.com/xts-trading-front-end-api/`

Official XTS Order fields & lifecycle invariants:
- Placement/Modify ACK: `{"type": "success", "result": {"AppOrderID": 1200043151}}`
  -> Maps strictly to `OrderStatus.SUBMITTED` (`executed_qty = 0`), **never** fake `COMPLETED`!
- Cancel ACK: `DELETE /interactive/orders?appOrderID=...` returns `result: [{"AppOrderID": ...}]`
- OrderBook / Socket.IO `order` row fields:
  `AppOrderID`, `OrderUniqueIdentifier`, `OrderReferenceID`, `ExchangeOrderID`, `ExchangeSegment`,
  `ExchangeInstrumentID`, `TradingSymbol`, `OrderSide` (`BUY`/`SELL`), `OrderType`
  (`Limit`/`Market`/`StopLimit`/`StopMarket`), `ProductType` (`NRML`/`MIS`/`CNC`/`CO`/`BO`),
  `TimeInForce` (`DAY`/`IOC`), `OrderPrice`, `OrderStopPrice`, `OrderQuantity`,
  `CumulativeQuantity`, `LeavesQuantity`, `OrderAverageTradedPrice`, `OrderStatus`,
  `OrderGeneratedDateTime`, `LastUpdateDateTime`, `CancelRejectReason`.
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.orders.order import OrderData, OrderStatus

from bt_api_iifl.containers._helpers import (
    decode_iifl_json,
    opt_decimal_float,
    parse_epoch_seconds,
    resolve_row_canonical_symbol,
    snapshot_payload,
    unwrap_xts_result,
)
from bt_api_iifl.normalization import to_decimal

__all__ = [
    "IIFL_ORDER_TYPE_MAP",
    "IiflOrderData",
    "extract_iifl_order_row",
    "map_iifl_container_order_status",
]

IIFL_ORDER_TYPE_MAP: dict[str, str] = {
    "LIMIT": "LIMIT",
    "MARKET": "MARKET",
    "STOPLIMIT": "STOP_LIMIT",
    "STOP_LIMIT": "STOP_LIMIT",
    "SL": "STOP_LIMIT",
    "SL-L": "STOP_LIMIT",
    "STOPMARKET": "STOP_MARKET",
    "STOP_MARKET": "STOP_MARKET",
    "SL-M": "STOP_MARKET",
}


def map_iifl_container_order_status(
    raw_status: Any,
    *,
    filled_qty: Decimal = Decimal("0"),
    is_ack_without_status: bool = False,
) -> OrderStatus:
    """Map official XTS `OrderStatus` string into `OrderStatus`."""
    if raw_status is None or str(raw_status).strip() == "":
        return OrderStatus.SUBMITTED if is_ack_without_status else OrderStatus.UNKNOWN

    key = str(raw_status).strip().upper().replace(" ", "").replace("_", "")
    if key in {"CANCELLED", "CANCELED"}:
        return OrderStatus.CANCELED
    if key in {"FILLED", "COMPLETE", "COMPLETED", "TRADED"}:
        return OrderStatus.COMPLETED
    if key in {"PARTIALLYFILLED", "PARTIAL"}:
        return OrderStatus.PARTIAL
    if key in {"REJECTED", "CANCELREJECTED", "REPLACEREJECTED"}:
        return OrderStatus.REJECTED
    if key in {"EXPIRED"}:
        return OrderStatus.EXPIRED
    if key in {
        "PENDINGNEW",
        "SUBMITTED",
        "TRANSIT",
        "INITIATED",
        "PENDINGREPLACE",
        "PENDINGCANCEL",
    }:
        return OrderStatus.PARTIAL if filled_qty > Decimal("0") else OrderStatus.SUBMITTED
    if key in {"NEW", "OPEN", "REPLACED", "TRIGGERPENDING", "ACCEPTED"}:
        return OrderStatus.PARTIAL if filled_qty > Decimal("0") else OrderStatus.ACCEPTED
    return OrderStatus.UNKNOWN


def extract_iifl_order_row(
    raw: Any,
    *,
    target_order_id: str | None = None,
) -> Mapping[str, Any]:
    """Extract target order dict from XTS `result` (dict or list of order history/book rows)."""
    res = unwrap_xts_result(raw)
    rows: list[Mapping[str, Any]] = []
    if isinstance(res, list | tuple):
        rows = [r for r in res if isinstance(r, Mapping)]
    elif isinstance(res, Mapping):
        return res

    if not rows:
        return {}
    if target_order_id:
        want = str(target_order_id).strip()
        matched = [
            r for r in rows if str(r.get("AppOrderID") or r.get("appOrderID") or "").strip() == want
        ]
        if matched:
            # Order History returns chronological states; latest state is the last element
            return matched[-1]
        return {}
    return rows[-1]


class IiflOrderData(OrderData):
    """Frozen-safe IIFL Blaze XTS order container."""

    def __init__(
        self,
        order_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        target_order_id: str | None = None,
    ) -> None:
        isolated = snapshot_payload(order_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "IIFL"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._target_order_id = target_order_id
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.order_data = decode_iifl_json(self.order_info, container_name=type(self).__name__)
            self.has_been_json_encoded = True

        top_ok = isinstance(self.order_data, Mapping) and str(
            self.order_data.get("type") or ""
        ).strip().lower() in {"success", "sucess"}
        row = extract_iifl_order_row(self.order_data, target_order_id=self._target_order_id)

        resolved_sym = resolve_row_canonical_symbol(row, fallback_symbol=self.symbol_name)
        self.order_symbol_name = resolved_sym or self.symbol_name
        self.order_exchange_id = (
            resolved_sym.split(":", 1)[0]
            if ":" in resolved_sym
            else str(row.get("ExchangeSegment") or "") or None
        )
        oid_raw = (
            row.get("AppOrderID") if row.get("AppOrderID") is not None else row.get("appOrderID")
        )
        self.order_id = (
            str(oid_raw).strip() if oid_raw is not None and str(oid_raw).strip() else None
        )

        uniq_raw = (
            row.get("OrderUniqueIdentifier")
            or row.get("orderUniqueIdentifier")
            or row.get("OrderReferenceID")
        )
        self.client_order_id = str(uniq_raw).strip() if uniq_raw and str(uniq_raw).strip() else None

        side_raw = str(row.get("OrderSide") or row.get("orderSide") or "").strip().upper()
        self.order_side = side_raw if side_raw in {"BUY", "SELL"} else None

        type_raw = str(row.get("OrderType") or row.get("orderType") or "").strip().upper()
        self.order_type = IIFL_ORDER_TYPE_MAP.get(type_raw, type_raw or None)
        self.origin_order_type = (
            str(row.get("ProductType") or row.get("productType") or "").strip().upper() or None
        )
        self.order_time_in_force = (
            str(row.get("TimeInForce") or row.get("timeInForce") or "").strip().upper() or None
        )

        qty_raw = (
            row.get("OrderQuantity")
            if row.get("OrderQuantity") is not None
            else row.get("orderQuantity")
        )
        qty_dec = to_decimal(qty_raw, "0") if qty_raw is not None else None
        cum_raw = row.get("CumulativeQuantity")
        leaves_raw = row.get("LeavesQuantity")
        if cum_raw is not None and str(cum_raw).strip() != "":
            filled_dec = to_decimal(cum_raw, "0")
        elif qty_dec is not None and leaves_raw is not None and str(leaves_raw).strip() != "":
            filled_dec = max(Decimal("0"), qty_dec - to_decimal(leaves_raw, "0"))
        else:
            filled_dec = Decimal("0")

        self.order_size = float(qty_dec) if qty_dec is not None else None
        self.executed_qty = float(filled_dec) if qty_dec is not None else 0.0

        self.order_price = opt_decimal_float(
            row.get("OrderPrice") if row.get("OrderPrice") is not None else row.get("limitPrice")
        )
        self.order_avg_price = opt_decimal_float(row.get("OrderAverageTradedPrice"))
        self.stop_loss_trigger_price = opt_decimal_float(
            row.get("OrderStopPrice")
            if row.get("OrderStopPrice") is not None
            else row.get("stopPrice")
        )

        raw_status = row.get("OrderStatus")
        self.order_status = map_iifl_container_order_status(
            raw_status,
            filled_qty=filled_dec,
            is_ack_without_status=bool(self.order_id and (top_ok or "AppOrderID" in row)),
        )
        self.server_time = parse_epoch_seconds(
            row.get("LastUpdateDateTime")
            or row.get("ExchangeTransactTime")
            or row.get("OrderGeneratedDateTime")
        )
        self.has_been_init_data = True
        return self
