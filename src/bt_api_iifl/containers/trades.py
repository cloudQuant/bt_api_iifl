"""Frozen-safe IIFL Blaze XTS Trade container (`/interactive/orders/trades` & Socket.IO)."""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Any

from bt_api_base.containers.trades.trade import TradeData

from bt_api_iifl.containers._helpers import (
    decode_iifl_json,
    opt_decimal_float,
    parse_epoch_seconds,
    resolve_row_canonical_symbol,
    snapshot_payload,
    unwrap_xts_result,
)

__all__ = [
    "IiflTradeData",
    "extract_iifl_trade_row",
]


def extract_iifl_trade_row(
    raw: Any,
    *,
    target_trade_id: str | None = None,
) -> Mapping[str, Any]:
    res = unwrap_xts_result(raw)
    rows: list[Mapping[str, Any]] = []
    if isinstance(res, list | tuple):
        rows = [r for r in res if isinstance(r, Mapping)]
    elif isinstance(res, Mapping):
        return res

    if not rows:
        return {}
    if target_trade_id:
        want = str(target_trade_id).strip()
        for row in rows:
            t_id = str(row.get("ExecutionID") or row.get("TradeID") or "").strip()
            if t_id == want:
                return row
        return {}
    return rows[0]


class IiflTradeData(TradeData):
    """Frozen-safe IIFL Blaze XTS trade execution container."""

    def __init__(
        self,
        trade_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        target_trade_id: str | None = None,
    ) -> None:
        isolated = snapshot_payload(trade_info)
        super().__init__(
            isolated,
            has_been_json_encoded=has_been_json_encoded,
            symbol_name=symbol_name,
            asset_type=asset_type,
        )
        self.exchange_name = "IIFL"
        self.local_update_time = time.time()
        self._target_trade_id = target_trade_id
        self.has_been_init_data = False

    def init_data(self) -> IiflTradeData:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.trade_data = decode_iifl_json(self.trade_info, container_name=type(self).__name__)
            self.has_been_json_encoded = True

        row = extract_iifl_trade_row(self.trade_data, target_trade_id=self._target_trade_id)
        resolved = resolve_row_canonical_symbol(row, fallback_symbol=self.symbol_name or "")
        self.trade_symbol_name = resolved or str(self.symbol_name or "")
        self.trade_id = str(row.get("ExecutionID") or row.get("TradeID") or "").strip() or None
        oid_raw = (
            row.get("AppOrderID") if row.get("AppOrderID") is not None else row.get("appOrderID")
        )
        self.order_id = (
            str(oid_raw).strip() if oid_raw is not None and str(oid_raw).strip() else None
        )

        uniq = row.get("OrderUniqueIdentifier") or row.get("OrderReferenceID")
        self.client_order_id = str(uniq).strip() if uniq and str(uniq).strip() else None

        side_raw = str(row.get("OrderSide") or "").strip().upper()
        self.trade_side = side_raw if side_raw in {"BUY", "SELL"} else None
        self.trade_type = str(row.get("ProductType") or "").strip().upper() or None
        self.trade_price = opt_decimal_float(row.get("LastTradedPrice"))
        self.trade_volume = opt_decimal_float(row.get("LastTradedQuantity"))
        self.trade_time = parse_epoch_seconds(
            row.get("LastExecutionTransactTime") or row.get("ExchangeTransactTime")
        )
        self.server_time = self.trade_time
        self.trade_fee = 0.0
        self.trade_fee_symbol = "INR"
        self.has_been_init_data = True
        return self
