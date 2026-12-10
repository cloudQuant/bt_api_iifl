"""Frozen-safe IIFL Blaze XTS Position (`/positions`) & Holding (`/holdings`) container."""

from __future__ import annotations

import time
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.positions.position import PositionData

from bt_api_iifl.containers._helpers import (
    decode_iifl_json,
    first_positive_decimal,
    first_present,
    opt_decimal_float,
    resolve_row_canonical_symbol,
    snapshot_payload,
    unwrap_xts_result,
)
from bt_api_iifl.normalization import to_decimal

__all__ = [
    "IiflPositionData",
    "extract_iifl_position_rows",
]


def extract_iifl_position_rows(raw: Any) -> list[Mapping[str, Any]]:
    """Extract list of position or holding dicts from XTS `result`."""
    res = unwrap_xts_result(raw)
    if isinstance(res, list | tuple):
        return [r for r in res if isinstance(r, Mapping)]
    if isinstance(res, Mapping):
        if isinstance(res.get("positionList"), list | tuple):
            return [r for r in res["positionList"] if isinstance(r, Mapping)]
        if isinstance(res.get("RMSHoldings"), Mapping):
            h_inner = res["RMSHoldings"].get("Holdings")
            if isinstance(h_inner, Mapping):
                return [v for v in h_inner.values() if isinstance(v, Mapping)]
            if isinstance(h_inner, list | tuple):
                return [r for r in h_inner if isinstance(r, Mapping)]
        if isinstance(res.get("Holdings"), list | tuple):
            return [r for r in res["Holdings"] if isinstance(r, Mapping)]
        if isinstance(res.get("Holdings"), Mapping):
            return [v for v in res["Holdings"].values() if isinstance(v, Mapping)]
        return [res]
    return []


def _select_position_row(raw: Any, *, target_symbol: str | None = None) -> Mapping[str, Any]:
    rows = extract_iifl_position_rows(raw)
    if not rows:
        return {}
    if target_symbol:
        want = target_symbol.strip().upper()
        for row in rows:
            resolved = resolve_row_canonical_symbol(row)
            if resolved.upper() == want:
                return row
    return rows[0]


class IiflPositionData(PositionData):
    """Frozen-safe IIFL Blaze XTS net/day position & demat holding container."""

    def __init__(
        self,
        position_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
    ) -> None:
        isolated = snapshot_payload(position_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "IIFL"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.position_data = decode_iifl_json(
                self.position_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        row = _select_position_row(self.position_data, target_symbol=self.symbol_name)
        resolved = resolve_row_canonical_symbol(row, fallback_symbol=self.symbol_name)
        self.position_symbol_name = resolved or self.symbol_name

        # Case 1: Demat Holding (`GET /interactive/portfolio/holdings`)
        if "HoldingQuantity" in row or "ISIN" in row:
            qty_dec = to_decimal(row.get("HoldingQuantity"), "0")
            self.position_volume = float(abs(qty_dec))
            self.position_side = "LONG" if qty_dec > Decimal("0") else "NET"
            self.avg_price = opt_decimal_float(first_present(row, "BuyAvgPrice", "buyAvgPrice"))
            self.mark_price = opt_decimal_float(
                first_present(row, "LastTradedPrice", "LTP", "ltp")
            )
            self.position_unrealized_pnl = opt_decimal_float(
                first_present(row, "UnrealizedMTM", "MTM")
            )
            self.margin_type = "CNC"
            self.position_id = str(row.get("ISIN") or f"{self.position_symbol_name}:HLD")
            self.has_been_init_data = True
            return self

        # Case 2: DayWise / NetWise Position (`GET /interactive/portfolio/positions`)
        qty_raw = first_present(row, "Quantity", "quantity")
        if qty_raw is not None:
            net_qty = to_decimal(qty_raw, "0")
        else:
            net_qty = to_decimal(row.get("OpenBuyQuantity"), "0") - to_decimal(
                row.get("OpenSellQuantity"), "0"
            )

        if net_qty > Decimal("0"):
            self.position_side = "LONG"
            avg_dec = first_positive_decimal(
                row,
                "BuyAveragePrice",
                "NetAveragePrice",
                "BEP",
                "AveragePrice",
            )
            self.avg_price = (
                float(avg_dec)
                if avg_dec > Decimal("0")
                else opt_decimal_float(
                    first_present(row, "BuyAveragePrice", "NetAveragePrice", "BEP", "AveragePrice")
                )
            )
        elif net_qty < Decimal("0"):
            self.position_side = "SHORT"
            avg_dec = first_positive_decimal(
                row,
                "SellAveragePrice",
                "NetAveragePrice",
                "BEP",
                "AveragePrice",
            )
            self.avg_price = (
                float(avg_dec)
                if avg_dec > Decimal("0")
                else opt_decimal_float(
                    first_present(row, "SellAveragePrice", "NetAveragePrice", "BEP", "AveragePrice")
                )
            )
        else:
            self.position_side = "NET"
            self.avg_price = 0.0

        self.position_volume = float(abs(net_qty))
        self.mark_price = opt_decimal_float(first_present(row, "LastTradedPrice", "LTP"))
        self.margin_type = (
            str(first_present(row, "ProductType", "productType") or "").strip().upper() or None
        )
        self.position_unrealized_pnl = opt_decimal_float(
            first_present(row, "UnrealizedMTM", "MTM")
        )
        self.position_realized_pnl = opt_decimal_float(first_present(row, "RealizedMTM"))
        self.position_id = f"{self.position_symbol_name}-{self.margin_type or 'NRML'}"
        self.has_been_init_data = True
        return self
