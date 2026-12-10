"""Frozen-safe IIFL Blaze XTS 5-level Market Depth container (`xtsMessageCode=1502`)."""

from __future__ import annotations

import time
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.orderbooks.orderbook import OrderBookData

from bt_api_iifl.containers._helpers import (
    decode_iifl_json,
    extract_xts_quote_object,
    first_present,
    parse_epoch_seconds,
    resolve_row_canonical_symbol,
    snapshot_payload,
)
from bt_api_iifl.normalization import to_decimal

__all__ = [
    "IiflOrderBookData",
    "parse_xts_depth_side",
]


def parse_xts_depth_side(
    quote_obj: Mapping[str, Any],
    *,
    side: str,
) -> tuple[tuple[Decimal, Decimal, int], ...]:
    """Parse XTS `1502` `Bids[]` / `Asks[]` (`Price`, `Size`, `TotalOrders`)."""
    is_bid = side.lower().startswith("bid")
    key = "Bids" if is_bid else "Asks"
    alt_key = "bids" if is_bid else "asks"
    raw_levels = quote_obj.get(key)
    if not isinstance(raw_levels, list | tuple):
        raw_levels = quote_obj.get(alt_key)

    aggregated: dict[Decimal, tuple[Decimal, int]] = {}
    if isinstance(raw_levels, list | tuple):
        for item in raw_levels:
            if isinstance(item, Mapping):
                px = to_decimal(first_present(item, "Price", "price"), "0")
                qty = to_decimal(first_present(item, "Size", "size", "qty"), "0")
                ords = int(to_decimal(first_present(item, "TotalOrders", "orders"), "0"))
            elif isinstance(item, list | tuple) and len(item) >= 2:
                px = to_decimal(item[0], "0")
                qty = to_decimal(item[1], "0")
                ords = int(to_decimal(item[2], "0")) if len(item) >= 3 else 0
            else:
                continue
            if px <= Decimal("0") or qty <= Decimal("0"):
                continue
            prev_q, prev_o = aggregated.get(px, (Decimal("0"), 0))
            aggregated[px] = (prev_q + qty, prev_o + max(0, ords))

    if not aggregated:
        tl = quote_obj.get("Touchline")
        if isinstance(tl, Mapping):
            info = tl.get("BidInfo" if is_bid else "AskInfo")
            if isinstance(info, Mapping):
                px = to_decimal(info.get("Price"), "0")
                qty = to_decimal(info.get("Size"), "0")
                ords = int(to_decimal(info.get("TotalOrders"), "0"))
                if px > Decimal("0") and qty > Decimal("0"):
                    aggregated[px] = (qty, max(0, ords))

    sorted_prices = sorted(aggregated.keys(), reverse=is_bid)
    return tuple((px, aggregated[px][0], aggregated[px][1]) for px in sorted_prices)


class IiflOrderBookData(OrderBookData):
    """Frozen-safe IIFL Blaze XTS 5-level Market Depth container."""

    def __init__(
        self,
        order_book_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
    ) -> None:
        isolated = snapshot_payload(order_book_info)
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
            self.order_book_data = decode_iifl_json(
                self.order_book_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        q_obj = extract_xts_quote_object(self.order_book_data, target_symbol=self.symbol_name)
        resolved = resolve_row_canonical_symbol(q_obj, fallback_symbol=self.symbol_name)
        self.order_book_symbol_name = resolved or self.symbol_name
        raw_tl = q_obj.get("Touchline")
        tl: Mapping[str, Any] = raw_tl if isinstance(raw_tl, Mapping) else {}
        self.server_time = parse_epoch_seconds(
            tl.get("LastUpdateTime") or q_obj.get("ExchangeTimeStamp")
        )

        bids = parse_xts_depth_side(q_obj, side="bids")
        asks = parse_xts_depth_side(q_obj, side="asks")

        self.bid_price_list = [float(px) for px, _q, _o in bids]
        self.bid_volume_list = [float(q) for _px, q, _o in bids]
        self.bid_trade_nums = [o for _px, _q, o in bids]
        self.ask_price_list = [float(px) for px, _q, _o in asks]
        self.ask_volume_list = [float(q) for _px, q, _o in asks]
        self.ask_trade_nums = [o for _px, _q, o in asks]
        self.has_been_init_data = True
        return self

    def extract_decimal_levels(
        self,
    ) -> tuple[tuple[tuple[Decimal, Decimal], ...], tuple[tuple[Decimal, Decimal], ...]]:
        """Return exact `(bids, asks)` tuples in INR `Decimal` without float loss."""
        if not self.has_been_init_data:
            self.init_data()
        q_obj = extract_xts_quote_object(self.order_book_data, target_symbol=self.symbol_name)
        bids = parse_xts_depth_side(q_obj, side="bids")
        asks = parse_xts_depth_side(q_obj, side="asks")
        return (
            tuple((px, qty) for px, qty, _ in bids),
            tuple((px, qty) for px, qty, _ in asks),
        )
