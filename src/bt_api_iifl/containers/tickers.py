"""Frozen-safe IIFL Blaze XTS Ticker container (`/instruments/quotes` & `1501`/`1512`).

Handles XTS wire specifics:
- `result.listQuotes[]` elements are JSON-encoded strings (or dicts) per instrument.
- Official XTS `Touchline` spells last-traded quantity `"LastTradedQunatity"` (missing `'a'`!).
  Both `"LastTradedQunatity"` and `"LastTradedQuantity"` are supported cleanly.
"""

from __future__ import annotations

import json
import time
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.tickers.ticker import TickerData

from bt_api_iifl.containers._helpers import (
    decode_iifl_json,
    extract_xts_quote_object,
    first_present,
    opt_decimal_float,
    parse_epoch_seconds,
    resolve_row_canonical_symbol,
    snapshot_payload,
)
from bt_api_iifl.normalization import to_decimal

__all__ = [
    "IiflTickerData",
]


def _extract_touchline_fields(quote_obj: Mapping[str, Any]) -> dict[str, Any]:
    tl = quote_obj.get("Touchline")
    tl_map: Mapping[str, Any] = tl if isinstance(tl, Mapping) else quote_obj
    raw_bid = tl_map.get("BidInfo")
    bid_info: Mapping[str, Any] = raw_bid if isinstance(raw_bid, Mapping) else {}
    raw_ask = tl_map.get("AskInfo")
    ask_info: Mapping[str, Any] = raw_ask if isinstance(raw_ask, Mapping) else {}

    bids = quote_obj.get("Bids")
    if not bid_info and isinstance(bids, list | tuple) and bids and isinstance(bids[0], Mapping):
        bid_info = bids[0]
    asks = quote_obj.get("Asks")
    if not ask_info and isinstance(asks, list | tuple) and asks and isinstance(asks[0], Mapping):
        ask_info = asks[0]

    ltq = first_present(tl_map, "LastTradedQuantity", "LastTradedQunatity")
    last_px = first_present(tl_map, "LastTradedPrice", "lastTradedPrice")
    if last_px is None:
        last_px = first_present(quote_obj, "LastTradedPrice", "lastTradedPrice")
    return {
        "last_price": last_px,
        "last_volume": ltq,
        "bid_price": first_present(bid_info, "Price", "price"),
        "bid_size": first_present(bid_info, "Size", "size"),
        "ask_price": first_present(ask_info, "Price", "price"),
        "ask_size": first_present(ask_info, "Size", "size"),
        "open": first_present(tl_map, "Open", "open"),
        "high": first_present(tl_map, "High", "high"),
        "low": first_present(tl_map, "Low", "low"),
        "close": first_present(tl_map, "Close", "close"),
        "volume": first_present(tl_map, "TotalTradedQuantity", "totalTradedQuantity"),
        "timestamp": (
            first_present(tl_map, "LastUpdateTime", "LastTradedTime")
            or first_present(quote_obj, "ExchangeTimeStamp")
        ),
    }


class IiflTickerData(TickerData):
    """Frozen-safe IIFL Blaze XTS Touchline / LTP quote container."""

    def __init__(
        self,
        ticker_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
    ) -> None:
        isolated = snapshot_payload(ticker_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name: str = "IIFL"
        self.local_update_time: float = time.time()
        self.symbol_name: str = symbol_name
        self.asset_type: str = asset_type
        self.ticker_data: Any = isolated if has_been_json_encoded else None
        self.ticker_symbol_name: str | None = None
        self.server_time: float | None = None
        self.bid_price: float | None = None
        self.ask_price: float | None = None
        self.bid_volume: float | None = None
        self.ask_volume: float | None = None
        self.last_price: float | None = None
        self.last_volume: float | None = None
        self.open_24h: float | None = None
        self.high_24h: float | None = None
        self.low_24h: float | None = None
        self.prev_close: float | None = None
        self.vol_24h: float | None = None
        self.all_data: dict[str, Any] | None = None
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.ticker_data = decode_iifl_json(
                self.ticker_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        q_obj = extract_xts_quote_object(self.ticker_data, target_symbol=self.symbol_name)
        resolved = resolve_row_canonical_symbol(q_obj, fallback_symbol=self.symbol_name)
        self.ticker_symbol_name = resolved or self.symbol_name

        fields = _extract_touchline_fields(q_obj)
        self.server_time = parse_epoch_seconds(fields["timestamp"])
        self.last_price = opt_decimal_float(fields["last_price"])
        self.last_volume = opt_decimal_float(fields["last_volume"])
        self.bid_price = opt_decimal_float(fields["bid_price"])
        self.bid_volume = opt_decimal_float(fields["bid_size"])
        self.ask_price = opt_decimal_float(fields["ask_price"])
        self.ask_volume = opt_decimal_float(fields["ask_size"])
        self.open_24h = opt_decimal_float(fields["open"])
        self.high_24h = opt_decimal_float(fields["high"])
        self.low_24h = opt_decimal_float(fields["low"])
        self.prev_close = opt_decimal_float(fields["close"])
        self.vol_24h = opt_decimal_float(fields["volume"])

        self.all_data = {
            "exchange_name": self.exchange_name,
            "symbol_name": self.symbol_name,
            "ticker_symbol_name": self.ticker_symbol_name,
            "asset_type": self.asset_type,
            "server_time": self.server_time,
            "local_update_time": self.local_update_time,
            "last_price": self.last_price,
            "bid_price": self.bid_price,
            "ask_price": self.ask_price,
            "bid_volume": self.bid_volume,
            "ask_volume": self.ask_volume,
            "open_24h": self.open_24h,
            "high_24h": self.high_24h,
            "low_24h": self.low_24h,
            "prev_close": self.prev_close,
            "vol_24h": self.vol_24h,
            "last_volume": self.last_volume,
        }
        self.has_been_init_data = True
        return self

    def get_all_data(self) -> dict[str, Any]:
        if not self.has_been_init_data:
            self.init_data()
        return dict(self.all_data or {})

    def get_exchange_name(self) -> str:
        return str(self.exchange_name)

    def get_local_update_time(self) -> float:
        return float(self.local_update_time)

    def get_symbol_name(self) -> str:
        return str(self.symbol_name)

    def get_ticker_symbol_name(self) -> str | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.ticker_symbol_name

    def get_asset_type(self) -> str:
        return str(self.asset_type)

    def get_server_time(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.server_time

    def get_bid_price(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.bid_price

    def get_ask_price(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.ask_price

    def get_bid_volume(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.bid_volume

    def get_ask_volume(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.ask_volume

    def get_last_price(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.last_price

    def get_last_volume(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.last_volume

    def get_open_24h(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.open_24h

    def get_high_24h(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.high_24h

    def get_low_24h(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.low_24h

    def get_vol_24h(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.vol_24h

    def extract_decimals_inr(self) -> dict[str, Decimal | None]:
        """Extract exact `Decimal` INR quote figures directly from XTS Touchline payload."""
        if not self.has_been_init_data:
            self.init_data()
        q_obj = extract_xts_quote_object(self.ticker_data, target_symbol=self.symbol_name)
        fields = _extract_touchline_fields(q_obj)

        def _pos_dec(val: Any) -> Decimal | None:
            if val is None or isinstance(val, bool) or str(val).strip() == "":
                return None
            dec = to_decimal(val, default=None)
            return dec if dec > Decimal("0") else None

        return {
            "last_price": _pos_dec(fields["last_price"]),
            "bid_price": _pos_dec(fields["bid_price"]),
            "ask_price": _pos_dec(fields["ask_price"]),
            "bid_size": _pos_dec(fields["bid_size"]),
            "ask_size": _pos_dec(fields["ask_size"]),
        }

    def __str__(self) -> str:
        return json.dumps(self.get_all_data())

    def __repr__(self) -> str:
        return self.__str__()
