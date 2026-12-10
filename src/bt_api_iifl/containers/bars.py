"""Frozen-safe IIFL Blaze XTS Historical OHLC Bar container (`/apimarketdata/instruments/ohlc`).

Official XTS OHLC wire format (`https://ttblaze.iifl.com/doc/apimarketdata/`):
- REST `result.dataReponse`: `"1733802300|1280.0|1290.5|1278.0|1285.5|45200|0|,..."`
- Socket.IO `1505-json-full`:
  `{"BarTime": 1733802300, "Open": ..., "High": ..., "Low": ..., "Close": ..., "BarVolume": ...}`.
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Any

from bt_api_base.containers.bars.bar import BarData
from bt_api_base.contracts.errors import MalformedPayloadError

from bt_api_iifl.containers._helpers import (
    decode_iifl_json,
    first_present,
    opt_decimal_float,
    parse_epoch_seconds,
    snapshot_payload,
    validate_ohlcv_envelope,
)
from bt_api_iifl.normalization import parse_xts_ohlc_data_response

__all__ = [
    "IiflBarData",
    "extract_iifl_candle_row",
]


def extract_iifl_candle_row(raw: Any) -> list[Any] | Mapping[str, Any]:
    if isinstance(raw, str):
        parsed_rows = parse_xts_ohlc_data_response(raw)
        if parsed_rows:
            return parsed_rows[0]
        return []
    if isinstance(raw, list | tuple):
        if raw and isinstance(raw[0], list | tuple):
            return list(raw[0])
        if raw and isinstance(raw[0], str) and "|" in raw[0]:
            parsed_rows = parse_xts_ohlc_data_response(raw[0])
            return parsed_rows[0] if parsed_rows else []
        return list(raw)
    if isinstance(raw, Mapping):
        if first_present(raw, "BarTime", "Open", "open", "Close", "close") is not None:
            return raw
        parsed_rows = parse_xts_ohlc_data_response(raw)
        if parsed_rows:
            return parsed_rows[0]
        return []
    return []


class IiflBarData(BarData):
    """Frozen-safe IIFL Blaze XTS OHLCV(+OI) candle bar container."""

    def __init__(
        self,
        bar_info: Any,
        symbol_name: str = "",
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
    ) -> None:
        isolated = snapshot_payload(bar_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "IIFL"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self.bar_data: Any = isolated if has_been_json_encoded else None
        self.open_interest: float | None = None
        self.has_been_init_data = False

    def init_data(self) -> IiflBarData:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.bar_data = decode_iifl_json(self.bar_info, container_name=type(self).__name__)
            self.has_been_json_encoded = True

        row = extract_iifl_candle_row(self.bar_data)
        if isinstance(row, list):
            if len(row) < 6:
                raise MalformedPayloadError(
                    "[IIFL] Expected OHLC candle row of >= 6 fields "
                    f"[timestamp,open,high,low,close,volume], got {len(row)}"
                )
            ts = parse_epoch_seconds(row[0])
            self.server_time = ts
            self.open_time = ts
            self.close_time = ts
            self.open_price = opt_decimal_float(row[1])
            self.high_price = opt_decimal_float(row[2])
            self.low_price = opt_decimal_float(row[3])
            self.close_price = opt_decimal_float(row[4])
            self.volume = opt_decimal_float(row[5])
            self.base_asset_volume = self.volume
            self.open_interest = opt_decimal_float(row[6]) if len(row) >= 7 else None
        else:
            ts = parse_epoch_seconds(
                first_present(row, "BarTime", "timestamp", "ExchangeTimeStamp")
            )
            self.server_time = ts
            self.open_time = ts
            self.close_time = ts
            self.open_price = opt_decimal_float(first_present(row, "Open", "open"))
            self.high_price = opt_decimal_float(first_present(row, "High", "high"))
            self.low_price = opt_decimal_float(first_present(row, "Low", "low"))
            self.close_price = opt_decimal_float(first_present(row, "Close", "close"))
            self.volume = opt_decimal_float(first_present(row, "BarVolume", "volume"))
            self.base_asset_volume = self.volume
            self.open_interest = opt_decimal_float(first_present(row, "OpenInterest", "oi"))
            if self.open_price is None and self.close_price is None:
                raise MalformedPayloadError("[IIFL] OHLC candle mapping missing Open/Close prices")

        if not validate_ohlcv_envelope(
            self.open_price,
            self.high_price,
            self.low_price,
            self.close_price,
            self.volume,
        ):
            raise MalformedPayloadError(
                "[IIFL] Corrupt OHLCV candle envelope: "
                f"open={self.open_price}, high={self.high_price}, "
                f"low={self.low_price}, close={self.close_price}, vol={self.volume}"
            )

        self.bar_status = True
        self.all_data = {
            "exchange_name": self.exchange_name,
            "symbol_name": self.symbol_name,
            "asset_type": self.asset_type,
            "server_time": self.server_time,
            "local_update_time": self.local_update_time,
            "open_time": self.open_time,
            "close_time": self.close_time,
            "open_price": self.open_price,
            "high_price": self.high_price,
            "low_price": self.low_price,
            "close_price": self.close_price,
            "volume": self.volume,
            "base_asset_volume": self.base_asset_volume,
            "open_interest": self.open_interest,
            "bar_status": self.bar_status,
        }
        self.has_been_init_data = True
        return self
