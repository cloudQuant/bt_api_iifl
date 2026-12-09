"""Frozen-safe IIFL Blaze XTS Master Instrument container (`/instruments/master`)."""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Any

from bt_api_base.containers.symbols.symbol import SymbolData

from bt_api_iifl.containers._helpers import (
    decode_iifl_json,
    opt_decimal_float,
    snapshot_payload,
    unwrap_xts_result,
)
from bt_api_iifl.instrument_rules import parse_xts_master_pipe_lines
from bt_api_iifl.symbol_codec import normalize_xts_segment, register_iifl_instrument_token

__all__ = ["IiflSymbolData"]


def _extract_xts_master_row(raw: Any, *, target_symbol: str | None = None) -> Mapping[str, Any]:
    res = unwrap_xts_result(raw)
    rows: list[Mapping[str, Any]] = []
    if isinstance(res, str):
        rows.extend(parse_xts_master_pipe_lines(res))
    elif isinstance(res, list | tuple):
        for item in res:
            if isinstance(item, str):
                rows.extend(parse_xts_master_pipe_lines(item))
            elif isinstance(item, Mapping):
                rows.append(item)
    elif isinstance(res, Mapping):
        rows = [res]

    if not rows:
        return {}
    if target_symbol:
        want = target_symbol.strip().upper()
        for row in rows:
            seg = str(row.get("ExchangeSegment") or "").strip().upper()
            nws = str(row.get("NameWithSeries") or row.get("Description") or "").strip().upper()
            if want in {nws, f"{seg}:{nws}"}:
                return row
    return rows[0]


class IiflSymbolData(SymbolData):
    """Frozen-safe IIFL Blaze XTS Master Instrument specification container."""

    def __init__(
        self,
        symbol_info: Any,
        has_been_json_encoded: bool = False,
        *,
        asset_type: str = "STK",
        target_symbol: str | None = None,
    ) -> None:
        isolated = snapshot_payload(symbol_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "IIFL"
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._target_symbol = target_symbol
        self.symbol_data: Any = isolated if has_been_json_encoded else None
        self.has_been_init_data = False

    def init_data(self) -> IiflSymbolData:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.symbol_data = decode_iifl_json(
                self.symbol_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        row = _extract_xts_master_row(self.symbol_data, target_symbol=self._target_symbol)
        raw_seg = row.get("ExchangeSegment") or row.get("exchangeSegment") or "NSECM"
        seg_name, _ = normalize_xts_segment(raw_seg)
        body = (
            str(
                row.get("NameWithSeries")
                or row.get("TradingSymbol")
                or row.get("Description")
                or row.get("Name")
                or self._target_symbol
                or ""
            )
            .strip()
            .upper()
            .replace(" ", "")
        )
        if ":" in body:
            body = body.split(":", 1)[1].strip()

        inst_id_raw = row.get("ExchangeInstrumentID") or row.get("exchangeInstrumentID")
        if inst_id_raw is not None and str(inst_id_raw).strip().isdigit() and body:
            canon = register_iifl_instrument_token(seg_name, body, int(str(inst_id_raw).strip()))
        else:
            canon = f"{seg_name}:{body}" if body else ""

        self.symbol_name = canon
        self.base_asset = str(row.get("Name") or body.rsplit("-", 1)[0]).strip() or None
        self.quote_asset = "INR"
        self.fee_currency = "INR"
        self.price_unit = opt_decimal_float(row.get("TickSize", row.get("tickSize"))) or 0.05
        self.min_price = opt_decimal_float(row.get("PriceBandLow"))
        self.max_price = opt_decimal_float(row.get("PriceBandHigh"))
        lot = opt_decimal_float(row.get("LotSize", row.get("lotSize"))) or 1.0
        self.qty_unit = lot
        self.min_qty = lot
        freeze_val = opt_decimal_float(row.get("FreezeQty", row.get("freezeQty")))
        self.max_qty = freeze_val if (freeze_val is not None and freeze_val > 0) else None
        self.contract_multiplier = (
            opt_decimal_float(row.get("Multiplier", row.get("multiplier"))) or 1.0
        )
        self.order_types = ("LIMIT", "MARKET", "STOP_LIMIT", "STOP_MARKET")
        self.time_in_force = ("DAY", "IOC")
        self.has_been_init_data = True
        return self
