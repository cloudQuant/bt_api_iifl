"""Instrument trading rules projection from official IIFL Blaze XTS pipe-delimited Master Dump.

Grounded in official XTS Market Data Master API (`POST /apimarketdata/instruments/master`):
- `https://ttblaze.iifl.com/doc/apimarketdata/`
- `https://algozy.rathi.com/doc/marketdata/` (Q35 & Q36 official XTS master column specification)

Official XTS pipe-delimited column layout:
- Equity (`NSECM` / `BSECM`):
  `0:ExchangeSegment | 1:ExchangeInstrumentID | 2:InstrumentType | 3:Name | 4:Description |`
  `5:Series | 6:NameWithSeries | 7:InstrumentID | 8:PriceBand.High | 9:PriceBand.Low |`
  `10:FreezeQty | 11:TickSize | 12:LotSize | 13:Multiplier | 14:DisplayName | 15:ISIN | ...`
- Derivatives (`NSEFO` / `BSEFO` / `MCXFO` / `NSECD`):
  Columns `0..13` share the exact same core indices (`ExchangeSegment`, `ExchangeInstrumentID`,
  `InstrumentType`, `Name`, `Description`, `Series`, `NameWithSeries`, `InstrumentID`,
  `PriceBand.High`, `PriceBand.Low`, `FreezeQty`, `TickSize`, `LotSize`, `Multiplier`),
  followed by `16:ContractExpiration`, `18:StrikePrice`, `19:OptionType` (`3`=CE, `4`=PE).
"""

from __future__ import annotations

import io
from collections.abc import Iterable, Mapping
from decimal import Decimal
from typing import Any, Literal

from bt_api_base.contracts.errors import ContractError, MalformedPayloadError
from bt_api_base.contracts.models import InstrumentId, InstrumentSpec

from bt_api_iifl.normalization import MAX_XTS_TEXT_PAYLOAD_BYTES, to_decimal
from bt_api_iifl.symbol_codec import (
    IiflSymbolCodec,
    normalize_xts_segment,
    register_iifl_instrument_token,
)

MAX_XTS_MASTER_ROWS = 500_000

__all__ = [
    "MAX_XTS_MASTER_ROWS",
    "parse_xts_master_pipe_lines",
    "project_iifl_instrument_rules",
]


def parse_xts_master_pipe_lines(
    raw_text: str,
    *,
    max_rows: int = MAX_XTS_MASTER_ROWS,
    max_bytes: int = MAX_XTS_TEXT_PAYLOAD_BYTES,
) -> list[dict[str, Any]]:
    """Parse XTS pipe-delimited master dump text into structured dicts with DoS bounds."""
    if max_rows <= 0 or max_bytes <= 0:
        raise ContractError("[IIFL] Master payload bounds must be positive integers")
    text = str(raw_text or "")
    if len(text) > max_bytes or (
        len(text) * 4 > max_bytes and len(text.encode("utf-8")) > max_bytes
    ):
        raise MalformedPayloadError(
            f"[IIFL] XTS Master dump exceeds max_bytes limit ({max_bytes} bytes)"
        )

    rows: list[dict[str, Any]] = []
    for raw_line in io.StringIO(text):
        line = raw_line.strip()
        if not line or "|" not in line:
            continue
        cols = [c.strip() for c in line.split("|")]
        if len(cols) < 14 or cols[0].lower() == "exchangesegment":
            continue
        seg = cols[0]
        inst_id_str = cols[1]
        if not inst_id_str.isdigit():
            continue
        if len(rows) >= max_rows:
            raise MalformedPayloadError(
                f"[IIFL] XTS Master dump exceeds max_rows limit ({max_rows})"
            )
        name = cols[3]
        desc = cols[4]
        series = cols[5]
        name_with_series = cols[6]
        symbol_body = name_with_series or (
            f"{name}-{series}"
            if name and series and series not in {"FUTIDX", "FUTSTK", "OPTIDX", "OPTSTK"}
            else desc or name
        )
        symbol_body = symbol_body.replace(" ", "")
        parsed: dict[str, Any] = {
            "ExchangeSegment": seg,
            "ExchangeInstrumentID": int(inst_id_str),
            "InstrumentType": cols[2],
            "Name": name,
            "Description": desc,
            "Series": series,
            "NameWithSeries": symbol_body,
            "PriceBandHigh": cols[8],
            "PriceBandLow": cols[9],
            "FreezeQty": cols[10],
            "TickSize": cols[11],
            "LotSize": cols[12],
            "Multiplier": cols[13],
        }
        if len(cols) > 15 and cols[15]:
            parsed["ISIN"] = cols[15]
        if len(cols) > 16 and cols[16]:
            parsed["ContractExpiration"] = cols[16]
        if len(cols) > 18 and cols[18]:
            parsed["StrikePrice"] = cols[18]
        if len(cols) > 19 and cols[19]:
            parsed["OptionType"] = cols[19]
        rows.append(parsed)
    return rows


def _iter_xts_master_records(raw: Any) -> Iterable[Mapping[str, Any]]:
    if isinstance(raw, str):
        yield from parse_xts_master_pipe_lines(raw)
        return
    if isinstance(raw, list | tuple):
        for item in raw:
            if isinstance(item, str):
                yield from parse_xts_master_pipe_lines(item)
            elif isinstance(item, Mapping):
                yield item
        return
    if isinstance(raw, Mapping):
        if "result" in raw and isinstance(raw["result"], str | list | tuple | Mapping):
            yield from _iter_xts_master_records(raw["result"])
            return
        if "ExchangeInstrumentID" in raw or "exchangeInstrumentID" in raw or "TickSize" in raw:
            yield raw
            return
        for val in raw.values():
            if isinstance(val, Mapping):
                yield val


def project_iifl_instrument_rules(
    raw_payload: Any,
    *,
    market_type: str = "STK",
) -> tuple[InstrumentSpec, ...]:
    """Project official XTS Master Instrument rows into frozen `InstrumentSpec`s."""
    codec = IiflSymbolCodec(market_type)
    projected: list[InstrumentSpec] = []

    for row in _iter_xts_master_records(raw_payload):
        raw_seg = row.get("ExchangeSegment") or row.get("exchangeSegment")
        raw_id = row.get("ExchangeInstrumentID") or row.get("exchangeInstrumentID")
        if raw_seg is None or raw_id is None:
            continue
        try:
            seg_name, _seg_id = normalize_xts_segment(raw_seg)
            inst_int = int(str(raw_id).strip())
        except (ContractError, ValueError):
            continue
        if inst_int <= 0:
            continue

        body = (
            str(
                row.get("NameWithSeries")
                or row.get("TradingSymbol")
                or row.get("Description")
                or row.get("Name")
                or inst_int
            )
            .strip()
            .upper()
            .replace(" ", "")
        )
        if ":" in body:
            body = body.split(":", 1)[1].strip()

        try:
            canon = register_iifl_instrument_token(seg_name, body, inst_int)
        except ContractError:
            continue

        tick_dec = to_decimal(row.get("TickSize", row.get("tickSize")), "0.05")
        if tick_dec <= Decimal("0"):
            tick_dec = Decimal("0.05")

        lot_dec = to_decimal(row.get("LotSize", row.get("lotSize")), "1")
        if lot_dec <= Decimal("0"):
            lot_dec = Decimal("1")

        mult_dec = to_decimal(row.get("Multiplier", row.get("multiplier")), "1")
        if mult_dec <= Decimal("0"):
            mult_dec = Decimal("1")

        max_qty: Decimal | None = None
        freeze_raw = row.get("FreezeQty", row.get("freezeQty"))
        if freeze_raw is not None and str(freeze_raw).strip():
            f_dec = to_decimal(freeze_raw, "0")
            if f_dec > Decimal("0"):
                max_qty = f_dec

        opt_raw = str(row.get("OptionType", row.get("optionType")) or "").strip().upper()
        option_right: Literal["C", "P"] | None = None
        if opt_raw in {"CE", "3", "C"} or body.endswith("CE"):
            option_right = "C"
        elif opt_raw in {"PE", "4", "P"} or body.endswith("PE"):
            option_right = "P"

        strike: Decimal | None = None
        if option_right is not None and row.get("StrikePrice") is not None:
            st_dec = to_decimal(row.get("StrikePrice"), "0")
            if st_dec > Decimal("0"):
                strike = st_dec

        exp_str = str(row.get("ContractExpiration") or "").strip() or None
        base_ccy = str(row.get("Name") or body.rsplit("-", 1)[0]).strip().upper()

        inst_id = InstrumentId(
            venue="IIFL",
            market_type=codec.market_type,
            canonical_symbol=canon,
            native_symbol=f"{seg_name}:{inst_int}",
            base_ccy=base_ccy,
            quote_ccy="INR",
            settle_ccy="INR",
            exchange_code=seg_name,
            conid=inst_int,
            expiry=exp_str,
            option_right=option_right,
            strike=strike,
        )
        projected.append(
            InstrumentSpec(
                instrument_id=inst_id,
                native_quantity_unit="shares",
                tick_size=tick_dec,
                lot_size=lot_dec,
                min_qty=lot_dec,
                max_qty=max_qty,
                contract_multiplier=mult_dec,
            )
        )

    return tuple(projected)
