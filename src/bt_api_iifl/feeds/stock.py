"""Concrete IIFL Blaze XTS REST feed (`IiflRequestDataStock`) covering Interactive & Market Data.

Grounded 1-to-1 in official IIFL Blaze XTS documentation:
- Interactive API (`https://ttblaze.iifl.com/doc/interactive/`):
  - `GET /interactive/user/profile` (`get_profile` / `get_account`)
  - `GET /interactive/user/balance` (`get_funds` / `get_balance`)
  - `POST /interactive/orders` (`place_order` / `make_order`)
  - `PUT /interactive/orders` (`modify_order`)
  - `DELETE /interactive/orders?appOrderID=...` (`cancel_order`)
  - `POST /interactive/orders/cancelall` (`cancel_all_segment`, segment-scoped)
  - `GET /interactive/orders` (`get_order_book` / `get_order_history` / `query_order`)
  - `GET /interactive/orders/trades` (`get_trade_book` / `get_deals`)
  - `POST/PUT/DELETE /interactive/orders/bracket` & `POST/PUT /interactive/orders/cover`
  - `GET /interactive/portfolio/positions?dayOrNet=DayWise|NetWise` (`get_positions`)
  - `GET /interactive/portfolio/holdings` (`get_holdings`)
  - `PUT /interactive/portfolio/positions/convert` & `PUT /interactive/portfolio/squareoff`
- Market Data API (`https://ttblaze.iifl.com/doc/apimarketdata/`):
  - `GET /apimarketdata/config/clientConfig` (`get_client_config`)
  - `POST /apimarketdata/instruments/master` (`get_master` / `get_exchange_info`)
  - `POST /apimarketdata/instruments/quotes` (`get_quotes` `1501`/`1502`/`1512`)
  - `GET /apimarketdata/instruments/ohlc` (`get_ohlc` / `get_kline`)
  - `POST/PUT /apimarketdata/instruments/subscription` (`subscribe_market_data`)
  - `GET /apimarketdata/instruments/indexlist` & `GET /apimarketdata/search/instruments`
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from decimal import Decimal
from typing import Any

from bt_api_base.containers.orders.order import OrderStatus
from bt_api_base.containers.requestdatas.request_data import RequestData
from bt_api_base.contracts.errors import ContractError

from bt_api_iifl.auth import validate_no_control_chars
from bt_api_iifl.containers import (
    IiflAccountData,
    IiflBalanceData,
    IiflBarData,
    IiflOrderBookData,
    IiflOrderData,
    IiflPositionData,
    IiflSymbolData,
    IiflTickerData,
    IiflTradeData,
    extract_iifl_position_rows,
    extract_xts_quote_object,
    resolve_row_canonical_symbol,
    unwrap_xts_result,
)
from bt_api_iifl.errors import is_iifl_payload_success
from bt_api_iifl.feeds.request_base import IiflRequestData
from bt_api_iifl.instrument_rules import parse_xts_master_pipe_lines
from bt_api_iifl.normalization import (
    compute_xts_ohlc_time_window,
    derive_xts_order_unique_id,
    format_xts_ohlc_datetime,
    normalize_iifl_compression,
    parse_xts_ohlc_data_response,
    to_decimal,
)
from bt_api_iifl.symbol_codec import (
    IiflSymbolCodec,
    normalize_xts_segment,
    resolve_xts_instrument,
)

__all__ = [
    "IIFL_MAX_QUOTE_INSTRUMENTS",
    "IiflRequestDataStock",
    "VALID_IIFL_DAY_OR_NET",
    "VALID_IIFL_ORDER_TYPES",
    "VALID_IIFL_PRODUCT_TYPES",
    "VALID_IIFL_TIME_IN_FORCE",
    "VALID_XTS_MESSAGE_CODES",
]

IIFL_MAX_QUOTE_INSTRUMENTS = 50
VALID_IIFL_PRODUCT_TYPES: frozenset[str] = frozenset({"NRML", "MIS", "CNC", "CO", "BO"})
VALID_IIFL_ORDER_TYPES: frozenset[str] = frozenset({"LIMIT", "MARKET", "STOPLIMIT", "STOPMARKET"})
VALID_IIFL_TIME_IN_FORCE: frozenset[str] = frozenset({"DAY", "IOC"})
VALID_IIFL_DAY_OR_NET: frozenset[str] = frozenset({"DayWise", "NetWise"})
VALID_XTS_MESSAGE_CODES: frozenset[int] = frozenset({1501, 1502, 1505, 1507, 1510, 1512})

_ORDER_TYPE_TO_XTS: dict[str, str] = {
    "LIMIT": "LIMIT",
    "BUY-LIMIT": "LIMIT",
    "SELL-LIMIT": "LIMIT",
    "MARKET": "MARKET",
    "BUY-MARKET": "MARKET",
    "SELL-MARKET": "MARKET",
    "STOP_LIMIT": "STOPLIMIT",
    "STOPLIMIT": "STOPLIMIT",
    "SL": "STOPLIMIT",
    "SL-L": "STOPLIMIT",
    "STOP_MARKET": "STOPMARKET",
    "STOPMARKET": "STOPMARKET",
    "STOP": "STOPMARKET",
    "SL-M": "STOPMARKET",
}


def _as_extra_dict(extra_data: Any) -> dict[str, Any]:
    return dict(extra_data) if isinstance(extra_data, Mapping) else {}


def _wire_price(dec: Decimal) -> int | float:
    if not dec.is_finite():
        raise ContractError(f"[IIFL] Non-finite wire price {dec!r}")
    if dec <= Decimal("0"):
        return 0
    norm = dec.normalize()
    if norm == norm.to_integral_value():
        return int(norm)
    val = float(format(norm, "f"))
    if not math.isfinite(val):
        raise ContractError(f"[IIFL] Wire price overflow {dec!r}")
    return val


def _normalize_ticker_list(
    input_data: Any,
    extra_data: dict[str, Any],
) -> tuple[list[IiflTickerData], bool]:
    if not is_iifl_payload_success(input_data):
        return [], False
    sym = str(extra_data.get("symbol_name") or "")
    asset = str(extra_data.get("asset_type") or "STK")
    res = unwrap_xts_result(input_data)
    if isinstance(res, Mapping) and isinstance(res.get("listQuotes"), list):
        out: list[IiflTickerData] = []
        for entry in res["listQuotes"]:
            q_obj = extract_xts_quote_object(entry)
            if q_obj:
                e_sym = resolve_row_canonical_symbol(q_obj, fallback_symbol=sym)
                tk = IiflTickerData(q_obj, e_sym or sym, asset, True)
                tk.init_data()
                tk.freeze()
                out.append(tk)
        return out, True
    tk = IiflTickerData(input_data, sym, asset, True)
    tk.init_data()
    tk.freeze()
    return [tk], True


def _normalize_depth_list(
    input_data: Any,
    extra_data: dict[str, Any],
) -> tuple[list[IiflOrderBookData], bool]:
    if not is_iifl_payload_success(input_data):
        return [], False
    sym = str(extra_data.get("symbol_name") or "")
    asset = str(extra_data.get("asset_type") or "STK")
    res = unwrap_xts_result(input_data)
    if isinstance(res, Mapping) and isinstance(res.get("listQuotes"), list):
        out: list[IiflOrderBookData] = []
        for entry in res["listQuotes"]:
            q_obj = extract_xts_quote_object(entry)
            if q_obj:
                e_sym = resolve_row_canonical_symbol(q_obj, fallback_symbol=sym)
                ob = IiflOrderBookData(q_obj, e_sym or sym, asset, True)
                ob.init_data()
                ob.freeze()
                out.append(ob)
        return out, True
    ob = IiflOrderBookData(input_data, sym, asset, True)
    ob.init_data()
    ob.freeze()
    return [ob], True


def _normalize_bar_list(
    input_data: Any,
    extra_data: dict[str, Any],
) -> tuple[list[IiflBarData], bool]:
    if not is_iifl_payload_success(input_data):
        return [], False
    rows = parse_xts_ohlc_data_response(input_data)
    sym = str(extra_data.get("symbol_name") or "")
    asset = str(extra_data.get("asset_type") or "STK")
    count = extra_data.get("limit_count")
    sliced = rows[-int(count) :] if isinstance(count, int) and count > 0 else rows
    out: list[IiflBarData] = []
    for row in sliced:
        bar = IiflBarData(row, sym, asset, True)
        bar.init_data()
        bar.freeze()
        out.append(bar)
    return out, True


def _normalize_order_list(
    input_data: Any,
    extra_data: dict[str, Any],
) -> tuple[list[IiflOrderData], bool]:
    if not is_iifl_payload_success(input_data, operation_kind="write"):
        return [], False
    sym = str(extra_data.get("symbol_name") or "")
    asset = str(extra_data.get("asset_type") or "STK")
    target_oid = extra_data.get("target_order_id")
    only_open = bool(extra_data.get("only_open", False))

    res = unwrap_xts_result(input_data)
    if isinstance(res, list):
        if not is_iifl_payload_success(input_data, operation_kind="read"):
            return [], False
        items: list[IiflOrderData] = []
        for row in res:
            if not isinstance(row, Mapping):
                continue
            row_oid = str(row.get("AppOrderID") or row.get("appOrderID") or "").strip()
            if target_oid and row_oid != str(target_oid).strip():
                continue
            row_sym = resolve_row_canonical_symbol(row, fallback_symbol=sym)
            if sym and row_sym and row_sym.upper() != sym.upper():
                continue
            container = IiflOrderData(row, row_sym or sym, asset, True)
            container.init_data()
            if only_open and container.order_status not in {
                OrderStatus.SUBMITTED,
                OrderStatus.ACCEPTED,
                OrderStatus.PARTIAL,
            }:
                continue
            container.freeze()
            items.append(container)
        return items, True

    od = IiflOrderData(input_data, sym, asset, True, target_order_id=target_oid)
    od.init_data()
    od.freeze()
    return [od], True


def _normalize_trade_list(
    input_data: Any,
    extra_data: dict[str, Any],
) -> tuple[list[IiflTradeData], bool]:
    if not is_iifl_payload_success(input_data):
        return [], False
    res = unwrap_xts_result(input_data)
    if not isinstance(res, list):
        return [], False
    sym = str(extra_data.get("symbol_name") or "")
    asset = str(extra_data.get("asset_type") or "STK")
    out: list[IiflTradeData] = []
    for row in res:
        if not isinstance(row, Mapping):
            continue
        row_sym = resolve_row_canonical_symbol(row, fallback_symbol=sym)
        if sym and row_sym and row_sym.upper() != sym.upper():
            continue
        td = IiflTradeData(row, row_sym or sym, asset, True)
        td.init_data()
        td.freeze()
        out.append(td)
    return out, True


def _normalize_position_list(
    input_data: Any,
    extra_data: dict[str, Any],
) -> tuple[list[IiflPositionData], bool]:
    if not is_iifl_payload_success(input_data):
        return [], False
    rows = extract_iifl_position_rows(input_data)
    sym = str(extra_data.get("symbol_name") or "")
    asset = str(extra_data.get("asset_type") or "STK")
    out: list[IiflPositionData] = []
    for row in rows:
        row_sym = resolve_row_canonical_symbol(row, fallback_symbol=sym)
        if sym and row_sym and row_sym.upper() != sym.upper():
            continue
        pd = IiflPositionData(row, row_sym or sym, asset, True)
        pd.init_data()
        pd.freeze()
        out.append(pd)
    return out, True


def _normalize_balance_list(
    input_data: Any,
    extra_data: dict[str, Any],
) -> tuple[list[IiflBalanceData], bool]:
    if not is_iifl_payload_success(input_data):
        return [], False
    asset = str(extra_data.get("asset_type") or "STK")
    acct_id = str(extra_data.get("account_id") or "") or None
    bd = IiflBalanceData(input_data, "INR", asset, True, account_id=acct_id)
    bd.init_data()
    bd.freeze()
    return [bd], True


def _normalize_account_list(
    input_data: Any,
    extra_data: dict[str, Any],
) -> tuple[list[IiflAccountData], bool]:
    if not is_iifl_payload_success(input_data):
        return [], False
    asset = str(extra_data.get("asset_type") or "STK")
    acct_id = str(extra_data.get("account_id") or "") or None
    ad = IiflAccountData(input_data, "INR", asset, True, account_id=acct_id)
    ad.init_data()
    ad.freeze()
    return [ad], True


def _normalize_master_list(
    input_data: Any,
    extra_data: dict[str, Any],
) -> tuple[list[IiflSymbolData], bool]:
    if not is_iifl_payload_success(input_data):
        return [], False
    asset = str(extra_data.get("asset_type") or "STK")
    res = unwrap_xts_result(input_data)
    rows: list[Mapping[str, Any]] = []
    if isinstance(res, str):
        rows.extend(parse_xts_master_pipe_lines(res))
    elif isinstance(res, list):
        for item in res:
            if isinstance(item, str):
                rows.extend(parse_xts_master_pipe_lines(item))
            elif isinstance(item, Mapping):
                rows.append(item)
    out: list[IiflSymbolData] = []
    for row in rows:
        sd = IiflSymbolData(row, True, asset_type=asset)
        sd.init_data()
        sd.freeze()
        out.append(sd)
    return out, True


class IiflRequestDataStock(IiflRequestData):
    """Concrete IIFL Blaze XTS REST feed for Indian Equities, F&O, Currency & Commodities."""

    def __init__(self, data_queue: Any = None, **kwargs: Any) -> None:
        super().__init__(data_queue, **kwargs)
        self._codec = IiflSymbolCodec(self.asset_type)

    def _dealer_client_params(self, client_id: str | None = None) -> dict[str, str]:
        """Build optional `clientID` parameter required by XTS when `isInvestorClient=False`."""
        raw_cid = (
            str(client_id)
            if client_id is not None
            else ("" if self.is_investor_client else self.client_code)
        )
        eff = validate_no_control_chars(raw_cid, field_name="clientID").strip()
        return {"clientID": eff} if eff else {}

    # ------------------------------------------------------------------
    # Account & Portfolio Endpoints (`/interactive/user/*`, `/interactive/portfolio/*`)
    # ------------------------------------------------------------------
    def get_profile(
        self,
        *,
        client_id: str | None = None,
        extra_data: Mapping[str, Any] | None = None,
    ) -> RequestData:
        """Call official `GET /interactive/user/profile`."""
        params = self._dealer_client_params(client_id) or None
        return self.request(
            "get_profile",
            params=params,
            extra_data={"symbol_name": "INR", **_as_extra_dict(extra_data)},
            operation_kind="read",
            normalize_func=_normalize_account_list,
        )

    def get_account(
        self,
        symbol: Any = "INR",
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del symbol
        return self.get_profile(
            client_id=kwargs.get("client_id"),
            extra_data=_as_extra_dict(extra_data),
        )

    async def async_get_account(
        self,
        symbol: Any = "INR",
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del symbol
        params = self._dealer_client_params(kwargs.get("client_id")) or None
        return await self.async_request(
            "get_profile",
            params=params,
            extra_data={"symbol_name": "INR", **_as_extra_dict(extra_data)},
            operation_kind="read",
            normalize_func=_normalize_account_list,
        )

    def get_funds(
        self,
        *,
        client_id: str | None = None,
        extra_data: Mapping[str, Any] | None = None,
    ) -> RequestData:
        """Call official `GET /interactive/user/balance` (`BalanceList` -> `RMSSubLimits`)."""
        params = self._dealer_client_params(client_id) or None
        return self.request(
            "get_balance",
            params=params,
            extra_data={"symbol_name": "INR", **_as_extra_dict(extra_data)},
            operation_kind="read",
            normalize_func=_normalize_balance_list,
        )

    def get_balance(
        self,
        symbol: Any = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del symbol
        return self.get_funds(
            client_id=kwargs.get("client_id"),
            extra_data=_as_extra_dict(extra_data),
        )

    async def async_get_balance(
        self,
        symbol: Any = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del symbol
        params = self._dealer_client_params(kwargs.get("client_id")) or None
        return await self.async_request(
            "get_balance",
            params=params,
            extra_data={"symbol_name": "INR", **_as_extra_dict(extra_data)},
            operation_kind="read",
            normalize_func=_normalize_balance_list,
        )

    def get_holdings(
        self,
        *,
        client_id: str | None = None,
        extra_data: Mapping[str, Any] | None = None,
    ) -> RequestData:
        """Call official `GET /interactive/portfolio/holdings`."""
        params = self._dealer_client_params(client_id) or None
        return self.request(
            "get_holdings",
            params=params,
            extra_data=extra_data,
            operation_kind="read",
            normalize_func=_normalize_position_list,
        )

    def get_positions(
        self,
        *,
        day_or_net: str = "NetWise",
        symbol: str | None = None,
        client_id: str | None = None,
        extra_data: Mapping[str, Any] | None = None,
    ) -> RequestData:
        """Call official `GET /interactive/portfolio/positions?dayOrNet=DayWise|NetWise`."""
        mode = str(day_or_net or "NetWise").strip()
        if mode.lower() == "daywise":
            norm_mode = "DayWise"
        elif mode.lower() == "netwise":
            norm_mode = "NetWise"
        else:
            raise ContractError(
                f"[IIFL] Unsupported dayOrNet {day_or_net!r}; expected 'DayWise' or 'NetWise'"
            )
        params = {"dayOrNet": norm_mode, **self._dealer_client_params(client_id)}
        canon = self._codec.to_canonical_symbol(symbol) if symbol and symbol.strip() else ""
        return self.request(
            "get_positions",
            params=params,
            extra_data={"symbol_name": canon, **_as_extra_dict(extra_data)},
            operation_kind="read",
            normalize_func=_normalize_position_list,
        )

    def get_position(
        self,
        symbol: Any = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        sym_str = str(symbol).strip() if symbol is not None else None
        return self.get_positions(
            day_or_net=str(kwargs.get("day_or_net") or "NetWise"),
            symbol=sym_str,
            client_id=kwargs.get("client_id"),
            extra_data=_as_extra_dict(extra_data),
        )

    def convert_position(
        self,
        *,
        symbol: str,
        old_product_type: str,
        new_product_type: str,
        target_qty: int,
        is_day_wise: bool = True,
        exchange_instrument_id: int | None = None,
        client_id: str | None = None,
    ) -> RequestData:
        """Call official `PUT /interactive/portfolio/positions/convert`."""
        if isinstance(target_qty, bool) or not isinstance(target_qty, int) or target_qty <= 0:
            raise ContractError("[IIFL] convert_position target_qty must be a positive integer")
        if isinstance(exchange_instrument_id, bool):
            raise ContractError("[IIFL] exchange_instrument_id must not be a boolean")
        resolved = resolve_xts_instrument(symbol, explicit_instrument_id=exchange_instrument_id)
        old_p = str(old_product_type).strip().upper()
        new_p = str(new_product_type).strip().upper()
        if old_p not in VALID_IIFL_PRODUCT_TYPES or new_p not in VALID_IIFL_PRODUCT_TYPES:
            raise ContractError("[IIFL] Invalid productType for convert_position")
        body: dict[str, Any] = {
            "exchangeSegment": resolved.exchange_segment,
            "exchangeInstrumentID": resolved.exchange_instrument_id,
            "oldProductType": old_p,
            "newProductType": new_p,
            "isDayWise": bool(is_day_wise),
            "targetQty": int(target_qty),
            "statisticsLevel": "ParentLevel",
            "isInterOpPosition": False,
            **self._dealer_client_params(client_id),
        }
        return self.request("convert_position", body=body, operation_kind="write")

    def squareoff_position(
        self,
        *,
        symbol: str,
        product_type: str = "MIS",
        squareoff_mode: str = "DayWise",
        squareoff_qty_type: str = "ExactQty",
        squareoff_qty_value: int = 1,
        block_order_sending: bool = False,
        cancel_orders: bool = False,
        exchange_instrument_id: int | None = None,
        client_id: str | None = None,
    ) -> RequestData:
        """Call official `PUT /interactive/portfolio/squareoff`."""
        if (
            isinstance(squareoff_qty_value, bool)
            or not isinstance(squareoff_qty_value, int)
            or squareoff_qty_value <= 0
        ):
            raise ContractError("[IIFL] squareoff_qty_value must be a positive integer")
        prod = str(product_type or "").strip().upper()
        if prod not in VALID_IIFL_PRODUCT_TYPES:
            raise ContractError(f"[IIFL] Invalid productType {product_type!r} for squareoff")
        mode_str = str(squareoff_mode or "").strip()
        if mode_str not in VALID_IIFL_DAY_OR_NET:
            raise ContractError(f"[IIFL] Invalid squareoffMode {squareoff_mode!r}")
        qtype_str = str(squareoff_qty_type or "").strip()
        if qtype_str not in {"ExactQty", "Percentage"}:
            raise ContractError(f"[IIFL] Invalid positionSquareOffQuantityType {qtype_str!r}")
        resolved = resolve_xts_instrument(symbol, explicit_instrument_id=exchange_instrument_id)
        body: dict[str, Any] = {
            "exchangeSegment": resolved.exchange_segment,
            "exchangeInstrumentID": resolved.exchange_instrument_id,
            "productType": prod,
            "squareoffMode": mode_str,
            "positionSquareOffQuantityType": qtype_str,
            "squareOffQtyValue": squareoff_qty_value,
            "blockOrderSending": bool(block_order_sending),
            "cancelOrders": bool(cancel_orders),
            **self._dealer_client_params(client_id),
        }
        return self.request("squareoff_position", body=body, operation_kind="write")

    # ------------------------------------------------------------------
    # Market Data Endpoints (`/apimarketdata/*`)
    # ------------------------------------------------------------------
    def get_client_config(self) -> RequestData:
        """Call official `GET /apimarketdata/config/clientConfig`."""
        return self.request("get_client_config", operation_kind="read")

    def get_master(self, exchange_segments: Sequence[str] = ("NSECM",)) -> RequestData:
        """Call official `POST /apimarketdata/instruments/master` (read POST)."""
        seg_list = [normalize_xts_segment(s)[0] for s in exchange_segments if str(s).strip()]
        if not seg_list:
            raise ContractError("[IIFL] get_master requires at least 1 exchangeSegment")
        return self.request(
            "get_master",
            body={"exchangeSegmentList": seg_list},
            operation_kind="read",
            normalize_func=_normalize_master_list,
        )

    def get_exchange_info(
        self,
        symbol: Any = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del symbol, extra_data
        segs = kwargs.get("exchange_segments") or (str(kwargs.get("segment") or "NSECM"),)
        return self.get_master(segs)

    def get_quotes(
        self,
        symbols: str | Sequence[str],
        *,
        xts_message_code: int = 1502,
        publish_format: str = "JSON",
        extra_data: Mapping[str, Any] | None = None,
    ) -> RequestData:
        """Call official `POST /apimarketdata/instruments/quotes` (read POST)."""
        if isinstance(xts_message_code, bool) or xts_message_code not in VALID_XTS_MESSAGE_CODES:
            raise ContractError(
                f"[IIFL] Unsupported xtsMessageCode {xts_message_code!r}; "
                f"expected one of {sorted(VALID_XTS_MESSAGE_CODES)}"
            )
        raw_items = (
            [s.strip() for s in symbols.split(",") if s.strip()]
            if isinstance(symbols, str)
            else [str(s).strip() for s in symbols if str(s).strip()]
        )
        if not raw_items:
            raise ContractError("[IIFL] get_quotes requires at least 1 symbol")
        if len(raw_items) > IIFL_MAX_QUOTE_INSTRUMENTS:
            raise ContractError(
                f"[IIFL] /apimarketdata/instruments/quotes allows at most "
                f"{IIFL_MAX_QUOTE_INSTRUMENTS} instruments per request, got {len(raw_items)}"
            )
        instruments = []
        canon_list = []
        for item in raw_items:
            resolved = resolve_xts_instrument(item)
            canon_list.append(resolved.canonical_symbol)
            instruments.append(
                {
                    "exchangeSegment": resolved.exchange_segment_id,
                    "exchangeInstrumentID": resolved.exchange_instrument_id,
                }
            )
        body = {
            "instruments": instruments,
            "xtsMessageCode": int(xts_message_code),
            "publishFormat": str(publish_format).upper(),
        }
        return self.request(
            "get_quotes",
            body=body,
            extra_data={"symbol_name": canon_list[0], **_as_extra_dict(extra_data)},
            operation_kind="read",
            normalize_func=_normalize_ticker_list,
        )

    def get_tick(
        self,
        symbol: Any,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        raw_code = kwargs.get("xts_message_code", 1501)
        if isinstance(raw_code, bool):
            raise ContractError("[IIFL] xts_message_code must not be a boolean")
        msg_code = int(raw_code)
        return self.get_quotes(
            [str(symbol)],
            xts_message_code=msg_code,
            extra_data=_as_extra_dict(extra_data),
        )

    async def async_get_tick(
        self,
        symbol: Any,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        raw_code = kwargs.get("xts_message_code", 1501)
        if isinstance(raw_code, bool):
            raise ContractError("[IIFL] xts_message_code must not be a boolean")
        msg_code = int(raw_code)
        if msg_code not in VALID_XTS_MESSAGE_CODES:
            raise ContractError(
                f"[IIFL] Unsupported xtsMessageCode {msg_code!r}; "
                f"expected one of {sorted(VALID_XTS_MESSAGE_CODES)}"
            )
        resolved = resolve_xts_instrument(str(symbol))
        body = {
            "instruments": [
                {
                    "exchangeSegment": resolved.exchange_segment_id,
                    "exchangeInstrumentID": resolved.exchange_instrument_id,
                }
            ],
            "xtsMessageCode": msg_code,
            "publishFormat": "JSON",
        }
        return await self.async_request(
            "get_quotes",
            body=body,
            extra_data={"symbol_name": resolved.canonical_symbol, **_as_extra_dict(extra_data)},
            operation_kind="read",
            normalize_func=_normalize_ticker_list,
        )

    def get_market_depth(
        self,
        symbol: str | Sequence[str],
        *,
        extra_data: Mapping[str, Any] | None = None,
    ) -> RequestData:
        """Call official `POST /apimarketdata/instruments/quotes` (`xtsMessageCode=1502`)."""
        raw_items = (
            [s.strip() for s in symbol.split(",") if s.strip()]
            if isinstance(symbol, str)
            else [str(s).strip() for s in symbol if str(s).strip()]
        )
        if not raw_items:
            raise ContractError("[IIFL] get_market_depth requires at least 1 symbol")
        if len(raw_items) > IIFL_MAX_QUOTE_INSTRUMENTS:
            raise ContractError(
                f"[IIFL] /apimarketdata/instruments/quotes allows at most "
                f"{IIFL_MAX_QUOTE_INSTRUMENTS} instruments per request, got {len(raw_items)}"
            )
        instruments = []
        canon_list = []
        for item in raw_items:
            resolved = resolve_xts_instrument(item)
            canon_list.append(resolved.canonical_symbol)
            instruments.append(
                {
                    "exchangeSegment": resolved.exchange_segment_id,
                    "exchangeInstrumentID": resolved.exchange_instrument_id,
                }
            )
        body = {
            "instruments": instruments,
            "xtsMessageCode": 1502,
            "publishFormat": "JSON",
        }
        return self.request(
            "get_depth",
            body=body,
            extra_data={"symbol_name": canon_list[0], **_as_extra_dict(extra_data)},
            operation_kind="read",
            normalize_func=_normalize_depth_list,
        )

    def get_depth(
        self,
        symbol: Any,
        count: int = 5,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del count, kwargs
        return self.get_market_depth(str(symbol), extra_data=_as_extra_dict(extra_data))

    async def async_get_depth(
        self,
        symbol: Any,
        count: int = 5,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del count, kwargs
        resolved = resolve_xts_instrument(str(symbol))
        body = {
            "instruments": [
                {
                    "exchangeSegment": resolved.exchange_segment_id,
                    "exchangeInstrumentID": resolved.exchange_instrument_id,
                }
            ],
            "xtsMessageCode": 1502,
            "publishFormat": "JSON",
        }
        return await self.async_request(
            "get_depth",
            body=body,
            extra_data={"symbol_name": resolved.canonical_symbol, **_as_extra_dict(extra_data)},
            operation_kind="read",
            normalize_func=_normalize_depth_list,
        )

    def get_ohlc(
        self,
        symbol: str,
        compression: str | int,
        *,
        start_time: str | int,
        end_time: str | int,
        extra_data: Mapping[str, Any] | None = None,
    ) -> RequestData:
        """Call official `GET /apimarketdata/instruments/ohlc`."""
        resolved = resolve_xts_instrument(symbol)
        norm_comp = normalize_iifl_compression(compression)
        fmt_start = format_xts_ohlc_datetime(start_time)
        fmt_end = format_xts_ohlc_datetime(end_time)
        params: dict[str, Any] = {
            "exchangeSegment": resolved.exchange_segment_id,
            "exchangeInstrumentID": resolved.exchange_instrument_id,
            "startTime": fmt_start,
            "endTime": fmt_end,
            "compressionValue": norm_comp,
        }
        return self.request(
            "get_ohlc",
            params=params,
            extra_data={"symbol_name": resolved.canonical_symbol, **_as_extra_dict(extra_data)},
            operation_kind="read",
            normalize_func=_normalize_bar_list,
        )

    def get_kline(
        self,
        symbol: Any,
        period: str,
        count: int = 100,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        if isinstance(count, bool) or not isinstance(count, int) or count <= 0:
            raise ContractError(f"[IIFL] kline count must be a positive integer, got {count!r}")
        norm_comp = normalize_iifl_compression(period)
        default_start, default_end = compute_xts_ohlc_time_window(norm_comp, limit=count)
        return self.get_ohlc(
            str(symbol),
            norm_comp,
            start_time=kwargs.get("start_time", default_start),
            end_time=kwargs.get("end_time", default_end),
            extra_data={"limit_count": count, **_as_extra_dict(extra_data)},
        )

    async def async_get_kline(
        self,
        symbol: Any,
        period: Any,
        count: int = 100,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        if isinstance(count, bool) or not isinstance(count, int) or count <= 0:
            raise ContractError(f"[IIFL] kline count must be a positive integer, got {count!r}")
        resolved = resolve_xts_instrument(str(symbol))
        norm_comp = normalize_iifl_compression(str(period))
        default_start, default_end = compute_xts_ohlc_time_window(norm_comp, limit=count)
        params: dict[str, Any] = {
            "exchangeSegment": resolved.exchange_segment_id,
            "exchangeInstrumentID": resolved.exchange_instrument_id,
            "startTime": format_xts_ohlc_datetime(kwargs.get("start_time", default_start)),
            "endTime": format_xts_ohlc_datetime(kwargs.get("end_time", default_end)),
            "compressionValue": norm_comp,
        }
        return await self.async_request(
            "get_ohlc",
            params=params,
            extra_data={
                "symbol_name": resolved.canonical_symbol,
                "limit_count": count,
                **_as_extra_dict(extra_data),
            },
            operation_kind="read",
            normalize_func=_normalize_bar_list,
        )

    def subscribe_market_data(
        self,
        symbols: Sequence[str],
        *,
        xts_message_code: int = 1502,
    ) -> RequestData:
        """Call official `POST /apimarketdata/instruments/subscription`."""
        if isinstance(xts_message_code, bool) or xts_message_code not in VALID_XTS_MESSAGE_CODES:
            raise ContractError(f"[IIFL] Invalid xtsMessageCode {xts_message_code!r}")
        instruments = [
            {
                "exchangeSegment": (r := resolve_xts_instrument(s)).exchange_segment_id,
                "exchangeInstrumentID": r.exchange_instrument_id,
            }
            for s in symbols
            if str(s).strip()
        ]
        if not instruments:
            raise ContractError("[IIFL] subscribe_market_data requires at least 1 symbol")
        return self.request(
            "marketdata_subscribe",
            body={"instruments": instruments, "xtsMessageCode": int(xts_message_code)},
            operation_kind="read",
        )

    def unsubscribe_market_data(
        self,
        symbols: Sequence[str],
        *,
        xts_message_code: int = 1502,
    ) -> RequestData:
        """Call official `PUT /apimarketdata/instruments/subscription`."""
        if isinstance(xts_message_code, bool) or xts_message_code not in VALID_XTS_MESSAGE_CODES:
            raise ContractError(f"[IIFL] Invalid xtsMessageCode {xts_message_code!r}")
        instruments = [
            {
                "exchangeSegment": (r := resolve_xts_instrument(s)).exchange_segment_id,
                "exchangeInstrumentID": r.exchange_instrument_id,
            }
            for s in symbols
            if str(s).strip()
        ]
        if not instruments:
            raise ContractError("[IIFL] unsubscribe_market_data requires at least 1 symbol")
        return self.request(
            "marketdata_unsubscribe",
            body={"instruments": instruments, "xtsMessageCode": int(xts_message_code)},
            operation_kind="read",
        )

    def get_index_list(self, exchange_segment: str | int = "NSECM") -> RequestData:
        """Call official `GET /apimarketdata/instruments/indexlist?exchangeSegment=...`."""
        _, seg_id = normalize_xts_segment(exchange_segment)
        return self.request(
            "get_index_list",
            params={"exchangeSegment": seg_id},
            operation_kind="read",
        )

    def search_instruments(self, search_string: str) -> RequestData:
        """Call official `GET /apimarketdata/search/instruments?searchString=...`."""
        q = validate_no_control_chars(str(search_string or ""), field_name="searchString").strip()
        if not q:
            raise ContractError("[IIFL] search_instruments requires non-empty search_string")
        return self.request(
            "search_instruments",
            params={"searchString": q},
            operation_kind="read",
        )

    # ------------------------------------------------------------------
    # Interactive Order Management (`/interactive/orders*`)
    # ------------------------------------------------------------------
    def _build_place_order_body(
        self,
        *,
        symbol: str,
        side: str,
        qty: int,
        order_type: str = "LIMIT",
        product_type: str = "NRML",
        limit_price: Decimal | float | str = Decimal("0"),
        stop_price: Decimal | float | str = Decimal("0"),
        time_in_force: str = "DAY",
        disclosed_qty: int = 0,
        order_unique_identifier: str | None = None,
        api_order_source: str | None = None,
        exchange_instrument_id: int | None = None,
        client_id: str | None = None,
    ) -> tuple[str, dict[str, Any]]:
        resolved = resolve_xts_instrument(symbol, explicit_instrument_id=exchange_instrument_id)
        if isinstance(qty, bool) or not isinstance(qty, int) or qty <= 0:
            raise ContractError(f"[IIFL] orderQuantity must be a positive integer, got {qty!r}")

        side_norm = str(side or "").strip().upper()
        if side_norm not in {"BUY", "SELL"}:
            raise ContractError(f"[IIFL] Unsupported orderSide {side!r}; expected 'BUY' or 'SELL'")

        xts_otype = _ORDER_TYPE_TO_XTS.get(str(order_type or "").strip().upper())
        if xts_otype is None:
            raise ContractError(
                f"[IIFL] Unsupported orderType {order_type!r}; "
                "expected LIMIT, MARKET, STOPLIMIT, or STOPMARKET"
            )

        prod = str(product_type or "NRML").strip().upper()
        if prod not in VALID_IIFL_PRODUCT_TYPES:
            raise ContractError(
                f"[IIFL] Unsupported productType {product_type!r}; "
                f"expected one of {sorted(VALID_IIFL_PRODUCT_TYPES)}"
            )

        tif = str(time_in_force or "DAY").strip().upper()
        if tif not in VALID_IIFL_TIME_IN_FORCE:
            raise ContractError(
                f"[IIFL] Unsupported timeInForce {time_in_force!r}; expected 'DAY' or 'IOC'"
            )

        if (
            isinstance(disclosed_qty, bool)
            or not isinstance(disclosed_qty, int)
            or disclosed_qty < 0
            or disclosed_qty > qty
        ):
            raise ContractError(
                "[IIFL] disclosedQuantity must satisfy 0 <= disclosedQuantity <= orderQuantity"
            )

        lim_dec = to_decimal(limit_price, "0")
        stp_dec = to_decimal(stop_price, "0")
        if xts_otype in {"LIMIT", "STOPLIMIT"} and lim_dec <= Decimal("0"):
            raise ContractError(f"[IIFL] {xts_otype} order requires limitPrice > 0")
        if xts_otype in {"STOPMARKET", "STOPLIMIT"} and stp_dec <= Decimal("0"):
            raise ContractError(f"[IIFL] {xts_otype} order requires stopPrice > 0")
        if xts_otype == "MARKET":
            lim_dec = Decimal("0")
            stp_dec = Decimal("0")
        elif xts_otype == "LIMIT":
            stp_dec = Decimal("0")
        elif xts_otype == "STOPMARKET":
            lim_dec = Decimal("0")

        uniq_id = derive_xts_order_unique_id(order_unique_identifier)
        body: dict[str, Any] = {
            "exchangeSegment": resolved.exchange_segment,
            "exchangeInstrumentID": resolved.exchange_instrument_id,
            "productType": prod,
            "orderType": xts_otype,
            "orderSide": side_norm,
            "timeInForce": tif,
            "disclosedQuantity": disclosed_qty,
            "orderQuantity": qty,
            "limitPrice": _wire_price(lim_dec),
            "stopPrice": _wire_price(stp_dec),
            "orderUniqueIdentifier": uniq_id,
            **self._dealer_client_params(client_id),
        }
        if api_order_source is not None:
            clean_src = validate_no_control_chars(
                str(api_order_source),
                field_name="apiOrderSource",
            ).strip()
            if clean_src:
                body["apiOrderSource"] = clean_src
        return resolved.canonical_symbol, body

    def place_order(
        self,
        *,
        symbol: str,
        side: str,
        qty: int,
        order_type: str = "LIMIT",
        product_type: str = "NRML",
        limit_price: Decimal | float | str = Decimal("0"),
        stop_price: Decimal | float | str = Decimal("0"),
        time_in_force: str = "DAY",
        disclosed_qty: int = 0,
        order_unique_identifier: str | None = None,
        api_order_source: str | None = None,
        exchange_instrument_id: int | None = None,
        client_id: str | None = None,
        client_order_id: str | None = None,
    ) -> RequestData:
        """Call official `POST /interactive/orders`."""
        canon, body = self._build_place_order_body(
            symbol=symbol,
            side=side,
            qty=qty,
            order_type=order_type,
            product_type=product_type,
            limit_price=limit_price,
            stop_price=stop_price,
            time_in_force=time_in_force,
            disclosed_qty=disclosed_qty,
            order_unique_identifier=order_unique_identifier or client_order_id,
            api_order_source=api_order_source,
            exchange_instrument_id=exchange_instrument_id,
            client_id=client_id,
        )
        return self.request(
            "place_order",
            body=body,
            extra_data={"symbol_name": canon},
            operation_kind="write",
            client_order_id=client_order_id,
            normalize_func=_normalize_order_list,
        )

    def make_order(
        self,
        symbol: str,
        volume: Any,
        price: Any = None,
        order_type: str = "buy-limit",
        offset: str = "open",
        post_only: bool = False,
        client_order_id: str | None = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del offset
        if post_only:
            raise ContractError("[IIFL] IIFL Blaze XTS does not support post_only orders")
        ot_raw = str(order_type or "").strip().upper()
        if "-" in ot_raw:
            side_part, type_part = ot_raw.split("-", 1)
        else:
            side_part = str(
                kwargs.get("side")
                or (extra_data.get("side") if isinstance(extra_data, Mapping) else "BUY")
            ).upper()
            type_part = ot_raw or "LIMIT"

        qty_dec = to_decimal(volume, default=None)
        if qty_dec <= Decimal("0") or qty_dec != qty_dec.to_integral_value():
            raise ContractError(f"[IIFL] Order volume must be a positive integer, got {volume!r}")
        raw_disc = kwargs.get("disclosed_qty", 0)
        if isinstance(raw_disc, bool):
            raise ContractError("[IIFL] disclosed_qty must not be a boolean")
        if isinstance(kwargs.get("exchange_instrument_id"), bool):
            raise ContractError("[IIFL] exchange_instrument_id must not be a boolean")

        return self.place_order(
            symbol=symbol,
            side=side_part,
            qty=int(qty_dec),
            order_type=type_part,
            product_type=str(kwargs.get("product_type") or "NRML"),
            limit_price=price if price is not None else Decimal("0"),
            stop_price=kwargs.get("stop_price", Decimal("0")),
            time_in_force=str(kwargs.get("time_in_force") or "DAY"),
            disclosed_qty=int(raw_disc),
            order_unique_identifier=kwargs.get("order_unique_identifier"),
            api_order_source=kwargs.get("api_order_source"),
            exchange_instrument_id=kwargs.get("exchange_instrument_id"),
            client_id=kwargs.get("client_id"),
            client_order_id=client_order_id,
        )

    async def async_make_order(
        self,
        symbol: str,
        volume: Any,
        price: Any = None,
        order_type: str = "buy-limit",
        offset: str = "open",
        post_only: bool = False,
        client_order_id: str | None = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del offset
        if post_only:
            raise ContractError("[IIFL] IIFL Blaze XTS does not support post_only orders")
        ot_raw = str(order_type or "").strip().upper()
        if "-" in ot_raw:
            side_part, type_part = ot_raw.split("-", 1)
        else:
            side_part = str(
                kwargs.get("side")
                or (extra_data.get("side") if isinstance(extra_data, Mapping) else "BUY")
            ).upper()
            type_part = ot_raw or "LIMIT"
        qty_dec = to_decimal(volume, default=None)
        if qty_dec <= Decimal("0") or qty_dec != qty_dec.to_integral_value():
            raise ContractError(f"[IIFL] Order volume must be a positive integer, got {volume!r}")
        raw_disc = kwargs.get("disclosed_qty", 0)
        if isinstance(raw_disc, bool):
            raise ContractError("[IIFL] disclosed_qty must not be a boolean")
        if isinstance(kwargs.get("exchange_instrument_id"), bool):
            raise ContractError("[IIFL] exchange_instrument_id must not be a boolean")
        canon, body = self._build_place_order_body(
            symbol=symbol,
            side=side_part,
            qty=int(qty_dec),
            order_type=type_part,
            product_type=str(kwargs.get("product_type") or "NRML"),
            limit_price=price if price is not None else Decimal("0"),
            stop_price=kwargs.get("stop_price", Decimal("0")),
            time_in_force=str(kwargs.get("time_in_force") or "DAY"),
            disclosed_qty=int(raw_disc),
            order_unique_identifier=kwargs.get("order_unique_identifier") or client_order_id,
            api_order_source=kwargs.get("api_order_source"),
            exchange_instrument_id=kwargs.get("exchange_instrument_id"),
            client_id=kwargs.get("client_id"),
        )
        return await self.async_request(
            "place_order",
            body=body,
            extra_data={"symbol_name": canon},
            operation_kind="write",
            client_order_id=client_order_id,
            normalize_func=_normalize_order_list,
        )

    def modify_order(
        self,
        app_order_id: str | int,
        *,
        modified_product_type: str = "NRML",
        modified_order_type: str = "LIMIT",
        modified_order_quantity: int,
        modified_limit_price: Decimal | float | str = Decimal("0"),
        modified_stop_price: Decimal | float | str = Decimal("0"),
        modified_disclosed_quantity: int = 0,
        modified_time_in_force: str = "DAY",
        order_unique_identifier: str | None = None,
        symbol: str | None = None,
        client_id: str | None = None,
    ) -> RequestData:
        """Call official `PUT /interactive/orders` (atomic order modification)."""
        if isinstance(app_order_id, bool):
            raise ContractError("[IIFL] appOrderID must not be a boolean")
        oid_str = validate_no_control_chars(
            str(app_order_id if app_order_id is not None else ""),
            field_name="appOrderID",
        ).strip()
        if not oid_str:
            raise ContractError("[IIFL] modify_order requires non-empty app_order_id")
        if (
            isinstance(modified_order_quantity, bool)
            or not isinstance(modified_order_quantity, int)
            or modified_order_quantity <= 0
        ):
            raise ContractError(
                "[IIFL] modifiedOrderQuantity must be a positive integer, "
                f"got {modified_order_quantity!r}"
            )

        xts_otype = _ORDER_TYPE_TO_XTS.get(str(modified_order_type or "").strip().upper())
        if xts_otype is None:
            raise ContractError(f"[IIFL] Unsupported modifiedOrderType {modified_order_type!r}")
        prod = str(modified_product_type or "NRML").strip().upper()
        if prod not in VALID_IIFL_PRODUCT_TYPES:
            raise ContractError(f"[IIFL] Unsupported modifiedProductType {modified_product_type!r}")
        tif = str(modified_time_in_force or "DAY").strip().upper()
        if tif not in VALID_IIFL_TIME_IN_FORCE:
            raise ContractError(
                f"[IIFL] Unsupported modifiedTimeInForce {modified_time_in_force!r}"
            )

        if (
            isinstance(modified_disclosed_quantity, bool)
            or not isinstance(modified_disclosed_quantity, int)
            or modified_disclosed_quantity < 0
            or modified_disclosed_quantity > modified_order_quantity
        ):
            raise ContractError(
                "[IIFL] modifiedDisclosedQuantity must satisfy 0 <= val <= modifiedOrderQuantity"
            )

        lim_dec = to_decimal(modified_limit_price, "0")
        stp_dec = to_decimal(modified_stop_price, "0")
        if xts_otype in {"LIMIT", "STOPLIMIT"} and lim_dec <= Decimal("0"):
            raise ContractError(f"[IIFL] {xts_otype} modify_order requires modifiedLimitPrice > 0")
        if xts_otype in {"STOPMARKET", "STOPLIMIT"} and stp_dec <= Decimal("0"):
            raise ContractError(f"[IIFL] {xts_otype} modify_order requires modifiedStopPrice > 0")
        if xts_otype == "MARKET":
            lim_dec = Decimal("0")
            stp_dec = Decimal("0")
        elif xts_otype == "LIMIT":
            stp_dec = Decimal("0")
        elif xts_otype == "STOPMARKET":
            lim_dec = Decimal("0")

        app_oid_wire: int | str = int(oid_str) if oid_str.isdigit() else oid_str

        body: dict[str, Any] = {
            "appOrderID": app_oid_wire,
            "modifiedProductType": prod,
            "modifiedOrderType": xts_otype,
            "modifiedOrderQuantity": modified_order_quantity,
            "modifiedDisclosedQuantity": modified_disclosed_quantity,
            "modifiedLimitPrice": _wire_price(lim_dec),
            "modifiedStopPrice": _wire_price(stp_dec),
            "modifiedTimeInForce": tif,
            "orderUniqueIdentifier": derive_xts_order_unique_id(order_unique_identifier),
            **self._dealer_client_params(client_id),
        }
        sym_clean = self._codec.to_canonical_symbol(symbol) if symbol and symbol.strip() else ""
        return self.request(
            "modify_order",
            body=body,
            extra_data={"symbol_name": sym_clean, "target_order_id": oid_str},
            operation_kind="write",
            normalize_func=_normalize_order_list,
        )

    def cancel_order(
        self,
        symbol: Any,
        order_id: Any,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        """Call official `DELETE /interactive/orders?appOrderID=<id>&orderUniqueIdentifier=...`."""
        if isinstance(order_id, bool):
            raise ContractError("[IIFL] appOrderID must not be a boolean")
        oid_str = validate_no_control_chars(
            str(order_id if order_id is not None else ""),
            field_name="appOrderID",
        ).strip()
        if not oid_str:
            raise ContractError("[IIFL] cancel_order requires a non-empty appOrderID")
        params: dict[str, Any] = {
            "appOrderID": oid_str,
            **self._dealer_client_params(kwargs.get("client_id")),
        }
        if kwargs.get("order_unique_identifier"):
            params["orderUniqueIdentifier"] = derive_xts_order_unique_id(
                str(kwargs["order_unique_identifier"])
            )
        sym_str = str(symbol).strip() if symbol is not None else ""
        sym_clean = self._codec.to_canonical_symbol(sym_str) if sym_str else ""
        return self.request(
            "cancel_order",
            params=params,
            extra_data={
                "symbol_name": sym_clean,
                "target_order_id": oid_str,
                **_as_extra_dict(extra_data),
            },
            operation_kind="write",
            normalize_func=_normalize_order_list,
        )

    async def async_cancel_order(
        self,
        symbol: Any,
        order_id: Any,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        if isinstance(order_id, bool):
            raise ContractError("[IIFL] appOrderID must not be a boolean")
        oid_str = validate_no_control_chars(
            str(order_id if order_id is not None else ""),
            field_name="appOrderID",
        ).strip()
        if not oid_str:
            raise ContractError("[IIFL] cancel_order requires a non-empty appOrderID")
        params: dict[str, Any] = {
            "appOrderID": oid_str,
            **self._dealer_client_params(kwargs.get("client_id")),
        }
        if kwargs.get("order_unique_identifier"):
            params["orderUniqueIdentifier"] = derive_xts_order_unique_id(
                str(kwargs["order_unique_identifier"])
            )
        sym_str = str(symbol).strip() if symbol is not None else ""
        sym_clean = self._codec.to_canonical_symbol(sym_str) if sym_str else ""
        return await self.async_request(
            "cancel_order",
            params=params,
            extra_data={
                "symbol_name": sym_clean,
                "target_order_id": oid_str,
                **_as_extra_dict(extra_data),
            },
            operation_kind="write",
            normalize_func=_normalize_order_list,
        )

    def cancel_all_segment(
        self,
        exchange_segment: str = "NSECM",
        *,
        exchange_instrument_id: int = 0,
        client_id: str | None = None,
    ) -> RequestData:
        """Call official segment-scoped `POST /interactive/orders/cancelall`."""
        seg_name, _ = normalize_xts_segment(exchange_segment)
        if isinstance(exchange_instrument_id, bool) or exchange_instrument_id < 0:
            raise ContractError("[IIFL] exchangeInstrumentID for cancelall must be >= 0")
        body: dict[str, Any] = {
            "exchangeSegment": seg_name,
            "exchangeInstrumentID": int(exchange_instrument_id),
            **self._dealer_client_params(client_id),
        }
        return self.request("cancel_all_segment", body=body, operation_kind="write")

    def place_bracket_order(
        self,
        payload: Mapping[str, Any],
        *,
        client_id: str | None = None,
    ) -> RequestData:
        """Call official `POST /interactive/orders/bracket`."""
        if not isinstance(payload, Mapping) or not payload:
            raise ContractError("[IIFL] place_bracket_order requires a non-empty Mapping payload")
        body = {**self._dealer_client_params(client_id), **dict(payload)}
        return self.request("place_bracket_order", body=body, operation_kind="write")

    def modify_bracket_order(
        self,
        payload: Mapping[str, Any],
        *,
        client_id: str | None = None,
    ) -> RequestData:
        """Call official `PUT /interactive/orders/bracket`."""
        if not isinstance(payload, Mapping) or not payload:
            raise ContractError("[IIFL] modify_bracket_order requires a non-empty Mapping payload")
        body = {**self._dealer_client_params(client_id), **dict(payload)}
        return self.request("modify_bracket_order", body=body, operation_kind="write")

    def cancel_bracket_order(
        self,
        app_order_id: str | int,
        *,
        client_id: str | None = None,
    ) -> RequestData:
        """Call official `DELETE /interactive/orders/bracket?boEntryOrderId=...`."""
        if isinstance(app_order_id, bool):
            raise ContractError("[IIFL] boEntryOrderId must not be a boolean")
        oid_str = validate_no_control_chars(
            str(app_order_id if app_order_id is not None else ""),
            field_name="boEntryOrderId",
        ).strip()
        if not oid_str:
            raise ContractError("[IIFL] cancel_bracket_order requires non-empty app_order_id")
        params = {"boEntryOrderId": oid_str, **self._dealer_client_params(client_id)}
        return self.request(
            "cancel_bracket_order",
            params=params,
            operation_kind="write",
        )

    def place_cover_order(
        self,
        payload: Mapping[str, Any],
        *,
        client_id: str | None = None,
    ) -> RequestData:
        """Call official `POST /interactive/orders/cover`."""
        if not isinstance(payload, Mapping) or not payload:
            raise ContractError("[IIFL] place_cover_order requires a non-empty Mapping payload")
        body = {**self._dealer_client_params(client_id), **dict(payload)}
        return self.request("place_cover_order", body=body, operation_kind="write")

    def exit_cover_order(
        self,
        app_order_id: str | int,
        *,
        client_id: str | None = None,
    ) -> RequestData:
        """Call official `PUT /interactive/orders/cover` (`{"appOrderID": ...}`)."""
        if isinstance(app_order_id, bool):
            raise ContractError("[IIFL] appOrderID must not be a boolean")
        oid_str = validate_no_control_chars(
            str(app_order_id if app_order_id is not None else ""),
            field_name="appOrderID",
        ).strip()
        if not oid_str:
            raise ContractError("[IIFL] exit_cover_order requires non-empty app_order_id")
        oid_wire: int | str = int(oid_str) if oid_str.isdigit() else oid_str
        body = {"appOrderID": oid_wire, **self._dealer_client_params(client_id)}
        return self.request(
            "exit_cover_order",
            body=body,
            operation_kind="write",
        )

    def get_order_book(
        self,
        *,
        app_order_id: str | int | None = None,
        client_id: str | None = None,
        extra_data: Mapping[str, Any] | None = None,
    ) -> RequestData:
        """Call official `GET /interactive/orders` (Order Book or Order History)."""
        if isinstance(app_order_id, bool):
            raise ContractError("[IIFL] appOrderID must not be a boolean")
        params: dict[str, Any] = {**self._dealer_client_params(client_id)}
        target_oid: str | None = None
        if app_order_id is not None:
            checked_oid = validate_no_control_chars(
                str(app_order_id), field_name="appOrderID"
            ).strip()
            if checked_oid:
                target_oid = checked_oid
                params["appOrderID"] = target_oid
        return self.request(
            "get_orders",
            params=params or None,
            extra_data={
                "target_order_id": target_oid,
                **_as_extra_dict(extra_data),
            },
            operation_kind="read",
            normalize_func=_normalize_order_list,
        )

    def get_order_history(
        self,
        app_order_id: str | int,
        *,
        client_id: str | None = None,
        extra_data: Mapping[str, Any] | None = None,
    ) -> RequestData:
        """Call official `GET /interactive/orders?appOrderID=...`."""
        return self.get_order_book(
            app_order_id=app_order_id,
            client_id=client_id,
            extra_data=extra_data,
        )

    def query_order(
        self,
        symbol: Any,
        order_id: Any,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        sym_str = str(symbol).strip() if symbol is not None else ""
        canon = self._codec.to_canonical_symbol(sym_str) if sym_str else ""
        return self.get_order_book(
            app_order_id=str(order_id),
            client_id=kwargs.get("client_id"),
            extra_data={"symbol_name": canon, **_as_extra_dict(extra_data)},
        )

    def get_open_orders(
        self,
        symbol: Any = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        sym_str = str(symbol).strip() if symbol is not None else ""
        canon = self._codec.to_canonical_symbol(sym_str) if sym_str else ""
        return self.get_order_book(
            client_id=kwargs.get("client_id"),
            extra_data={
                "symbol_name": canon,
                "only_open": True,
                **_as_extra_dict(extra_data),
            },
        )

    def get_trade_book(
        self,
        *,
        symbol: str | None = None,
        client_id: str | None = None,
        extra_data: Mapping[str, Any] | None = None,
    ) -> RequestData:
        """Call official `GET /interactive/orders/trades`."""
        params = self._dealer_client_params(client_id) or None
        canon = self._codec.to_canonical_symbol(symbol) if symbol and symbol.strip() else ""
        return self.request(
            "get_trades",
            params=params,
            extra_data={"symbol_name": canon, **_as_extra_dict(extra_data)},
            operation_kind="read",
            normalize_func=_normalize_trade_list,
        )

    def get_deals(
        self,
        symbol: Any = None,
        count: int = 100,
        start_time: Any = None,
        end_time: Any = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del count, start_time, end_time
        sym_str = str(symbol).strip() if symbol is not None else None
        return self.get_trade_book(
            symbol=sym_str,
            client_id=kwargs.get("client_id"),
            extra_data=_as_extra_dict(extra_data),
        )
