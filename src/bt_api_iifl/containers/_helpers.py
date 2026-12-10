"""Shared pure helpers for frozen IIFL Blaze XTS containers."""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base.contracts.errors import ContractError, MalformedPayloadError

from bt_api_iifl.normalization import (
    MAX_XTS_TEXT_PAYLOAD_BYTES,
    to_decimal,
    try_parse_iifl_timestamp_utc,
)
from bt_api_iifl.symbol_codec import lookup_symbol_by_segment_and_id, parse_iifl_symbol

__all__ = [
    "decode_iifl_json",
    "extract_xts_balance_metrics",
    "extract_xts_quote_object",
    "first_positive_decimal",
    "first_present",
    "has_explicit_xts_balance_mtm",
    "opt_decimal_float",
    "parse_epoch_seconds",
    "positive_inst_id",
    "resolve_row_canonical_symbol",
    "snapshot_payload",
    "unwrap_xts_result",
    "validate_ohlcv_envelope",
]


def snapshot_payload(value: Any) -> Any:
    """Create a detached plain copy of incoming JSON mappings/lists."""
    if isinstance(value, Mapping):
        return {str(k): snapshot_payload(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [snapshot_payload(v) for v in value]
    return value


def first_present(mapping: Mapping[str, Any], *keys: str) -> Any:
    """Return the first non-None, non-blank value among `keys` in `mapping`."""
    for key in keys:
        if key not in mapping:
            continue
        val = mapping[key]
        if val is None:
            continue
        if isinstance(val, str) and not val.strip():
            continue
        return val
    return None


def first_positive_decimal(mapping: Mapping[str, Any], *keys: str) -> Decimal:
    """Return the first strictly positive `Decimal` (`> 0`) among `keys`, skipping `'0.00'`."""
    for key in keys:
        if key not in mapping:
            continue
        val = mapping[key]
        if val is None or isinstance(val, bool):
            continue
        if isinstance(val, str) and not val.strip():
            continue
        dec = to_decimal(val, "0")
        if dec > Decimal("0"):
            return dec
    return Decimal("0")


def validate_ohlcv_envelope(
    open_px: Decimal | float | None,
    high_px: Decimal | float | None,
    low_px: Decimal | float | None,
    close_px: Decimal | float | None,
    volume: Decimal | float | None,
) -> bool:
    """Return True iff OHLCV values form a valid positive price envelope with non-negative vol."""
    if open_px is None or high_px is None or low_px is None or close_px is None:
        return False
    if open_px <= 0 or high_px <= 0 or low_px <= 0 or close_px <= 0:
        return False
    if high_px < max(open_px, close_px, low_px) or low_px > min(open_px, close_px, high_px):
        return False
    return not (volume is not None and volume < 0)


def positive_inst_id(raw: Any) -> int | None:
    """Return positive integer instrument ID, rejecting `None`, `bool`, `0`, `'0'`, or negatives."""
    if raw is None or isinstance(raw, bool):
        return None
    text = str(raw).strip()
    if not text or not text.isdigit():
        return None
    val = int(text)
    return val if val > 0 else None


def decode_iifl_json(
    raw: Any,
    *,
    container_name: str,
    max_bytes: int = MAX_XTS_TEXT_PAYLOAD_BYTES,
) -> Any:
    """Decode JSON string/bytes or snapshot an already-parsed mapping/sequence."""
    if isinstance(raw, bytes):
        if len(raw) > max_bytes:
            raise MalformedPayloadError(
                f"[IIFL] {container_name} payload exceeds max_bytes limit ({max_bytes} bytes)"
            )
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise MalformedPayloadError(
                f"[IIFL] {container_name} received invalid UTF-8 payload: {exc}"
            ) from exc
        raw = text
    if isinstance(raw, str):
        if len(raw) > max_bytes or (
            len(raw) * 4 > max_bytes and len(raw.encode("utf-8")) > max_bytes
        ):
            raise MalformedPayloadError(
                f"[IIFL] {container_name} payload exceeds max_bytes limit ({max_bytes} bytes)"
            )
        stripped = raw.strip()
        # Allow raw pipe-delimited XTS OHLC or Master rows when passed as string
        if "|" in stripped and not stripped.startswith(("{", "[")):
            return stripped
        try:
            parsed = json.loads(stripped)
        except Exception as exc:
            raise MalformedPayloadError(
                f"[IIFL] {container_name} received malformed JSON payload: {exc}"
            ) from exc
        return snapshot_payload(parsed)
    if isinstance(raw, Mapping | list | tuple):
        return snapshot_payload(raw)
    raise MalformedPayloadError(
        f"[IIFL] {container_name} expected JSON str or Mapping/list, got {type(raw).__name__}"
    )


def unwrap_xts_result(raw: Any) -> Any:
    """Unwrap XTS `{"type": "success", "result": ...}` (or single-element list wrapper)."""
    if (
        isinstance(raw, list | tuple)
        and len(raw) == 1
        and isinstance(raw[0], Mapping)
        and "result" in raw[0]
        and "type" in raw[0]
    ):
        return raw[0]["result"]
    if isinstance(raw, Mapping) and "result" in raw:
        return raw["result"]
    return raw


def opt_decimal_float(raw: Any) -> float | None:
    """Convert numeric field to finite `float` via `Decimal`, or `None` if absent."""
    if raw is None or isinstance(raw, bool):
        return None
    text = str(raw).strip()
    if not text:
        return None
    dec = to_decimal(text, default=None)
    val = float(dec)
    return val if math.isfinite(val) else None


def parse_epoch_seconds(raw_ts: Any) -> float | None:
    """Parse XTS epoch seconds/ms/fractional or IST timestamp string into Unix epoch seconds."""
    parsed = try_parse_iifl_timestamp_utc(raw_ts)
    return parsed.timestamp() if parsed is not None else None


def resolve_row_canonical_symbol(
    row: Mapping[str, Any],
    *,
    fallback_symbol: str | None = "",
) -> str:
    """Resolve canonical `<SEGMENT>:<SYMBOL>` from an XTS order/trade/position/quote dict."""
    seg = first_present(row, "ExchangeSegment", "exchangeSegment")
    direct_id = (
        positive_inst_id(row.get("ExchangeInstrumentID"))
        or positive_inst_id(row.get("ExchangeInstrumentId"))
        or positive_inst_id(row.get("exchangeInstrumentID"))
    )
    nse_id = positive_inst_id(row.get("ExchangeNSEInstrumentId"))
    bse_id = positive_inst_id(row.get("ExchangeBSEInstrumentId"))
    inst_id = direct_id or nse_id or bse_id

    if seg is None:
        if nse_id is not None:
            seg = "NSECM"
        elif bse_id is not None:
            seg = "BSECM"
    hint_val = first_present(row, "TradingSymbol", "tradingSymbol")
    hint = str(hint_val).strip() if hint_val is not None else None

    if seg is not None and (inst_id is not None or hint is not None):
        with_id: int | str = inst_id if inst_id is not None else ""
        try:
            return lookup_symbol_by_segment_and_id(seg, with_id, trading_symbol_hint=hint)
        except ContractError:
            pass

    if hint:
        try:
            default_seg = "BSECM" if (bse_id is not None and nse_id is None) else "NSECM"
            s, b = parse_iifl_symbol(hint if ":" in hint else f"{default_seg}:{hint}")
            return f"{s}:{b}"
        except ContractError:
            pass

    if fallback_symbol and str(fallback_symbol).strip():
        try:
            s, b = parse_iifl_symbol(fallback_symbol)
            return f"{s}:{b}"
        except ContractError:
            return str(fallback_symbol).strip()
    return ""


def _parse_quote_item(item: Any) -> Mapping[str, Any] | None:
    if isinstance(item, Mapping):
        return item
    if isinstance(item, str) and item.strip().startswith("{"):
        try:
            parsed = json.loads(item)
        except Exception:
            return None
        if isinstance(parsed, Mapping):
            return parsed
    return None


def extract_xts_quote_object(
    raw: Any,
    *,
    target_symbol: str | None = None,
) -> Mapping[str, Any]:
    """Extract a decoded XTS quote object from `result.listQuotes` (JSON strings or dicts)."""
    unwrapped = unwrap_xts_result(raw)
    candidates: list[Mapping[str, Any]] = []

    if isinstance(unwrapped, Mapping):
        list_quotes = unwrapped.get("listQuotes")
        if isinstance(list_quotes, list | tuple):
            for entry in list_quotes:
                parsed_item = _parse_quote_item(entry)
                if parsed_item is not None:
                    candidates.append(parsed_item)
        elif "Touchline" in unwrapped or "LastTradedPrice" in unwrapped or "Bids" in unwrapped:
            candidates.append(unwrapped)
        else:
            parsed_str = _parse_quote_item(unwrapped.get("quote"))
            if parsed_str is not None:
                candidates.append(parsed_str)
    elif isinstance(unwrapped, list | tuple):
        for entry in unwrapped:
            parsed_item = _parse_quote_item(entry)
            if parsed_item is not None:
                candidates.append(parsed_item)
    elif isinstance(unwrapped, str):
        parsed_item = _parse_quote_item(unwrapped)
        if parsed_item is not None:
            candidates.append(parsed_item)

    if not candidates:
        return {}

    if target_symbol and str(target_symbol).strip():
        try:
            want_seg, want_body = parse_iifl_symbol(target_symbol)
            want_canon = f"{want_seg}:{want_body}"
        except ContractError:
            want_canon = str(target_symbol).strip().upper()
        for cand in candidates:
            cand_canon = resolve_row_canonical_symbol(cand)
            if cand_canon and cand_canon.upper() == want_canon:
                return cand

    return candidates[0]


def extract_xts_balance_metrics(raw: Any) -> dict[str, Decimal]:
    """Extract canonical INR RMS balance & margin metrics from `GET /interactive/user/balance`."""
    res = unwrap_xts_result(raw)
    rms_list: list[Mapping[str, Any]] = []

    if isinstance(res, Mapping):
        bl = first_present(res, "BalanceList", "balanceList")
        if isinstance(bl, Mapping):
            rms_list.append(bl)
        elif isinstance(bl, list | tuple):
            rms_list.extend(r for r in bl if isinstance(r, Mapping))
        elif "RMSSubLimits" in res or "rmsSubLimits" in res or "limitObject" in res:
            rms_list.append(res)
        elif "ClientId" in res or "ClientName" in res:
            return {
                "total_margin": Decimal("0"),
                "available_margin": Decimal("0"),
                "used_margin": Decimal("0"),
                "cash_available": Decimal("0"),
                "collateral": Decimal("0"),
                "realized_pnl": Decimal("0"),
                "unrealized_pnl": Decimal("0"),
            }
        else:
            avail = to_decimal(
                first_present(res, "netMarginAvailable", "available_margin", "cash"),
                "0",
            )
            used = max(
                Decimal("0"),
                to_decimal(first_present(res, "marginUtilized", "used_margin"), "0"),
            )
            cash = to_decimal(first_present(res, "cashAvailable", "cash"), str(avail))
            collat = to_decimal(first_present(res, "collateral"), "0")
            unrl = to_decimal(first_present(res, "unrealizedMTM", "unrealized_pnl"), "0")
            rlz = to_decimal(first_present(res, "realizedMTM", "realized_pnl"), "0")
            tot = to_decimal(
                first_present(res, "total_margin", "value"),
                str(avail + used),
            )
            return {
                "total_margin": tot,
                "available_margin": avail,
                "used_margin": used,
                "cash_available": cash,
                "collateral": collat,
                "realized_pnl": rlz,
                "unrealized_pnl": unrl,
            }
    elif isinstance(res, list | tuple):
        rms_list.extend(r for r in res if isinstance(r, Mapping))

    chosen_entry: Mapping[str, Any] = {}
    for entry in rms_list:
        hdr = str(entry.get("limitHeader") or "").strip().upper()
        if hdr.startswith("ALL"):
            chosen_entry = entry
            break
    if not chosen_entry and rms_list:
        chosen_entry = rms_list[0]

    raw_lim = chosen_entry.get("limitObject")
    lim_obj: Mapping[str, Any] = raw_lim if isinstance(raw_lim, Mapping) else chosen_entry
    raw_rms = lim_obj.get("RMSSubLimits")
    raw_rms_low = lim_obj.get("rmsSubLimits")
    if isinstance(raw_rms, Mapping):
        rms_sub: Mapping[str, Any] = raw_rms
    elif isinstance(raw_rms_low, Mapping):
        rms_sub = raw_rms_low
    else:
        rms_sub = lim_obj
    raw_ma = lim_obj.get("marginAvailable")
    margin_avail_obj: Mapping[str, Any] = raw_ma if isinstance(raw_ma, Mapping) else {}
    raw_mu = lim_obj.get("marginUtilized")
    margin_util_obj: Mapping[str, Any] = raw_mu if isinstance(raw_mu, Mapping) else {}

    cash_avail = to_decimal(
        first_present(rms_sub, "cashAvailable")
        if first_present(rms_sub, "cashAvailable") is not None
        else first_present(margin_avail_obj, "CashMarginAvailable"),
        "0",
    )
    collateral = to_decimal(
        first_present(rms_sub, "collateral")
        if first_present(rms_sub, "collateral") is not None
        else first_present(margin_avail_obj, "Collateral"),
        "0",
    )
    used_raw = rms_sub.get("marginUtilized")
    if isinstance(used_raw, Mapping) or used_raw is None:
        used_dec = to_decimal(first_present(margin_util_obj, "MarginUsed"), "0")
    else:
        used_dec = to_decimal(used_raw, "0")
    used_margin = max(Decimal("0"), used_dec)

    net_avail_raw = first_present(rms_sub, "netMarginAvailable")
    if net_avail_raw is not None:
        avail_margin = to_decimal(net_avail_raw, "0")
    else:
        avail_margin = max(Decimal("0"), cash_avail + collateral - used_margin)

    unrealized = to_decimal(first_present(rms_sub, "unrealizedMTM", "mtm"), "0")
    realized = to_decimal(first_present(rms_sub, "realizedMTM"), "0")
    total_margin = avail_margin + used_margin

    return {
        "total_margin": total_margin,
        "available_margin": avail_margin,
        "used_margin": used_margin,
        "cash_available": cash_avail,
        "collateral": collateral,
        "realized_pnl": realized,
        "unrealized_pnl": unrealized,
    }


def has_explicit_xts_balance_mtm(raw: Any) -> bool:
    """Return True if XTS `/user/balance` explicitly provided an unrealized MTM field."""
    res = unwrap_xts_result(raw)
    rms_list: list[Mapping[str, Any]] = []
    if isinstance(res, Mapping):
        bl = first_present(res, "BalanceList", "balanceList")
        if isinstance(bl, Mapping):
            rms_list.append(bl)
        elif isinstance(bl, list | tuple):
            rms_list.extend(r for r in bl if isinstance(r, Mapping))
        elif "RMSSubLimits" in res or "rmsSubLimits" in res or "limitObject" in res:
            rms_list.append(res)
        else:
            return first_present(res, "unrealizedMTM", "unrealized_pnl", "mtm") is not None
    elif isinstance(res, list | tuple):
        rms_list.extend(r for r in res if isinstance(r, Mapping))

    if not rms_list:
        return False
    chosen_entry: Mapping[str, Any] = {}
    for entry in rms_list:
        hdr = str(entry.get("limitHeader") or "").strip().upper()
        if hdr.startswith("ALL"):
            chosen_entry = entry
            break
    if not chosen_entry:
        chosen_entry = rms_list[0]
    raw_lim = chosen_entry.get("limitObject")
    lim_obj: Mapping[str, Any] = raw_lim if isinstance(raw_lim, Mapping) else chosen_entry
    raw_rms = lim_obj.get("RMSSubLimits")
    raw_rms_low = lim_obj.get("rmsSubLimits")
    if isinstance(raw_rms, Mapping):
        rms_sub: Mapping[str, Any] = raw_rms
    elif isinstance(raw_rms_low, Mapping):
        rms_sub = raw_rms_low
    else:
        rms_sub = lim_obj
    return first_present(rms_sub, "unrealizedMTM", "mtm") is not None
