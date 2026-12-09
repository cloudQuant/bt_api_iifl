"""Shared pure helpers for frozen IIFL Blaze XTS containers."""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base.contracts.errors import ContractError, MalformedPayloadError

from bt_api_iifl.normalization import parse_iifl_timestamp_utc, to_decimal
from bt_api_iifl.symbol_codec import lookup_symbol_by_segment_and_id, parse_iifl_symbol

__all__ = [
    "decode_iifl_json",
    "extract_xts_balance_metrics",
    "extract_xts_quote_object",
    "opt_decimal_float",
    "parse_epoch_seconds",
    "resolve_row_canonical_symbol",
    "snapshot_payload",
    "unwrap_xts_result",
]


def snapshot_payload(value: Any) -> Any:
    """Create a detached plain copy of incoming JSON mappings/lists."""
    if isinstance(value, Mapping):
        return {str(k): snapshot_payload(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [snapshot_payload(v) for v in value]
    return value


def decode_iifl_json(raw: Any, *, container_name: str) -> Any:
    """Decode JSON string/bytes or snapshot an already-parsed mapping/sequence."""
    if isinstance(raw, str | bytes):
        text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
        stripped = text.strip()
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
    """Parse XTS epoch seconds/ms or IST timestamp string into Unix epoch seconds."""
    if raw_ts is None or isinstance(raw_ts, bool):
        return None
    text = str(raw_ts).strip()
    if not text or text in {"0", "NA", "null", "None", "01-01-1980 00:00:00"}:
        return None
    return parse_iifl_timestamp_utc(raw_ts).timestamp()


def resolve_row_canonical_symbol(
    row: Mapping[str, Any],
    *,
    fallback_symbol: str | None = "",
) -> str:
    """Resolve canonical `<SEGMENT>:<SYMBOL>` from an XTS order/trade/position/quote dict."""
    seg = row.get("ExchangeSegment") or row.get("exchangeSegment")
    inst_id = (
        row.get("ExchangeInstrumentID")
        or row.get("ExchangeInstrumentId")
        or row.get("exchangeInstrumentID")
        or row.get("ExchangeNSEInstrumentId")
        or row.get("ExchangeBSEInstrumentId")
    )
    if seg is None and row.get("ExchangeNSEInstrumentId"):
        seg = "NSECM"
    elif seg is None and row.get("ExchangeBSEInstrumentId"):
        seg = "BSECM"
    hint = str(row.get("TradingSymbol") or row.get("tradingSymbol") or "").strip() or None

    if seg is not None and (inst_id is not None or hint is not None):
        with_id = inst_id if inst_id is not None else ""
        try:
            return lookup_symbol_by_segment_and_id(seg, with_id, trading_symbol_hint=hint)
        except ContractError:
            pass

    if hint:
        try:
            s, b = parse_iifl_symbol(hint if ":" in hint else f"NSECM:{hint}")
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
    """Extract canonical INR RMS balance & margin metrics from `GET /interactive/user/balance`.

    Official XTS `BalanceList` schema (`https://ttblaze.iifl.com/doc/interactive/`):
    `result.BalanceList` (or `balanceList`) -> list or dict containing `limitHeader`
    (e.g. `"ALL|ALL|ALL"`) and `limitObject.RMSSubLimits` (`rmsSubLimits`):
    - `cashAvailable`: clear cash balance in INR
    - `collateral`: pledged holdings margin collateral
    - `marginUtilized`: blocked margin for open orders & positions
    - `netMarginAvailable`: free margin available to trade
    - `unrealizedMTM` / `mtm`: unrealized mark-to-market P&L
    - `realizedMTM`: realized P&L
    """
    res = unwrap_xts_result(raw)
    rms_list: list[Mapping[str, Any]] = []

    if isinstance(res, Mapping):
        bl = (
            res.get("BalanceList") if res.get("BalanceList") is not None else res.get("balanceList")
        )
        if isinstance(bl, Mapping):
            rms_list.append(bl)
        elif isinstance(bl, list | tuple):
            rms_list.extend(r for r in bl if isinstance(r, Mapping))
        elif "RMSSubLimits" in res or "rmsSubLimits" in res or "limitObject" in res:
            rms_list.append(res)
        elif "ClientId" in res or "ClientName" in res:
            # Profile payload rather than balance payload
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
                res.get("netMarginAvailable", res.get("available_margin", res.get("cash", "0"))),
                "0",
            )
            used = max(
                Decimal("0"),
                to_decimal(res.get("marginUtilized", res.get("used_margin", "0")), "0"),
            )
            cash = to_decimal(res.get("cashAvailable", res.get("cash", str(avail))), str(avail))
            collat = to_decimal(res.get("collateral", "0"), "0")
            unrl = to_decimal(res.get("unrealizedMTM", res.get("unrealized_pnl", "0")), "0")
            rlz = to_decimal(res.get("realizedMTM", res.get("realized_pnl", "0")), "0")
            tot = to_decimal(
                res.get("total_margin", res.get("value")),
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
        rms_sub.get("cashAvailable", margin_avail_obj.get("CashMarginAvailable", "0")),
        "0",
    )
    collateral = to_decimal(
        rms_sub.get("collateral", margin_avail_obj.get("Collateral", "0")),
        "0",
    )
    used_raw = rms_sub.get("marginUtilized")
    if isinstance(used_raw, Mapping) or used_raw is None:
        used_dec = to_decimal(margin_util_obj.get("MarginUsed", "0"), "0")
    else:
        used_dec = to_decimal(used_raw, "0")
    used_margin = max(Decimal("0"), used_dec)

    net_avail_raw = rms_sub.get("netMarginAvailable")
    if net_avail_raw is not None:
        avail_margin = to_decimal(net_avail_raw, "0")
    else:
        avail_margin = max(Decimal("0"), cash_avail + collateral - used_margin)

    unrealized = to_decimal(
        rms_sub.get("unrealizedMTM", rms_sub.get("mtm", "0")),
        "0",
    )
    realized = to_decimal(rms_sub.get("realizedMTM", "0"), "0")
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
