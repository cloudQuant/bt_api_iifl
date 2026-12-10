"""Decimal normalization, IST timestamps, OHLC compression codes, and XTS order ID rules.

Grounded verbatim in official IIFL Blaze XTS documentation:
- Interactive Orders (`POST/PUT/DELETE /interactive/orders`):
  - `orderUniqueIdentifier`: string up to **20 characters** (`[A-Za-z0-9_-]{1,20}`), echoed back in
    order placement/modify acks and stored in `OrderUniqueIdentifier`.
  - `orderType`: `"LIMIT"`, `"MARKET"`, `"STOPLIMIT"`, `"STOPMARKET"`.
  - `productType`: `"NRML"`, `"MIS"`, `"CNC"`, `"CO"`, `"BO"`.
  - `timeInForce`: `"DAY"`, `"IOC"`.
- Historical OHLC Candles (`GET /apimarketdata/instruments/ohlc`):
  - `startTime` & `endTime` formatted in IST (`MMM DD YYYY HHMMSS`, e.g. `"Dec 10 2026 091500"`).
  - `compressionValue`: integer seconds (`60` = 1m, `120` = 2m, `180` = 3m, `300` = 5m,
    `600` = 10m, `900` = 15m, `1800` = 30m, `3600` = 1h, `7200` = 2h, `14400` = 4h) or `"D"` (1d).
  - `result.dataReponse` (note official XTS spelling without second `'s'`!): comma-separated
    pipe-delimited candles `"timestamp|open|high|low|close|volume|oi|,..."`.
"""

from __future__ import annotations

import hashlib
import io
import re
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any
from zoneinfo import ZoneInfo

from bt_api_base.contracts.errors import (
    ContractError,
    MalformedPayloadError,
    UnsupportedQuantityConversionError,
)
from bt_api_base.contracts.models import InstrumentSpec, OrderRequest
from bt_api_base.contracts.plugins import VenueNormalizationSpec

_IST = ZoneInfo("Asia/Kolkata")
_UNIQUE_ID_RE = re.compile(r"^[A-Za-z0-9_\-]{1,20}$")

IIFL_MAX_ORDER_UNIQUE_ID_LEN = 20
MAX_XTS_TEXT_PAYLOAD_BYTES = 32 * 1024 * 1024
MAX_XTS_OHLC_CANDLES = 100_000
ALLOWED_IIFL_QUANTITY_UNITS: frozenset[str] = frozenset({"shares", "lots", "contracts", "base"})

# Canonical timeframe -> official XTS `/apimarketdata/instruments/ohlc` `compressionValue`
IIFL_KLINE_COMPRESSIONS: dict[str, str] = {
    "1s": "1",
    "1m": "60",
    "1min": "60",
    "60": "60",
    "2m": "120",
    "120": "120",
    "3m": "180",
    "180": "180",
    "5m": "300",
    "5min": "300",
    "300": "300",
    "10m": "600",
    "600": "600",
    "15m": "900",
    "15min": "900",
    "900": "900",
    "30m": "1800",
    "30min": "1800",
    "1800": "1800",
    "1h": "3600",
    "60m": "3600",
    "3600": "3600",
    "2h": "7200",
    "120m": "7200",
    "7200": "7200",
    "4h": "14400",
    "240m": "14400",
    "14400": "14400",
    "1d": "D",
    "d": "D",
    "day": "D",
    "86400": "D",
}

_COMPRESSION_STEP_SECONDS: dict[str, int] = {
    "1": 1,
    "60": 60,
    "120": 120,
    "180": 180,
    "300": 300,
    "600": 600,
    "900": 900,
    "1800": 1800,
    "3600": 3600,
    "7200": 7200,
    "14400": 14400,
    "D": 86400,
}

_IST_DATETIME_FORMATS: tuple[str, ...] = (
    "%d-%m-%Y %H:%M:%S",
    "%d-%b-%Y %H:%M:%S",
    "%b %d %Y %H%M%S",
    "%b %d %Y %H:%M:%S",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%dT%H:%M:%S",
    "%d/%m/%Y %H:%M:%S",
    "%d-%m-%Y",
    "%Y-%m-%d",
)

__all__ = [
    "ALLOWED_IIFL_QUANTITY_UNITS",
    "IIFL_KLINE_COMPRESSIONS",
    "IIFL_MAX_ORDER_UNIQUE_ID_LEN",
    "MAX_IIFL_DECIMAL_EXPONENT",
    "MAX_IIFL_DECIMAL_STR_LEN",
    "MAX_XTS_OHLC_CANDLES",
    "MAX_XTS_TEXT_PAYLOAD_BYTES",
    "build_iifl_normalization_spec",
    "compute_xts_ohlc_time_window",
    "derive_xts_order_unique_id",
    "format_xts_ohlc_datetime",
    "is_fill_after_cursor",
    "natural_fill_id_key",
    "normalize_iifl_compression",
    "parse_iifl_fills_cursor",
    "parse_iifl_timestamp_utc",
    "parse_xts_ohlc_data_response",
    "resolve_iifl_order_qty",
    "to_decimal",
    "try_parse_iifl_timestamp_utc",
    "validate_iifl_decimal_bounds",
    "validate_iifl_quantity_unit",
]

MAX_IIFL_DECIMAL_STR_LEN = 64
MAX_IIFL_DECIMAL_EXPONENT = 28

_NUMERIC_EPOCH_RE = re.compile(r"^\d+(?:\.\d+)?$")
_NATURAL_CHUNK_RE = re.compile(r"(\d+)")


def build_iifl_normalization_spec() -> VenueNormalizationSpec:
    """Declarative normalization spec for `IIFL___STK`."""
    return VenueNormalizationSpec(
        venue="IIFL",
        market_type="STK",
        default_quantity_unit="shares",
        requires_explicit_close_offset=False,
        supports_client_order_id=True,
    )


def validate_iifl_decimal_bounds(dec: Decimal, *, raw: Any = None) -> Decimal:
    """Reject non-finite or astronomical-exponent `Decimal` values before `%` / integral ops."""
    shown = dec if raw is None else raw
    if not dec.is_finite():
        raise ContractError(f"[IIFL] Non-finite numeric value {shown!r}")
    exp = dec.as_tuple().exponent
    if (
        not isinstance(exp, int)
        or abs(exp) > MAX_IIFL_DECIMAL_EXPONENT
        or abs(dec.adjusted()) > MAX_IIFL_DECIMAL_EXPONENT
    ):
        raise ContractError(
            f"[IIFL] Numeric value {shown!r} exceeds maximum supported precision/magnitude"
        )
    return dec


def to_decimal(raw: Any, default: str | None = "0") -> Decimal:
    """Convert numeric/string input to exact finite bounded `Decimal` without float drift."""
    if raw is None or isinstance(raw, bool):
        if default is None:
            raise ContractError(f"[IIFL] Cannot convert {raw!r} to Decimal")
        return Decimal(default)
    if isinstance(raw, Decimal):
        return validate_iifl_decimal_bounds(raw, raw=raw)
    if isinstance(raw, int):
        if raw.bit_length() > 96:
            raise ContractError(f"[IIFL] Integer {raw!r} exceeds maximum supported magnitude")
        return validate_iifl_decimal_bounds(Decimal(raw), raw=raw)
    text = str(raw) if isinstance(raw, float) else str(raw).strip()
    if not text:
        if default is None:
            raise ContractError("[IIFL] Empty string cannot convert to Decimal")
        return Decimal(default)
    if len(text) > MAX_IIFL_DECIMAL_STR_LEN:
        raise ContractError(
            f"[IIFL] Decimal string exceeds {MAX_IIFL_DECIMAL_STR_LEN} characters"
        )
    try:
        dec = Decimal(text)
    except InvalidOperation as exc:
        if default is None:
            raise ContractError(f"[IIFL] Invalid Decimal text {raw!r}") from exc
        return Decimal(default)
    return validate_iifl_decimal_bounds(dec, raw=raw)


def try_parse_iifl_timestamp_utc(raw_ts: Any) -> datetime | None:
    """Strictly parse XTS epoch (int/float/fractional str) or IST datetime into UTC, or None."""
    if raw_ts is None or isinstance(raw_ts, bool):
        return None
    if isinstance(raw_ts, datetime):
        if raw_ts.tzinfo is None:
            return raw_ts.replace(tzinfo=_IST).astimezone(UTC)
        return raw_ts.astimezone(UTC)

    if isinstance(raw_ts, int | float):
        val = float(raw_ts)
        if val <= 0 or val != val or val == float("inf"):
            return None
        if val > 10_000_000_000:
            val /= 1000.0
        return datetime.fromtimestamp(val, tz=UTC)

    text = str(raw_ts).strip()
    if not text or text in {"0", "NA", "null", "None", "01-01-1980 00:00:00"}:
        return None

    if _NUMERIC_EPOCH_RE.match(text):
        val = float(text)
        if val <= 0 or val != val or val == float("inf"):
            return None
        if val > 10_000_000_000:
            val /= 1000.0
        return datetime.fromtimestamp(val, tz=UTC)

    for fmt in _IST_DATETIME_FORMATS:
        try:
            naive = datetime.strptime(text, fmt)
            return naive.replace(tzinfo=_IST).astimezone(UTC)
        except ValueError:
            continue

    try:
        iso_dt = datetime.fromisoformat(text)
        if iso_dt.tzinfo is None:
            return iso_dt.replace(tzinfo=_IST).astimezone(UTC)
        return iso_dt.astimezone(UTC)
    except ValueError:
        return None


def parse_iifl_timestamp_utc(raw_ts: Any) -> datetime:
    """Parse XTS Unix epoch seconds/ms or IST datetime strings (`14-05-2021 11:17:29`) into UTC."""
    parsed = try_parse_iifl_timestamp_utc(raw_ts)
    return parsed if parsed is not None else datetime.now(UTC)


def normalize_iifl_compression(timeframe: str | int) -> str:
    """Normalize timeframe string/seconds into official XTS OHLC `compressionValue`."""
    raw = str(timeframe or "").strip()
    if not raw:
        raise ContractError("[IIFL] OHLC timeframe/compressionValue must not be empty")
    mapped = IIFL_KLINE_COMPRESSIONS.get(raw.lower())
    if mapped is not None:
        return mapped
    if raw.upper() == "D":
        return "D"
    raise ContractError(
        f"[IIFL] Unsupported OHLC timeframe/compressionValue {timeframe!r}; "
        "expected one of 1m(60), 2m(120), 3m(180), 5m(300), 10m(600), 15m(900), "
        "30m(1800), 1h(3600), 2h(7200), 4h(14400), 1d(D)"
    )


def format_xts_ohlc_datetime(dt_or_str: datetime | str | int) -> str:
    """Format a datetime/epoch/str into official XTS OHLC IST `'MMM DD YYYY HHMMSS'`."""
    if isinstance(dt_or_str, str):
        cleaned = dt_or_str.strip()
        # Preserve already-formatted XTS date strings like "Dec 10 2026 091500"
        try:
            datetime.strptime(cleaned, "%b %d %Y %H%M%S")
            return cleaned
        except ValueError:
            pass
    utc_dt = parse_iifl_timestamp_utc(dt_or_str)
    ist_dt = utc_dt.astimezone(_IST)
    return ist_dt.strftime("%b %d %Y %H%M%S")


def compute_xts_ohlc_time_window(
    compression: str,
    *,
    limit: int = 100,
    now_utc: datetime | None = None,
) -> tuple[str, str]:
    """Compute `(startTime, endTime)` in XTS `'MMM DD YYYY HHMMSS'` IST format."""
    norm = normalize_iifl_compression(compression)
    now = now_utc or datetime.now(UTC)
    step_sec = _COMPRESSION_STEP_SECONDS.get(norm, 60)
    lookback_sec = min(max(step_sec * max(1, limit) * 4, 86400 * 3), 86400 * 365)
    start_utc = now - timedelta(seconds=lookback_sec)
    return format_xts_ohlc_datetime(start_utc), format_xts_ohlc_datetime(now)


def _enforce_text_payload_bound(text: str, *, max_bytes: int, context: str) -> None:
    if len(text) > max_bytes or (
        len(text) * 4 > max_bytes and len(text.encode("utf-8")) > max_bytes
    ):
        raise MalformedPayloadError(
            f"[IIFL] {context} payload exceeds max_bytes limit ({max_bytes} bytes)"
        )


def parse_xts_ohlc_data_response(
    raw_data: Any,
    *,
    max_candles: int = MAX_XTS_OHLC_CANDLES,
    max_bytes: int = MAX_XTS_TEXT_PAYLOAD_BYTES,
) -> list[list[str]]:
    """Parse XTS `result.dataReponse` pipe-delimited string (`ts|o|h|l|c|v|oi|,`) into rows."""
    if max_candles <= 0 or max_bytes <= 0:
        raise ContractError("[IIFL] OHLC payload bounds must be positive integers")

    if isinstance(raw_data, Mapping):
        res = raw_data.get("result")
        if isinstance(res, Mapping):
            inner = (
                res.get("dataReponse")
                if res.get("dataReponse") is not None
                else res.get("dataResponse")
            )
            return parse_xts_ohlc_data_response(
                inner,
                max_candles=max_candles,
                max_bytes=max_bytes,
            )
        if "dataReponse" in raw_data or "dataResponse" in raw_data:
            inner_top = (
                raw_data.get("dataReponse")
                if raw_data.get("dataReponse") is not None
                else raw_data.get("dataResponse")
            )
            return parse_xts_ohlc_data_response(
                inner_top,
                max_candles=max_candles,
                max_bytes=max_bytes,
            )
        if isinstance(raw_data.get("candles"), list):
            return parse_xts_ohlc_data_response(
                raw_data["candles"],
                max_candles=max_candles,
                max_bytes=max_bytes,
            )
        return []

    if isinstance(raw_data, list | tuple):
        rows_out: list[list[str]] = []
        for item in raw_data:
            remaining = max_candles - len(rows_out)
            if isinstance(item, str):
                if not item.strip():
                    continue
                if remaining <= 0:
                    raise MalformedPayloadError(
                        f"[IIFL] OHLC response exceeds max_candles limit ({max_candles})"
                    )
                rows_out.extend(
                    parse_xts_ohlc_data_response(
                        item,
                        max_candles=remaining,
                        max_bytes=max_bytes,
                    )
                )
            elif isinstance(item, list | tuple) and len(item) >= 6:
                if remaining <= 0:
                    raise MalformedPayloadError(
                        f"[IIFL] OHLC response exceeds max_candles limit ({max_candles})"
                    )
                rows_out.append([str(x) for x in item[:7]])
        return rows_out

    if not isinstance(raw_data, str):
        return []
    _enforce_text_payload_bound(raw_data, max_bytes=max_bytes, context="OHLC dataReponse")
    cleaned = raw_data.strip()
    if not cleaned:
        return []

    out: list[list[str]] = []
    for raw_line in io.StringIO(cleaned):
        for chunk in raw_line.split(","):
            part = chunk.strip().strip("|")
            if not part:
                continue
            cols = [c.strip() for c in part.split("|")]
            if len(cols) >= 6:
                if len(out) >= max_candles:
                    raise MalformedPayloadError(
                        f"[IIFL] OHLC response exceeds max_candles limit ({max_candles})"
                    )
                out.append(cols[:7])
    return out


def validate_iifl_quantity_unit(route: str, request: OrderRequest) -> None:
    """Validate `OrderRequest.quantity_unit` on `IIFL___STK`."""
    if request.quantity_unit not in ALLOWED_IIFL_QUANTITY_UNITS:
        raise UnsupportedQuantityConversionError(
            f"[{route}] Unsupported quantity_unit={request.quantity_unit!r}; "
            f"expected one of {sorted(ALLOWED_IIFL_QUANTITY_UNITS)}"
        )


def resolve_iifl_order_qty(
    request: OrderRequest,
    spec: InstrumentSpec | None = None,
) -> tuple[int, Decimal]:
    """Convert `OrderRequest` quantity into exact XTS integer `orderQuantity`."""
    lot_size = spec.lot_size if spec is not None and spec.lot_size > Decimal("0") else Decimal("1")
    qty = validate_iifl_decimal_bounds(request.quantity, raw=request.quantity)
    if qty <= Decimal("0"):
        raise ContractError("[IIFL] Order quantity must be > 0")
    if qty != qty.to_integral_value():
        raise ContractError(f"[IIFL] IIFL XTS orderQuantity must be a positive integer, got {qty}")

    if request.quantity_unit == "lots":
        wire_dec = validate_iifl_decimal_bounds(qty * lot_size, raw=qty)
        if wire_dec != wire_dec.to_integral_value():
            raise ContractError(f"[IIFL] Computed wire orderQuantity {wire_dec} is not an integer")
        if spec is not None and spec.max_qty is not None and wire_dec > spec.max_qty:
            raise ContractError(
                f"[IIFL] Order quantity {wire_dec} exceeds FreezeQty {spec.max_qty}"
            )
        return int(wire_dec), wire_dec

    if (qty % lot_size) != Decimal("0"):
        raise ContractError(
            f"[IIFL] Order quantity {qty} must be an integer multiple of LotSize {lot_size}"
        )
    if spec is not None and spec.max_qty is not None and qty > spec.max_qty:
        raise ContractError(f"[IIFL] Order quantity {qty} exceeds FreezeQty {spec.max_qty}")
    return int(qty), qty


def derive_xts_order_unique_id(
    client_order_id: str | None,
    *,
    explicit_unique_id: str | None = None,
) -> str:
    """Derive a valid XTS `orderUniqueIdentifier` (`<= 20` chars `[A-Za-z0-9_-]`)."""
    if explicit_unique_id is not None:
        raw_exp = str(explicit_unique_id)
        for ch in raw_exp:
            if ord(ch) < 32 or ord(ch) == 127:
                raise ContractError(
                    "[IIFL] orderUniqueIdentifier contains forbidden ASCII control character"
                )
        if raw_exp.strip():
            cleaned = raw_exp.strip()
            if not _UNIQUE_ID_RE.match(cleaned):
                raise ContractError(
                    "[IIFL] orderUniqueIdentifier must be 1..20 ASCII [A-Za-z0-9_-] characters, "
                    f"got {explicit_unique_id!r}"
                )
            return cleaned

    if client_order_id is not None:
        for ch in str(client_order_id):
            if ord(ch) < 32 or ord(ch) == 127:
                raise ContractError(
                    "[IIFL] client_order_id contains forbidden ASCII control character"
                )
    if not client_order_id or not client_order_id.strip():
        return "btapi-default"
    raw = client_order_id.strip()
    if _UNIQUE_ID_RE.match(raw):
        return raw
    return "BT" + hashlib.sha256(raw.encode("utf-8")).hexdigest()[:18].upper()


def natural_fill_id_key(fill_id: str) -> tuple[tuple[int, int, str], ...]:
    """Total-order natural sort key for numeric (`99 < 100`) & mixed (`EXEC9 < EXEC10`) IDs."""
    text = str(fill_id or "").strip()
    if not text:
        return ((1, 0, ""),)
    out: list[tuple[int, int, str]] = []
    for chunk in _NATURAL_CHUNK_RE.split(text):
        if not chunk:
            continue
        if chunk.isdigit():
            out.append((0, int(chunk), chunk))
        else:
            out.append((1, 0, chunk))
    return tuple(out) if out else ((1, 0, text),)


def parse_iifl_fills_cursor(cursor: str | None) -> tuple[int, str]:
    """Parse `<epoch_ms>:<fill_id>` cursor for monotonic fill pagination."""
    if cursor is None:
        return (0, "")
    raw_cursor = str(cursor)
    for ch in raw_cursor:
        if ord(ch) < 32 or ord(ch) == 127:
            raise ContractError("[IIFL] fills cursor contains forbidden ASCII control character")
    if not raw_cursor.strip():
        return (0, "")
    raw = raw_cursor.strip()
    if ":" not in raw:
        raise ContractError(
            f"[IIFL] Invalid fills cursor {cursor!r}; expected '<epoch_ms>:<fill_id>'"
        )
    ms_part, fid_part = raw.split(":", 1)
    if not ms_part.isdigit() or not fid_part.strip():
        raise ContractError(
            f"[IIFL] Invalid fills cursor {cursor!r}; expected '<epoch_ms>:<fill_id>'"
        )
    return (int(ms_part), fid_part.strip())


def is_fill_after_cursor(
    *,
    exec_ms: int,
    fill_id: str,
    cursor_ms: int,
    cursor_fid: str,
) -> bool:
    if not cursor_fid and cursor_ms == 0:
        return True
    if exec_ms > cursor_ms:
        return True
    if exec_ms < cursor_ms:
        return False
    return natural_fill_id_key(fill_id) > natural_fill_id_key(cursor_fid)
