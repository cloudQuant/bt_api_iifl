"""Two-key `(IIFL, STK)` lossless symbol codec & segment-isolated XTS instrument token registry.

Grounded in official IIFL Blaze XTS Interactive & Market Data documentation:
- Official `exchangeSegment` string <-> integer enum (`GET /apimarketdata/config/clientConfig`):
  - `NSECM` (`1`), `NSEFO` (`2`), `NSECD` (`3`), `NSECO` (`4`), `SLBM` (`5`),
  - `BSECM` (`11`), `BSEFO` (`12`), `BSECD` (`13`), `BSECO` (`14`),
  - `NCDEX` (`21`), `MSECM` (`41`), `MSEFO` (`42`), `MSECD` (`43`), `MCXFO` (`51`).
- Every XTS order and market-data endpoint identifies an instrument by the pair
  `(exchangeSegment, exchangeInstrumentID)` where `exchangeInstrumentID` is unique **per segment**
  (NOT globally across segments).
- Canonical symbols use `<EXCHANGE_SEGMENT>:<TRADING_SYMBOL_OR_ID>` (e.g. `NSECM:RELIANCE-EQ`,
  `NSECM:SBIN-EQ`, `NSEFO:NIFTY26DECFUT`, `NSEFO:NIFTY26DEC24500CE`, `BSECM:SBIN-A`,
  `MCXFO:CRUDEOIL26DECFUT`, or direct token `NSECM:2885`). Friendly prefixes (`NSE:RELIANCE`,
  `NSE:SBIN-EQ`, `BSE:SBIN-A`, `MCX:CRUDEOIL26DECFUT`) normalize deterministically to their
  exact XTS segment.
"""

from __future__ import annotations

import re
import threading
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Literal

from bt_api_base.contracts.errors import AmbiguousInstrumentError, ContractError
from bt_api_base.contracts.models import InstrumentId, InstrumentSpec
from bt_api_base.contracts.ports import SymbolCodecPort

IIFL_SEGMENT_NAME_TO_ID: dict[str, int] = {
    "NSECM": 1,
    "NSEFO": 2,
    "NSECD": 3,
    "NSECO": 4,
    "SLBM": 5,
    "NIFSC": 7,
    "BSECM": 11,
    "BSEFO": 12,
    "BSECD": 13,
    "BSECO": 14,
    "NCDEX": 21,
    "MSECM": 41,
    "MSEFO": 42,
    "MSECD": 43,
    "MCXFO": 51,
}
IIFL_SEGMENT_ID_TO_NAME: dict[int, str] = {v: k for k, v in IIFL_SEGMENT_NAME_TO_ID.items()}
VALID_IIFL_SEGMENTS: frozenset[str] = frozenset(IIFL_SEGMENT_NAME_TO_ID.keys())

_TICKER_BODY_RE = re.compile(r"^[A-Z0-9][A-Z0-9&._\-]{0,63}$")
_OPTION_SUFFIX_RE = re.compile(r"^([A-Z0-9&._\-]+?)(\d+(?:\.\d+)?)(CE|PE)$")

__all__ = [
    "IIFL_SEGMENT_ID_TO_NAME",
    "IIFL_SEGMENT_NAME_TO_ID",
    "IiflResolvedInstrument",
    "IiflSymbolCodec",
    "VALID_IIFL_SEGMENTS",
    "build_default_iifl_specs",
    "lookup_symbol_by_segment_and_id",
    "normalize_xts_segment",
    "parse_iifl_symbol",
    "register_iifl_instrument_token",
    "resolve_xts_instrument",
]


@dataclass(frozen=True, slots=True)
class IiflResolvedInstrument:
    """Resolved XTS `(exchangeSegment, segment_id, exchangeInstrumentID, canonical_symbol)`."""

    exchange_segment: str
    exchange_segment_id: int
    exchange_instrument_id: int
    canonical_symbol: str
    native_symbol: str


_REGISTRY_LOCK = threading.RLock()
_SYMBOL_TO_TOKEN: dict[str, int] = {}
_SEG_TOKEN_TO_SYMBOL: dict[tuple[str, int], str] = {}

# Verified baseline NSE/BSE/MCX exchangeInstrumentIDs (and enriched dynamically from Master Dump)
_DEFAULT_INSTRUMENTS: tuple[tuple[str, str, int, str, str, str | None], ...] = (
    ("NSECM", "RELIANCE-EQ", 2885, "0.05", "1", "50000"),
    ("NSECM", "SBIN-EQ", 3045, "0.05", "1", "50000"),
    ("NSECM", "INFY-EQ", 1594, "0.05", "1", "50000"),
    ("NSECM", "TCS-EQ", 11536, "0.05", "1", "50000"),
    ("NSECM", "HDFCBANK-EQ", 1333, "0.05", "1", "50000"),
    ("NSECM", "ICICIBANK-EQ", 4963, "0.05", "1", "50000"),
    ("NSECM", "ITC-EQ", 1660, "0.05", "1", "50000"),
    ("NSECM", "ACC-EQ", 22, "0.05", "1", "50000"),
    ("NSECM", "M&M-EQ", 2031, "0.05", "1", "50000"),
    ("NSECM", "IDEA-EQ", 14366, "0.01", "1", "100000"),
    ("NSEFO", "NIFTY26DECFUT", 54120, "0.05", "75", "1800"),
    ("NSEFO", "NIFTY26DEC24500CE", 54125, "0.05", "75", "1800"),
    ("BSECM", "SBIN-A", 500112, "0.05", "1", "50000"),
    ("MCXFO", "CRUDEOIL26DECFUT", 425101, "1.00", "100", "10000"),
)


def register_iifl_instrument_token(
    exchange_segment: str | int,
    symbol_body_or_canonical: str,
    exchange_instrument_id: int,
) -> str:
    """Register bidirectional `(exchangeSegment, symbol) <-> exchangeInstrumentID` mapping."""
    seg_name, _seg_id = normalize_xts_segment(exchange_segment)
    if isinstance(exchange_instrument_id, bool) or exchange_instrument_id <= 0:
        raise ContractError(
            "[IIFL] exchangeInstrumentID must be a positive integer, "
            f"got {exchange_instrument_id!r}"
        )
    raw_body = str(symbol_body_or_canonical or "").strip().upper()
    if ":" in raw_body:
        _prefix, raw_body = raw_body.split(":", 1)
        raw_body = raw_body.strip()
    if not raw_body or not _TICKER_BODY_RE.match(raw_body):
        raise ContractError(f"[IIFL] Invalid symbol body {symbol_body_or_canonical!r}")
    canon = f"{seg_name}:{raw_body}"
    with _REGISTRY_LOCK:
        _SYMBOL_TO_TOKEN[canon] = int(exchange_instrument_id)
        if not raw_body.isdigit():
            _SEG_TOKEN_TO_SYMBOL[(seg_name, int(exchange_instrument_id))] = canon
    return canon


def normalize_xts_segment(raw_segment: str | int) -> tuple[str, int]:
    """Normalize an XTS segment name or integer ID into `(segment_name, segment_id)`."""
    if isinstance(raw_segment, int) and not isinstance(raw_segment, bool):
        name = IIFL_SEGMENT_ID_TO_NAME.get(raw_segment)
        if name is None:
            raise ContractError(f"[IIFL] Unsupported XTS exchangeSegment ID {raw_segment!r}")
        return name, raw_segment

    text = str(raw_segment or "").strip().upper()
    if text.isdigit():
        seg_id = int(text)
        name = IIFL_SEGMENT_ID_TO_NAME.get(seg_id)
        if name is None:
            raise ContractError(f"[IIFL] Unsupported XTS exchangeSegment ID {raw_segment!r}")
        return name, seg_id

    if text in IIFL_SEGMENT_NAME_TO_ID:
        return text, IIFL_SEGMENT_NAME_TO_ID[text]

    alias_map = {
        "NSE_CM": "NSECM",
        "NSE_EQ": "NSECM",
        "NSE_FO": "NSEFO",
        "NSE_FNO": "NSEFO",
        "NSE_CD": "NSECD",
        "BSE_CM": "BSECM",
        "BSE_EQ": "BSECM",
        "BSE_FO": "BSEFO",
        "BSE_FNO": "BSEFO",
        "BSE_CD": "BSECD",
        "MCX": "MCXFO",
        "MCX_FO": "MCXFO",
        "MCX_COM": "MCXFO",
    }
    mapped = alias_map.get(text)
    if mapped is not None:
        return mapped, IIFL_SEGMENT_NAME_TO_ID[mapped]

    raise ContractError(
        f"[IIFL] Unsupported exchangeSegment {raw_segment!r}; "
        f"expected one of {sorted(VALID_IIFL_SEGMENTS)}"
    )


for _seg, _body, _tok, _tick, _lot, _max_q in _DEFAULT_INSTRUMENTS:
    register_iifl_instrument_token(_seg, _body, _tok)


def _is_derivative_body(body: str) -> bool:
    if body.endswith("FUT"):
        return True
    if body.endswith(("-EQ", "-BE", "-BZ", "-A", "-B", "-INDEX")):
        return False
    return bool(_OPTION_SUFFIX_RE.match(body))


def parse_iifl_symbol(symbol: str) -> tuple[str, str]:
    """Parse an IIFL symbol into `(exchange_segment, normalized_body)`."""
    raw = str(symbol or "").strip().upper()
    if not raw or ":" not in raw:
        raise ContractError(
            f"[IIFL] Symbol {symbol!r} must include explicit segment/exchange prefix "
            "(e.g. 'NSECM:RELIANCE-EQ', 'NSECM:2885', 'NSEFO:NIFTY26DECFUT', 'BSECM:SBIN-A')"
        )
    prefix, body = raw.split(":", 1)
    prefix = prefix.strip()
    body = body.strip()
    if not body or not _TICKER_BODY_RE.match(body):
        raise ContractError(f"[IIFL] Malformed IIFL instrument symbol {symbol!r}")

    if prefix == "NSE":
        seg = "NSEFO" if _is_derivative_body(body) else "NSECM"
    elif prefix == "BSE":
        seg = "BSEFO" if _is_derivative_body(body) else "BSECM"
    else:
        seg, _ = normalize_xts_segment(prefix)

    if body.isdigit():
        tok = int(body)
        if tok <= 0:
            raise ContractError(f"[IIFL] Numeric exchangeInstrumentID must be > 0 in {symbol!r}")
        with _REGISTRY_LOCK:
            known = _SEG_TOKEN_TO_SYMBOL.get((seg, tok))
        if known is not None:
            return known.split(":", 1)[0], known.split(":", 1)[1]
        return seg, str(tok)

    # Normalize bare cash equity symbol like `NSE:RELIANCE` -> `NSECM:RELIANCE-EQ` when `-EQ` exists
    if seg == "NSECM" and "-" not in body and not _is_derivative_body(body):
        eq_cand = f"{seg}:{body}-EQ"
        with _REGISTRY_LOCK:
            has_eq = eq_cand in _SYMBOL_TO_TOKEN
            has_bare = f"{seg}:{body}" in _SYMBOL_TO_TOKEN
        if has_eq or not has_bare:
            body = f"{body}-EQ"
    elif seg == "BSECM" and "-" not in body and not _is_derivative_body(body):
        a_cand = f"{seg}:{body}-A"
        with _REGISTRY_LOCK:
            if a_cand in _SYMBOL_TO_TOKEN:
                body = f"{body}-A"

    return seg, body


def lookup_symbol_by_segment_and_id(
    exchange_segment: str | int,
    exchange_instrument_id: int | str,
    *,
    trading_symbol_hint: str | None = None,
) -> str:
    """Resolve canonical `<SEGMENT>:<SYMBOL>` from `(exchangeSegment, exchangeInstrumentID)`."""
    seg_name, _ = normalize_xts_segment(exchange_segment)
    tok_str = str(exchange_instrument_id or "").strip()
    if tok_str.isdigit() and int(tok_str) > 0:
        tok = int(tok_str)
        with _REGISTRY_LOCK:
            known = _SEG_TOKEN_TO_SYMBOL.get((seg_name, tok))
        if known is not None:
            return known
        if trading_symbol_hint and str(trading_symbol_hint).strip():
            hint = str(trading_symbol_hint).strip().upper()
            hint_body = hint.split(":", 1)[1].strip() if ":" in hint else hint
            if seg_name == "NSECM" and "-" not in hint_body and not hint_body.isdigit():
                hint_body = f"{hint_body}-EQ"
            if _TICKER_BODY_RE.match(hint_body) and not hint_body.isdigit():
                return register_iifl_instrument_token(seg_name, hint_body, tok)
        return f"{seg_name}:{tok}"

    if trading_symbol_hint and str(trading_symbol_hint).strip():
        hint_raw = str(trading_symbol_hint).strip()
        if ":" in hint_raw:
            s, b = parse_iifl_symbol(hint_raw)
            return f"{s}:{b}"
        s, b = parse_iifl_symbol(f"{seg_name}:{hint_raw}")
        return f"{s}:{b}"

    raise ContractError(
        f"[IIFL] Cannot resolve symbol from segment={exchange_segment!r}, "
        f"instrument_id={exchange_instrument_id!r}"
    )


def resolve_xts_instrument(
    symbol: str,
    *,
    explicit_instrument_id: int | str | None = None,
) -> IiflResolvedInstrument:
    """Resolve `(exchangeSegment, segment_id, exchangeInstrumentID)` fail-closed for wire calls."""
    seg_name, body = parse_iifl_symbol(symbol)
    seg_id = IIFL_SEGMENT_NAME_TO_ID[seg_name]
    canon = f"{seg_name}:{body}"

    if explicit_instrument_id is not None and str(explicit_instrument_id).strip():
        id_text = str(explicit_instrument_id).strip()
        if not id_text.isdigit() or int(id_text) <= 0:
            raise ContractError(
                "[IIFL] explicit exchange_instrument_id must be a positive integer, "
                f"got {explicit_instrument_id!r}"
            )
        inst_id = int(id_text)
        if not body.isdigit():
            register_iifl_instrument_token(seg_name, body, inst_id)
        return IiflResolvedInstrument(
            exchange_segment=seg_name,
            exchange_segment_id=seg_id,
            exchange_instrument_id=inst_id,
            canonical_symbol=canon,
            native_symbol=f"{seg_name}:{inst_id}",
        )

    if body.isdigit():
        inst_id = int(body)
        return IiflResolvedInstrument(
            exchange_segment=seg_name,
            exchange_segment_id=seg_id,
            exchange_instrument_id=inst_id,
            canonical_symbol=canon,
            native_symbol=f"{seg_name}:{inst_id}",
        )

    with _REGISTRY_LOCK:
        known_tok = _SYMBOL_TO_TOKEN.get(canon)
    if known_tok is None:
        raise AmbiguousInstrumentError("IIFL", canon, candidates=0)

    return IiflResolvedInstrument(
        exchange_segment=seg_name,
        exchange_segment_id=seg_id,
        exchange_instrument_id=known_tok,
        canonical_symbol=canon,
        native_symbol=f"{seg_name}:{known_tok}",
    )


class IiflSymbolCodec(SymbolCodecPort):
    """Lossless `(IIFL, market_type)` symbol encoder/decoder implementing `SymbolCodecPort`."""

    def __init__(self, market_type: str = "STK") -> None:
        self.venue = "IIFL"
        self.market_type = market_type.strip().upper() or "STK"

    def to_canonical_symbol(self, native_symbol: str) -> str:
        seg, body = parse_iifl_symbol(native_symbol)
        return f"{seg}:{body}"

    def to_native_symbol(self, canonical_symbol: str) -> str:
        seg, body = parse_iifl_symbol(canonical_symbol)
        canon = f"{seg}:{body}"
        if body.isdigit():
            return canon
        with _REGISTRY_LOCK:
            tok = _SYMBOL_TO_TOKEN.get(canon)
        if tok is not None:
            return f"{seg}:{tok}"
        return canon

    def to_instrument_id(
        self,
        symbol: str,
        *,
        catalog: Sequence[InstrumentSpec] | None = None,
    ) -> InstrumentId:
        canon = self.to_canonical_symbol(symbol)
        native = self.to_native_symbol(canon)
        if catalog:
            for spec in catalog:
                if spec.instrument_id.canonical_symbol == canon or (
                    spec.instrument_id.native_symbol == native
                ):
                    return spec.instrument_id

        seg, body = parse_iifl_symbol(canon)
        with _REGISTRY_LOCK:
            conid = int(body) if body.isdigit() else _SYMBOL_TO_TOKEN.get(canon)

        option_right: Literal["C", "P"] | None = None
        strike: Decimal | None = None
        if not body.isdigit() and not body.endswith(("-EQ", "-A", "-B", "-INDEX", "FUT")):
            opt_match = _OPTION_SUFFIX_RE.match(body)
            if opt_match:
                strike = Decimal(opt_match.group(2))
                option_right = "C" if opt_match.group(3) == "CE" else "P"

        base_ccy = body.rsplit("-", 1)[0] if "-" in body else body
        return InstrumentId(
            venue=self.venue,
            market_type=self.market_type,
            canonical_symbol=canon,
            native_symbol=native,
            base_ccy=base_ccy,
            quote_ccy="INR",
            settle_ccy="INR",
            exchange_code=seg,
            conid=conid,
            option_right=option_right,
            strike=strike,
        )


def build_default_iifl_specs(market_type: str = "STK") -> dict[str, InstrumentSpec]:
    """Return baseline `InstrumentSpec` catalog for verified NSE/BSE/MCX instruments."""
    codec = IiflSymbolCodec(market_type)
    out: dict[str, InstrumentSpec] = {}
    for seg, body, _tok, tick, lot, max_q in _DEFAULT_INSTRUMENTS:
        canon = f"{seg}:{body}"
        lot_dec = Decimal(lot)
        out[canon] = InstrumentSpec(
            instrument_id=codec.to_instrument_id(canon),
            native_quantity_unit="shares",
            tick_size=Decimal(tick),
            lot_size=lot_dec,
            min_qty=lot_dec,
            max_qty=Decimal(max_q) if max_q is not None else None,
            contract_multiplier=Decimal("1"),
        )
    return out
