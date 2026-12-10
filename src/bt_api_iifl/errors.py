"""Official IIFL Blaze XTS error taxonomy, write-safety classification, and secret redaction.

Grounded 1-to-1 in official IIFL Blaze XTS & Symphony FinTech documentation:
- `https://ttblaze.iifl.com/doc/interactive/`
- `https://ttblaze.iifl.com/doc/apimarketdata/`
- `https://symphonyfintech.com/xts-trading-front-end-api-v2/`

Official XTS wire envelope semantics:
- Success envelope:
  `{"type": "success" | "sucess", "code": "s-user-0001" | ..., "description": "...", "result": ...}`
  (Note: official XTS `/user/session` samples spell `"type": "sucess"` with single `'c'`.)
- Error envelope:
  `{"type": "error", "code": "e-session-0001" | "e-user-0013" | ..., "description": "..."}`
- SEBI Static IP whitelisting errors:
  - `e-user-0013` / `e-user-00013` (IIFL Blaze XTS Interactive untrusted egress IP)
  - `EC500` (IIFL Capital Markets' API untrusted IP)
  Both map deterministically to `UnifiedErrorCode.PERMISSION_DENIED`.
- Ambiguous OMS / gateway timeout responses (`e-gateway-*`, HTTP `502`/`503`/`504`/`408`) map to
  `execution_unknown=True` (`WriteStatus.EXECUTION_UNKNOWN`) with 0 retries on writes.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, ClassVar

from bt_api_base.adapter.errors import DeclarativeErrorTranslator
from bt_api_base.adapter.security import CredentialBinding, redact_sensitive_text
from bt_api_base.error import ErrorCategory, UnifiedError, UnifiedErrorCode
from bt_api_base.exceptions import RequestFailedError

__all__ = [
    "AMBIGUOUS_IIFL_WRITE_CODES",
    "AUTH_IIFL_ERROR_CODES",
    "IIFL_ERROR_MAP",
    "IiflClassifiedError",
    "IiflErrorTranslator",
    "classify_iifl_error",
    "extract_iifl_error_from_exception",
    "is_iifl_ambiguous_write_payload",
    "is_iifl_auth_error_payload",
    "is_iifl_payload_success",
    "redact_iifl_mapping",
    "redact_iifl_sensitive_data",
]

_SENSITIVE_KV_RE = re.compile(
    r"(?i)\b(authorization|market_access_token|interactive_token|market_token|accesstoken|"
    r"access_token|market_api_secret|interactive_secret_key|secret_key|secretkey|api_secret|"
    r"hostlookup_password|access_password|accesspassword|token)"
    r"([\"']?\s*[:=]\s*[\"']?|\s+)"
    r"([^\s\"',}&;]+)"
)
_RAW_JWT_RE = re.compile(r"\beyJ[A-Za-z0-9_\-]{8,}\.[A-Za-z0-9_\-]{8,}\.[A-Za-z0-9_\-]{8,}\b")
_SENSITIVE_DICT_KEYS: frozenset[str] = frozenset(
    {
        "authorization",
        "token",
        "accesstoken",
        "access_token",
        "interactive_token",
        "market_token",
        "market_access_token",
        "secretkey",
        "secret_key",
        "api_secret",
        "interactive_secret_key",
        "market_api_secret",
        "accesspassword",
        "access_password",
        "hostlookup_password",
    }
)

AMBIGUOUS_IIFL_WRITE_CODES: frozenset[str] = frozenset(
    {
        "e-gateway-0001",
        "e-gateway-timeout",
        "e-oms-timeout",
        "502",
        "503",
        "504",
        "408",
    }
)
AUTH_IIFL_ERROR_CODES: frozenset[str] = frozenset(
    {
        "e-session-0001",
        "e-session-0002",
        "e-token-0001",
        "e-token-0002",
        "e-auth-0001",
        "e-auth-0002",
        "e-login-0001",
    }
)

IIFL_ERROR_MAP: dict[str, tuple[UnifiedErrorCode | None, str]] = {
    "s-user-0001": (None, "Valid User / Request successful"),
    "s-response-0001": (None, "Request processed successfully"),
    "e-login-0000": (None, "Market data login successful"),
    # Session & Authentication errors
    "e-session-0001": (UnifiedErrorCode.SESSION_EXPIRED, "Invalid or expired XTS session token"),
    "e-session-0002": (UnifiedErrorCode.SESSION_EXPIRED, "Session logged out or invalidated"),
    "e-token-0001": (UnifiedErrorCode.SESSION_EXPIRED, "Invalid Token / Token Expired"),
    "e-token-0002": (UnifiedErrorCode.INVALID_API_KEY, "Malformed Authorization JWT token"),
    "e-auth-0001": (UnifiedErrorCode.INVALID_API_KEY, "Authentication failed"),
    "e-login-0001": (UnifiedErrorCode.INVALID_API_KEY, "Invalid appKey or secretKey"),
    "e-user-0001": (
        UnifiedErrorCode.INVALID_API_KEY,
        "Vendor details not found or invalid user credentials",
    ),
    "e-app-001": (UnifiedErrorCode.INVALID_API_KEY, "Invalid XTS Application Key"),
    "e-app-0001": (UnifiedErrorCode.INVALID_API_KEY, "Invalid XTS Application Key"),
    # SEBI Static IP Whitelisting / Permissions
    "e-user-0013": (
        UnifiedErrorCode.PERMISSION_DENIED,
        "Request IP is not registered in IIFL Blaze Interactive trusted static IPs",
    ),
    "e-user-00013": (
        UnifiedErrorCode.PERMISSION_DENIED,
        "Request IP is not registered or user data not authorized",
    ),
    "ec500": (
        UnifiedErrorCode.PERMISSION_DENIED,
        "IP address not authorized for trading on IIFL",
    ),
    # Validation, Symbol, RMS & Order Lifecycle
    "e-request-0001": (UnifiedErrorCode.INVALID_PARAMETER, "Missing or bad request parameters"),
    "e-instrument-0001": (UnifiedErrorCode.INVALID_SYMBOL, "Invalid exchangeSegment or instrument"),
    "e-order-0001": (UnifiedErrorCode.INVALID_ORDER, "Order request rejected by XTS OMS"),
    "e-order-0002": (UnifiedErrorCode.ORDER_NOT_FOUND, "Target AppOrderID not found"),
    "e-rms-0001": (UnifiedErrorCode.INSUFFICIENT_MARGIN, "RMS margin shortfall"),
    # Rate limits
    "e-rate-0001": (UnifiedErrorCode.RATE_LIMIT_EXCEEDED, "XTS API rate limit exceeded"),
    "429": (UnifiedErrorCode.RATE_LIMIT_EXCEEDED, "Too many requests to IIFL XTS API"),
    # Ambiguous OMS/Gateway failures
    "e-gateway-0001": (
        UnifiedErrorCode.ORDER_ERROR,
        "XTS gateway timeout without OMS acknowledgement; verify order book before retrying",
    ),
    "e-gateway-timeout": (
        UnifiedErrorCode.ORDER_ERROR,
        "XTS gateway timeout without OMS acknowledgement",
    ),
    "e-oms-timeout": (
        UnifiedErrorCode.ORDER_ERROR,
        "OMS acknowledgement timed out",
    ),
}


def redact_iifl_sensitive_data(text: str, binding: CredentialBinding | None = None) -> str:
    """Scrub XTS raw JWT tokens, `secretKey`, `accessToken`, `accesspassword`, and bound secrets."""
    scrubbed = redact_sensitive_text(str(text), binding)
    scrubbed = _RAW_JWT_RE.sub("***REDACTED_JWT***", scrubbed)
    scrubbed = _SENSITIVE_KV_RE.sub(r"\1\2***REDACTED***", scrubbed)
    return scrubbed


def redact_iifl_mapping(
    value: Any,
    binding: CredentialBinding | None = None,
    *,
    _depth: int = 0,
) -> Any:
    """Recursively scrub sensitive keys and token strings from structured dicts/lists."""
    if _depth > 16:
        return "***TRUNCATED***"
    if isinstance(value, Mapping):
        out: dict[str, Any] = {}
        for k, v in value.items():
            k_str = str(k)
            if k_str.strip().lower() in _SENSITIVE_DICT_KEYS:
                out[k_str] = "***REDACTED***"
            else:
                out[k_str] = redact_iifl_mapping(v, binding, _depth=_depth + 1)
        return out
    if isinstance(value, list | tuple):
        return [redact_iifl_mapping(v, binding, _depth=_depth + 1) for v in value]
    if isinstance(value, str):
        return redact_iifl_sensitive_data(value, binding)
    return value


def _unwrap_first_mapping(payload: Any) -> Mapping[str, Any] | None:
    if isinstance(payload, Mapping):
        return payload
    if isinstance(payload, list | tuple) and len(payload) == 1 and isinstance(payload[0], Mapping):
        return payload[0]
    return None


def _extract_code_lower(payload: Mapping[str, Any]) -> str:
    raw = payload.get("code")
    if raw is None or isinstance(raw, bool):
        raw = payload.get("errorCode")
    if raw is None or isinstance(raw, bool):
        return ""
    return str(raw).strip().lower()


def _extract_message(payload: Mapping[str, Any]) -> str:
    for key in ("description", "message", "msg", "error"):
        val = payload.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    errors_obj = payload.get("errors")
    if isinstance(errors_obj, list | dict):
        return json.dumps(errors_obj, ensure_ascii=False)
    return ""


def is_iifl_ambiguous_write_payload(payload: Any) -> bool:
    """Return True if an XTS write response indicates an unacknowledged OMS/gateway timeout."""
    row = _unwrap_first_mapping(payload)
    if row is None:
        return False
    code_low = _extract_code_lower(row)
    if code_low in AMBIGUOUS_IIFL_WRITE_CODES:
        return True
    msg_low = _extract_message(row).lower()
    return "gateway timeout" in msg_low or "oms timeout" in msg_low or "unacknowledged" in msg_low


def is_iifl_payload_success(payload: Any, *, operation_kind: str = "read") -> bool:
    """Return True iff `payload` is a confirmed XTS `type == 'success'` (`'sucess'`) envelope."""
    row = _unwrap_first_mapping(payload)
    if row is None:
        return False
    code_low = _extract_code_lower(row)
    if operation_kind == "write" and is_iifl_ambiguous_write_payload(row):
        return False
    resp_type = str(row.get("type") or "").strip().lower()
    if resp_type == "error":
        return False
    if code_low.startswith("e-") and code_low != "e-login-0000":
        return False
    return resp_type in {"success", "sucess"}


def is_iifl_auth_error_payload(payload: Any) -> bool:
    """Return True if `payload` signals an expired or invalid XTS JWT session."""
    row = _unwrap_first_mapping(payload)
    if row is None:
        return False
    code_low = _extract_code_lower(row)
    if code_low in AUTH_IIFL_ERROR_CODES or code_low.startswith(("e-session-", "e-token-")):
        return True
    msg_low = _extract_message(row).lower()
    if "invalid token" in msg_low or "token expired" in msg_low or "session expired" in msg_low:
        return True
    return "please login" in msg_low or "unauthorized" in msg_low


@dataclass(frozen=True, slots=True)
class IiflClassifiedError:
    """Structured classification of an IIFL Blaze XTS error for read/write safety decisions."""

    code: str
    message: str
    unified_code: UnifiedErrorCode
    definite_reject: bool
    execution_unknown: bool
    is_auth_error: bool


class IiflErrorTranslator(DeclarativeErrorTranslator):
    """Declarative L1 error translator for IIFL Blaze XTS (`error_translator_ref`)."""

    CODE_FIELDS: ClassVar[tuple[str, ...]] = ("code", "errorCode")
    MESSAGE_FIELDS: ClassVar[tuple[str, ...]] = ("description", "message", "msg", "error")
    ERROR_MAP: ClassVar[dict[Any, tuple[UnifiedErrorCode | None, str]]] = dict(IIFL_ERROR_MAP)
    normalize_code_to_str: ClassVar[bool] = True

    @classmethod
    def translate(cls, raw_error: dict[str, Any], venue: str = "IIFL") -> UnifiedError | None:
        row = _unwrap_first_mapping(raw_error)
        if row is None:
            return UnifiedError(
                code=UnifiedErrorCode.INTERNAL_ERROR,
                category=ErrorCategory.SYSTEM,
                venue=venue,
                message="Malformed non-mapping IIFL XTS response",
            )

        if is_iifl_payload_success(
            row, operation_kind="read"
        ) and not is_iifl_ambiguous_write_payload(row):
            return None

        code_orig = str(row.get("code") or row.get("errorCode") or "").strip()
        code_low = code_orig.lower()
        raw_msg = _extract_message(row)
        msg_low = raw_msg.lower()
        safe_msg = redact_iifl_sensitive_data(raw_msg) if raw_msg else ""
        safe_ctx = {"raw_response": redact_iifl_mapping(dict(row))}

        # Disambiguate RMS / Order / IP / Token descriptions before generic bucket fallback
        if (
            "ip address" in msg_low
            or "trusted ip" in msg_low
            or code_low in {"e-user-0013", "ec500"}
        ):
            eff_msg = safe_msg or "Static IP not whitelisted on IIFL Blaze XTS dashboard"
            return UnifiedError(
                code=UnifiedErrorCode.PERMISSION_DENIED,
                category=cls._get_category(UnifiedErrorCode.PERMISSION_DENIED),
                venue=venue,
                message=eff_msg,
                original_error=f"{code_orig or 'e-user-0013'}: {eff_msg}",
                context=safe_ctx,
            )

        if "margin" in msg_low or "shortfall" in msg_low or code_low.startswith("e-rms-"):
            eff_msg = safe_msg or "RMS margin shortfall"
            return UnifiedError(
                code=UnifiedErrorCode.INSUFFICIENT_MARGIN,
                category=cls._get_category(UnifiedErrorCode.INSUFFICIENT_MARGIN),
                venue=venue,
                message=eff_msg,
                original_error=f"{code_orig or 'e-rms-0001'}: {eff_msg}",
                context=safe_ctx,
            )

        if "insufficient" in msg_low and (
            "balance" in msg_low or "fund" in msg_low or "cash" in msg_low
        ):
            return UnifiedError(
                code=UnifiedErrorCode.INSUFFICIENT_BALANCE,
                category=cls._get_category(UnifiedErrorCode.INSUFFICIENT_BALANCE),
                venue=venue,
                message=safe_msg,
                original_error=f"{code_orig or 'IIFL_ERR'}: {safe_msg}",
                context=safe_ctx,
            )

        if ("order" in msg_low and "not found" in msg_low) or "invalid apporderid" in msg_low:
            eff_msg = safe_msg or "AppOrderID not found"
            return UnifiedError(
                code=UnifiedErrorCode.ORDER_NOT_FOUND,
                category=cls._get_category(UnifiedErrorCode.ORDER_NOT_FOUND),
                venue=venue,
                message=eff_msg,
                original_error=f"{code_orig or 'e-order-0002'}: {eff_msg}",
                context=safe_ctx,
            )

        if code_low in cls.ERROR_MAP:
            unified_code, default_msg = cls.ERROR_MAP[code_low]
            if unified_code is None:
                return None
            eff_msg = safe_msg or default_msg
            return UnifiedError(
                code=unified_code,
                category=cls._get_category(unified_code),
                venue=venue,
                message=eff_msg,
                original_error=f"{code_orig}: {eff_msg}",
                context=safe_ctx,
            )

        if is_iifl_auth_error_payload(row):
            inferred = (
                UnifiedErrorCode.SESSION_EXPIRED
                if ("expired" in msg_low or code_low.startswith("e-session-"))
                else UnifiedErrorCode.INVALID_API_KEY
            )
        elif "rate limit" in msg_low or "too many" in msg_low:
            inferred = UnifiedErrorCode.RATE_LIMIT_EXCEEDED
        elif ("instrument" in msg_low or "symbol" in msg_low or "segment" in msg_low) and (
            "invalid" in msg_low or "not found" in msg_low
        ):
            inferred = UnifiedErrorCode.INVALID_SYMBOL
        elif code_low.startswith("e-order-"):
            inferred = UnifiedErrorCode.INVALID_ORDER
        elif code_low.startswith("e-request-"):
            inferred = UnifiedErrorCode.INVALID_PARAMETER
        else:
            http_status = row.get("http_status")
            if isinstance(http_status, int) and http_status in cls.HTTP_STATUS_MAP:
                inferred, default_http_msg = cls.HTTP_STATUS_MAP[http_status]
                safe_msg = safe_msg or default_http_msg
            else:
                inferred = UnifiedErrorCode.API_ERROR

        eff_msg = safe_msg or "IIFL Blaze XTS API error"
        return UnifiedError(
            code=inferred,
            category=cls._get_category(inferred),
            venue=venue,
            message=eff_msg,
            original_error=f"{code_orig or 'IIFL_ERR'}: {eff_msg}",
            context=safe_ctx,
        )


def classify_iifl_error(
    payload: Any,
    *,
    binding: CredentialBinding | None = None,
    operation_kind: str = "read",
) -> IiflClassifiedError | None:
    """Classify a failed or ambiguous IIFL Blaze XTS response."""
    row = _unwrap_first_mapping(payload)
    if row is None:
        return None
    if is_iifl_payload_success(row, operation_kind=operation_kind):
        return None

    code_orig = str(row.get("code") or row.get("errorCode") or "").strip()
    translated = IiflErrorTranslator.translate(dict(row), "IIFL")
    if translated is None:
        return None
    eff_code = code_orig or translated.code.name
    is_amb = is_iifl_ambiguous_write_payload(row)
    is_auth = is_iifl_auth_error_payload(row) or translated.category == ErrorCategory.AUTH
    safe_msg = redact_iifl_sensitive_data(translated.message, binding)
    return IiflClassifiedError(
        code=eff_code,
        message=safe_msg,
        unified_code=translated.code,
        definite_reject=not is_amb,
        execution_unknown=is_amb,
        is_auth_error=is_auth,
    )


def extract_iifl_error_from_exception(
    exc: RequestFailedError,
    *,
    binding: CredentialBinding | None = None,
    operation_kind: str = "read",
) -> IiflClassifiedError | None:
    """Extract JSON error envelope embedded in `RequestFailedError` (HTTP 400/401/403/429/500)."""
    raw_text = str(exc).strip()
    decoder = json.JSONDecoder()
    search_pos = 0
    while True:
        idx = raw_text.find("{", search_pos)
        if idx < 0:
            break
        try:
            parsed, _ = decoder.raw_decode(raw_text, idx)
        except json.JSONDecodeError:
            search_pos = idx + 1
            continue
        if isinstance(parsed, Mapping):
            classified = classify_iifl_error(
                parsed, binding=binding, operation_kind=operation_kind
            )
            if classified is not None:
                return classified
        search_pos = idx + 1
    return None
