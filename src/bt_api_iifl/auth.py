"""IIFL Blaze XTS dual-application authentication, JWT expiry checks, and header construction.

Grounded 1-to-1 in official IIFL Blaze XTS & Symphony FinTech documentation:
- Interactive API docs: `https://ttblaze.iifl.com/doc/interactive/`
- Market Data API docs: `https://ttblaze.iifl.com/doc/apimarketdata/`
- Official Python SDK: `https://github.com/symphonyfintech/xts-pythonclient-api-sdk/blob/main/Connect.py`

Key IIFL Blaze XTS authentication invariants:
1. **Two separate XTS applications & JWT tokens**:
   - Interactive Order API (`POST /interactive/user/session`) issues an Interactive JWT using
     `{"appKey": ..., "secretKey": ..., "source": "WEBAPI"}`.
   - Market Data API (`POST /apimarketdata/auth/login`) issues a Market Data JWT using
     its own `{"appKey": ..., "secretKey": ..., "source": "WEBAPI"}`.
2. **Raw JWT in `Authorization` header (NO `Bearer ` prefix)**:
   - Official `Connect.py` sets `headers.update({'Authorization': self.token})`.
   - Any accidental `"Bearer "` prefix supplied by callers is normalized cleanly to the raw JWT.
3. **Client ID routing (`isInvestorClient` vs Dealer)**:
   - Legacy `bt_api_iifl` fabricated a non-standard `X-ClientCode` header. Official XTS passes
     `clientID` in query/body parameters when `isInvestorClient=False` (dealer mode), or omits it
     / uses `"*****"` for retail investor accounts.
4. **Daily XTS session reset & JWT `exp` enforcement**:
   - XTS sessions reset overnight before the Indian market open (**06:00 AM IST** / `00:30 UTC`),
     and standard JWT tokens also carry an `exp` claim.
"""

from __future__ import annotations

import base64
import json
from collections.abc import Mapping
from datetime import UTC, datetime, time, timedelta
from typing import Any, Literal
from urllib.parse import parse_qs, urlencode, urlparse
from zoneinfo import ZoneInfo

from bt_api_base.adapter.security import CredentialBinding
from bt_api_base.contracts.errors import ContractError, CredentialConflictError

from bt_api_iifl.environment import LIVE_ROOT_URL

_IST = ZoneInfo("Asia/Kolkata")
_DAILY_RESET_TIME_IST = time(hour=6, minute=0, second=0)
_JWT_EXP_SKEW_SECONDS = 30

IiflApiDomain = Literal["interactive", "marketdata", "hostlookup"]

DEFAULT_XTS_SOURCE = "WEBAPI"
DEFAULT_HOSTLOOKUP_VERSION = "interactive_1.0.2"

__all__ = [
    "DEFAULT_HOSTLOOKUP_VERSION",
    "DEFAULT_XTS_SOURCE",
    "IiflApiDomain",
    "build_hostlookup_payload",
    "build_iifl_auth_headers",
    "build_thirdparty_login_url",
    "build_xts_login_payload",
    "can_login_xts_domain",
    "decode_jwt_exp_utc",
    "extract_access_token_from_redirect",
    "extract_iifl_credentials",
    "has_usable_xts_token",
    "is_xts_token_expired",
    "normalize_raw_xts_token",
    "resolve_domain_token",
    "validate_no_control_chars",
]


def validate_no_control_chars(value: str, *, field_name: str) -> str:
    """Reject CR/LF/NUL or ASCII control characters to prevent HTTP header/query injection."""
    for ch in value:
        if ord(ch) < 32 or ord(ch) == 127:
            raise ContractError(
                f"[IIFL] {field_name} contains forbidden ASCII control character (ord={ord(ch)})"
            )
    return value


def normalize_raw_xts_token(raw_token: str | None) -> str:
    """Normalize an XTS token by stripping whitespace and any accidental `'Bearer '` prefix."""
    if not raw_token:
        return ""
    raw_str = validate_no_control_chars(str(raw_token), field_name="token")
    cleaned = raw_str.strip()
    if cleaned.lower().startswith("bearer "):
        cleaned = cleaned[7:].strip()
    return cleaned


def _pick_non_conflicting_slot(
    source: Mapping[str, Any],
    aliases: tuple[str, ...],
    *,
    slot_label: str,
) -> str:
    found_key: str | None = None
    found_val: str = ""
    for key in aliases:
        raw = source.get(key)
        if raw is None or isinstance(raw, bool):
            continue
        val = validate_no_control_chars(str(raw), field_name=key).strip()
        if not val:
            continue
        if found_key is not None and val != found_val:
            raise CredentialConflictError(
                f"[IIFL] Conflicting values supplied for {slot_label} ({found_key!r} vs {key!r})"
            )
        found_key = key
        found_val = val
    return found_val


def extract_iifl_credentials(params: Mapping[str, Any]) -> CredentialBinding:
    """Extract and validate dual Interactive + Market Data XTS credentials."""
    interactive_key = _pick_non_conflicting_slot(
        params,
        ("api_key", "interactive_app_key", "app_key"),
        slot_label="interactive_api_key",
    )
    interactive_secret = _pick_non_conflicting_slot(
        params,
        ("api_secret", "interactive_secret_key", "secret_key"),
        slot_label="interactive_api_secret",
    )
    interactive_tok = normalize_raw_xts_token(
        _pick_non_conflicting_slot(
            params,
            ("access_token", "interactive_token", "token"),
            slot_label="access_token",
        )
    )
    market_key = _pick_non_conflicting_slot(
        params,
        ("market_api_key", "market_app_key"),
        slot_label="market_api_key",
    )
    market_secret = _pick_non_conflicting_slot(
        params,
        ("market_api_secret", "market_secret_key"),
        slot_label="market_api_secret",
    )
    market_tok = normalize_raw_xts_token(
        _pick_non_conflicting_slot(
            params,
            ("market_access_token", "market_token"),
            slot_label="market_access_token",
        )
    )
    hostlookup_pwd = _pick_non_conflicting_slot(
        params,
        ("hostlookup_password", "access_password"),
        slot_label="hostlookup_password",
    )

    client_code = _pick_non_conflicting_slot(
        params,
        ("client_code", "user_id", "client_id", "userID"),
        slot_label="client_code",
    )
    source_val = (
        _pick_non_conflicting_slot(params, ("source", "xts_source"), slot_label="source")
        or DEFAULT_XTS_SOURCE
    )
    hl_version = (
        _pick_non_conflicting_slot(params, ("hostlookup_version",), slot_label="hostlookup_version")
        or DEFAULT_HOSTLOOKUP_VERSION
    )
    redirect_url = _pick_non_conflicting_slot(
        params,
        ("redirect_uri", "return_url", "returnURL"),
        slot_label="redirect_uri",
    )

    raw_inv = params.get("is_investor_client", params.get("isInvestorClient", True))
    if isinstance(raw_inv, str):
        is_investor = raw_inv.strip().lower() not in {"false", "0", "no", "dealer"}
    else:
        is_investor = bool(raw_inv)

    extra_secrets: dict[str, str] = {}
    if interactive_tok:
        extra_secrets["access_token"] = interactive_tok
    if market_key:
        extra_secrets["market_api_key"] = market_key
    if market_secret:
        extra_secrets["market_api_secret"] = market_secret
    if market_tok:
        extra_secrets["market_access_token"] = market_tok
    if hostlookup_pwd:
        extra_secrets["hostlookup_password"] = hostlookup_pwd

    public_meta: dict[str, str] = {
        "source": source_val,
        "is_investor_client": "true" if is_investor else "false",
        "hostlookup_version": hl_version,
    }
    if client_code:
        public_meta["client_code"] = client_code
    if redirect_url:
        public_meta["redirect_uri"] = redirect_url

    return CredentialBinding(
        venue="IIFL",
        api_key=interactive_key or None,
        api_secret=interactive_secret or None,
        extra_secrets=extra_secrets,
        public_metadata=public_meta,
    )


def decode_jwt_exp_utc(token: str) -> datetime | None:
    """Extract `exp` timestamp from a 3-part JWT payload without external crypto deps."""
    clean = normalize_raw_xts_token(token)
    parts = clean.split(".")
    if len(parts) != 3 or not parts[1]:
        return None
    b64 = parts[1] + ("=" * (-len(parts[1]) % 4))
    try:
        decoded = base64.urlsafe_b64decode(b64.encode("ascii"))
        claims = json.loads(decoded.decode("utf-8"))
    except Exception:
        return None
    if not isinstance(claims, Mapping):
        return None
    exp_raw = claims.get("exp")
    if isinstance(exp_raw, int | float) and not isinstance(exp_raw, bool) and exp_raw > 0:
        return datetime.fromtimestamp(float(exp_raw), tz=UTC)
    return None


def _next_daily_reset_after(issued_at_utc: datetime) -> datetime:
    issued_ist = issued_at_utc.astimezone(_IST)
    reset_today_ist = datetime.combine(issued_ist.date(), _DAILY_RESET_TIME_IST, tzinfo=_IST)
    if issued_ist < reset_today_ist:
        return reset_today_ist.astimezone(UTC)
    return (reset_today_ist + timedelta(days=1)).astimezone(UTC)


def is_xts_token_expired(
    *,
    token: str,
    issued_at_utc: datetime | None = None,
    now_utc: datetime | None = None,
) -> bool:
    """Return True if XTS token is empty, past JWT `exp`, or crossed the 06:00 AM IST reset."""
    clean = normalize_raw_xts_token(token)
    if not clean:
        return True
    now = (now_utc or datetime.now(UTC)).astimezone(UTC)
    jwt_exp = decode_jwt_exp_utc(clean)
    if jwt_exp is not None and now >= (jwt_exp - timedelta(seconds=_JWT_EXP_SKEW_SECONDS)):
        return True
    if issued_at_utc is not None:
        cutoff = _next_daily_reset_after(issued_at_utc.astimezone(UTC))
        if now >= cutoff:
            return True
    return False


def resolve_domain_token(
    binding: CredentialBinding,
    *,
    api_domain: IiflApiDomain = "interactive",
) -> str:
    """Resolve the active raw JWT for `interactive` or `marketdata` XTS endpoints."""
    if api_domain == "hostlookup":
        return ""
    interactive_tok = normalize_raw_xts_token(binding.extra_secrets.get("access_token"))
    market_tok = normalize_raw_xts_token(binding.extra_secrets.get("market_access_token"))
    if api_domain == "marketdata":
        return market_tok or interactive_tok
    return interactive_tok


def has_usable_xts_token(
    binding: CredentialBinding,
    *,
    api_domain: IiflApiDomain = "interactive",
    issued_at_utc: datetime | None = None,
    now_utc: datetime | None = None,
) -> bool:
    """Return True if a non-expired XTS JWT is available for `api_domain`."""
    tok = resolve_domain_token(binding, api_domain=api_domain)
    if not tok:
        return False
    return not is_xts_token_expired(token=tok, issued_at_utc=issued_at_utc, now_utc=now_utc)


def can_login_xts_domain(
    binding: CredentialBinding,
    *,
    api_domain: IiflApiDomain = "interactive",
) -> bool:
    """Return True if `appKey` + `secretKey` are configured to log in to `api_domain`."""
    if api_domain == "marketdata":
        m_key = str(binding.extra_secrets.get("market_api_key") or "").strip()
        m_sec = str(binding.extra_secrets.get("market_api_secret") or "").strip()
        if m_key and m_sec:
            return True
    i_key = str(binding.api_key or "").strip()
    i_sec = str(binding.api_secret or "").strip()
    return bool(i_key and i_sec)


def build_iifl_auth_headers(
    binding: CredentialBinding,
    *,
    api_domain: IiflApiDomain = "interactive",
    include_authorization: bool = True,
) -> dict[str, str]:
    """Build official IIFL Blaze XTS JSON headers (`Authorization: <raw_jwt>`)."""
    headers: dict[str, str] = {
        "Accept": "application/json",
        "Content-Type": "application/json",
    }
    if include_authorization and api_domain != "hostlookup":
        tok = resolve_domain_token(binding, api_domain=api_domain)
        if not tok:
            raise ContractError(
                f"[IIFL] Missing XTS {api_domain} session token; authenticate via "
                "login_interactive() / login_market_data() or supply access_token"
            )
        headers["Authorization"] = tok
    return headers


def build_xts_login_payload(
    binding: CredentialBinding,
    *,
    api_domain: Literal["interactive", "marketdata"] = "interactive",
    app_key: str | None = None,
    secret_key: str | None = None,
    source: str | None = None,
) -> dict[str, str]:
    """Build official XTS `POST /interactive/user/session` or `/apimarketdata/auth/login` body."""
    if api_domain == "marketdata":
        default_key = (
            str(binding.extra_secrets.get("market_api_key") or "").strip()
            or str(binding.api_key or "").strip()
        )
        default_sec = (
            str(binding.extra_secrets.get("market_api_secret") or "").strip()
            or str(binding.api_secret or "").strip()
        )
    else:
        default_key = str(binding.api_key or "").strip()
        default_sec = str(binding.api_secret or "").strip()

    raw_key = app_key if app_key is not None else default_key
    raw_sec = secret_key if secret_key is not None else default_sec
    raw_src = (
        source
        if source is not None
        else (binding.public_metadata.get("source") or DEFAULT_XTS_SOURCE)
    )
    eff_key = validate_no_control_chars(str(raw_key), field_name="appKey").strip()
    eff_sec = validate_no_control_chars(str(raw_sec), field_name="secretKey").strip()
    eff_src = validate_no_control_chars(str(raw_src), field_name="source").strip()
    if not eff_key or not eff_sec:
        raise ContractError(f"[IIFL] XTS {api_domain} login requires both appKey and secretKey")
    return {
        "secretKey": eff_sec,
        "appKey": eff_key,
        "source": eff_src or DEFAULT_XTS_SOURCE,
    }


def build_hostlookup_payload(
    binding: CredentialBinding,
    *,
    access_password: str | None = None,
    version: str | None = None,
) -> dict[str, str]:
    """Build official `POST https://ttblaze.iifl.com/hostlookup` JSON body."""
    raw_pwd = (
        access_password
        if access_password is not None
        else str(binding.extra_secrets.get("hostlookup_password") or "")
    )
    raw_ver = (
        version
        if version is not None
        else str(binding.public_metadata.get("hostlookup_version") or DEFAULT_HOSTLOOKUP_VERSION)
    )
    pwd = validate_no_control_chars(str(raw_pwd), field_name="accesspassword").strip()
    ver = validate_no_control_chars(str(raw_ver), field_name="version").strip()
    if not pwd:
        raise ContractError("[IIFL] POST /hostlookup requires non-empty access_password")
    return {
        "accesspassword": pwd,
        "version": ver or DEFAULT_HOSTLOOKUP_VERSION,
    }


def build_thirdparty_login_url(
    app_key: str,
    return_url: str,
    *,
    root_base_url: str = LIVE_ROOT_URL,
) -> str:
    """Build official IIFL Blaze XTS third-party browser login URL."""
    clean_key = validate_no_control_chars(str(app_key or ""), field_name="appKey").strip()
    clean_ret = validate_no_control_chars(str(return_url or ""), field_name="returnURL").strip()
    if not clean_key or not clean_ret:
        raise ContractError("[IIFL] thirdparty login URL requires non-empty appKey and returnURL")
    parsed_ret = urlparse(clean_ret)
    scheme = (parsed_ret.scheme or "").lower()
    host = (parsed_ret.hostname or "").lower()
    if scheme not in {"https", "http"} or not parsed_ret.netloc or not host:
        raise ContractError("[IIFL] Invalid thirdparty returnURL scheme or host")
    if parsed_ret.username is not None or parsed_ret.password is not None or parsed_ret.fragment:
        raise ContractError(
            "[IIFL] thirdparty returnURL must not contain credentials or fragments"
        )
    if scheme == "http" and host not in {"localhost", "127.0.0.1", "::1"}:
        raise ContractError("[IIFL] Remote thirdparty returnURL must use HTTPS")
    query = urlencode({"appKey": clean_key, "returnURL": clean_ret})
    return f"{root_base_url.rstrip('/')}/interactive/thirdparty?{query}"


def extract_access_token_from_redirect(redirect_url: str) -> str:
    """Extract `accessToken` / `token` parameter from IIFL thirdparty callback query or fragment."""
    cleaned = validate_no_control_chars(
        str(redirect_url or ""), field_name="redirect_url"
    ).strip()
    if not cleaned:
        raise ContractError("[IIFL] redirect_url must not be empty")
    parsed = urlparse(cleaned)
    for raw_part in (parsed.query, parsed.fragment):
        if not raw_part:
            continue
        params = parse_qs(raw_part)
        for key in ("accessToken", "access_token", "token"):
            vals = params.get(key)
            if vals and vals[0].strip():
                return normalize_raw_xts_token(vals[0])
    raise ContractError("[IIFL] No accessToken parameter found in redirect callback URL")
