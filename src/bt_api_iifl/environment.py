"""Strict environment separation and SSRF-guarded HostLookup validation for IIFL Blaze XTS.

Grounded in official IIFL Securities Blaze XTS documentation:
- Interactive API docs: `https://ttblaze.iifl.com/doc/interactive/`
- Market Data API docs: `https://ttblaze.iifl.com/doc/apimarketdata/`
- Developer Portal: `https://ttblaze.iifl.com/dashboard`

Environment invariants:
1. IIFL Blaze XTS provides **no official public sandbox or paper-trading server**
   (`HAS_OFFICIAL_SANDBOX = False`). Legacy `bt_api_iifl` had `PAPER_BASE_URL == LIVE_BASE_URL`,
   risking accidental live execution when `paper=True`.
2. `environment='live'` targets `https://ttblaze.iifl.com` (with optional SSRF-guarded dynamic
   `connectionString` discovery from `POST https://ttblaze.iifl.com/hostlookup`).
3. `environment='paper'` executes inside an isolated local INR paper ledger (`local_paper`) or
   explicit local mock transport (`https://mock.iifl.local`), strictly forbidden from targeting
   any `*.iifl.com`, `*.iiflcapital.com`, or `*.indiainfoline.com` production host.
"""

from __future__ import annotations

import ipaddress
from dataclasses import dataclass
from typing import Literal
from urllib.parse import urlparse

from bt_api_base.contracts.errors import CapabilityNotSupportedError, ContractError

IiflEnvironment = Literal["live", "paper"]

HAS_OFFICIAL_SANDBOX: bool = False

LIVE_ROOT_HOST = "ttblaze.iifl.com"
LIVE_ROOT_URL = f"https://{LIVE_ROOT_HOST}"
INTERACTIVE_PATH_PREFIX = "/interactive"
MARKET_DATA_PATH_PREFIX = "/apimarketdata"
HOSTLOOKUP_PATH = "/hostlookup"
INTERACTIVE_SOCKETIO_PATH = "/interactive/socket.io"
MARKET_DATA_SOCKETIO_PATH = "/apimarketdata/socket.io"

PAPER_MOCK_HOST = "mock.iifl.local"
PAPER_MOCK_ROOT_URL = f"https://{PAPER_MOCK_HOST}"

_OFFICIAL_IIFL_SUFFIXES: tuple[str, ...] = (
    ".iifl.com",
    ".iiflcapital.com",
    ".iiflsecurities.com",
    ".indiainfoline.com",
)
_LIVE_IIFL_HOSTS: frozenset[str] = frozenset(
    {
        LIVE_ROOT_HOST,
        "datablaze.iifl.com",
        "api.iiflcapital.com",
        "marketsapis.iiflcapital.com",
        "developers.iiflcapital.com",
        "api.iiflsecurities.com",
    }
)
_LOCAL_MOCK_HOSTS: frozenset[str] = frozenset(
    {
        "localhost",
        "127.0.0.1",
        "::1",
        PAPER_MOCK_HOST,
        "test.iifl.local",
        "mock.venue.local",
    }
)

__all__ = [
    "HAS_OFFICIAL_SANDBOX",
    "HOSTLOOKUP_PATH",
    "INTERACTIVE_PATH_PREFIX",
    "INTERACTIVE_SOCKETIO_PATH",
    "IiflEndpointProfile",
    "IiflEnvironment",
    "LIVE_ROOT_HOST",
    "LIVE_ROOT_URL",
    "MARKET_DATA_PATH_PREFIX",
    "MARKET_DATA_SOCKETIO_PATH",
    "PAPER_MOCK_HOST",
    "PAPER_MOCK_ROOT_URL",
    "is_live_iifl_host",
    "parse_iifl_environment",
    "resolve_endpoint_profile",
    "validate_environment_url",
    "validate_hostlookup_connection_string",
]


@dataclass(frozen=True, slots=True)
class IiflEndpointProfile:
    """Resolved endpoint URLs for a concrete IIFL Blaze XTS environment."""

    environment: IiflEnvironment
    root_base_url: str
    interactive_base_url: str
    market_data_base_url: str
    hostlookup_url: str
    interactive_ws_url: str
    market_data_ws_url: str
    interactive_socketio_path: str = INTERACTIVE_SOCKETIO_PATH
    market_data_socketio_path: str = MARKET_DATA_SOCKETIO_PATH
    has_official_sandbox: bool = HAS_OFFICIAL_SANDBOX

    @property
    def is_live(self) -> bool:
        return self.environment == "live"

    @property
    def is_paper(self) -> bool:
        return self.environment == "paper"


def is_live_iifl_host(url: str) -> bool:
    """Return True if `url` points to a real IIFL production domain."""
    host = (urlparse(str(url or "").strip()).hostname or "").lower()
    if not host:
        return False
    return host in _LIVE_IIFL_HOSTS or host.endswith(_OFFICIAL_IIFL_SUFFIXES)


def parse_iifl_environment(
    raw_environment: str | None = None,
    *,
    paper: bool | None = None,
) -> IiflEnvironment:
    """Normalize environment string / `paper` flag fail-closed."""
    if raw_environment is not None:
        raw_env_str = str(raw_environment)
        for ch in raw_env_str:
            if ord(ch) < 32 or ord(ch) == 127:
                raise ContractError("[IIFL] environment contains forbidden control character")
    if raw_environment is not None and str(raw_environment).strip():
        token = str(raw_environment).strip().lower()
        if token in {"live", "prod", "production"}:
            resolved: IiflEnvironment = "live"
        elif token in {"paper", "demo", "local_paper"}:
            resolved = "paper"
        elif token in {"sandbox", "uat", "testnet"}:
            raise CapabilityNotSupportedError(
                f"[IIFL] Official IIFL Blaze XTS API does not provide a public {token!r} server "
                "(https://ttblaze.iifl.com/doc/interactive/); "
                "use environment='paper' for local simulation or 'live' for production"
            )
        else:
            raise ContractError(
                f"[IIFL] Unsupported environment {raw_environment!r}; expected 'live' or 'paper'"
            )

        if paper is True and resolved == "live":
            raise ContractError(
                "[IIFL] Conflicting environment config: paper=True with environment='live'"
            )
        if paper is False and resolved == "paper":
            raise ContractError(
                "[IIFL] Conflicting environment config: paper=False with environment='paper'"
            )
        return resolved

    if paper is False:
        return "live"
    return "paper"


def validate_environment_url(
    environment: IiflEnvironment,
    url: str,
    *,
    label: str = "root_base_url",
    allow_local_mock: bool = False,
) -> str:
    """Validate URL scheme/host and prevent cross-wiring `paper` to live IIFL servers."""
    unstripped = str(url or "")
    for ch in unstripped:
        if ord(ch) < 32 or ord(ch) == 127:
            raise ContractError(f"[IIFL] {label} contains forbidden control character")
    raw_str = unstripped.strip()
    cleaned = raw_str.rstrip("/")
    if not cleaned:
        raise ContractError(f"[IIFL] {label} must not be empty")
    parsed = urlparse(cleaned)
    scheme = (parsed.scheme or "").lower()
    host = (parsed.hostname or "").lower()
    if scheme not in {"https", "wss", "http", "ws"} or not host:
        raise ContractError(f"[IIFL] Invalid {label} URL: {url!r}")
    if parsed.username is not None or parsed.password is not None:
        raise ContractError(f"[IIFL] {label} must not contain embedded URL credentials")
    if parsed.query or parsed.fragment:
        raise ContractError(f"[IIFL] {label} must not contain URL query or fragment components")
    try:
        ip_obj = ipaddress.ip_address(host)
    except ValueError:
        ip_obj = None
    if ip_obj is not None:
        if not ip_obj.is_loopback:
            raise ContractError(
                f"[IIFL] Non-loopback IP literal {host!r} is forbidden for {label}"
            )
        if environment == "live" and not allow_local_mock:
            raise ContractError(
                f"[IIFL] Raw IP literal {host!r} is forbidden for live {label}"
            )
    if scheme in {"http", "ws"} and host not in _LOCAL_MOCK_HOSTS:
        raise ContractError(f"[IIFL] Non-TLS {label} {url!r} is forbidden outside local test hosts")
    if environment == "paper" and is_live_iifl_host(cleaned):
        raise ContractError(
            f"[IIFL] Environment 'paper' is strictly forbidden from targeting live IIFL host "
            f"{host!r} (IIFL Blaze XTS has no official public paper/sandbox API)"
        )
    if environment == "live" and host in {PAPER_MOCK_HOST, "test.iifl.local"}:
        raise ContractError(
            f"[IIFL] Environment 'live' is forbidden from targeting mock host {host!r}"
        )
    return cleaned


def validate_hostlookup_connection_string(
    connection_string: str,
    *,
    environment: IiflEnvironment = "live",
    allow_local_mock: bool = False,
) -> str:
    """Validate `POST /hostlookup` `connectionString` against SSRF and cross-environment leaks."""
    cleaned = validate_environment_url(
        environment,
        connection_string,
        label="hostlookup_connection_string",
        allow_local_mock=allow_local_mock,
    )
    parsed = urlparse(cleaned)
    scheme = (parsed.scheme or "").lower()
    host = (parsed.hostname or "").lower()
    if environment == "live":
        if allow_local_mock and host in _LOCAL_MOCK_HOSTS:
            return cleaned
        if scheme not in {"https", "wss"} or not is_live_iifl_host(cleaned):
            raise ContractError(
                f"[IIFL] Rejected untrusted hostlookup connectionString host {host!r}; "
                "expected HTTPS official *.iifl.com domain"
            )
    return cleaned


def _strip_known_suffix(base_url: str, suffix: str) -> str:
    if base_url.endswith(suffix):
        return base_url[: -len(suffix)].rstrip("/")
    return base_url


def resolve_endpoint_profile(
    environment: IiflEnvironment = "live",
    *,
    custom_rest_url: str | None = None,
    custom_market_data_url: str | None = None,
    custom_ws_url: str | None = None,
) -> IiflEndpointProfile:
    """Resolve and validate the complete IIFL Blaze XTS endpoint profile for `environment`."""
    default_root = LIVE_ROOT_URL if environment == "live" else PAPER_MOCK_ROOT_URL
    raw_root = (
        validate_environment_url(environment, custom_rest_url, label="custom_rest_url")
        if custom_rest_url is not None and custom_rest_url.strip()
        else validate_environment_url(environment, default_root, label="root_base_url")
    )
    root_url = _strip_known_suffix(
        _strip_known_suffix(raw_root, INTERACTIVE_PATH_PREFIX),
        MARKET_DATA_PATH_PREFIX,
    )

    if custom_rest_url and custom_rest_url.rstrip("/").endswith(INTERACTIVE_PATH_PREFIX):
        interactive_url = raw_root
    else:
        interactive_url = f"{root_url}{INTERACTIVE_PATH_PREFIX}"

    if custom_market_data_url is not None and custom_market_data_url.strip():
        md_checked = validate_environment_url(
            environment,
            custom_market_data_url,
            label="custom_market_data_url",
        )
        market_data_url = (
            md_checked
            if md_checked.endswith(MARKET_DATA_PATH_PREFIX)
            else f"{md_checked}{MARKET_DATA_PATH_PREFIX}"
        )
    else:
        market_data_url = f"{root_url}{MARKET_DATA_PATH_PREFIX}"

    if custom_ws_url is not None and custom_ws_url.strip():
        ws_root = validate_environment_url(environment, custom_ws_url, label="custom_ws_url")
        ws_base = _strip_known_suffix(
            _strip_known_suffix(ws_root, INTERACTIVE_SOCKETIO_PATH),
            MARKET_DATA_SOCKETIO_PATH,
        )
    else:
        ws_base = root_url

    return IiflEndpointProfile(
        environment=environment,
        root_base_url=root_url,
        interactive_base_url=interactive_url,
        market_data_base_url=market_data_url,
        hostlookup_url=f"{root_url}{HOSTLOOKUP_PATH}",
        interactive_ws_url=ws_base,
        market_data_ws_url=ws_base,
    )
