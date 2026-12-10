"""Real HTTP REST transport & dual-application XTS session lifecycle for IIFL Blaze XTS.

Replaces the legacy fake `transport.py` (which only returned a request dict without HTTP I/O)
and fake `runtime/feed.py` (which hardcoded quotes/balances and forced `OrderStatus='complete'`)
with `bt_api_base.adapter.transport.HttpEngine` & `AsyncHttpEngine`:
- Enforces single-attempt writes (`operation_kind="write"`, `max_attempts == 1`, raising
  `AmbiguousWriteError` on post-send read timeouts or HTTP 5xx).
- Enforces official XTS 10 orders/sec rate limit on `/interactive/orders*`.
- Manages two independent XTS session domains (`interactive` via `POST /interactive/user/session`
  and `marketdata` via `POST /apimarketdata/auth/login`), plus SSRF-guarded dynamic host
  discovery (`POST /hostlookup`), daily **06:00 AM IST** reset awareness, and single-flight
  reactive re-login once on `read` `e-session-*` / `e-token-*` / HTTP 401 responses.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import threading
import weakref
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal
from urllib.parse import urlparse

import httpx
from bt_api_base.adapter.security import CredentialBinding
from bt_api_base.adapter.transport import (
    AsyncHttpEngine,
    EndpointSpec,
    HttpEngine,
    OperationKind,
    RestFeedMixin,
)
from bt_api_base.containers.requestdatas.request_data import RequestData
from bt_api_base.contracts.errors import CapabilityNotSupportedError, ContractError
from bt_api_base.error import UnifiedError
from bt_api_base.exceptions import RequestFailedError
from bt_api_base.feeds.capability import Capability
from bt_api_base.feeds.feed import Feed
from bt_api_base.rate_limiter import RateLimiter, RateLimitRule, RateLimitScope, RateLimitType

from bt_api_iifl.auth import (
    IiflApiDomain,
    build_hostlookup_payload,
    build_iifl_auth_headers,
    build_thirdparty_login_url,
    build_xts_login_payload,
    can_login_xts_domain,
    extract_access_token_from_redirect,
    extract_iifl_credentials,
    has_usable_xts_token,
    is_xts_token_expired,
    normalize_raw_xts_token,
    resolve_domain_token,
)
from bt_api_iifl.containers import unwrap_xts_result
from bt_api_iifl.environment import (
    INTERACTIVE_PATH_PREFIX,
    IiflEndpointProfile,
    IiflEnvironment,
    is_live_iifl_host,
    resolve_endpoint_profile,
    validate_hostlookup_connection_string,
)
from bt_api_iifl.errors import (
    IiflErrorTranslator,
    extract_iifl_error_from_exception,
    is_iifl_auth_error_payload,
    is_iifl_payload_success,
    redact_iifl_sensitive_data,
)
from bt_api_iifl.exchange_data import IiflExchangeDataStock

__all__ = [
    "IiflRequestData",
    "WireEntryTracker",
    "build_default_iifl_rate_limiter",
]


@dataclass
class WireEntryTracker:
    """Tracks whether execution entered the HTTP wire call during a single-attempt write."""

    entered: bool = False


def build_default_iifl_rate_limiter() -> RateLimiter:
    """Build IIFL Blaze XTS rate limiter enforcing official 10 orders/sec cap."""
    return RateLimiter(
        [
            RateLimitRule(
                name="iifl_xts_10_ops_order_limit",
                type=RateLimitType.SLIDING_WINDOW,
                limit=10,
                interval=1,
                scope=RateLimitScope.ENDPOINT,
                endpoint="/interactive/orders*",
            ),
            RateLimitRule(
                name="iifl_xts_general_rest",
                type=RateLimitType.SLIDING_WINDOW,
                limit=30,
                interval=1,
                scope=RateLimitScope.GLOBAL,
            ),
        ]
    )


class IiflRequestData(Feed, RestFeedMixin):
    """Zero-fake-data HTTP REST base feed & dual-XTS session manager for IIFL Blaze."""

    @classmethod
    def _capabilities(cls) -> set[Capability]:
        return {
            Capability.GET_TICK,
            Capability.GET_DEPTH,
            Capability.GET_KLINE,
            Capability.GET_EXCHANGE_INFO,
            Capability.MAKE_ORDER,
            Capability.CANCEL_ORDER,
            Capability.QUERY_ORDER,
            Capability.QUERY_OPEN_ORDERS,
            Capability.GET_DEALS,
            Capability.GET_BALANCE,
            Capability.GET_ACCOUNT,
            Capability.GET_POSITION,
        }

    def __init__(self, data_queue: Any = None, **kwargs: Any) -> None:
        working_kwargs = dict(kwargs)
        raw_env = working_kwargs.pop("environment", None)
        raw_paper = working_kwargs.pop("paper", None)
        custom_rest_url = working_kwargs.pop("custom_rest_url", None) or working_kwargs.pop(
            "base_url", None
        )
        custom_market_data_url = working_kwargs.pop("custom_market_data_url", None)
        custom_ws_url = working_kwargs.pop("custom_ws_url", None)
        allow_env_credentials = bool(working_kwargs.pop("allow_env_credentials", False))
        auto_refresh_token = bool(working_kwargs.pop("auto_refresh_token", True))
        interactive_issued_at = working_kwargs.pop("access_token_issued_at_utc", None)
        market_issued_at = working_kwargs.pop("market_token_issued_at_utc", None)
        sync_transport: httpx.BaseTransport | None = working_kwargs.pop("transport", None)
        async_transport: httpx.AsyncBaseTransport | None = working_kwargs.pop(
            "async_transport", None
        )
        rate_limiter: RateLimiter | None = working_kwargs.pop("rate_limiter", None)
        timeout_sec = float(working_kwargs.pop("timeout_sec", working_kwargs.get("timeout", 10.0)))
        max_read_retries = int(working_kwargs.pop("max_read_retries", 2))

        if allow_env_credentials:
            self._populate_env_credentials_if_missing(working_kwargs)
        binding = extract_iifl_credentials(working_kwargs)

        working_kwargs.setdefault("exchange_name", "IIFL")
        super().__init__(data_queue, **working_kwargs)
        # Immediately release base Feed's unused legacy HttpClient pool to prevent ResourceWarning
        self._http_client.close()

        try:
            self.asset_type = str(working_kwargs.get("asset_type") or "STK").strip().upper()
            eff_env: str | None
            if raw_env is None and raw_paper is None:
                eff_env = "live"
            else:
                eff_env = str(raw_env) if raw_env is not None else None
            self._params = IiflExchangeDataStock(
                paper=raw_paper,
                environment=eff_env,
                custom_rest_url=str(custom_rest_url) if custom_rest_url is not None else None,
                custom_market_data_url=(
                    str(custom_market_data_url) if custom_market_data_url is not None else None
                ),
                custom_ws_url=str(custom_ws_url) if custom_ws_url is not None else None,
            )
            self._environment: IiflEnvironment = self._params.environment
            self.paper: bool = self._params.paper
            self._profile: IiflEndpointProfile = self._params.profile
            self._credential_binding: CredentialBinding = binding
            self._auto_refresh_token = auto_refresh_token
            self._timeout_sec = timeout_sec
            self._max_read_retries = max_read_retries
            self._session_lock = threading.RLock()
            self._session_generation: int = 1
            self._generation_listeners: list[Callable[[int], None]] = []
            self._hostlookup_unique_key: str | None = None

            now_utc = datetime.now(UTC)
            has_int_tok = bool(str(binding.extra_secrets.get("access_token") or "").strip())
            has_mkt_tok = bool(str(binding.extra_secrets.get("market_access_token") or "").strip())
            self._interactive_token_issued_at_utc: datetime | None = (
                interactive_issued_at
                if isinstance(interactive_issued_at, datetime)
                else (now_utc if has_int_tok else None)
            )
            self._market_token_issued_at_utc: datetime | None = (
                market_issued_at
                if isinstance(market_issued_at, datetime)
                else (now_utc if has_mkt_tok else None)
            )

            self._rate_limiter = (
                rate_limiter if rate_limiter is not None else build_default_iifl_rate_limiter()
            )
            self._sync_transport = sync_transport
            self._async_transport = async_transport
            self.http_engine = HttpEngine(
                venue="IIFL",
                base_url=self._profile.root_base_url,
                timeout_sec=timeout_sec,
                max_read_retries=max_read_retries,
                rate_limiter=self._rate_limiter,
                binding=self._credential_binding,
                transport=sync_transport,
            )
            self.async_http_engine = AsyncHttpEngine(
                venue="IIFL",
                base_url=self._profile.root_base_url,
                timeout_sec=timeout_sec,
                max_read_retries=max_read_retries,
                rate_limiter=self._rate_limiter,
                binding=self._credential_binding,
                transport=async_transport,
            )
            self._retired_async_engines: list[AsyncHttpEngine] = []
            self._async_refresh_locks: weakref.WeakKeyDictionary[
                asyncio.AbstractEventLoop, asyncio.Lock
            ] = weakref.WeakKeyDictionary()
            self._wire_local = threading.local()
            self._is_closed = False
            self._connected = True
        except BaseException:
            with contextlib.suppress(Exception):
                if hasattr(self, "http_engine"):
                    self.http_engine.close()
            raise

    @staticmethod
    def _populate_env_credentials_if_missing(target: dict[str, Any]) -> None:
        env_mapping = {
            "api_key": "IIFL_API_KEY",
            "api_secret": "IIFL_API_SECRET",
            "access_token": "IIFL_ACCESS_TOKEN",
            "market_api_key": "IIFL_MARKET_API_KEY",
            "market_api_secret": "IIFL_MARKET_API_SECRET",
            "market_access_token": "IIFL_MARKET_ACCESS_TOKEN",
            "client_code": "IIFL_CLIENT_CODE",
            "source": "IIFL_XTS_SOURCE",
            "hostlookup_password": "IIFL_HOSTLOOKUP_PASSWORD",
        }
        for slot, env_name in env_mapping.items():
            if slot not in target and os.environ.get(env_name, "").strip():
                target[slot] = os.environ[env_name].strip()

    @property
    def credential_binding(self) -> CredentialBinding:
        with self._session_lock:
            return self._credential_binding

    @property
    def environment(self) -> IiflEnvironment:
        return self._environment

    @property
    def is_closed(self) -> bool:
        return self._is_closed

    @property
    def client_code(self) -> str:
        with self._session_lock:
            return str(self._credential_binding.public_metadata.get("client_code") or "").strip()

    @property
    def is_investor_client(self) -> bool:
        with self._session_lock:
            val = str(
                self._credential_binding.public_metadata.get("is_investor_client") or "true"
            ).lower()
            return val != "false"

    @property
    def session_generation(self) -> int:
        with self._session_lock:
            return self._session_generation

    def register_generation_listener(self, listener: Callable[[int], None]) -> None:
        with self._session_lock:
            self._generation_listeners.append(listener)

    def _bump_session_generation_locked(self) -> int:
        self._session_generation += 1
        gen = self._session_generation
        listeners = list(self._generation_listeners)
        for cb in listeners:
            with contextlib.suppress(Exception):
                cb(gen)
        return gen

    def _issued_at_for_domain_locked(self, api_domain: IiflApiDomain) -> datetime | None:
        if api_domain == "marketdata":
            if self._credential_binding.extra_secrets.get("market_access_token"):
                return self._market_token_issued_at_utc
            return self._interactive_token_issued_at_utc
        return self._interactive_token_issued_at_utc

    def has_credentials(
        self,
        *,
        api_domain: IiflApiDomain = "interactive",
        now_utc: datetime | None = None,
    ) -> bool:
        """Return True if a usable non-expired XTS JWT is bound for `api_domain`."""
        if self._is_closed:
            return False
        with self._session_lock:
            return has_usable_xts_token(
                self._credential_binding,
                api_domain=api_domain,
                issued_at_utc=self._issued_at_for_domain_locked(api_domain),
                now_utc=now_utc,
            )

    def can_refresh_session(self, *, api_domain: IiflApiDomain = "interactive") -> bool:
        """Return True if `appKey` + `secretKey` are configured to re-login on `api_domain`."""
        if self._is_closed:
            return False
        with self._session_lock:
            return can_login_xts_domain(self._credential_binding, api_domain=api_domain)

    def ensure_valid_session(
        self,
        *,
        api_domain: Literal["interactive", "marketdata"] = "interactive",
        auto_refresh: bool | None = None,
        now_utc: datetime | None = None,
    ) -> bool:
        """Ensure XTS session JWT for `api_domain` is valid, re-logging in if needed."""
        if self._is_closed:
            return False
        use_refresh = self._auto_refresh_token if auto_refresh is None else auto_refresh
        with self._session_lock:
            if self.has_credentials(api_domain=api_domain, now_utc=now_utc):
                return True
            if not use_refresh or not self.can_refresh_session(api_domain=api_domain):
                return False
            with self._suspend_wire_tracker():
                resp = (
                    self.login_market_data()
                    if api_domain == "marketdata"
                    else self.login_interactive()
                )
            raw = resp.get_input_data()
            return is_iifl_payload_success(raw, operation_kind="read") and self.has_credentials(
                api_domain=api_domain,
                now_utc=now_utc,
            )

    def is_connected(self) -> bool:
        return self._connected and not self._is_closed

    def connect(self) -> None:
        if self._is_closed:
            raise ContractError("[IIFL] Cannot reconnect a closed IiflRequestData instance")
        self._connected = True

    def disconnect(self) -> None:
        self._connected = False
        self._is_closed = True
        self.http_engine.close()
        super().disconnect()

    async def aclose(self) -> None:
        self._connected = False
        self._is_closed = True
        self.http_engine.close()
        with self._session_lock:
            retired = list(self._retired_async_engines)
            self._retired_async_engines.clear()
        for old_async in retired:
            await old_async.aclose()
        await self.async_http_engine.aclose()

    def get_environment_info(self) -> dict[str, Any]:
        return {
            "venue": "IIFL",
            "environment": self._environment,
            "paper": self.paper,
            "has_official_sandbox": self._profile.has_official_sandbox,
            "root_base_url": self._profile.root_base_url,
            "interactive_base_url": self._profile.interactive_base_url,
            "market_data_base_url": self._profile.market_data_base_url,
            "interactive_ws_url": self._profile.interactive_ws_url,
            "market_data_ws_url": self._profile.market_data_ws_url,
            "interactive_socketio_path": self._profile.interactive_socketio_path,
            "market_data_socketio_path": self._profile.market_data_socketio_path,
            "hostlookup_unique_key": self._hostlookup_unique_key,
            "verified": True,
        }

    def get_socketio_auth_query(
        self,
        *,
        api_domain: Literal["interactive", "marketdata"] = "interactive",
    ) -> dict[str, str]:
        """Return official XTS Socket.IO handshake query params (`token`, `userID`, etc.)."""
        self.ensure_valid_session(api_domain=api_domain)
        with self._session_lock:
            tok = resolve_domain_token(self._credential_binding, api_domain=api_domain)
            uid = str(self._credential_binding.public_metadata.get("client_code") or "").strip()
        if not tok:
            raise ContractError(f"[IIFL] Missing XTS {api_domain} JWT for Socket.IO connection")
        if api_domain == "marketdata":
            return {
                "token": tok,
                "userID": uid,
                "publishFormat": "JSON",
                "broadcastMode": "Full",
            }
        return {
            "token": tok,
            "userID": uid,
            "apiType": "INTERACTIVE",
        }

    def translate_error(self, payload: Any) -> UnifiedError | None:
        if not isinstance(payload, Mapping):
            return None
        return IiflErrorTranslator.translate(dict(payload), "IIFL")

    @contextlib.contextmanager
    def track_wire_entry(self) -> Iterator[WireEntryTracker]:
        tracker = WireEntryTracker(entered=False)
        prev = getattr(self._wire_local, "tracker", None)
        self._wire_local.tracker = tracker
        try:
            yield tracker
        finally:
            self._wire_local.tracker = prev

    @contextlib.contextmanager
    def _suspend_wire_tracker(self) -> Iterator[None]:
        prev = getattr(self._wire_local, "tracker", None)
        self._wire_local.tracker = None
        try:
            yield
        finally:
            self._wire_local.tracker = prev

    def _mark_wire_entered(self) -> None:
        tracker = getattr(self._wire_local, "tracker", None)
        if isinstance(tracker, WireEntryTracker):
            tracker.entered = True

    def _build_headers(
        self,
        *,
        api_domain: IiflApiDomain = "interactive",
        include_authorization: bool = True,
    ) -> dict[str, str]:
        with self._session_lock:
            return build_iifl_auth_headers(
                self._credential_binding,
                api_domain=api_domain,
                include_authorization=include_authorization,
            )

    def _update_domain_session_locked(
        self,
        *,
        api_domain: Literal["interactive", "marketdata"],
        token: str,
        user_id: str | None = None,
        is_investor_client: bool | None = None,
        issued_at_utc: datetime | None = None,
        bump_generation: bool = True,
    ) -> None:
        now = issued_at_utc or datetime.now(UTC)
        clean_tok = normalize_raw_xts_token(token)
        if not clean_tok:
            return
        extra = dict(self._credential_binding.extra_secrets)
        meta = dict(self._credential_binding.public_metadata)

        had_prior_interactive = bool(str(extra.get("access_token") or "").strip())
        if api_domain == "marketdata":
            extra["market_access_token"] = clean_tok
            self._market_token_issued_at_utc = now
        else:
            extra["access_token"] = clean_tok
            self._interactive_token_issued_at_utc = now

        if user_id and user_id.strip():
            meta["client_code"] = user_id.strip()
        if is_investor_client is not None:
            meta["is_investor_client"] = "true" if is_investor_client else "false"

        self._credential_binding = CredentialBinding(
            venue="IIFL",
            api_key=self._credential_binding.api_key,
            api_secret=self._credential_binding.api_secret,
            passphrase=self._credential_binding.passphrase,
            extra_secrets=extra,
            public_metadata=meta,
        )
        self.http_engine.binding = self._credential_binding
        self.async_http_engine.binding = self._credential_binding
        if api_domain == "interactive" and bump_generation and had_prior_interactive:
            self._bump_session_generation_locked()

    def _try_reactive_refresh_once(
        self,
        prior_token: str,
        *,
        api_domain: IiflApiDomain,
    ) -> bool:
        """Perform single-flight XTS re-login when a `read` hits `e-session-*` / HTTP 401."""
        if not self._auto_refresh_token or api_domain == "hostlookup":
            return False
        with self._session_lock:
            cur_tok = resolve_domain_token(self._credential_binding, api_domain=api_domain)
            if cur_tok and cur_tok != prior_token and self.has_credentials(api_domain=api_domain):
                return True
            if not self.can_refresh_session(api_domain=api_domain):
                return False
            try:
                with self._suspend_wire_tracker():
                    resp = (
                        self.login_market_data()
                        if api_domain == "marketdata"
                        else self.login_interactive()
                    )
                raw = resp.get_input_data()
                ok = is_iifl_payload_success(raw, operation_kind="read")
                return ok and self.has_credentials(api_domain=api_domain)
            except Exception:
                return False

    def request(
        self,
        endpoint_key_or_path: str,
        *,
        method: str | None = None,
        api_domain: IiflApiDomain | None = None,
        params: Mapping[str, Any] | None = None,
        body: Any = None,
        extra_data: Mapping[str, Any] | None = None,
        operation_kind: OperationKind = "read",
        include_authorization: bool = True,
        allow_auth_refresh: bool = True,
        client_order_id: str | None = None,
        normalize_func: Callable[[Any, dict[str, Any]], Any] | None = None,
    ) -> RequestData:
        """Execute a synchronous IIFL Blaze XTS HTTP JSON call via `HttpEngine`."""
        if self._is_closed:
            raise ContractError("[IIFL] IiflRequestData is already closed")

        if endpoint_key_or_path in self._params.rest_paths:
            resolved_method = (method or self._params.get_rest_method(endpoint_key_or_path)).upper()
            resolved_path = self._params.get_rest_path(endpoint_key_or_path)
            resolved_domain: IiflApiDomain = api_domain or self._params.get_rest_domain(
                endpoint_key_or_path
            )
        else:
            resolved_method = (method or "GET").upper()
            resolved_path = (
                endpoint_key_or_path
                if endpoint_key_or_path.startswith("/")
                else f"/{endpoint_key_or_path}"
            )
            resolved_domain = api_domain or self._params.get_rest_domain(resolved_path)

        if (
            include_authorization
            and allow_auth_refresh
            and operation_kind in {"read", "write"}
            and self._auto_refresh_token
            and resolved_domain in {"interactive", "marketdata"}
        ):
            with self._session_lock:
                cur_tok = resolve_domain_token(self._credential_binding, api_domain=resolved_domain)
                issued_at = self._issued_at_for_domain_locked(resolved_domain)
                expired = not cur_tok or is_xts_token_expired(
                    token=cur_tok,
                    issued_at_utc=issued_at,
                )
            if expired and self.can_refresh_session(api_domain=resolved_domain):
                with contextlib.suppress(Exception):
                    self.ensure_valid_session(
                        api_domain="marketdata"
                        if resolved_domain == "marketdata"
                        else "interactive",
                        auto_refresh=True,
                    )

        with self._session_lock:
            used_token = resolve_domain_token(self._credential_binding, api_domain=resolved_domain)
            used_issued_at = self._issued_at_for_domain_locked(resolved_domain)
        if (
            include_authorization
            and resolved_domain in {"interactive", "marketdata"}
            and endpoint_key_or_path not in {"interactive_logout", "marketdata_logout"}
            and used_token
            and is_xts_token_expired(token=used_token, issued_at_utc=used_issued_at)
        ):
            raise ContractError(
                f"[IIFL] XTS {resolved_domain} session token is expired; "
                "re-authenticate via login_interactive() / login_market_data()"
            )
        headers = self._build_headers(
            api_domain=resolved_domain,
            include_authorization=include_authorization,
        )
        use_query_only = resolved_method in {"GET", "DELETE"} and body is None
        spec = EndpointSpec(
            method=resolved_method,
            path=resolved_path,
            operation_kind=operation_kind,
            encoding="query" if use_query_only else "json",
            signed=False,
        )
        self._mark_wire_entered()

        try:
            raw_resp = self.http_engine.request(
                spec,
                params=params,
                body=None if use_query_only else body,
                headers=headers,
                client_order_id=client_order_id,
            )
        except RequestFailedError as exc:
            if (
                operation_kind == "read"
                and include_authorization
                and allow_auth_refresh
                and (
                    getattr(exc, "status_code", None) == 401
                    or (
                        (ext_err := extract_iifl_error_from_exception(exc)) is not None
                        and ext_err.is_auth_error
                    )
                )
                and self._try_reactive_refresh_once(used_token, api_domain=resolved_domain)
            ):
                retry_headers = self._build_headers(
                    api_domain=resolved_domain,
                    include_authorization=True,
                )
                raw_resp = self.http_engine.request(
                    spec,
                    params=params,
                    body=None if use_query_only else body,
                    headers=retry_headers,
                    client_order_id=client_order_id,
                )
            else:
                raise self._scrub_request_failed_error(exc) from None

        if (
            operation_kind == "read"
            and include_authorization
            and allow_auth_refresh
            and is_iifl_auth_error_payload(raw_resp)
            and self._try_reactive_refresh_once(used_token, api_domain=resolved_domain)
        ):
            retry_headers = self._build_headers(
                api_domain=resolved_domain,
                include_authorization=True,
            )
            try:
                raw_resp = self.http_engine.request(
                    spec,
                    params=params,
                    body=None if use_query_only else body,
                    headers=retry_headers,
                    client_order_id=client_order_id,
                )
            except RequestFailedError as retry_exc:
                raise self._scrub_request_failed_error(retry_exc) from None

        merged_extra: dict[str, Any] = {
            "exchange_name": self.exchange_name,
            "asset_type": self.asset_type,
            "environment": self._environment,
            "api_domain": resolved_domain,
            "request_type": endpoint_key_or_path,
            **(dict(extra_data) if extra_data else {}),
        }
        return RequestData(raw_resp, merged_extra, normalize_func=normalize_func)

    def _scrub_request_failed_error(self, exc: RequestFailedError) -> RequestFailedError:
        with self._session_lock:
            binding = self._credential_binding
        safe_msg = redact_iifl_sensitive_data(str(exc), binding)
        if safe_msg == str(exc):
            return exc
        return RequestFailedError(
            venue=getattr(exc, "venue", "IIFL"),
            status_code=getattr(exc, "status_code", None),
            message=safe_msg,
        )

    def _get_async_refresh_lock(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        with self._session_lock:
            lock = self._async_refresh_locks.get(loop)
            if lock is None:
                lock = asyncio.Lock()
                self._async_refresh_locks[loop] = lock
            return lock

    async def _async_login_domain(
        self,
        api_domain: Literal["interactive", "marketdata"],
    ) -> bool:
        with self._session_lock:
            payload = build_xts_login_payload(self._credential_binding, api_domain=api_domain)
        endpoint_key = "marketdata_login" if api_domain == "marketdata" else "interactive_login"
        with self._suspend_wire_tracker():
            resp = await self.async_request(
                endpoint_key,
                body=payload,
                operation_kind="write",
                include_authorization=False,
                allow_auth_refresh=False,
            )
        raw = resp.get_input_data()
        if not is_iifl_payload_success(raw, operation_kind="read"):
            return False
        res = unwrap_xts_result(raw)
        if not isinstance(res, Mapping):
            return False
        tok = str(res.get("token") or "").strip()
        if not tok:
            return False
        uid = str(res.get("userID") or "").strip() or None
        is_inv = (
            bool(res["isInvestorClient"])
            if isinstance(res.get("isInvestorClient"), bool)
            else None
        )
        with self._session_lock:
            self._update_domain_session_locked(
                api_domain=api_domain,
                token=tok,
                user_id=uid if (api_domain == "interactive" or not self.client_code) else None,
                is_investor_client=is_inv if api_domain == "interactive" else None,
                bump_generation=(api_domain == "interactive"),
            )
        return self.has_credentials(api_domain=api_domain)

    async def _async_try_reactive_refresh_once(
        self,
        prior_token: str,
        *,
        api_domain: IiflApiDomain,
    ) -> bool:
        if not self._auto_refresh_token or api_domain == "hostlookup":
            return False
        target_domain: Literal["interactive", "marketdata"] = (
            "marketdata" if api_domain == "marketdata" else "interactive"
        )
        async with self._get_async_refresh_lock():
            with self._session_lock:
                cur_tok = resolve_domain_token(self._credential_binding, api_domain=target_domain)
            if (
                cur_tok
                and cur_tok != prior_token
                and self.has_credentials(api_domain=target_domain)
            ):
                return True
            if not self.can_refresh_session(api_domain=target_domain):
                return False
            try:
                return await self._async_login_domain(target_domain)
            except Exception:
                return False

    async def async_request(
        self,
        endpoint_key_or_path: str,
        *,
        method: str | None = None,
        api_domain: IiflApiDomain | None = None,
        params: Mapping[str, Any] | None = None,
        body: Any = None,
        extra_data: Mapping[str, Any] | None = None,
        operation_kind: OperationKind = "read",
        include_authorization: bool = True,
        allow_auth_refresh: bool = True,
        client_order_id: str | None = None,
        normalize_func: Callable[[Any, dict[str, Any]], Any] | None = None,
    ) -> RequestData:
        """Execute an asynchronous IIFL Blaze XTS HTTP JSON call via `AsyncHttpEngine`."""
        if self._is_closed:
            raise ContractError("[IIFL] IiflRequestData is already closed")
        if endpoint_key_or_path in self._params.rest_paths:
            resolved_method = (method or self._params.get_rest_method(endpoint_key_or_path)).upper()
            resolved_path = self._params.get_rest_path(endpoint_key_or_path)
            resolved_domain: IiflApiDomain = api_domain or self._params.get_rest_domain(
                endpoint_key_or_path
            )
        else:
            resolved_method = (method or "GET").upper()
            resolved_path = (
                endpoint_key_or_path
                if endpoint_key_or_path.startswith("/")
                else f"/{endpoint_key_or_path}"
            )
            resolved_domain = api_domain or self._params.get_rest_domain(resolved_path)

        if (
            include_authorization
            and allow_auth_refresh
            and operation_kind in {"read", "write"}
            and self._auto_refresh_token
            and resolved_domain in {"interactive", "marketdata"}
        ):
            with self._session_lock:
                cur_tok = resolve_domain_token(self._credential_binding, api_domain=resolved_domain)
                issued_at = self._issued_at_for_domain_locked(resolved_domain)
                expired = not cur_tok or is_xts_token_expired(
                    token=cur_tok,
                    issued_at_utc=issued_at,
                )
            if expired and self.can_refresh_session(api_domain=resolved_domain):
                await self._async_try_reactive_refresh_once(
                    cur_tok,
                    api_domain=resolved_domain,
                )

        with self._session_lock:
            used_token = resolve_domain_token(self._credential_binding, api_domain=resolved_domain)
            used_issued_at = self._issued_at_for_domain_locked(resolved_domain)
        if (
            include_authorization
            and resolved_domain in {"interactive", "marketdata"}
            and endpoint_key_or_path not in {"interactive_logout", "marketdata_logout"}
            and used_token
            and is_xts_token_expired(token=used_token, issued_at_utc=used_issued_at)
        ):
            raise ContractError(
                f"[IIFL] XTS {resolved_domain} session token is expired; "
                "re-authenticate via login_interactive() / login_market_data()"
            )
        headers = self._build_headers(
            api_domain=resolved_domain,
            include_authorization=include_authorization,
        )
        use_query_only = resolved_method in {"GET", "DELETE"} and body is None
        spec = EndpointSpec(
            method=resolved_method,
            path=resolved_path,
            operation_kind=operation_kind,
            encoding="query" if use_query_only else "json",
            signed=False,
        )
        self._mark_wire_entered()
        try:
            raw_resp = await self.async_http_engine.request(
                spec,
                params=params,
                body=None if use_query_only else body,
                headers=headers,
                client_order_id=client_order_id,
            )
        except RequestFailedError as exc:
            if (
                operation_kind == "read"
                and include_authorization
                and allow_auth_refresh
                and (
                    getattr(exc, "status_code", None) == 401
                    or (
                        (ext_err := extract_iifl_error_from_exception(exc)) is not None
                        and ext_err.is_auth_error
                    )
                )
                and await self._async_try_reactive_refresh_once(
                    used_token,
                    api_domain=resolved_domain,
                )
            ):
                retry_headers = self._build_headers(
                    api_domain=resolved_domain,
                    include_authorization=True,
                )
                try:
                    raw_resp = await self.async_http_engine.request(
                        spec,
                        params=params,
                        body=None if use_query_only else body,
                        headers=retry_headers,
                        client_order_id=client_order_id,
                    )
                except RequestFailedError as retry_exc:
                    raise self._scrub_request_failed_error(retry_exc) from None
            else:
                raise self._scrub_request_failed_error(exc) from None

        if (
            operation_kind == "read"
            and include_authorization
            and allow_auth_refresh
            and is_iifl_auth_error_payload(raw_resp)
            and await self._async_try_reactive_refresh_once(
                used_token,
                api_domain=resolved_domain,
            )
        ):
            retry_headers = self._build_headers(
                api_domain=resolved_domain,
                include_authorization=True,
            )
            try:
                raw_resp = await self.async_http_engine.request(
                    spec,
                    params=params,
                    body=None if use_query_only else body,
                    headers=retry_headers,
                    client_order_id=client_order_id,
                )
            except RequestFailedError as retry_exc:
                raise self._scrub_request_failed_error(retry_exc) from None

        merged_extra: dict[str, Any] = {
            "exchange_name": self.exchange_name,
            "asset_type": self.asset_type,
            "environment": self._environment,
            "api_domain": resolved_domain,
            "request_type": endpoint_key_or_path,
            **(dict(extra_data) if extra_data else {}),
        }
        return RequestData(raw_resp, merged_extra, normalize_func=normalize_func)

    # ------------------------------------------------------------------
    # Official IIFL Blaze XTS HostLookup, Dual Login & Thirdparty OAuth
    # ------------------------------------------------------------------
    def discover_host(
        self,
        *,
        access_password: str | None = None,
        version: str | None = None,
    ) -> RequestData:
        """Call `POST /hostlookup` and validate `connectionString` against SSRF."""
        with self._session_lock:
            payload = build_hostlookup_payload(
                self._credential_binding,
                access_password=access_password,
                version=version,
            )
        resp = self.request(
            "hostlookup",
            body=payload,
            operation_kind="read",
            include_authorization=False,
            allow_auth_refresh=False,
        )
        raw = resp.get_input_data()
        res = unwrap_xts_result(raw)
        if isinstance(res, Mapping):
            conn_str = str(res.get("connectionString") or res.get("ConnectionString") or "").strip()
            uniq_key = str(res.get("uniqueKey") or res.get("UniqueKey") or "").strip()
            if conn_str:
                cur_host = (urlparse(self._profile.root_base_url).hostname or "").lower()
                allow_local = (not is_live_iifl_host(self._profile.root_base_url)) and (
                    cur_host in {"localhost", "127.0.0.1", "mock.iifl.local", "test.iifl.local"}
                )
                validated = validate_hostlookup_connection_string(
                    conn_str,
                    environment=self._environment,
                    allow_local_mock=allow_local,
                )
                root_clean = (
                    validated[: -len(INTERACTIVE_PATH_PREFIX)].rstrip("/")
                    if validated.endswith(INTERACTIVE_PATH_PREFIX)
                    else validated
                )
                with self._session_lock:
                    if uniq_key:
                        self._hostlookup_unique_key = uniq_key
                    if root_clean != self.http_engine.base_url:
                        new_profile = resolve_endpoint_profile(
                            self._environment,
                            custom_rest_url=root_clean,
                        )
                        self._profile = new_profile
                        self._params.profile = new_profile
                        self._params.rest_url = new_profile.root_base_url
                        self._params.interactive_url = new_profile.interactive_base_url
                        self._params.market_data_url = new_profile.market_data_base_url
                        self._params.wss_url = new_profile.market_data_ws_url
                        self._params.acct_wss_url = new_profile.interactive_ws_url

                        old_engine = self.http_engine
                        self.http_engine = HttpEngine(
                            venue="IIFL",
                            base_url=root_clean,
                            timeout_sec=self._timeout_sec,
                            max_read_retries=self._max_read_retries,
                            rate_limiter=self._rate_limiter,
                            binding=self._credential_binding,
                            transport=self._sync_transport,
                        )
                        old_engine.close()

                        old_async = self.async_http_engine
                        self.async_http_engine = AsyncHttpEngine(
                            venue="IIFL",
                            base_url=root_clean,
                            timeout_sec=self._timeout_sec,
                            max_read_retries=self._max_read_retries,
                            rate_limiter=self._rate_limiter,
                            binding=self._credential_binding,
                            transport=self._async_transport,
                        )
                        old_client = getattr(old_async, "_client", None)
                        if old_client is not None and not getattr(old_client, "is_closed", True):
                            self._retired_async_engines.append(old_async)
        return resp

    def login_interactive(
        self,
        *,
        app_key: str | None = None,
        secret_key: str | None = None,
        source: str | None = None,
    ) -> RequestData:
        """Call official `POST /interactive/user/session` to obtain Interactive XTS JWT."""
        with self._session_lock:
            payload = build_xts_login_payload(
                self._credential_binding,
                api_domain="interactive",
                app_key=app_key,
                secret_key=secret_key,
                source=source,
            )
        resp = self.request(
            "interactive_login",
            body=payload,
            operation_kind="write",
            include_authorization=False,
            allow_auth_refresh=False,
        )
        raw = resp.get_input_data()
        if is_iifl_payload_success(raw, operation_kind="read"):
            res = unwrap_xts_result(raw)
            if isinstance(res, Mapping):
                tok = str(res.get("token") or "").strip()
                uid = str(res.get("userID") or "").strip() or None
                is_inv = (
                    bool(res["isInvestorClient"])
                    if isinstance(res.get("isInvestorClient"), bool)
                    else None
                )
                if tok:
                    with self._session_lock:
                        self._update_domain_session_locked(
                            api_domain="interactive",
                            token=tok,
                            user_id=uid,
                            is_investor_client=is_inv,
                        )
        return resp

    def logout_interactive(self) -> RequestData:
        """Call official `DELETE /interactive/user/session` and invalidate Interactive JWT."""
        resp = self.request(
            "interactive_logout",
            operation_kind="write",
            include_authorization=True,
            allow_auth_refresh=False,
        )
        with self._session_lock:
            extra = dict(self._credential_binding.extra_secrets)
            extra.pop("access_token", None)
            self._credential_binding = CredentialBinding(
                venue="IIFL",
                api_key=self._credential_binding.api_key,
                api_secret=self._credential_binding.api_secret,
                passphrase=self._credential_binding.passphrase,
                extra_secrets=extra,
                public_metadata=dict(self._credential_binding.public_metadata),
            )
            self.http_engine.binding = self._credential_binding
            self.async_http_engine.binding = self._credential_binding
            self._interactive_token_issued_at_utc = None
            self._bump_session_generation_locked()
        return resp

    def login_market_data(
        self,
        *,
        app_key: str | None = None,
        secret_key: str | None = None,
        source: str | None = None,
    ) -> RequestData:
        """Call official `POST /apimarketdata/auth/login` to obtain Market Data XTS JWT."""
        with self._session_lock:
            payload = build_xts_login_payload(
                self._credential_binding,
                api_domain="marketdata",
                app_key=app_key,
                secret_key=secret_key,
                source=source,
            )
        resp = self.request(
            "marketdata_login",
            body=payload,
            operation_kind="write",
            include_authorization=False,
            allow_auth_refresh=False,
        )
        raw = resp.get_input_data()
        if is_iifl_payload_success(raw, operation_kind="read"):
            res = unwrap_xts_result(raw)
            if isinstance(res, Mapping):
                tok = str(res.get("token") or "").strip()
                uid = str(res.get("userID") or "").strip() or None
                if tok:
                    with self._session_lock:
                        self._update_domain_session_locked(
                            api_domain="marketdata",
                            token=tok,
                            user_id=uid if not self.client_code else None,
                            bump_generation=False,
                        )
        return resp

    def logout_market_data(self) -> RequestData:
        """Call official `DELETE /apimarketdata/auth/logout` and invalidate Market Data JWT."""
        resp = self.request(
            "marketdata_logout",
            operation_kind="write",
            include_authorization=True,
            allow_auth_refresh=False,
        )
        with self._session_lock:
            extra = dict(self._credential_binding.extra_secrets)
            extra.pop("market_access_token", None)
            self._credential_binding = CredentialBinding(
                venue="IIFL",
                api_key=self._credential_binding.api_key,
                api_secret=self._credential_binding.api_secret,
                passphrase=self._credential_binding.passphrase,
                extra_secrets=extra,
                public_metadata=dict(self._credential_binding.public_metadata),
            )
            self.http_engine.binding = self._credential_binding
            self.async_http_engine.binding = self._credential_binding
            self._market_token_issued_at_utc = None
        return resp

    def get_thirdparty_login_url(self, *, return_url: str | None = None) -> str:
        """Build official `GET /interactive/thirdparty?appKey=...&returnURL=...` URL."""
        with self._session_lock:
            app_key = self._credential_binding.api_key or ""
            ret = return_url or str(
                self._credential_binding.public_metadata.get("redirect_uri") or ""
            )
        return build_thirdparty_login_url(
            app_key,
            ret,
            root_base_url=self._profile.root_base_url,
        )

    def bind_thirdparty_redirect(self, redirect_url: str) -> str:
        """Extract `accessToken` from IIFL thirdparty callback URL and bind Interactive session."""
        tok = extract_access_token_from_redirect(redirect_url)
        with self._session_lock:
            self._update_domain_session_locked(api_domain="interactive", token=tok)
        return tok

    def cancel_all(self, symbol: Any = None, extra_data: Any = None, **kwargs: Any) -> Any:
        del symbol, extra_data, kwargs
        raise CapabilityNotSupportedError(
            "[IIFL___STK] Official IIFL Blaze XTS POST /interactive/orders/cancelall is scoped "
            "to a single exchangeSegment (not atomic account-wide across NSECM/NSEFO/BSECM/MCXFO); "
            "use cancel_all_segment(exchange_segment=...) or BtApi.cancel_all_orders()"
        )
