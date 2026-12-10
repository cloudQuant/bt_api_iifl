"""Concrete L0 typed ports for IIFL Blaze XTS (`IIFL___STK`).

Implements:
- `IiflSymbolCodec` (`SymbolCodecPort`)
- `IiflSocketIoStreamAdapter` (`MarketStreamPort` — Interactive & Market Data Socket.IO normalizer)
- `IiflAccountSessionAdapter` (`AccountSessionPort` — verifies Interactive session via
  `GET /interactive/user/profile`, honors daily **06:00 AM IST** reset, and re-logs in via
  `POST /interactive/user/session`)
- `IiflMarketSessionAdapter` (`MarketSessionProviderPort` — verifies Market Data XTS session)
- `IiflExecutionIdentityAssuranceAdapter` (`ExecutionIdentityAssurancePort` — verifies remote
  `result.ClientId` from `GET /interactive/user/profile` and configured `live`/`paper` environment)
- `IiflOrderPositionEvidenceAdapter` (`OrderPositionEvidencePort` — verifies authoritative
  `GET /interactive/orders` + `GET /interactive/portfolio/positions` cuts)
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from bt_api_base.contracts.ports import (
    AccountSessionPort,
    ExecutionIdentityAssurancePort,
    MarketSessionProviderPort,
    MarketStreamPort,
    OrderPositionEvidencePort,
)

from bt_api_iifl.containers import extract_iifl_position_rows, unwrap_xts_result
from bt_api_iifl.environment import parse_iifl_environment
from bt_api_iifl.errors import is_iifl_payload_success
from bt_api_iifl.feeds.stock import IiflRequestDataStock
from bt_api_iifl.symbol_codec import IiflSymbolCodec
from bt_api_iifl.ws_stream import IiflSocketIoStreamAdapter

__all__ = [
    "IiflAccountSessionAdapter",
    "IiflExecutionIdentityAssuranceAdapter",
    "IiflMarketSessionAdapter",
    "IiflOrderPositionEvidenceAdapter",
    "IiflSocketIoStreamAdapter",
    "IiflSymbolCodec",
    "create_iifl_account_session_port",
    "create_iifl_identity_assurance_port",
    "create_iifl_market_session_port",
    "create_iifl_order_position_evidence_port",
    "create_iifl_stream_port",
    "create_iifl_symbol_codec",
]


class IiflAccountSessionAdapter(AccountSessionPort):
    """Authenticated IIFL Interactive XTS session port with daily 06:00 AM IST check & re-login."""

    def __init__(self, feed: IiflRequestDataStock, *, account_id: str | None = None) -> None:
        self._feed = feed
        self._account_id = account_id.strip() if account_id and account_id.strip() else None
        self._manual_offset = 0
        self._verified_generation: int | None = None

    def bump_generation(self) -> int:
        self._manual_offset += 1
        self._verified_generation = None
        return self.session_generation()

    def session_generation(self) -> int:
        return self._feed.session_generation + self._manual_offset

    def verify_once(self) -> bool:
        if self._feed.is_closed or not self._feed.ensure_valid_session(api_domain="interactive"):
            self._verified_generation = None
            return False
        dealer_cid = (
            self._account_id
            if (not self._feed.is_investor_client and self._account_id)
            else None
        )
        try:
            resp = self._feed.get_profile(client_id=dealer_cid)
            raw = resp.get_input_data()
            res = unwrap_xts_result(raw)
            ok = (
                is_iifl_payload_success(raw, operation_kind="read")
                and isinstance(res, Mapping)
                and bool(
                    str(
                        res.get("ClientId") or res.get("ClientID") or res.get("userID") or ""
                    ).strip()
                )
            )
            self._verified_generation = self.session_generation() if ok else None
            return ok
        except Exception:
            self._verified_generation = None
            return False

    def is_ready(self) -> bool:
        if self._feed.is_closed or not self._feed.has_credentials(api_domain="interactive"):
            return False
        return self._verified_generation == self.session_generation()


class IiflMarketSessionAdapter(MarketSessionProviderPort):
    """Market Data XTS session readiness port."""

    def __init__(
        self,
        feed: IiflRequestDataStock,
        stream: MarketStreamPort | None = None,
    ) -> None:
        self._feed = feed
        self._stream = stream

    def is_market_ready(self) -> bool:
        if self._feed.is_closed:
            return False
        if self._stream is not None and self._stream.is_healthy:
            return True
        return self._feed.is_connected() and (
            self._feed.has_credentials(api_domain="marketdata")
            or self._feed.can_refresh_session(api_domain="marketdata")
        )


class IiflExecutionIdentityAssuranceAdapter(ExecutionIdentityAssurancePort):
    """Verifies environment (`live`/`paper`) and remote `ClientId` via `/user/profile`."""

    def __init__(
        self,
        feed: IiflRequestDataStock,
        account_id: str = "iifl-default",
        *,
        expected_client_code: str | None = None,
    ) -> None:
        self._feed = feed
        self._account_id = account_id
        self._explicit_expected_client_code = (
            expected_client_code.strip().upper()
            if expected_client_code and expected_client_code.strip()
            else None
        )

    def _resolve_expected_client_code(self, expected_account_id: str) -> str | None:
        if self._explicit_expected_client_code is not None:
            return self._explicit_expected_client_code
        feed_cid = self._feed.client_code.strip().upper()
        if feed_cid:
            return feed_cid
        acct_clean = expected_account_id.strip()
        if acct_clean and acct_clean.lower() != "iifl-default":
            return acct_clean.upper()
        return None

    def verify_account_identity(self, expected_account_id: str, expected_environment: str) -> bool:
        if self._feed.is_closed or expected_account_id != self._account_id:
            return False
        try:
            norm_env = parse_iifl_environment(expected_environment)
        except Exception:
            return False
        env_info = self._feed.get_environment_info()
        if not env_info.get("verified") or env_info.get("environment") != norm_env:
            return False
        if not self._feed.ensure_valid_session(api_domain="interactive"):
            return False
        expected_cid = self._resolve_expected_client_code(expected_account_id)
        dealer_cid = (
            expected_cid
            if (not self._feed.is_investor_client and expected_cid is not None)
            else None
        )
        try:
            resp = self._feed.get_profile(client_id=dealer_cid)
            raw = resp.get_input_data()
            if not is_iifl_payload_success(raw):
                return False
            res = unwrap_xts_result(raw)
            if not isinstance(res, Mapping):
                return False
            remote_cid = (
                str(res.get("ClientId") or res.get("ClientID") or res.get("userID") or "")
                .strip()
                .upper()
            )
            if not remote_cid:
                return False
            return expected_cid is None or remote_cid == expected_cid
        except Exception:
            return False


class IiflOrderPositionEvidenceAdapter(OrderPositionEvidencePort):
    """Verifies authoritative open-order (`/interactive/orders`) & position (`/positions`) cuts."""

    def __init__(
        self,
        feed: IiflRequestDataStock,
        account_id: str = "iifl-default",
    ) -> None:
        self._feed = feed
        self._account_id = account_id

    def has_authoritative_cut(self, account_id: str) -> bool:
        if self._feed.is_closed or account_id != self._account_id:
            return False
        if not self._feed.ensure_valid_session(api_domain="interactive"):
            return False
        dealer_cid = (
            account_id.strip()
            if (
                not self._feed.is_investor_client
                and account_id.strip()
                and account_id.strip().lower() != "iifl-default"
            )
            else None
        )
        try:
            ord_raw = self._feed.get_order_book(client_id=dealer_cid).get_input_data()
            pos_raw = self._feed.get_positions(client_id=dealer_cid).get_input_data()
            if not (is_iifl_payload_success(ord_raw) and is_iifl_payload_success(pos_raw)):
                return False
            ord_rows = unwrap_xts_result(ord_raw)
            pos_res = unwrap_xts_result(pos_raw)
            pos_ok = isinstance(pos_res, list) or (
                isinstance(pos_res, Mapping)
                and isinstance(extract_iifl_position_rows(pos_raw), list)
            )
            return isinstance(ord_rows, list) and pos_ok
        except Exception:
            return False


def create_iifl_symbol_codec() -> IiflSymbolCodec:
    return IiflSymbolCodec("STK")


def create_iifl_stream_port(
    route: str = "IIFL___STK",
    **kwargs: Any,
) -> IiflSocketIoStreamAdapter:
    return IiflSocketIoStreamAdapter(route=route, **kwargs)


def create_iifl_account_session_port(
    feed: IiflRequestDataStock,
    *,
    account_id: str | None = None,
) -> IiflAccountSessionAdapter:
    return IiflAccountSessionAdapter(feed, account_id=account_id)


def create_iifl_market_session_port(
    feed: IiflRequestDataStock,
    stream: MarketStreamPort | None = None,
) -> IiflMarketSessionAdapter:
    return IiflMarketSessionAdapter(feed, stream=stream)


def create_iifl_identity_assurance_port(
    feed: IiflRequestDataStock,
    account_id: str = "iifl-default",
    *,
    expected_client_code: str | None = None,
) -> IiflExecutionIdentityAssuranceAdapter:
    return IiflExecutionIdentityAssuranceAdapter(
        feed,
        account_id=account_id,
        expected_client_code=expected_client_code,
    )


def create_iifl_order_position_evidence_port(
    feed: IiflRequestDataStock,
    account_id: str = "iifl-default",
) -> IiflOrderPositionEvidenceAdapter:
    return IiflOrderPositionEvidenceAdapter(feed, account_id=account_id)
