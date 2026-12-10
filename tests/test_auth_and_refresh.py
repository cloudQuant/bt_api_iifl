"""Unit tests for IIFL Blaze XTS dual authentication, 06:00 AM IST reset, and domain validation."""

from __future__ import annotations

from datetime import UTC, datetime

import httpx
import pytest
from bt_api_base.contracts.errors import (
    CapabilityNotSupportedError,
    ContractError,
    CredentialConflictError,
)
from bt_api_base.error import UnifiedErrorCode

from bt_api_iifl.auth import (
    build_iifl_auth_headers,
    build_thirdparty_login_url,
    build_xts_login_payload,
    decode_jwt_exp_utc,
    extract_access_token_from_redirect,
    extract_iifl_credentials,
    is_xts_token_expired,
    normalize_raw_xts_token,
)
from bt_api_iifl.environment import (
    HAS_OFFICIAL_SANDBOX,
    LIVE_ROOT_URL,
    PAPER_MOCK_ROOT_URL,
    parse_iifl_environment,
    resolve_endpoint_profile,
    validate_environment_url,
    validate_hostlookup_connection_string,
)
from bt_api_iifl.errors import IiflErrorTranslator, redact_iifl_sensitive_data
from bt_api_iifl.feeds.stock import IiflRequestDataStock
from tests.conftest import (
    DEMO_INTERACTIVE_JWT,
    DEMO_MARKET_JWT,
    build_golden_mock_feed,
    load_golden_json,
)


def test_raw_jwt_header_without_bearer_prefix() -> None:
    assert normalize_raw_xts_token(f"Bearer {DEMO_INTERACTIVE_JWT}") == DEMO_INTERACTIVE_JWT
    binding = extract_iifl_credentials(
        {
            "api_key": "int_app_key",
            "api_secret": "int_secret_val",
            "access_token": f"Bearer {DEMO_INTERACTIVE_JWT}",
            "market_api_key": "mkt_app_key",
            "market_api_secret": "mkt_secret_val",
            "market_access_token": DEMO_MARKET_JWT,
            "client_code": "IIFL0001",
        }
    )
    int_headers = build_iifl_auth_headers(binding, api_domain="interactive")
    mkt_headers = build_iifl_auth_headers(binding, api_domain="marketdata")
    assert int_headers["Authorization"] == DEMO_INTERACTIVE_JWT
    assert mkt_headers["Authorization"] == DEMO_MARKET_JWT
    assert "X-ClientCode" not in int_headers

    login_body = build_xts_login_payload(binding, api_domain="interactive")
    assert login_body == {
        "secretKey": "int_secret_val",
        "appKey": "int_app_key",
        "source": "WEBAPI",
    }


def test_conflicting_credential_aliases_rejected() -> None:
    with pytest.raises(CredentialConflictError):
        extract_iifl_credentials(
            {
                "api_key": "key_alpha",
                "interactive_app_key": "key_beta",
            }
        )


def test_jwt_exp_and_daily_0600_ist_reset() -> None:
    exp_dt = decode_jwt_exp_utc(DEMO_INTERACTIVE_JWT)
    assert exp_dt == datetime(2100, 1, 1, 0, 0, tzinfo=UTC)

    # Token issued at 2026-12-09 20:00 IST (14:30 UTC) resets at 2026-12-10 06:00 IST (00:30 UTC)
    issued_utc = datetime(2026, 12, 9, 14, 30, tzinfo=UTC)
    before_reset_utc = datetime(2026, 12, 10, 0, 15, tzinfo=UTC)
    after_reset_utc = datetime(2026, 12, 10, 0, 31, tzinfo=UTC)

    assert not is_xts_token_expired(
        token=DEMO_INTERACTIVE_JWT,
        issued_at_utc=issued_utc,
        now_utc=before_reset_utc,
    )
    assert is_xts_token_expired(
        token=DEMO_INTERACTIVE_JWT,
        issued_at_utc=issued_utc,
        now_utc=after_reset_utc,
    )


def test_environment_isolation_and_hostlookup_domain_guard() -> None:
    assert HAS_OFFICIAL_SANDBOX is False
    assert parse_iifl_environment("live") == "live"
    assert parse_iifl_environment("paper") == "paper"

    with pytest.raises(CapabilityNotSupportedError):
        parse_iifl_environment("sandbox")

    with pytest.raises(ContractError):
        parse_iifl_environment("live", paper=True)

    live_profile = resolve_endpoint_profile("live")
    paper_profile = resolve_endpoint_profile("paper")
    assert live_profile.root_base_url == LIVE_ROOT_URL
    assert paper_profile.root_base_url == PAPER_MOCK_ROOT_URL
    assert paper_profile.root_base_url != live_profile.root_base_url

    with pytest.raises(ContractError):
        validate_environment_url("paper", "https://ttblaze.iifl.com")

    assert (
        validate_hostlookup_connection_string(
            "https://ttblaze.iifl.com/interactive",
            environment="live",
        )
        == "https://ttblaze.iifl.com/interactive"
    )
    with pytest.raises(ContractError):
        validate_hostlookup_connection_string(
            "https://unregistered-external-host.example/interactive",
            environment="live",
        )


def test_thirdparty_login_url_and_redirect_token_extraction() -> None:
    url = build_thirdparty_login_url(
        "APPKEY123",
        "https://app.client.example/callback",
    )
    assert url.startswith("https://ttblaze.iifl.com/interactive/thirdparty?")
    assert "appKey=APPKEY123" in url

    tok = extract_access_token_from_redirect(
        f"https://app.client.example/callback?accessToken={DEMO_INTERACTIVE_JWT}"
    )
    assert tok == DEMO_INTERACTIVE_JWT


def test_reactive_relogin_on_expired_xts_session_and_generation_bump() -> None:
    err_fixtures = load_golden_json("errors.json")
    int_login = load_golden_json("interactive_login.json")
    balance = load_golden_json("balance.json")

    call_log: list[tuple[str, str, str]] = []
    balance_attempts = 0

    def _handler(req: httpx.Request) -> httpx.Response:
        nonlocal balance_attempts
        call_log.append((req.method, req.url.path, req.headers.get("Authorization", "")))
        if req.url.path == "/interactive/user/balance":
            balance_attempts += 1
            if balance_attempts == 1:
                return httpx.Response(200, json=err_fixtures["session_expired"])
            return httpx.Response(200, json=balance)
        if req.url.path == "/interactive/user/session" and req.method == "POST":
            return httpx.Response(200, json=int_login)
        return httpx.Response(404, json={"type": "error", "code": "e-request-0001"})

    generations: list[int] = []
    feed = IiflRequestDataStock(
        environment="live",
        api_key="demo_int_key",
        api_secret="demo_int_secret",
        access_token="eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJvbGQifQ.old_sig",
        client_code="IIFL0001",
        transport=httpx.MockTransport(_handler),
    )
    try:
        feed.register_generation_listener(generations.append)
        resp = feed.get_balance()
        items = resp.get_data()
        assert len(items) == 1
        assert balance_attempts == 2
        assert generations == [2]
        assert call_log[1][1] == "/interactive/user/session"
        assert call_log[2][2] == int_login["result"]["token"]
    finally:
        feed.disconnect()


def test_hostlookup_discovery_and_error_translation_redaction() -> None:
    feed = build_golden_mock_feed()
    try:
        hl_resp = feed.discover_host(access_password="2021HostLookUpAccess")
        assert hl_resp.get_input_data()["result"]["uniqueKey"] == "IIFL_XTS_PROD_KEY_01"
        assert feed.get_environment_info()["hostlookup_unique_key"] == "IIFL_XTS_PROD_KEY_01"
    finally:
        feed.disconnect()

    err_fixtures = load_golden_json("errors.json")
    ip_err = IiflErrorTranslator.translate(err_fixtures["untrusted_ip"], "IIFL")
    assert ip_err is not None
    assert ip_err.code == UnifiedErrorCode.PERMISSION_DENIED

    margin_err = IiflErrorTranslator.translate(err_fixtures["margin_shortfall"], "IIFL")
    assert margin_err is not None
    assert margin_err.code == UnifiedErrorCode.INSUFFICIENT_MARGIN

    redacted = redact_iifl_sensitive_data(
        f"Authorization: {DEMO_INTERACTIVE_JWT} secretKey=sample_xts_key_value"
    )
    assert DEMO_INTERACTIVE_JWT not in redacted
    assert "sample_xts_key_value" not in redacted
