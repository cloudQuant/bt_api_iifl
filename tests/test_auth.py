import pytest

from bt_api_iifl.auth import (
    INTERACTIVE_URL,
    LIVE_BASE_URL,
    MARKET_DATA_URL,
    PAPER_BASE_URL,
    build_auth_headers,
    resolve_base_url,
    validate_credentials,
)


def test_resolve_base_url_for_paper_and_live() -> None:
    assert resolve_base_url(True) == PAPER_BASE_URL
    assert resolve_base_url(False) == LIVE_BASE_URL
    assert INTERACTIVE_URL.endswith("/interactive")
    assert MARKET_DATA_URL.endswith("/apimarketdata")


def test_build_auth_headers_uses_iifl_header_shape() -> None:
    headers = build_auth_headers(access_token="demo-token", client_code="demo-client")

    assert headers["Authorization"] == "demo-token"
    assert headers["X-ClientCode"] == "demo-client"
    assert headers["Accept"] == "application/json"


@pytest.mark.parametrize(
    ("access_token", "client_code"),
    [("", "demo-client"), ("demo-token", "")],
)
def test_validate_credentials_rejects_missing_values(access_token: str, client_code: str) -> None:
    with pytest.raises(ValueError):
        validate_credentials(access_token=access_token, client_code=client_code)
