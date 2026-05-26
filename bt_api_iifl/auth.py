from __future__ import annotations

BASE_URL = "https://ttblaze.iifl.com"
PAPER_BASE_URL = BASE_URL
LIVE_BASE_URL = BASE_URL
MARKET_DATA_URL = f"{BASE_URL}/apimarketdata"
INTERACTIVE_URL = f"{BASE_URL}/interactive"


def resolve_base_url(paper: bool) -> str:
    return PAPER_BASE_URL if paper else LIVE_BASE_URL


def validate_credentials(*, access_token: str, client_code: str) -> None:
    if not access_token:
        raise ValueError("iifl access_token must not be empty")
    if not client_code:
        raise ValueError("iifl client_code must not be empty")


def build_auth_headers(*, access_token: str, client_code: str) -> dict[str, str]:
    validate_credentials(access_token=access_token, client_code=client_code)
    return {
        "Authorization": access_token,
        "X-ClientCode": client_code,
        "Accept": "application/json",
        "Content-Type": "application/json",
    }
