"""Official IIFL Blaze XTS exchange metadata, 24 REST endpoint definitions, and Socket.IO paths.

Grounded 1-to-1 in official IIFL Blaze XTS & Symphony FinTech documentation:
- Interactive API (`https://ttblaze.iifl.com/doc/interactive/`):
  `/hostlookup`, `/interactive/user/{session,profile,balance}`, `/interactive/orders`,
  `/interactive/orders/{trades,cancelall,bracket,cover}`,
  `/interactive/portfolio/{positions,holdings,positions/convert,squareoff}`.
- Market Data API (`https://ttblaze.iifl.com/doc/apimarketdata/`):
  `/apimarketdata/auth/{login,logout}`, `/apimarketdata/config/clientConfig`,
  `/apimarketdata/instruments/{master,quotes,ohlc,subscription,indexlist}`,
  `/apimarketdata/search/{instrumentsbyid,instruments}`.
"""

from __future__ import annotations

from bt_api_base.containers.exchanges.exchange_data import ExchangeData

from bt_api_iifl.auth import IiflApiDomain
from bt_api_iifl.environment import (
    IiflEndpointProfile,
    IiflEnvironment,
    parse_iifl_environment,
    resolve_endpoint_profile,
)
from bt_api_iifl.normalization import IIFL_KLINE_COMPRESSIONS

# Endpoint key -> (HTTP method, path from root_base_url, api_domain)
IIFL_REST_ENDPOINTS: dict[str, tuple[str, str, IiflApiDomain]] = {
    # Dynamic Host Discovery
    "hostlookup": ("POST", "/hostlookup", "hostlookup"),
    # Interactive Authentication & Account
    "interactive_login": ("POST", "/interactive/user/session", "interactive"),
    "interactive_logout": ("DELETE", "/interactive/user/session", "interactive"),
    "get_profile": ("GET", "/interactive/user/profile", "interactive"),
    "get_account": ("GET", "/interactive/user/profile", "interactive"),
    "get_balance": ("GET", "/interactive/user/balance", "interactive"),
    "get_balances": ("GET", "/interactive/user/balance", "interactive"),
    # Interactive Order Management (Normal, Bracket, Cover)
    "get_orders": ("GET", "/interactive/orders", "interactive"),
    "get_order_history": ("GET", "/interactive/orders", "interactive"),
    "get_trades": ("GET", "/interactive/orders/trades", "interactive"),
    "place_order": ("POST", "/interactive/orders", "interactive"),
    "modify_order": ("PUT", "/interactive/orders", "interactive"),
    "cancel_order": ("DELETE", "/interactive/orders", "interactive"),
    "cancel_all_segment": ("POST", "/interactive/orders/cancelall", "interactive"),
    "place_bracket_order": ("POST", "/interactive/orders/bracket", "interactive"),
    "modify_bracket_order": ("PUT", "/interactive/orders/bracket", "interactive"),
    "cancel_bracket_order": ("DELETE", "/interactive/orders/bracket", "interactive"),
    "place_cover_order": ("POST", "/interactive/orders/cover", "interactive"),
    "exit_cover_order": ("PUT", "/interactive/orders/cover", "interactive"),
    # Interactive Portfolio Management
    "get_positions": ("GET", "/interactive/portfolio/positions", "interactive"),
    "get_holdings": ("GET", "/interactive/portfolio/holdings", "interactive"),
    "convert_position": ("PUT", "/interactive/portfolio/positions/convert", "interactive"),
    "squareoff_position": ("PUT", "/interactive/portfolio/squareoff", "interactive"),
    # Market Data Authentication & Metadata
    "marketdata_login": ("POST", "/apimarketdata/auth/login", "marketdata"),
    "marketdata_logout": ("DELETE", "/apimarketdata/auth/logout", "marketdata"),
    "get_client_config": ("GET", "/apimarketdata/config/clientConfig", "marketdata"),
    "get_master": ("POST", "/apimarketdata/instruments/master", "marketdata"),
    "get_index_list": ("GET", "/apimarketdata/instruments/indexlist", "marketdata"),
    "search_instruments_by_id": ("GET", "/apimarketdata/search/instrumentsbyid", "marketdata"),
    "search_instruments": ("GET", "/apimarketdata/search/instruments", "marketdata"),
    # Market Data Quotes, Depth, OHLC & Stream Subscription
    "get_quotes": ("POST", "/apimarketdata/instruments/quotes", "marketdata"),
    "get_quote": ("POST", "/apimarketdata/instruments/quotes", "marketdata"),
    "get_depth": ("POST", "/apimarketdata/instruments/quotes", "marketdata"),
    "get_ohlc": ("GET", "/apimarketdata/instruments/ohlc", "marketdata"),
    "get_history": ("GET", "/apimarketdata/instruments/ohlc", "marketdata"),
    "marketdata_subscribe": ("POST", "/apimarketdata/instruments/subscription", "marketdata"),
    "marketdata_unsubscribe": ("PUT", "/apimarketdata/instruments/subscription", "marketdata"),
}

__all__ = [
    "IIFL_REST_ENDPOINTS",
    "IiflExchangeData",
    "IiflExchangeDataStock",
]


class IiflExchangeData(ExchangeData):
    """Official IIFL Blaze XTS endpoint & parameter catalog."""

    def __init__(
        self,
        asset_type: str = "STK",
        *,
        paper: bool | None = None,
        environment: str | None = None,
        custom_rest_url: str | None = None,
        custom_market_data_url: str | None = None,
        custom_ws_url: str | None = None,
    ) -> None:
        super().__init__()
        self.exchange_name = "IIFL"
        self.asset_type = asset_type.strip().upper() or "STK"
        if environment is None and paper is None:
            resolved_env: IiflEnvironment = "live"
        else:
            resolved_env = parse_iifl_environment(environment, paper=paper)
        self.environment: IiflEnvironment = resolved_env
        self.paper: bool = resolved_env == "paper"
        self.profile: IiflEndpointProfile = resolve_endpoint_profile(
            resolved_env,
            custom_rest_url=custom_rest_url,
            custom_market_data_url=custom_market_data_url,
            custom_ws_url=custom_ws_url,
        )
        self.rest_url = self.profile.root_base_url
        self.interactive_url = self.profile.interactive_base_url
        self.market_data_url = self.profile.market_data_base_url
        self.wss_url = self.profile.market_data_ws_url
        self.acct_wss_url = self.profile.interactive_ws_url
        self.socket_io_path = self.profile.market_data_socketio_path
        self.interactive_socket_io_path = self.profile.interactive_socketio_path

        self.rest_methods: dict[str, str] = {k: v[0] for k, v in IIFL_REST_ENDPOINTS.items()}
        self.rest_paths: dict[str, str] = {k: v[1] for k, v in IIFL_REST_ENDPOINTS.items()}
        self.rest_domains: dict[str, IiflApiDomain] = {
            k: v[2] for k, v in IIFL_REST_ENDPOINTS.items()
        }
        self.kline_periods: dict[str, str] = dict(IIFL_KLINE_COMPRESSIONS)
        self.reverse_kline_periods: dict[str, str] = {
            "1": "1s",
            "60": "1m",
            "120": "2m",
            "180": "3m",
            "300": "5m",
            "600": "10m",
            "900": "15m",
            "1800": "30m",
            "3600": "1h",
            "7200": "2h",
            "14400": "4h",
            "D": "1d",
        }
        self.legal_currency = ["INR"]

    def get_rest_method(self, key: str) -> str:
        method = self.rest_methods.get(key)
        if not method:
            self.raise_path_error(self.exchange_name, key)
        return str(method)

    def get_rest_path(self, key: str) -> str:
        path = self.rest_paths.get(key)
        if not path:
            self.raise_path_error(self.exchange_name, key)
        return str(path)

    def get_rest_domain(self, key: str) -> IiflApiDomain:
        domain = self.rest_domains.get(key)
        if domain is None:
            return "marketdata" if "/apimarketdata/" in key else "interactive"
        return domain

    def get_rest_url(self, key: str, **params: str) -> tuple[str, str]:
        method = self.get_rest_method(key)
        path = self.get_rest_path(key).format(**params)
        domain = self.get_rest_domain(key)
        if domain == "marketdata" and path.startswith("/apimarketdata"):
            suffix = path[len("/apimarketdata") :]
            return method, f"{self.market_data_url}{suffix}"
        if domain == "interactive" and path.startswith("/interactive"):
            suffix = path[len("/interactive") :]
            return method, f"{self.interactive_url}{suffix}"
        return method, f"{self.rest_url}{path}"


class IiflExchangeDataStock(IiflExchangeData):
    """Default `IIFL___STK` exchange metadata (NSE, BSE & MCX segments via IIFL Blaze XTS)."""

    def __init__(
        self,
        *,
        paper: bool | None = None,
        environment: str | None = None,
        custom_rest_url: str | None = None,
        custom_market_data_url: str | None = None,
        custom_ws_url: str | None = None,
    ) -> None:
        super().__init__(
            asset_type="STK",
            paper=paper,
            environment=environment,
            custom_rest_url=custom_rest_url,
            custom_market_data_url=custom_market_data_url,
            custom_ws_url=custom_ws_url,
        )
