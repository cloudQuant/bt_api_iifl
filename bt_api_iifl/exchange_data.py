from __future__ import annotations

from bt_api_base.containers.exchanges.exchange_data import ExchangeData

from bt_api_iifl.auth import INTERACTIVE_URL, MARKET_DATA_URL

PAPER_WSS_URL = "wss://ttblaze.iifl.com/apimarketdata/socket.io"
LIVE_WSS_URL = "wss://ttblaze.iifl.com/apimarketdata/socket.io"
SOCKET_IO_PATH = "/apimarketdata/socket.io"

__all__ = ["IiflExchangeData", "IiflExchangeDataStock"]


class IiflExchangeData(ExchangeData):
    def __init__(self, asset_type: str = "STK", paper: bool = True) -> None:
        super().__init__()
        self.exchange_name = "IIFL"
        self.asset_type = asset_type
        self.rest_url = INTERACTIVE_URL
        self.market_data_url = MARKET_DATA_URL
        self.wss_url = PAPER_WSS_URL if paper else LIVE_WSS_URL
        self.socket_io_path = SOCKET_IO_PATH
        self.acct_wss_url = self.wss_url
        self.rest_paths = {
            "get_account": "/user/session",
            "get_balances": "/user/balance",
            "get_positions": "/portfolio/positions",
            "get_orders": "/orders",
            "get_quote": "/instruments/quotes",
            "get_history": "/instruments/ohlc",
            "place_order": "/orders",
            "cancel_order": "/orders/{order_id}",
            "marketdata_login": "/auth/login",
            "marketdata_subscribe": "/instruments/subscription",
        }
        self.kline_periods = {
            "1Min": "1m",
            "5Min": "5m",
            "15Min": "15m",
            "1D": "1d",
        }
        self.reverse_kline_periods = {value: key for key, value in self.kline_periods.items()}
        self.legal_currency = ["INR"]

    def get_rest_path(self, key: str) -> str:
        path = self.rest_paths.get(key)
        if not path:
            self.raise_path_error(self.exchange_name, key)
        return str(path)

    def get_rest_url(self, key: str, **params: str) -> tuple[str, str]:
        path = self.get_rest_path(key).format(**params)
        base_url = self.market_data_url if key in {"get_quote", "get_history", "marketdata_login", "marketdata_subscribe"} else self.rest_url
        method = "DELETE" if key == "cancel_order" else "POST"
        return method, f"{base_url}{path}"


class IiflExchangeDataStock(IiflExchangeData):
    def __init__(self) -> None:
        super().__init__(asset_type="STK", paper=True)
