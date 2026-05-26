from __future__ import annotations

from typing import Union

Scalar = Union[float, str]
OrderScalar = Union[float, str, None]


DEFAULT_PAPER_CLIENT_CODE = "iifl-paper-client"
DEFAULT_LIVE_CLIENT_CODE = "iifl-live-client"


def environment_account_id(paper: bool) -> str:
    return "iifl-paper" if paper else "iifl-live"


def environment_client_code(paper: bool) -> str:
    return DEFAULT_PAPER_CLIENT_CODE if paper else DEFAULT_LIVE_CLIENT_CODE


def map_balance_payload(payload: dict[str, Scalar]) -> dict[str, float]:
    cash = float(payload.get("cash", payload.get("availableCash", 0.0)))
    value = float(payload.get("value", payload.get("netMarginAvailable", cash)))
    buying_power = float(payload.get("buying_power", payload.get("availableCash", cash)))
    return {
        "cash": cash,
        "value": value,
        "buying_power": buying_power,
    }


def map_order_payload(payload: dict[str, Scalar]) -> dict[str, OrderScalar]:
    order_id = str(payload.get("order_id", payload.get("AppOrderID", "order-unknown")))
    return {
        "id": order_id,
        "order_id": order_id,
        "external_order_id": str(payload.get("external_order_id", payload.get("OrderReferenceID", order_id))),
        "symbol": str(payload.get("symbol", payload.get("TradingSymbol", "UNKNOWN"))),
        "side": str(payload.get("side", payload.get("OrderSide", "BUY"))).lower(),
        "quantity": float(payload.get("quantity", payload.get("OrderQuantity", 0.0))),
        "status": str(payload.get("status", payload.get("OrderStatus", "new"))).lower(),
        "price": float(payload["price"]) if "price" in payload else None,
    }


def map_position_payload(payload: dict[str, Scalar]) -> dict[str, Scalar]:
    return {
        "instrument": str(payload.get("instrument", payload.get("TradingSymbol", "UNKNOWN"))),
        "volume": float(payload.get("volume", payload.get("Quantity", 0.0))),
        "price": float(payload.get("price", payload.get("AveragePrice", 0.0))),
        "market_value": float(payload.get("market_value", payload.get("MTM", 0.0))),
    }


def map_quote_payload(symbol: str, payload: dict[str, float], *, provider: str) -> dict[str, object]:
    return {
        "symbol": symbol,
        "price": float(payload.get("price", payload.get("LastTradedPrice", 0.0))),
        "provider": provider,
    }
