from bt_api_iifl.mapping import (
    environment_account_id,
    environment_client_code,
    map_balance_payload,
    map_order_payload,
    map_position_payload,
    map_quote_payload,
)


def test_environment_defaults_use_paper_and_live_names() -> None:
    assert environment_account_id(True) == "iifl-paper"
    assert environment_account_id(False) == "iifl-live"
    assert environment_client_code(True) == "iifl-paper-client"
    assert environment_client_code(False) == "iifl-live-client"


def test_map_quote_payload_returns_stable_quote_shape() -> None:
    quote = map_quote_payload("NSE:RELIANCE", {"LastTradedPrice": 2925.0}, provider="iifl")

    assert quote == {
        "symbol": "NSE:RELIANCE",
        "price": 2925.0,
        "provider": "iifl",
    }


def test_map_balance_payload_returns_gateway_balance_shape() -> None:
    account = map_balance_payload(
        {
            "availableCash": 10000.0,
            "netMarginAvailable": 10250.0,
            "buying_power": 19800.0,
        }
    )

    assert account["cash"] == 10000.0
    assert account["value"] == 10250.0
    assert account["buying_power"] == 19800.0


def test_map_order_payload_returns_gateway_order_shape() -> None:
    order = map_order_payload(
        {
            "AppOrderID": "ord-1",
            "TradingSymbol": "NSE:RELIANCE",
            "OrderSide": "BUY",
            "OrderQuantity": 2.0,
            "OrderStatus": "complete",
        }
    )

    assert order["order_id"] == "ord-1"
    assert order["symbol"] == "NSE:RELIANCE"
    assert order["status"] == "complete"
    assert order["quantity"] == 2.0


def test_map_position_payload_returns_gateway_position_shape() -> None:
    position = map_position_payload(
        {
            "TradingSymbol": "NSE:RELIANCE",
            "Quantity": 3,
            "AveragePrice": 2925.0,
            "MTM": 8775.0,
        }
    )

    assert position["instrument"] == "NSE:RELIANCE"
    assert position["volume"] == 3.0
    assert position["price"] == 2925.0
    assert position["market_value"] == 8775.0
