from bt_api_iifl.gateway.adapter import IiflGatewayAdapter


def test_gateway_adapter_connect_balance_and_positions() -> None:
    adapter = IiflGatewayAdapter(access_token="demo-token", client_code="demo-client", paper=True)

    adapter.connect()
    balance = adapter.get_balance()
    positions = adapter.get_positions()
    adapter.disconnect()

    assert balance["cash"] == 325000.0
    assert balance["value"] == 325000.0
    assert balance["buying_power"] == 650000.0
    assert positions == []


def test_gateway_adapter_subscribe_place_and_cancel_order() -> None:
    adapter = IiflGatewayAdapter(access_token="demo-token", client_code="demo-client", paper=True)

    subscribed = adapter.subscribe_symbols(["NSE:RELIANCE"])
    order = adapter.place_order({"symbol": "NSE:RELIANCE", "side": "buy", "volume": 2, "price": 2925.0})
    cancelled = adapter.cancel_order({"order_id": order["order_id"]})

    assert subscribed == {"symbols": ["NSE:RELIANCE"]}
    assert order["symbol"] == "NSE:RELIANCE"
    assert order["status"] == "complete"
    assert cancelled["order_id"] == order["order_id"]
