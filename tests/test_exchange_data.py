from bt_api_iifl import IiflExchangeDataStock
from bt_api_iifl.exchange_data import IiflExchangeData


def test_exchange_data_stock_exposes_expected_rest_url_and_exchange_name() -> None:
    data = IiflExchangeDataStock()

    assert isinstance(data, IiflExchangeData)
    assert data.exchange_name == "IIFL"
    assert data.rest_url.startswith("https://")
    assert data.wss_url.startswith("wss://")
