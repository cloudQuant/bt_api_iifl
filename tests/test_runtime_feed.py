from bt_api_base.balance_utils import simple_balance_handler

from bt_api_iifl.runtime.feed import IiflRequestDataStock


def test_runtime_feed_balance_returns_request_data_with_account_container() -> None:
    feed = IiflRequestDataStock(account_id="iifl-paper", client_code="iifl-paper-client")

    balance_data = feed.get_balance()
    balance_data.init_data()
    accounts = balance_data.get_data()
    value_result, cash_result = simple_balance_handler(accounts)

    assert len(accounts) == 1
    assert accounts[0].get_account_id() == "iifl-paper"
    assert value_result["INR"]["value"] == 325000.0
    assert cash_result["INR"]["cash"] == 650000.0


def test_runtime_feed_kline_make_order_and_cancel_order_have_minimal_behavior() -> None:
    feed = IiflRequestDataStock(account_id="iifl-paper", client_code="iifl-paper-client")

    bars = feed.get_kline("NSE:RELIANCE", "1D", count=3)
    order = feed.make_order("NSE:RELIANCE", 2, 2925.0, "limit")
    cancelled = feed.cancel_order("NSE:RELIANCE", order["order_id"])

    bars.init_data()
    rows = bars.get_data()

    assert len(rows) == 3
    assert rows[0]["symbol"] == "NSE:RELIANCE"
    assert order["symbol"] == "NSE:RELIANCE"
    assert order["status"] == "complete"
    assert cancelled["status"] == "canceled"
