from bt_api_base.plugins.protocol import PluginInfo
from bt_api_base.registry import ExchangeRegistry

from bt_api_iifl import __version__
from bt_api_iifl.exchange_data import IiflExchangeDataStock
from bt_api_iifl.gateway.adapter import IiflGatewayAdapter
from bt_api_iifl.plugin import register_plugin
from bt_api_iifl.runtime.feed import IiflRequestDataStock


class _RuntimeFactory:
    adapters: dict[str, type] = {}

    @classmethod
    def register_adapter(cls, exchange: str, adapter: type) -> None:
        cls.adapters[exchange] = adapter


def test_register_plugin_returns_plugin_info() -> None:
    _RuntimeFactory.adapters = {}
    ExchangeRegistry.clear()

    info = register_plugin(ExchangeRegistry, _RuntimeFactory)

    assert isinstance(info, PluginInfo)
    assert info.name == "bt_api_iifl"
    assert info.version == __version__
    assert info.core_requires == ">=0.15,<1.0"
    assert info.supported_exchanges == ("IIFL___STK",)
    assert info.supported_asset_types == ("STK",)
    assert _RuntimeFactory.adapters["IIFL"] is IiflGatewayAdapter
    assert ExchangeRegistry.get_feed_class("IIFL___STK") is IiflRequestDataStock
    assert ExchangeRegistry.get_exchange_data_class("IIFL___STK") is IiflExchangeDataStock
    assert ExchangeRegistry.get_balance_handler("IIFL___STK") is not None
    assert ExchangeRegistry.get_stream_class("IIFL___STK", "subscribe") is not None
