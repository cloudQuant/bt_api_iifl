"""Single `VenuePluginManifest` entry point for `bt_api_iifl` under `bt_api.providers`.

Grounded 1-to-1 in official IIFL Securities Blaze XTS documentation
(`https://ttblaze.iifl.com/doc/interactive/` & `https://ttblaze.iifl.com/doc/apimarketdata/`):
- Declared capabilities on `IIFL___STK` (backed by real official HTTP REST endpoints):
  - `kline_history`: `GET /apimarketdata/instruments/ohlc` (`60..14400`s & `D` candles)
  - `account_snapshot`: `GET /interactive/user/profile` & `GET /interactive/user/balance`
  - `positions_snapshot`: `GET /interactive/portfolio/{positions,holdings}`
  - `orders_snapshot`: `GET /interactive/orders` & `GET /interactive/orders/trades`
  - `place_order`: `POST /interactive/orders`
  - `cancel_order`: `DELETE /interactive/orders?appOrderID=...`
  - `amend_order`: `PUT /interactive/orders` (`amend_semantics="amend_atomic"`)
- Intentionally EXCLUDED from static `capabilities` (zero fake capability claims):
  - `market_stream`: EXCLUDED (`market_stream_ref=None`). Official IIFL Blaze XTS streaming uses
    Socket.IO framing (`/interactive/socket.io` & `/apimarketdata/socket.io`) requiring optional
    `python-socketio` rather than raw RFC-6455 WebSocket; full Socket.IO frame normalization and
    optional `socketio.Client` bridge are exposed via `typed_ports[MarketStreamPort]`.
  - `cancel_all`: EXCLUDED. `POST /interactive/orders/cancelall` is scoped to a single
    `exchangeSegment` (not atomic account-wide across `NSECM` / `NSEFO` / `BSECM` / `MCXFO`).
"""

from __future__ import annotations

from bt_api_base.contracts.plugins import (
    MANIFEST_SCHEMA_VERSION,
    RouteDescriptor,
    VenuePluginManifest,
)
from bt_api_base.contracts.ports import (
    AccountSessionPort,
    ExecutionIdentityAssurancePort,
    MarketSessionProviderPort,
    MarketStreamPort,
    OrderPositionEvidencePort,
    SymbolCodecPort,
)

__all__ = ["build_manifest"]


def build_manifest() -> VenuePluginManifest:
    """Return the L1 `VenuePluginManifest` for IIFL (`IIFL___STK`)."""
    stk_route = RouteDescriptor(
        route_key="IIFL___STK",
        market_type="STK",
        feed_ref="bt_api_iifl.feeds.stock:IiflRequestDataStock",
        exchange_data_ref="bt_api_iifl.exchange_data:IiflExchangeDataStock",
        market_stream_ref=None,
        history_provider_ref="bt_api_iifl.live_route_driver:fetch_iifl_history_bars",
        symbol_codec_ref="bt_api_iifl.typed_ports:create_iifl_symbol_codec",
        normalization_spec_ref="bt_api_iifl.normalization:build_iifl_normalization_spec",
        quantity_unit_validator_ref="bt_api_iifl.normalization:validate_iifl_quantity_unit",
        instrument_rules_mapper_ref="bt_api_iifl.instrument_rules:project_iifl_instrument_rules",
        direct_write_provider_ref=(
            "bt_api_iifl.direct_write_provider:create_iifl_direct_write_provider"
        ),
        route_driver_ref="bt_api_iifl.live_route_driver:create_iifl_live_route_driver",
        execution_ids_trading_day_scoped=False,
        amend_semantics="amend_atomic",
        capabilities=frozenset(
            {
                "kline_history",
                "account_snapshot",
                "positions_snapshot",
                "orders_snapshot",
                "place_order",
                "cancel_order",
                "amend_order",
            }
        ),
        typed_ports={
            SymbolCodecPort: "bt_api_iifl.typed_ports:create_iifl_symbol_codec",
            MarketStreamPort: "bt_api_iifl.typed_ports:create_iifl_stream_port",
            AccountSessionPort: "bt_api_iifl.typed_ports:create_iifl_account_session_port",
            MarketSessionProviderPort: ("bt_api_iifl.typed_ports:create_iifl_market_session_port"),
            ExecutionIdentityAssurancePort: (
                "bt_api_iifl.typed_ports:create_iifl_identity_assurance_port"
            ),
            OrderPositionEvidencePort: (
                "bt_api_iifl.typed_ports:create_iifl_order_position_evidence_port"
            ),
        },
    )

    return VenuePluginManifest(
        venue="IIFL",
        schema_version=MANIFEST_SCHEMA_VERSION,
        supported_base_range=">=1.0.0,<2.0.0",
        credential_slots=(
            "api_key",
            "api_secret",
            "access_token",
            "market_api_key",
            "market_api_secret",
            "market_access_token",
            "client_code",
            "source",
            "hostlookup_password",
        ),
        error_translator_ref="bt_api_iifl.errors:IiflErrorTranslator",
        routes={
            "IIFL___STK": stk_route,
        },
    )
