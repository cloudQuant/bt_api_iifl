"""IIFL Securities Blaze XTS (`bt_api_base` 1.x) L1 provider package (`bt_api_iifl`)."""

from __future__ import annotations

from bt_api_iifl.auth import (
    build_hostlookup_payload,
    build_iifl_auth_headers,
    build_thirdparty_login_url,
    build_xts_login_payload,
    extract_access_token_from_redirect,
    extract_iifl_credentials,
    is_xts_token_expired,
)
from bt_api_iifl.containers import (
    IiflAccountData,
    IiflBalanceData,
    IiflBarData,
    IiflOrderBookData,
    IiflOrderData,
    IiflPositionData,
    IiflSymbolData,
    IiflTickerData,
    IiflTradeData,
)
from bt_api_iifl.direct_write_provider import (
    IiflDirectWriteProvider,
    create_iifl_direct_write_provider,
)
from bt_api_iifl.environment import (
    HAS_OFFICIAL_SANDBOX,
    IiflEndpointProfile,
    IiflEnvironment,
    parse_iifl_environment,
    resolve_endpoint_profile,
)
from bt_api_iifl.errors import (
    IiflErrorTranslator,
    classify_iifl_error,
    is_iifl_payload_success,
    redact_iifl_sensitive_data,
)
from bt_api_iifl.exchange_data import (
    IIFL_REST_ENDPOINTS,
    IiflExchangeData,
    IiflExchangeDataStock,
)
from bt_api_iifl.feeds import IiflRequestData, IiflRequestDataStock
from bt_api_iifl.instrument_rules import project_iifl_instrument_rules
from bt_api_iifl.live_route_driver import (
    IiflLiveRouteDriver,
    create_iifl_live_route_driver,
    fetch_iifl_history_bars,
)
from bt_api_iifl.manifest import build_manifest
from bt_api_iifl.symbol_codec import (
    IiflSymbolCodec,
    register_iifl_instrument_token,
    resolve_xts_instrument,
)
from bt_api_iifl.typed_ports import (
    IiflAccountSessionAdapter,
    IiflExecutionIdentityAssuranceAdapter,
    IiflMarketSessionAdapter,
    IiflOrderPositionEvidenceAdapter,
    create_iifl_account_session_port,
    create_iifl_identity_assurance_port,
    create_iifl_market_session_port,
    create_iifl_order_position_evidence_port,
    create_iifl_stream_port,
    create_iifl_symbol_codec,
)
from bt_api_iifl.ws_stream import IiflSocketIoStreamAdapter

__version__ = "1.0.0"

__all__ = [
    "HAS_OFFICIAL_SANDBOX",
    "IIFL_REST_ENDPOINTS",
    "IiflAccountData",
    "IiflAccountSessionAdapter",
    "IiflBalanceData",
    "IiflBarData",
    "IiflDirectWriteProvider",
    "IiflEndpointProfile",
    "IiflEnvironment",
    "IiflErrorTranslator",
    "IiflExchangeData",
    "IiflExchangeDataStock",
    "IiflExecutionIdentityAssuranceAdapter",
    "IiflLiveRouteDriver",
    "IiflMarketSessionAdapter",
    "IiflOrderBookData",
    "IiflOrderData",
    "IiflOrderPositionEvidenceAdapter",
    "IiflPositionData",
    "IiflRequestData",
    "IiflRequestDataStock",
    "IiflSocketIoStreamAdapter",
    "IiflSymbolCodec",
    "IiflSymbolData",
    "IiflTickerData",
    "IiflTradeData",
    "__version__",
    "build_hostlookup_payload",
    "build_iifl_auth_headers",
    "build_manifest",
    "build_thirdparty_login_url",
    "build_xts_login_payload",
    "classify_iifl_error",
    "create_iifl_account_session_port",
    "create_iifl_direct_write_provider",
    "create_iifl_identity_assurance_port",
    "create_iifl_live_route_driver",
    "create_iifl_market_session_port",
    "create_iifl_order_position_evidence_port",
    "create_iifl_stream_port",
    "create_iifl_symbol_codec",
    "extract_access_token_from_redirect",
    "extract_iifl_credentials",
    "fetch_iifl_history_bars",
    "is_iifl_payload_success",
    "is_xts_token_expired",
    "parse_iifl_environment",
    "project_iifl_instrument_rules",
    "redact_iifl_sensitive_data",
    "register_iifl_instrument_token",
    "resolve_endpoint_profile",
    "resolve_xts_instrument",
]
