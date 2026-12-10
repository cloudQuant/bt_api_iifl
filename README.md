# bt_api_iifl

`bt_api_iifl` is the official **IIFL Securities Blaze XTS API** (`https://ttblaze.iifl.com`) L1 venue provider plugin for `bt_api_base` (`>=1.0.0,<2.0.0`) and `bt_api_py`.

## Architecture & Packaging

- **Python**: `>=3.11`, strict `src/` layout (`src/bt_api_iifl/`), `py.typed`, single plugin entry point:
  `[project.entry-points."bt_api.providers"]` -> `iifl = "bt_api_iifl.manifest:build_manifest"`.
- **Canonical Exchange Key**: `IIFL___STK` (covering `NSECM`, `BSECM`, `NSEFO`, `BSEFO`, `NSECD`, `MCXFO`).
- **Dual XTS Application Session Model**:
  - **Interactive Order API** (`/interactive/*`): `POST /interactive/user/session` -> raw JWT in `Authorization: <token>` (no `Bearer ` prefix).
  - **Market Data API** (`/apimarketdata/*`): `POST /apimarketdata/auth/login` -> raw JWT in `Authorization: <token>`.
  - **Dynamic Host Discovery**: `POST /hostlookup` with domain allowlist validation (`*.iifl.com`).
- **Strict Live vs. Local Paper Separation**:
  - IIFL Blaze XTS does **not** offer a public sandbox (`HAS_OFFICIAL_SANDBOX = False`).
  - `environment="live"` targets `https://ttblaze.iifl.com` via `HttpEngine` / `AsyncHttpEngine` (0 write retries, 10 orders/sec order-endpoint rate limit).
  - `environment="paper"` runs an isolated local INR ledger (`local_paper`, `simulated=True` / `https://mock.iifl.local`) and rejects any `*.iifl.com` URL.

## Declared Capabilities (`IIFL___STK`)

- Declared: `kline_history`, `account_snapshot`, `positions_snapshot`, `orders_snapshot`, `place_order`, `cancel_order`, `amend_order` (`amend_semantics="amend_atomic"`).
- Excluded from `manifest.capabilities`:
  - `market_stream` (`market_stream_ref=None`): IIFL Blaze XTS uses Socket.IO (`/interactive/socket.io` and `/apimarketdata/socket.io`) rather than raw RFC-6455 WebSocket; pure frame normalization and an optional `python-socketio` bridge are provided via `IiflMarketDataSocketStream` and `typed_ports[MarketStreamPort]`.
  - `cancel_all`: `POST /interactive/orders/cancelall` cancels orders only within a single `exchangeSegment` rather than atomically across all segments.

## Platform Boundary Note

IIFL operates two distinct API stacks with separate portals and credentials:

1. **IIFL Blaze XTS API** (`https://ttblaze.iifl.com/doc/interactive/`, `https://ttblaze.iifl.com/doc/apimarketdata/`) — Symphony FinTech XTS protocol implemented by `bt_api_iifl`.
2. **IIFL Capital Markets' APIs** (`https://developers.iiflcapital.com/apidocs/introduction`, `https://api.iiflcapital.com`) — separate REST product requiring static IP registration on every endpoint (`EC500` otherwise); not mixed into `IIFL___STK`.

## Offline Verification

```bash
pytest -p no:postgresql -W error::ResourceWarning tests/ -v
ruff check src tests
mypy --config-file pyproject.toml src/bt_api_iifl tests
```
