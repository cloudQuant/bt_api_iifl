"""IIFL Blaze XTS route driver implementing `RouteDriverPort` & `DirectWriteProviderPort`.

Strict environment & execution-backend separation:
1. `environment='live'` (`execution_backend='venue_live'`):
   - Targets official IIFL Blaze XTS production (`https://ttblaze.iifl.com`).
   - Requires explicit `options['allow_production_write'] = 'true'` when `write_enabled=True`
     over a real network transport (non-`httpx.MockTransport`).
   - Strictly forbids `execution_backend='local_paper'`.
2. `environment='paper'` (`execution_backend='local_paper'` default):
   - Because IIFL Blaze XTS provides NO official public sandbox (`has_official_sandbox=False`),
     `paper` mode executes inside an isolated offline deterministic INR ledger (`_paper_mixin.py`)
     explicitly tagged `simulated=True` and `execution_backend='local_paper'` — NEVER touching
     `https://ttblaze.iifl.com`.
   - When an explicit mock/test `IiflRequestDataStock` feed is injected, contract & HTTP mock
     tests exercise the full `venue_live` HTTP codepath safely.
"""

from __future__ import annotations

import contextlib
import queue
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Literal, Self, TypeVar

import httpx
from bt_api_base.contracts.errors import (
    CapabilityNotSupportedError,
    ContractError,
    SnapshotUnavailableError,
    WriteAdmissionDeniedError,
)
from bt_api_base.contracts.models import (
    AccountSummary,
    AmendOrderRequest,
    BalanceSnapshot,
    BarSnapshot,
    CancelOrderRequest,
    FillSnapshot,
    InstrumentSpec,
    OrderBookSnapshot,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderSnapshot,
    PositionSnapshot,
    TickerSnapshot,
    TimeInForce,
)
from bt_api_base.contracts.plugins import RouteDescriptor, VenuePluginManifest
from bt_api_base.contracts.write_safety import (
    NativeOrderIdentity,
    WriteAdmissionGrant,
    WriteOutcome,
)

from bt_api_iifl._paper_mixin import (
    ACTIVE_PAPER_STATUSES,
    DEFAULT_PAPER_REF_PRICES_INR,
    IiflPaperExecutionMixin,
)
from bt_api_iifl.containers import (
    IiflOrderBookData,
    IiflTickerData,
    extract_iifl_position_rows,
    extract_xts_balance_metrics,
    first_positive_decimal,
    has_explicit_xts_balance_mtm,
    resolve_row_canonical_symbol,
    unwrap_xts_result,
    validate_ohlcv_envelope,
)
from bt_api_iifl.direct_write_provider import (
    IiflDirectWriteProvider,
    project_iifl_order_snapshot,
)
from bt_api_iifl.environment import IiflEnvironment, parse_iifl_environment
from bt_api_iifl.errors import (
    classify_iifl_error,
    is_iifl_payload_success,
    redact_iifl_sensitive_data,
)
from bt_api_iifl.feeds.stock import IiflRequestDataStock
from bt_api_iifl.instrument_rules import project_iifl_instrument_rules
from bt_api_iifl.normalization import (
    derive_xts_order_unique_id,
    is_fill_after_cursor,
    natural_fill_id_key,
    normalize_iifl_compression,
    parse_iifl_fills_cursor,
    parse_iifl_timestamp_utc,
    parse_xts_ohlc_data_response,
    to_decimal,
)
from bt_api_iifl.symbol_codec import (
    IiflSymbolCodec,
    build_default_iifl_specs,
    parse_iifl_symbol,
)

__all__ = [
    "IiflLiveRouteDriver",
    "create_iifl_live_route_driver",
    "fetch_iifl_history_bars",
]

_T = TypeVar("_T")
_MAX_SNAPSHOT_CACHE = 512


def fetch_iifl_history_bars(
    feed: IiflRequestDataStock,
    symbol: str,
    timeframe: str,
    *,
    limit: int = 100,
    route: str = "IIFL___STK",
    start_time: str | int | None = None,
    end_time: str | int | None = None,
) -> tuple[BarSnapshot, ...]:
    """Fetch official XTS `GET /apimarketdata/instruments/ohlc` bars and project `BarSnapshot`s."""
    if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
        raise ContractError(f"[IIFL] limit must be a positive integer, got {limit!r}")
    norm_comp = normalize_iifl_compression(timeframe)
    codec = IiflSymbolCodec("STK")
    canon = codec.to_canonical_symbol(symbol)

    kw: dict[str, Any] = {}
    if start_time is not None:
        kw["start_time"] = start_time
    if end_time is not None:
        kw["end_time"] = end_time

    resp = feed.get_kline(canon, norm_comp, count=limit, **kw)
    raw = resp.get_input_data()
    if not isinstance(raw, Mapping) or not is_iifl_payload_success(raw, operation_kind="read"):
        classified = classify_iifl_error(raw, binding=feed.credential_binding)
        if classified is not None and classified.is_auth_error:
            raise WriteAdmissionDeniedError(
                f"[{route}] IIFL XTS auth error ({classified.code}): {classified.message}"
            )
        code = classified.code if classified else "OHLC_ERROR"
        msg = classified.message if classified else "GET /apimarketdata/instruments/ohlc failed"
        raise SnapshotUnavailableError(route, f"bars_unavailable:{code}:{msg}")

    rows = parse_xts_ohlc_data_response(raw)
    sliced = rows[-min(limit, 5000) :]
    out: list[BarSnapshot] = []
    for row in sliced:
        if len(row) < 6:
            continue
        open_utc = parse_iifl_timestamp_utc(row[0])
        o_dec = to_decimal(row[1], "0")
        h_dec = to_decimal(row[2], "0")
        l_dec = to_decimal(row[3], "0")
        c_dec = to_decimal(row[4], "0")
        v_dec = to_decimal(row[5], "0")
        if not validate_ohlcv_envelope(o_dec, h_dec, l_dec, c_dec, v_dec):
            raise SnapshotUnavailableError(route, f"bars_corrupt_ohlc:{canon}")
        out.append(
            BarSnapshot(
                route=route,
                symbol=canon,
                timeframe=timeframe,
                open_time_utc=open_utc,
                open=o_dec,
                high=h_dec,
                low=l_dec,
                close=c_dec,
                volume=v_dec,
                is_closed=True,
            )
        )
    return tuple(out)


class IiflLiveRouteDriver(IiflPaperExecutionMixin):
    """`IIFL___STK` route driver implementing 11+ `RouteDriverPort` & `DirectWriteProviderPort`."""

    def __init__(
        self,
        *,
        manifest: VenuePluginManifest,
        descriptor: RouteDescriptor,
        route_config: Any = None,
        allow_keyring: bool = False,
        event_sink: Callable[..., Any] | None = None,
        feed: IiflRequestDataStock | None = None,
    ) -> None:
        self.manifest = manifest
        self.descriptor = descriptor
        self.execution_ids_trading_day_scoped: bool = descriptor.execution_ids_trading_day_scoped
        self._market_type = descriptor.market_type.strip().upper()
        if self._market_type != "STK":
            raise ContractError(f"[IIFL] Unsupported route market_type: {self._market_type!r}")

        self._account_id = str(getattr(route_config, "account_id", "iifl-default"))
        self._write_enabled = bool(getattr(route_config, "write_enabled", False))
        raw_options = getattr(route_config, "options", None) or {}
        self._options: dict[str, str] = {str(k): str(v) for k, v in dict(raw_options).items()}
        self._event_sink = event_sink
        self._lock = threading.RLock()
        self._closed = False
        self._codec = IiflSymbolCodec("STK")

        rc_env = getattr(route_config, "environment", None)
        opt_env = self._options.get("environment")
        if feed is not None and rc_env is None and opt_env is None:
            self._environment: IiflEnvironment = feed.environment
        else:
            env_str = (
                opt_env
                if (opt_env is not None and opt_env.strip())
                else (str(rc_env) if rc_env is not None else "paper")
            )
            self._environment = parse_iifl_environment(env_str)

        if feed is not None and feed.environment != self._environment:
            raise ContractError(
                f"[IIFL] Injected feed environment {feed.environment!r} conflicts with "
                f"driver environment {self._environment!r}"
            )

        req_backend = self._options.get("execution_backend", "auto").strip().lower() or "auto"
        if req_backend not in {"auto", "venue_live", "local_paper"}:
            raise ContractError(
                f"[IIFL] Unsupported execution_backend {req_backend!r}; "
                "expected 'auto', 'venue_live', or 'local_paper'"
            )

        if req_backend == "venue_live":
            if self._environment != "live":
                raise ContractError(
                    f"[IIFL] execution_backend='venue_live' requires environment='live', "
                    f"got {self._environment!r} (IIFL XTS has no official remote paper server)"
                )
            self._active_backend = "venue_live"
        elif req_backend == "local_paper":
            if self._environment == "live":
                raise ContractError(
                    "[IIFL] execution_backend='local_paper' is forbidden when environment='live'"
                )
            self._active_backend = "local_paper"
        else:
            self._active_backend = "venue_live" if self._environment == "live" else "local_paper"

        self._owns_feed = feed is None
        if feed is not None:
            self._feed = feed
        else:
            is_remote = self._active_backend == "venue_live"
            creds = (
                self._resolve_route_credentials(route_config, allow_keyring=allow_keyring)
                if is_remote
                else {}
            )
            feed_kwargs: dict[str, Any] = {
                "exchange_name": descriptor.route_key,
                "asset_type": "STK",
                "environment": self._environment,
                "allow_env_credentials": is_remote,
                "custom_rest_url": getattr(route_config, "custom_rest_url", None),
                "custom_ws_url": getattr(route_config, "custom_ws_url", None),
            }
            feed_kwargs.update(creds)
            q: queue.Queue[Any] = queue.Queue(maxsize=1024)
            self._feed = IiflRequestDataStock(q, **feed_kwargs)

        allow_prod_write = self._options.get("allow_production_write", "").strip().lower() in {
            "1",
            "true",
            "yes",
        }
        uses_mock = isinstance(getattr(self._feed, "_sync_transport", None), httpx.MockTransport)
        if (
            self._write_enabled
            and self._active_backend == "venue_live"
            and not uses_mock
            and not allow_prod_write
        ):
            if self._owns_feed:
                self._feed.disconnect()
            raise ContractError(
                "[IIFL] Live production writes require options['allow_production_write']='true'"
            )

        self._specs: dict[str, InstrumentSpec] = build_default_iifl_specs("STK")
        self._specs_loaded_segments: dict[str, float] = {}
        self._specs_ttl_sec: float = max(
            0.0, float(to_decimal(self._options.get("specs_cache_ttl_sec", "300"), "300"))
        )
        self._direct_writer = IiflDirectWriteProvider(
            self._feed,
            route=descriptor.route_key,
            spec_resolver=self._lookup_cached_spec,
        )
        self._tickers: OrderedDict[str, TickerSnapshot] = OrderedDict()
        self._books: OrderedDict[str, OrderBookSnapshot] = OrderedDict()
        self._bars: dict[tuple[str, str], tuple[BarSnapshot, ...]] = {}
        self._subscribed: set[str] = set()

        self._initial_inr: Decimal = to_decimal(
            self._options.get("initial_equity_inr", "1000000"), "1000000"
        )
        self._paper_balances: dict[str, dict[str, Decimal]] = {}
        self._ensure_paper_account_locked(self._account_id)
        self._paper_locked_by_oid: dict[str, tuple[str, Decimal]] = {}
        self._paper_orders: OrderedDict[str, OrderSnapshot] = OrderedDict()
        self._paper_order_id_by_coid: dict[tuple[str, str], str] = {}
        self._paper_fills: list[FillSnapshot] = []
        self._paper_positions: dict[tuple[str, str], PositionSnapshot] = {}
        self._paper_seq: int = 0

    @property
    def active_backend(self) -> str:
        return self._active_backend

    @property
    def is_remote_backend(self) -> bool:
        return self._active_backend == "venue_live"

    @property
    def environment(self) -> IiflEnvironment:
        return self._environment

    @staticmethod
    def _resolve_route_credentials(
        route_config: Any,
        *,
        allow_keyring: bool,
    ) -> dict[str, str]:
        resolved: dict[str, str] = {}
        resolver = getattr(route_config, "resolve_credentials", None)
        if callable(resolver) and getattr(route_config, "credentials", None):
            for k, v in dict(resolver(allow_keyring=allow_keyring)).items():
                if v and str(v).strip():
                    resolved[str(k)] = str(v).strip()
        return resolved

    def _ensure_open(self) -> None:
        with self._lock:
            if self._closed:
                raise ContractError(
                    f"[{self.descriptor.route_key}] IiflLiveRouteDriver is already closed"
                )

    def _dealer_client_kw(self, account_id: str) -> dict[str, Any]:
        if not self._feed.is_investor_client:
            acct = str(account_id or "").strip()
            if acct:
                return {"client_id": acct}
        return {}

    def _require_remote_credentials(
        self,
        method_name: str,
        *,
        api_domain: Literal["interactive", "marketdata"] = "interactive",
    ) -> None:
        if not self._feed.has_credentials(api_domain=api_domain) and (
            not self._feed.ensure_valid_session(api_domain=api_domain)
        ):
            raise WriteAdmissionDeniedError(
                f"[{self.descriptor.route_key}] Missing or expired IIFL {api_domain} XTS session "
                f"for {method_name}"
            )

    def _call_remote_read(self, reason: str, fn: Callable[[], _T]) -> _T:
        try:
            return fn()
        except (WriteAdmissionDeniedError, CapabilityNotSupportedError, SnapshotUnavailableError):
            raise
        except Exception as exc:
            safe = redact_iifl_sensitive_data(str(exc), self._feed.credential_binding)
            raise SnapshotUnavailableError(self.descriptor.route_key, f"{reason}: {safe}") from None

    def _unwrap_remote_payload(self, resp: Any, *, reason: str) -> Mapping[str, Any]:
        payload = resp.get_input_data() if hasattr(resp, "get_input_data") else resp
        if not isinstance(payload, Mapping):
            raise SnapshotUnavailableError(self.descriptor.route_key, f"{reason}:non_mapping")
        if not is_iifl_payload_success(payload, operation_kind="read"):
            classified = classify_iifl_error(payload, binding=self._feed.credential_binding)
            if classified is not None and classified.is_auth_error:
                raise WriteAdmissionDeniedError(
                    f"[{self.descriptor.route_key}] IIFL XTS auth error ({classified.code}): "
                    f"{classified.message}"
                )
            code = classified.code if classified else "IIFL_XTS_ERROR"
            msg = classified.message if classified else reason
            raise SnapshotUnavailableError(self.descriptor.route_key, f"{reason}:{code}:{msg}")
        return payload

    @staticmethod
    def _cache_put_locked(
        cache: OrderedDict[str, _T],
        key: str,
        value: _T,
    ) -> None:
        cache[key] = value
        cache.move_to_end(key)
        while len(cache) > _MAX_SNAPSHOT_CACHE:
            cache.popitem(last=False)

    def canonical_symbol(self, symbol: str) -> str:
        return self._codec.to_canonical_symbol(symbol)

    def native_symbol(self, symbol: str) -> str:
        return self._codec.to_native_symbol(symbol)

    def subscribe_symbols_batch(self, symbols: Sequence[str]) -> tuple[str, ...]:
        added: list[str] = []
        with self._lock:
            for sym in symbols:
                if sym and str(sym).strip():
                    canon = self.canonical_symbol(str(sym))
                    if canon not in self._subscribed:
                        self._subscribed.add(canon)
                        added.append(canon)
        return tuple(added)

    def _emit_event(
        self,
        *,
        strategy_scope: str | None,
        payload: object,
        allow_coalesce: bool = False,
    ) -> None:
        if self._event_sink is None:
            return
        try:
            self._event_sink(
                route=self.descriptor.route_key,
                account_id=self._account_id,
                strategy_scope=strategy_scope,
                session_generation=self.current_session_generation(),
                payload=payload,
                allow_coalesce=allow_coalesce,
            )
        except TypeError:
            self._event_sink(
                route=self.descriptor.route_key,
                account_id=self._account_id,
                strategy_scope=strategy_scope,
                session_generation=self.current_session_generation(),
                payload=payload,
            )

    # ------------------------------------------------------------------
    # Offline / Local Paper Deterministic Seeding Hooks
    # ------------------------------------------------------------------
    def seed_ticker(self, ticker: TickerSnapshot) -> None:
        canon = self.canonical_symbol(ticker.symbol)
        if (
            ticker.bid_price is not None
            and ticker.ask_price is not None
            and ticker.bid_price > ticker.ask_price
        ):
            raise ContractError(
                f"[{self.descriptor.route_key}] Inverted BBO on {canon}: "
                f"{ticker.bid_price} > {ticker.ask_price}"
            )
        normalized = TickerSnapshot(
            route=self.descriptor.route_key,
            symbol=canon,
            last_price=ticker.last_price,
            bid_price=ticker.bid_price,
            ask_price=ticker.ask_price,
            bid_size=ticker.bid_size,
            ask_size=ticker.ask_size,
            observed_at_utc=ticker.observed_at_utc,
        )
        matched: list[tuple[str | None, object]] = []
        with self._lock:
            self._cache_put_locked(self._tickers, canon, normalized)
            if self._active_backend == "local_paper":
                matched = self._match_resting_paper_orders_locked(canon, normalized)
        self._emit_event(strategy_scope=None, payload=normalized, allow_coalesce=True)
        for scope, ev in matched:
            self._emit_event(strategy_scope=scope, payload=ev, allow_coalesce=False)

    def seed_orderbook(self, book: OrderBookSnapshot) -> None:
        canon = self.canonical_symbol(book.symbol)
        normalized = OrderBookSnapshot(
            route=self.descriptor.route_key,
            symbol=canon,
            bids=book.bids,
            asks=book.asks,
            sequence=book.sequence,
            observed_at_utc=book.observed_at_utc,
        )
        with self._lock:
            self._cache_put_locked(self._books, canon, normalized)

    def seed_bars(self, symbol: str, timeframe: str, bars: Sequence[BarSnapshot]) -> None:
        canon = self.canonical_symbol(symbol)
        norm_comp = normalize_iifl_compression(timeframe)
        with self._lock:
            self._bars[(canon, norm_comp)] = tuple(bars)

    def seed_balances(self, balances: Sequence[BalanceSnapshot]) -> None:
        with self._lock:
            for b in balances:
                if b.currency.upper() == "INR":
                    acct = b.account_id or self._account_id
                    self._paper_balances[acct] = {
                        "free": b.available,
                        "locked": b.locked,
                    }

    def seed_positions(self, positions: Sequence[PositionSnapshot]) -> None:
        with self._lock:
            self._paper_positions.clear()
            for p in positions:
                acct = p.account_id or self._account_id
                canon = self.canonical_symbol(p.symbol)
                self._paper_positions[(acct, canon)] = PositionSnapshot(
                    route=self.descriptor.route_key,
                    account_id=acct,
                    symbol=canon,
                    position_side=p.position_side,
                    quantity=p.quantity,
                    quantity_unit=p.quantity_unit,
                    avg_entry_price=p.avg_entry_price,
                    mark_price=p.mark_price,
                    unrealized_pnl=p.unrealized_pnl,
                    strategy_id=p.strategy_id,
                    observed_at_utc=p.observed_at_utc,
                    venue_extensions=dict(p.venue_extensions),
                )

    # ------------------------------------------------------------------
    # DirectWriteProviderPort (4 items)
    # ------------------------------------------------------------------
    def current_session_generation(self) -> int:
        return self._direct_writer.current_session_generation()

    def bump_session_generation(self) -> int:
        return self._direct_writer.bump_session_generation()

    def reserve_native_identity(
        self,
        *,
        account_id: str,
        client_order_id: str | None = None,
    ) -> NativeOrderIdentity:
        self._ensure_open()
        return self._direct_writer.reserve_native_identity(
            account_id=account_id, client_order_id=client_order_id
        )

    def _lookup_cached_spec(self, canon_symbol: str) -> InstrumentSpec | None:
        with self._lock:
            return self._specs.get(canon_symbol)

    def send_single_write(
        self,
        grant: WriteAdmissionGrant,
        operation: str,
        request: object,
    ) -> WriteOutcome:
        self._ensure_open()
        if not self._write_enabled:
            raise WriteAdmissionDeniedError(
                f"[{self.descriptor.route_key}] Write operations disabled (write_enabled=False)"
            )
        if grant.route != self.descriptor.route_key:
            raise WriteAdmissionDeniedError(
                f"[{self.descriptor.route_key}] WriteAdmissionGrant route mismatch: {grant.route!r}"
            )
        if self.is_remote_backend:
            return self._direct_writer.send_single_write(grant, operation, request)

        if operation in {"cancel_all", "cancel_all_orders"}:
            raise CapabilityNotSupportedError(
                "[IIFL___STK] Official IIFL XTS has no atomic account-wide cancel-only endpoint"
            )
        if operation == "place_order":
            if not isinstance(request, OrderRequest):
                raise ContractError("[IIFL___STK] place_order requires OrderRequest")
            if request.time_in_force == TimeInForce.FOK:
                raise CapabilityNotSupportedError(
                    "[IIFL___STK] Official IIFL XTS timeInForce supports DAY and IOC only (no FOK)"
                )
            native_id = grant.consume(expected_generation=self.current_session_generation())
            return self._paper_place_order(grant, native_id, request)
        if operation == "amend_order":
            if not isinstance(request, AmendOrderRequest):
                raise ContractError("[IIFL___STK] amend_order requires AmendOrderRequest")
            native_id = grant.consume(expected_generation=self.current_session_generation())
            return self._paper_amend_order(grant, native_id, request)
        if operation == "cancel_order":
            if not isinstance(request, CancelOrderRequest):
                raise ContractError("[IIFL___STK] cancel_order requires CancelOrderRequest")
            native_id = grant.consume(expected_generation=self.current_session_generation())
            return self._paper_cancel_order(grant, native_id, request)

        raise CapabilityNotSupportedError(
            f"[{self.descriptor.route_key}] Unsupported write operation {operation!r}"
        )

    # ------------------------------------------------------------------
    # RouteDriverPort (11+ mandatory read & lifecycle methods)
    # ------------------------------------------------------------------
    def get_instrument_spec(self, symbol: str, *, force_refresh: bool = False) -> InstrumentSpec:
        self._ensure_open()
        canon = self.canonical_symbol(symbol)
        seg_name, _body = parse_iifl_symbol(canon)

        if self.is_remote_backend:
            now_mono = time.monotonic()
            with self._lock:
                fetched_at = self._specs_loaded_segments.get(seg_name)
                fresh = (
                    not force_refresh
                    and fetched_at is not None
                    and (now_mono - fetched_at) < self._specs_ttl_sec
                    and canon in self._specs
                )
            if not fresh and (
                force_refresh
                or isinstance(getattr(self._feed, "_sync_transport", None), httpx.MockTransport)
            ):
                if force_refresh:
                    self._require_remote_credentials("get_instrument_spec", api_domain="marketdata")
                    resp = self._call_remote_read(
                        "master_unavailable",
                        lambda: self._feed.get_master((seg_name,)),
                    )
                    payload = self._unwrap_remote_payload(resp, reason="master_unavailable")
                    projected = project_iifl_instrument_rules(payload, market_type="STK")
                    with self._lock:
                        for sp in projected:
                            self._specs[sp.instrument_id.canonical_symbol] = sp
                        self._specs_loaded_segments[seg_name] = time.monotonic()
                else:
                    with contextlib.suppress(Exception):
                        resp = self._feed.get_master((seg_name,))
                        raw = resp.get_input_data()
                        if is_iifl_payload_success(raw):
                            for sp in project_iifl_instrument_rules(raw, market_type="STK"):
                                with self._lock:
                                    self._specs[sp.instrument_id.canonical_symbol] = sp
                            with self._lock:
                                self._specs_loaded_segments[seg_name] = time.monotonic()
            canon = self.canonical_symbol(symbol)

        with self._lock:
            existing = self._specs.get(canon)
            if existing is not None:
                return existing
            fallback = InstrumentSpec(
                instrument_id=self._codec.to_instrument_id(canon),
                native_quantity_unit="shares",
                tick_size=Decimal("0.05"),
                lot_size=Decimal("1"),
                min_qty=Decimal("1"),
                contract_multiplier=Decimal("1"),
            )
            self._specs[canon] = fallback
            return fallback

    def get_ticker(self, symbol: str) -> TickerSnapshot:
        self._ensure_open()
        canon = self.canonical_symbol(symbol)

        if self.is_remote_backend:
            self._require_remote_credentials("get_ticker", api_domain="marketdata")
            resp = self._call_remote_read(
                "ticker_unavailable",
                lambda: self._feed.get_quotes([canon], xts_message_code=1501),
            )
            payload = self._unwrap_remote_payload(resp, reason="ticker_unavailable")
            container = IiflTickerData(payload, canon, "STK", True)
            decs = container.extract_decimals_inr()
            last_px = decs["last_price"]
            bid_px = decs["bid_price"]
            ask_px = decs["ask_price"]
            if last_px is None and bid_px is None and ask_px is None:
                raise SnapshotUnavailableError(self.descriptor.route_key, "ticker_empty")
            if bid_px is not None and ask_px is not None and bid_px > ask_px:
                raise SnapshotUnavailableError(self.descriptor.route_key, f"inverted_bbo:{canon}")
            container.init_data()
            srv_sec = container.get_server_time()
            obs_utc = (
                datetime.fromtimestamp(srv_sec, tz=UTC)
                if srv_sec is not None and srv_sec > 0
                else datetime.now(UTC)
            )
            snap = TickerSnapshot(
                route=self.descriptor.route_key,
                symbol=canon,
                last_price=last_px,
                bid_price=bid_px,
                ask_price=ask_px,
                bid_size=decs["bid_size"],
                ask_size=decs["ask_size"],
                observed_at_utc=obs_utc,
            )
            with self._lock:
                self._cache_put_locked(self._tickers, canon, snap)
            return snap

        with self._lock:
            seeded = self._tickers.get(canon)
        if seeded is not None:
            return seeded
        spec = self.get_instrument_spec(canon)
        ref = to_decimal(DEFAULT_PAPER_REF_PRICES_INR.get(canon, "100.00"), "100.00")
        return TickerSnapshot(
            route=self.descriptor.route_key,
            symbol=canon,
            last_price=ref,
            bid_price=max(spec.tick_size, ref - spec.tick_size),
            ask_price=ref + spec.tick_size,
            bid_size=Decimal("10"),
            ask_size=Decimal("10"),
            observed_at_utc=datetime.now(UTC),
        )

    def get_orderbook(self, symbol: str, *, depth: int = 20) -> OrderBookSnapshot:
        self._ensure_open()
        if isinstance(depth, bool) or not isinstance(depth, int) or depth <= 0:
            raise ContractError(f"[IIFL] depth must be a positive integer, got {depth!r}")
        canon = self.canonical_symbol(symbol)
        bounded = min(depth, 5)

        if self.is_remote_backend:
            self._require_remote_credentials("get_orderbook", api_domain="marketdata")
            resp = self._call_remote_read(
                "orderbook_unavailable",
                lambda: self._feed.get_market_depth(canon),
            )
            payload = self._unwrap_remote_payload(resp, reason="orderbook_unavailable")
            ob = IiflOrderBookData(payload, canon, "STK", True)
            bids, asks = ob.extract_decimal_levels()
            bids = bids[:bounded]
            asks = asks[:bounded]
            if bids and asks and bids[0][0] >= asks[0][0]:
                raise SnapshotUnavailableError(
                    self.descriptor.route_key, f"crossed_orderbook:{canon}"
                )
            snap = OrderBookSnapshot(
                route=self.descriptor.route_key,
                symbol=canon,
                bids=bids,
                asks=asks,
                observed_at_utc=datetime.now(UTC),
            )
            with self._lock:
                self._cache_put_locked(self._books, canon, snap)
            return snap

        with self._lock:
            seeded = self._books.get(canon)
        if seeded is not None:
            return OrderBookSnapshot(
                route=seeded.route,
                symbol=seeded.symbol,
                bids=seeded.bids[:bounded],
                asks=seeded.asks[:bounded],
                sequence=seeded.sequence,
                observed_at_utc=seeded.observed_at_utc,
            )
        tk = self.get_ticker(canon)
        return OrderBookSnapshot(
            route=self.descriptor.route_key,
            symbol=canon,
            bids=((tk.bid_price, tk.bid_size or Decimal("10")),) if tk.bid_price else (),
            asks=((tk.ask_price, tk.ask_size or Decimal("10")),) if tk.ask_price else (),
            observed_at_utc=tk.observed_at_utc,
        )

    def get_bars(
        self,
        symbol: str,
        timeframe: str,
        *,
        limit: int = 100,
    ) -> tuple[BarSnapshot, ...]:
        self._ensure_open()
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise ContractError(f"[IIFL] limit must be a positive integer, got {limit!r}")
        canon = self.canonical_symbol(symbol)
        norm_comp = normalize_iifl_compression(timeframe)

        if self.is_remote_backend:
            self._require_remote_credentials("get_bars", api_domain="marketdata")
            return self._call_remote_read(
                "bars_unavailable",
                lambda: fetch_iifl_history_bars(
                    self._feed,
                    canon,
                    timeframe,
                    limit=limit,
                    route=self.descriptor.route_key,
                ),
            )

        with self._lock:
            seeded = self._bars.get((canon, norm_comp))
        if seeded is not None:
            return seeded[-min(limit, 5000) :]
        return ()

    def fetch_balances(self, account_id: str) -> tuple[BalanceSnapshot, ...]:
        self._ensure_open()
        if self.is_remote_backend:
            self._require_remote_credentials("fetch_balances", api_domain="interactive")
            dealer_kw = self._dealer_client_kw(account_id)
            resp = self._call_remote_read(
                "balances_unavailable",
                lambda: self._feed.get_funds(**dealer_kw),
            )
            payload = self._unwrap_remote_payload(resp, reason="balances_unavailable")
            metrics = extract_xts_balance_metrics(payload)
            explicit_mtm = has_explicit_xts_balance_mtm(payload)
            return (
                BalanceSnapshot(
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    currency="INR",
                    total=metrics["total_margin"],
                    available=metrics["available_margin"],
                    locked=metrics["used_margin"],
                    observed_at_utc=datetime.now(UTC),
                    venue_extensions={
                        "exchange": "IIFL",
                        "environment": self._environment,
                        "execution_backend": self._active_backend,
                        "cash_available": str(metrics["cash_available"]),
                        "collateral": str(metrics["collateral"]),
                        "realized_pnl": str(metrics["realized_pnl"]),
                        "unrealized_pnl": str(metrics["unrealized_pnl"]),
                        "has_explicit_unrealized_pnl": explicit_mtm,
                    },
                ),
            )

        with self._lock:
            bal = self._ensure_paper_account_locked(account_id)
            free = bal["free"]
            locked = bal["locked"]
        return (
            BalanceSnapshot(
                route=self.descriptor.route_key,
                account_id=account_id,
                currency="INR",
                total=free + locked,
                available=free,
                locked=locked,
                observed_at_utc=datetime.now(UTC),
                venue_extensions={
                    "exchange": "IIFL",
                    "environment": "paper",
                    "execution_backend": "local_paper",
                    "simulated": True,
                },
            ),
        )

    def get_account_summary(self, account_id: str) -> AccountSummary:
        self._ensure_open()
        balances = self.fetch_balances(account_id)
        inr = balances[0]
        unrl = to_decimal(inr.venue_extensions.get("unrealized_pnl", "0"), "0")
        has_explicit_unrl = bool(inr.venue_extensions.get("has_explicit_unrealized_pnl", False))
        if self.is_remote_backend and not has_explicit_unrl and unrl == Decimal("0"):
            with contextlib.suppress(Exception):
                positions = self.fetch_positions(account_id)
                unrl = sum((p.unrealized_pnl or Decimal("0") for p in positions), Decimal("0"))
        equity = inr.total + unrl
        ext: dict[str, Any] = {
            "exchange": "IIFL",
            "environment": self._environment,
            "execution_backend": self._active_backend,
            "unrealized_pnl": str(unrl),
        }
        if self._active_backend == "local_paper":
            ext["simulated"] = True
        return AccountSummary(
            route=self.descriptor.route_key,
            account_id=account_id,
            valuation_currency="INR",
            equity=equity,
            available_margin=inr.available,
            used_margin=inr.locked,
            observed_at_utc=inr.observed_at_utc,
            venue_extensions=ext,
        )

    def fetch_positions(self, account_id: str) -> tuple[PositionSnapshot, ...]:
        self._ensure_open()
        if self.is_remote_backend:
            self._require_remote_credentials("fetch_positions", api_domain="interactive")
            dealer_kw = self._dealer_client_kw(account_id)
            resp = self._call_remote_read(
                "positions_unavailable",
                lambda: self._feed.get_positions(**dealer_kw),
            )
            payload = self._unwrap_remote_payload(resp, reason="positions_unavailable")
            rows = extract_iifl_position_rows(payload)
            now_utc = datetime.now(UTC)
            out: list[PositionSnapshot] = []
            for row in rows:
                resolved = resolve_row_canonical_symbol(row)
                if not resolved:
                    continue
                try:
                    canon = self.canonical_symbol(resolved)
                except ContractError:
                    continue
                qty_raw = row.get("Quantity")
                if qty_raw is not None:
                    net_qty = to_decimal(qty_raw, "0")
                else:
                    net_qty = to_decimal(row.get("OpenBuyQuantity"), "0") - to_decimal(
                        row.get("OpenSellQuantity"), "0"
                    )
                if net_qty == Decimal("0"):
                    continue
                side = "SHORT" if net_qty < Decimal("0") else "LONG"
                avg_px = first_positive_decimal(
                    row,
                    "BuyAveragePrice" if side == "LONG" else "SellAveragePrice",
                    "NetAveragePrice",
                    "BEP",
                    "AveragePrice",
                )
                ltp_dec = to_decimal(row.get("LastTradedPrice", row.get("LTP")), "0")
                unrl_raw = (
                    row.get("UnrealizedMTM")
                    if row.get("UnrealizedMTM") is not None
                    else row.get("MTM")
                )
                rlz_raw = row.get("RealizedMTM")
                out.append(
                    PositionSnapshot(
                        route=self.descriptor.route_key,
                        account_id=account_id,
                        symbol=canon,
                        position_side=side,  # type: ignore[arg-type]
                        quantity=abs(net_qty),
                        quantity_unit="shares",
                        avg_entry_price=avg_px if avg_px > Decimal("0") else None,
                        mark_price=ltp_dec if ltp_dec > Decimal("0") else None,
                        unrealized_pnl=(
                            to_decimal(unrl_raw, "0") if unrl_raw is not None else Decimal("0")
                        ),
                        observed_at_utc=now_utc,
                        venue_extensions={
                            "exchange": "IIFL",
                            "product_type": str(row.get("ProductType") or "NRML").upper(),
                            "realized_pnl": str(to_decimal(rlz_raw, "0")),
                        },
                    )
                )
            return tuple(out)

        with self._lock:
            return tuple(p for p in self._paper_positions.values() if p.account_id == account_id)

    def fetch_holdings(self, account_id: str) -> tuple[PositionSnapshot, ...]:
        """Fetch demat holdings via official `GET /interactive/portfolio/holdings`."""
        self._ensure_open()
        if not self.is_remote_backend:
            return ()
        self._require_remote_credentials("fetch_holdings", api_domain="interactive")
        dealer_kw = self._dealer_client_kw(account_id)
        resp = self._call_remote_read(
            "holdings_unavailable",
            lambda: self._feed.get_holdings(**dealer_kw),
        )
        payload = self._unwrap_remote_payload(resp, reason="holdings_unavailable")
        rows = extract_iifl_position_rows(payload)
        now_utc = datetime.now(UTC)
        out: list[PositionSnapshot] = []
        for row in rows:
            resolved = resolve_row_canonical_symbol(row)
            qty = to_decimal(row.get("HoldingQuantity"), "0")
            if not resolved or qty <= Decimal("0"):
                continue
            try:
                canon = self.canonical_symbol(resolved)
            except ContractError:
                continue
            cost_px = to_decimal(row.get("BuyAvgPrice"), "0")
            ltp_dec = to_decimal(row.get("LastTradedPrice"), "0")
            out.append(
                PositionSnapshot(
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    symbol=canon,
                    position_side="LONG",
                    quantity=qty,
                    quantity_unit="shares",
                    avg_entry_price=cost_px if cost_px > Decimal("0") else None,
                    mark_price=ltp_dec if ltp_dec > Decimal("0") else None,
                    unrealized_pnl=to_decimal(row.get("UnrealizedMTM"), "0"),
                    observed_at_utc=now_utc,
                    venue_extensions={
                        "exchange": "IIFL",
                        "isin": str(row.get("ISIN") or ""),
                        "collateral_quantity": str(to_decimal(row.get("CollateralQuantity"), "0")),
                        "haircut": str(to_decimal(row.get("Haircut"), "0")),
                    },
                )
            )
        return tuple(out)

    def fetch_open_orders(self, account_id: str) -> tuple[OrderSnapshot, ...]:
        self._ensure_open()
        if self.is_remote_backend:
            self._require_remote_credentials("fetch_open_orders", api_domain="interactive")
            dealer_kw = self._dealer_client_kw(account_id)
            resp = self._call_remote_read(
                "open_orders_unavailable",
                lambda: self._feed.get_order_book(**dealer_kw),
            )
            payload = self._unwrap_remote_payload(resp, reason="open_orders_unavailable")
            rows = unwrap_xts_result(payload)
            if not isinstance(rows, list):
                raise SnapshotUnavailableError(self.descriptor.route_key, "open_orders_malformed")
            active: list[OrderSnapshot] = []
            for row in rows:
                if not isinstance(row, Mapping):
                    continue
                oid = str(row.get("AppOrderID") or row.get("appOrderID") or "").strip()
                raw_sym = resolve_row_canonical_symbol(row, fallback_symbol="NSECM:RELIANCE-EQ")
                raw_uniq = str(row.get("OrderUniqueIdentifier") or "").strip() or None
                coid = self._direct_writer.lookup_client_order_id(
                    oid, unique_id=raw_uniq, account_id=account_id
                )
                strat = self._direct_writer.lookup_strategy_id(oid)
                snap = project_iifl_order_snapshot(
                    row,
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    codec=self._codec,
                    symbol_fallback=raw_sym,
                    fallback_order_id=oid,
                    client_order_id=coid,
                    strategy_id=strat,
                )
                if snap.status in {
                    OrderLifecycleStatus.SUBMITTED,
                    OrderLifecycleStatus.OPEN,
                    OrderLifecycleStatus.PARTIALLY_FILLED,
                }:
                    active.append(snap)
            return tuple(active)

        with self._lock:
            return tuple(
                o
                for o in self._paper_orders.values()
                if o.account_id == account_id and o.status in ACTIVE_PAPER_STATUSES
            )

    def fetch_fills(
        self,
        account_id: str,
        *,
        cursor: str | None = None,
    ) -> tuple[tuple[FillSnapshot, ...], str | None]:
        self._ensure_open()
        cur_ms, cur_fid = parse_iifl_fills_cursor(cursor)

        if self.is_remote_backend:
            self._require_remote_credentials("fetch_fills", api_domain="interactive")
            dealer_kw = self._dealer_client_kw(account_id)
            resp = self._call_remote_read(
                "fills_unavailable",
                lambda: self._feed.get_trade_book(**dealer_kw),
            )
            payload = self._unwrap_remote_payload(resp, reason="fills_unavailable")
            rows = unwrap_xts_result(payload)
            if not isinstance(rows, list):
                raise SnapshotUnavailableError(self.descriptor.route_key, "fills_malformed")
            matching: list[tuple[int, FillSnapshot]] = []
            for row in rows:
                if not isinstance(row, Mapping):
                    continue
                resolved = resolve_row_canonical_symbol(row)
                if not resolved:
                    continue
                try:
                    canon = self.canonical_symbol(resolved)
                except ContractError:
                    continue
                fid = str(row.get("ExecutionID") or row.get("TradeID") or "").strip()
                oid = str(row.get("AppOrderID") or row.get("appOrderID") or "").strip()
                if not fid or not oid:
                    continue
                px = to_decimal(row.get("LastTradedPrice"), "0")
                qty = to_decimal(row.get("LastTradedQuantity"), "0")
                if px <= Decimal("0") or qty <= Decimal("0"):
                    continue
                ts_utc = parse_iifl_timestamp_utc(row.get("LastExecutionTransactTime"))
                exec_ms = int(ts_utc.timestamp() * 1000)
                if not is_fill_after_cursor(
                    exec_ms=exec_ms, fill_id=fid, cursor_ms=cur_ms, cursor_fid=cur_fid
                ):
                    continue
                side = (
                    OrderSide.SELL
                    if str(row.get("OrderSide") or "").strip().upper() == "SELL"
                    else OrderSide.BUY
                )
                raw_uniq = str(row.get("OrderUniqueIdentifier") or "").strip() or None
                coid = self._direct_writer.lookup_client_order_id(
                    oid, unique_id=raw_uniq, account_id=account_id
                )
                strat = self._direct_writer.lookup_strategy_id(oid)
                snap = FillSnapshot(
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    symbol=canon,
                    fill_id=fid,
                    order_id=oid,
                    client_order_id=coid,
                    side=side,
                    price=px,
                    quantity=qty,
                    quantity_unit="shares",
                    fee=Decimal("0"),
                    fee_currency="INR",
                    strategy_id=strat,
                    occurred_at_utc=ts_utc,
                    venue_extensions={
                        "exchange": "IIFL",
                        "product_type": str(row.get("ProductType") or "NRML").upper(),
                        "exchange_order_id": str(row.get("ExchangeOrderID") or ""),
                    },
                )
                matching.append((exec_ms, snap))

            matching.sort(key=lambda it: (it[0], natural_fill_id_key(it[1].fill_id)))
            fills_out = tuple(it[1] for it in matching)
            next_cur = f"{matching[-1][0]}:{matching[-1][1].fill_id}" if matching else cursor
            return fills_out, next_cur

        with self._lock:
            paper_matching: list[tuple[int, FillSnapshot]] = []
            for f in self._paper_fills:
                if f.account_id != account_id:
                    continue
                ms = int(f.occurred_at_utc.timestamp() * 1000)
                if is_fill_after_cursor(
                    exec_ms=ms, fill_id=f.fill_id, cursor_ms=cur_ms, cursor_fid=cur_fid
                ):
                    paper_matching.append((ms, f))
        paper_matching.sort(key=lambda it: (it[0], natural_fill_id_key(it[1].fill_id)))
        out_p = tuple(it[1] for it in paper_matching)
        next_p = (
            f"{paper_matching[-1][0]}:{paper_matching[-1][1].fill_id}" if paper_matching else cursor
        )
        return out_p, next_p

    def get_order(
        self,
        account_id: str,
        symbol: str,
        *,
        order_id: str | None = None,
        client_order_id: str | None = None,
    ) -> OrderSnapshot | None:
        self._ensure_open()
        canon = self.canonical_symbol(symbol)
        oid_clean = (
            str(order_id).strip() if order_id is not None and str(order_id).strip() else None
        )
        coid_clean = (
            client_order_id.strip()
            if client_order_id is not None and client_order_id.strip()
            else None
        )
        if oid_clean is None and coid_clean is None:
            return None

        if self.is_remote_backend:
            self._require_remote_credentials("get_order", api_domain="interactive")
            dealer_kw = self._dealer_client_kw(account_id)
            target_oid = oid_clean or (
                self._direct_writer.lookup_venue_order_id(coid_clean, account_id=account_id)
                if coid_clean
                else None
            )
            if target_oid is not None:
                resp = self._call_remote_read(
                    "order_detail_unavailable",
                    lambda: self._feed.get_order_book(app_order_id=target_oid, **dealer_kw),
                )
                raw = resp.get_input_data()
                if isinstance(raw, Mapping) and not is_iifl_payload_success(raw):
                    classified = classify_iifl_error(raw, binding=self._feed.credential_binding)
                    if classified is not None and classified.code.lower() in {
                        "e-order-0002",
                        "e-request-0001",
                    }:
                        return None
                    self._unwrap_remote_payload(resp, reason="order_detail_unavailable")
                payload = self._unwrap_remote_payload(resp, reason="order_detail_unavailable")
                rows = unwrap_xts_result(payload)
                if isinstance(rows, list) and not rows:
                    return None
                matched_row: Mapping[str, Any] | None = None
                if isinstance(rows, list):
                    candidates = [
                        r
                        for r in rows
                        if isinstance(r, Mapping)
                        and str(r.get("AppOrderID") or r.get("appOrderID") or "").strip()
                        == target_oid
                    ]
                    if candidates:
                        matched_row = candidates[-1]
                elif isinstance(rows, Mapping):
                    matched_row = rows
                if matched_row is None:
                    return None
                coid = coid_clean or self._direct_writer.lookup_client_order_id(
                    target_oid,
                    unique_id=str(matched_row.get("OrderUniqueIdentifier") or "") or None,
                    account_id=account_id,
                )
                strat = self._direct_writer.lookup_strategy_id(target_oid)
                snap = project_iifl_order_snapshot(
                    matched_row,
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    codec=self._codec,
                    symbol_fallback=canon,
                    fallback_order_id=target_oid,
                    client_order_id=coid,
                    strategy_id=strat,
                )
                return snap if snap.symbol == canon else None

            # Fallback: scan full `GET /interactive/orders` book by `OrderUniqueIdentifier`
            derived_uniq = derive_xts_order_unique_id(coid_clean)
            book_resp = self._call_remote_read(
                "order_book_unavailable",
                lambda: self._feed.get_order_book(**dealer_kw),
            )
            book_payload = self._unwrap_remote_payload(book_resp, reason="order_book_unavailable")
            rows = unwrap_xts_result(book_payload)
            if isinstance(rows, list):
                for row in reversed(rows):
                    if not isinstance(row, Mapping):
                        continue
                    row_uniq = str(row.get("OrderUniqueIdentifier") or "").strip()
                    if row_uniq and row_uniq in {coid_clean, derived_uniq}:
                        oid = str(row.get("AppOrderID") or row.get("appOrderID") or "").strip()
                        snap = project_iifl_order_snapshot(
                            row,
                            route=self.descriptor.route_key,
                            account_id=account_id,
                            codec=self._codec,
                            symbol_fallback=canon,
                            fallback_order_id=oid,
                            client_order_id=coid_clean,
                        )
                        if snap.symbol == canon:
                            return snap
            return None

        with self._lock:
            paper_oid = (
                oid_clean
                if oid_clean is not None
                else self._paper_order_id_by_coid.get((account_id, coid_clean or ""))
            )
            cand = self._paper_orders.get(paper_oid or "")
            if cand is not None and cand.account_id == account_id and cand.symbol == canon:
                return cand
        return None

    def export_hot_state(self) -> dict[str, Any]:
        with self._lock:
            return {
                "route": self.descriptor.route_key,
                "account_id": self._account_id,
                "environment": self._environment,
                "execution_backend": self._active_backend,
                "root_base_url": self._feed.get_environment_info()["root_base_url"],
                "write_enabled": self._write_enabled,
                "subscribed_symbols": sorted(self._subscribed),
            }

    def raw_target(self) -> object:
        return self._feed

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
        if self._owns_feed:
            self._feed.disconnect()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        self.close()


def create_iifl_live_route_driver(
    *,
    manifest: VenuePluginManifest,
    descriptor: RouteDescriptor,
    route_config: Any = None,
    allow_keyring: bool = False,
    event_sink: Callable[..., Any] | None = None,
) -> IiflLiveRouteDriver:
    """Factory bound to `RouteDescriptor.route_driver_ref` for `IIFL___STK`."""
    return IiflLiveRouteDriver(
        manifest=manifest,
        descriptor=descriptor,
        route_config=route_config,
        allow_keyring=allow_keyring,
        event_sink=event_sink,
    )
