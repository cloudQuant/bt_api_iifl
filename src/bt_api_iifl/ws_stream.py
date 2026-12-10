"""IIFL Blaze XTS Socket.IO stream adapter (`MarketStreamPort`) & event normalizers.

Grounded in official IIFL Blaze XTS & Symphony FinTech Socket.IO documentation:
1. **Interactive Socket.IO (`/interactive/socket.io`)**:
   - Query params: `token=<interactive_jwt>&userID=<client_code>&apiType=INTERACTIVE`
   - Events (`InteractiveSocketClient.py`):
     `joined`, `order`, `trade`, `position`, `tradeConversion`, `logout`, `error`
2. **Market Data Socket.IO (`/apimarketdata/socket.io`)**:
   - Query params: `token=<market_jwt>&userID=<client_code>&publishFormat=JSON&broadcastMode=Full`
   - Events (`MarketDataSocketClient.py`):
     `1501-json-full`, `1501-json-partial` (Touchline),
     `1502-json-full`, `1502-json-partial` (5-level Market Depth),
     `1505-json-full` (Candle Data),
     `1510-json-full` (Open Interest),
     `1512-json-full` (LTP)
   - Subscriptions are registered via `POST /apimarketdata/instruments/subscription`.

Honest dependency boundary:
- Official XTS uses Socket.IO (Engine.IO framing) rather than raw RFC-6455 WebSockets.
- When `connect_network=True`, this adapter bridges to optional `python-socketio`
  or an injected `socketio_client_factory`. If `python-socketio` is not installed and no client
  factory is injected, `start()` with `connect_network=True` fails closed with
  `CapabilityNotSupportedError` (never faking a live stream).
"""

from __future__ import annotations

import contextlib
import importlib
import json
import threading
from collections import OrderedDict
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from urllib.parse import urlencode

from bt_api_base.adapter.streaming import UnifiedWsStream
from bt_api_base.contracts.envelopes import EventPage, StreamEventEnvelope
from bt_api_base.contracts.errors import CapabilityNotSupportedError, ContractError
from bt_api_base.contracts.models import (
    BarSnapshot,
    FillSnapshot,
    OrderBookSnapshot,
    OrderSide,
    OrderSnapshot,
    PositionSnapshot,
    TickerSnapshot,
)
from bt_api_base.contracts.ports import MarketStreamPort

from bt_api_iifl.containers import (
    IiflOrderBookData,
    IiflTickerData,
    extract_xts_quote_object,
    first_positive_decimal,
    resolve_row_canonical_symbol,
    validate_ohlcv_envelope,
)
from bt_api_iifl.direct_write_provider import project_iifl_order_snapshot
from bt_api_iifl.environment import (
    INTERACTIVE_SOCKETIO_PATH,
    LIVE_ROOT_URL,
    MARKET_DATA_SOCKETIO_PATH,
)
from bt_api_iifl.feeds.stock import IiflRequestDataStock
from bt_api_iifl.normalization import parse_iifl_timestamp_utc, to_decimal
from bt_api_iifl.symbol_codec import IiflSymbolCodec

__all__ = [
    "DOCUMENTED_INTERACTIVE_TOPICS",
    "IiflSocketIoStreamAdapter",
    "parse_xts_marketdata_event",
]

DOCUMENTED_INTERACTIVE_TOPICS: frozenset[str] = frozenset(
    {"orders", "trades", "positions", "order", "trade", "position"}
)
_MARKET_PREFIX_TO_CODE: dict[str, int] = {
    "1501": 1501,
    "touchline": 1501,
    "ticker": 1501,
    "1502": 1502,
    "depth": 1502,
    "1505": 1505,
    "candle": 1505,
    "1512": 1512,
    "ltp": 1512,
}


def _decode_socketio_payload(raw: Any) -> Mapping[str, Any] | None:
    if isinstance(raw, Mapping):
        return raw
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    if isinstance(raw, str):
        stripped = raw.strip()
        if stripped.startswith("{"):
            try:
                parsed = json.loads(stripped)
            except Exception:
                return None
            if isinstance(parsed, Mapping):
                return parsed
    return None


def parse_xts_marketdata_event(
    event_name: str,
    raw_payload: Any,
    *,
    route: str = "IIFL___STK",
    codec: IiflSymbolCodec | None = None,
) -> TickerSnapshot | OrderBookSnapshot | BarSnapshot | None:
    """Parse an official XTS Market Data Socket.IO JSON event (`1501`/`1502`/`1505`/`1512`)."""
    sym_codec = codec or IiflSymbolCodec("STK")
    frame = _decode_socketio_payload(raw_payload)
    if frame is None:
        q_cand = extract_xts_quote_object(raw_payload)
        if not q_cand:
            return None
        frame = q_cand

    resolved_sym = resolve_row_canonical_symbol(frame)
    if not resolved_sym:
        return None
    canon = sym_codec.to_canonical_symbol(resolved_sym)

    ev_low = str(event_name or "").strip().lower()
    msg_code = str(frame.get("MessageCode") or "").strip()

    # 1505 Candle event
    if ev_low.startswith("1505") or msg_code == "1505" or "BarTime" in frame:
        open_px = to_decimal(frame.get("Open", frame.get("open")), "0")
        high_px = to_decimal(frame.get("High", frame.get("high")), "0")
        low_px = to_decimal(frame.get("Low", frame.get("low")), "0")
        close_px = to_decimal(frame.get("Close", frame.get("close")), "0")
        vol = to_decimal(frame.get("BarVolume", frame.get("volume")), "0")
        if not validate_ohlcv_envelope(open_px, high_px, low_px, close_px, vol):
            return None
        bar_utc = parse_iifl_timestamp_utc(frame.get("BarTime") or frame.get("ExchangeTimeStamp"))
        return BarSnapshot(
            route=route,
            symbol=canon,
            timeframe="1m",
            open_time_utc=bar_utc,
            open=open_px,
            high=high_px,
            low=low_px,
            close=close_px,
            volume=vol,
            is_closed=True,
        )

    # 1502 5-level Market Depth event
    if ev_low.startswith("1502") or msg_code == "1502" or "Bids" in frame or "Asks" in frame:
        ob = IiflOrderBookData(frame, canon, "STK", True)
        bids, asks = ob.extract_decimal_levels()
        if not bids and not asks:
            return None
        if bids and asks and bids[0][0] >= asks[0][0]:
            return None
        srv_sec = ob.get_server_time()
        obs_utc = (
            datetime.fromtimestamp(srv_sec, tz=UTC)
            if srv_sec is not None and srv_sec > 0
            else datetime.now(UTC)
        )
        return OrderBookSnapshot(
            route=route,
            symbol=canon,
            bids=bids,
            asks=asks,
            observed_at_utc=obs_utc,
        )

    # 1501 Touchline or 1512 LTP event
    tk = IiflTickerData(frame, canon, "STK", True)
    decs = tk.extract_decimals_inr()
    last_px = decs["last_price"]
    bid_px = decs["bid_price"]
    ask_px = decs["ask_price"]
    if last_px is None and bid_px is None and ask_px is None:
        return None
    if bid_px is not None and ask_px is not None and bid_px > ask_px:
        return None
    tk.init_data()
    srv_sec = tk.get_server_time()
    obs_utc = (
        datetime.fromtimestamp(srv_sec, tz=UTC)
        if srv_sec is not None and srv_sec > 0
        else datetime.now(UTC)
    )
    return TickerSnapshot(
        route=route,
        symbol=canon,
        last_price=last_px,
        bid_price=bid_px,
        ask_price=ask_px,
        bid_size=decs["bid_size"],
        ask_size=decs["ask_size"],
        observed_at_utc=obs_utc,
    )


class IiflSocketIoStreamAdapter(MarketStreamPort):
    """L0 `MarketStreamPort` for IIFL Blaze XTS Interactive & Market Data Socket.IO."""

    def __init__(
        self,
        route: str = "IIFL___STK",
        *,
        feed: IiflRequestDataStock | None = None,
        account_id: str = "iifl-default",
        ws_url: str | None = None,
        connect_network: bool = False,
        socketio_client_factory: Callable[..., Any] | None = None,
        heartbeat_timeout_sec: float = 45.0,
        max_buffer_size: int = 4096,
    ) -> None:
        self.route = str(route or "IIFL___STK").strip().upper()
        self._feed = feed
        self._account_id = account_id
        self._ws_url = ws_url or (
            feed.get_environment_info()["interactive_ws_url"] if feed is not None else LIVE_ROOT_URL
        )
        self._connect_network = bool(connect_network)
        self._socketio_client_factory = socketio_client_factory
        self._codec = IiflSymbolCodec("STK")
        self._max_dedup_keys = max(64, int(max_buffer_size))
        self._engine = UnifiedWsStream(
            route=self.route,
            account_id=account_id,
            heartbeat_timeout_sec=heartbeat_timeout_sec,
            max_buffer_size=max_buffer_size,
        )
        self._lock = threading.RLock()
        self._started = False
        self._interactive_sio: Any | None = None
        self._market_sio: Any | None = None
        self._interactive_topics: set[str] = set()
        self._market_topics: dict[str, tuple[int, str]] = {}
        self._seen_dedup_keys: OrderedDict[tuple[str, str], None] = OrderedDict()

    @property
    def stream_epoch(self) -> str:
        return self._engine.stream_epoch

    @property
    def is_healthy(self) -> bool:
        with self._lock:
            if not self._started:
                return False
        return self._engine.is_healthy

    def _current_generation(self) -> int:
        if self._feed is not None:
            return self._feed.session_generation
        return 1

    def _resolve_socketio_factory(self) -> Callable[..., Any] | None:
        if self._socketio_client_factory is not None:
            return self._socketio_client_factory
        try:
            mod = importlib.import_module("socketio")
            cls = getattr(mod, "Client", None)
            return cls if callable(cls) else None
        except ImportError:
            return None

    def start(self) -> None:
        with self._lock:
            if self._started:
                return
            if not self._connect_network:
                self._engine.start()
                self._started = True
                return
            factory = self._resolve_socketio_factory()
            if factory is None:
                raise CapabilityNotSupportedError(
                    f"[{self.route}] IIFL Blaze XTS streaming uses Socket.IO framing "
                    "(/interactive/socket.io & /apimarketdata/socket.io); install optional "
                    "'python-socketio[client]' or inject socketio_client_factory"
                )
            if self._feed is None:
                raise ContractError("[IIFL] Network Socket.IO stream requires a bound feed")

        sio = self._build_and_connect_interactive_sio(factory)
        with self._lock:
            if self._started:
                with contextlib.suppress(Exception):
                    sio.disconnect()
                return
            try:
                self._engine.start()
                self._interactive_sio = sio
                self._started = True
            except BaseException:
                self._started = False
                self._interactive_sio = None
                with contextlib.suppress(Exception):
                    sio.disconnect()
                with contextlib.suppress(Exception):
                    self._engine.stop()
                raise

    def stop(self) -> None:
        with self._lock:
            self._started = False
            int_sio = self._interactive_sio
            self._interactive_sio = None
            mkt_sio = self._market_sio
            self._market_sio = None
        for client in (int_sio, mkt_sio):
            if client is not None:
                with contextlib.suppress(Exception):
                    client.disconnect()
        self._engine.stop()

    def _build_and_connect_interactive_sio(self, factory: Callable[..., Any]) -> Any:
        assert self._feed is not None
        query = urlencode(self._feed.get_socketio_auth_query(api_domain="interactive"))
        sio = factory(reconnection=True, logger=False, engineio_logger=False)
        sio.on("joined", lambda data=None: self._ack_interactive_topics())
        sio.on("order", lambda data: self.ingest_interactive_event("order", data))
        sio.on("trade", lambda data: self.ingest_interactive_event("trade", data))
        sio.on("position", lambda data: self.ingest_interactive_event("position", data))
        sio.on(
            "logout",
            lambda data=None: self._engine.trigger_single_flight_reconnect(
                reason="iifl_interactive_socketio_logout"
            ),
        )
        sio.on(
            "disconnect",
            lambda: self._engine.trigger_single_flight_reconnect(
                reason="iifl_interactive_socketio_disconnect"
            ),
        )
        try:
            sio.connect(
                f"{self._ws_url}/?{query}",
                socketio_path=INTERACTIVE_SOCKETIO_PATH.lstrip("/"),
                transports=["websocket"],
            )
        except BaseException:
            with contextlib.suppress(Exception):
                sio.disconnect()
            raise
        return sio

    def _ensure_market_sio(self, factory: Callable[..., Any]) -> None:
        with self._lock:
            if self._market_sio is not None:
                return
            feed = self._feed
        if feed is None:
            raise ContractError("[IIFL] Market Data Socket.IO requires a bound feed")
        query = urlencode(feed.get_socketio_auth_query(api_domain="marketdata"))
        sio = factory(reconnection=True, logger=False, engineio_logger=False)
        for ev in (
            "1501-json-full",
            "1501-json-partial",
            "1502-json-full",
            "1502-json-partial",
            "1505-json-full",
            "1512-json-full",
        ):
            sio.on(ev, lambda data, _ev=ev: self.ingest_marketdata_event(_ev, data))
        sio.on(
            "disconnect",
            lambda: self._engine.trigger_single_flight_reconnect(
                reason="iifl_marketdata_socketio_disconnect"
            ),
        )
        try:
            sio.connect(
                f"{self._ws_url}/?{query}",
                socketio_path=MARKET_DATA_SOCKETIO_PATH.lstrip("/"),
                transports=["websocket"],
            )
        except BaseException:
            with contextlib.suppress(Exception):
                sio.disconnect()
            raise
        with self._lock:
            if self._market_sio is None and self._started:
                self._market_sio = sio
            else:
                with contextlib.suppress(Exception):
                    sio.disconnect()

    def _ack_interactive_topics(self) -> None:
        with self._lock:
            topics = list(self._interactive_topics)
        for t in topics:
            self._engine.record_subscription_ack(t)

    def subscribe(
        self,
        topics: Sequence[str],
        *,
        ack_timeout_sec: float = 5.0,
    ) -> tuple[str, ...]:
        interactive_batch: list[str] = []
        market_batch: list[tuple[str, int, str]] = []

        for raw in topics:
            item = str(raw or "").strip()
            if not item:
                continue
            low = item.lower()
            if low in DOCUMENTED_INTERACTIVE_TOPICS:
                norm_int = {
                    "order": "orders",
                    "trade": "trades",
                    "position": "positions",
                }.get(low, low)
                interactive_batch.append(norm_int)
                continue
            if ":" in item:
                prefix, sym_part = item.split(":", 1)
                p_low = prefix.strip().lower()
                if p_low in _MARKET_PREFIX_TO_CODE:
                    code = _MARKET_PREFIX_TO_CODE[p_low]
                    canon = self._codec.to_canonical_symbol(sym_part)
                    market_batch.append((f"{p_low}:{canon}", code, canon))
                    continue
            raise CapabilityNotSupportedError(
                f"[{self.route}] Unsupported IIFL XTS stream topic {raw!r}; "
                "expected 'orders' | 'trades' | 'positions' or "
                "'1501:<SYM>' | '1502:<SYM>' | '1505:<SYM>' | '1512:<SYM>' | 'ticker:<SYM>'"
            )

        if self._connect_network and market_batch:
            with self._lock:
                if not self._started:
                    raise ContractError(
                        f"[{self.route}] Stream must be started before network subscription"
                    )
            factory = self._resolve_socketio_factory()
            if factory is None:
                raise CapabilityNotSupportedError(
                    f"[{self.route}] python-socketio is required for network Market Data stream"
                )
            self._ensure_market_sio(factory)
            feed = self._feed
            if feed is not None:
                by_code: dict[int, list[str]] = {}
                for _tk, code, canon in market_batch:
                    by_code.setdefault(code, []).append(canon)
                for code, syms in by_code.items():
                    feed.subscribe_market_data(syms, xts_message_code=code)

        with self._lock:
            for t in interactive_batch:
                self._interactive_topics.add(t)
            for t_key, code, canon in market_batch:
                self._market_topics[t_key] = (code, canon)

        all_topics = [*interactive_batch, *(m[0] for m in market_batch)]
        m_keys = market_batch_keys(market_batch)
        for t in all_topics:
            if (not self._connect_network) or (t in m_keys) or (self._interactive_sio is not None):
                self._engine.record_subscription_ack(t)
        return self._engine.subscribe(all_topics, ack_timeout_sec=ack_timeout_sec)

    def _ingest_deduplicated(
        self,
        payload: object,
        *,
        dedup_key: str,
        coalesceable: bool,
        session_generation: int,
    ) -> StreamEventEnvelope | None:
        epoch_key = (self._engine.stream_epoch, dedup_key)
        with self._lock:
            if epoch_key in self._seen_dedup_keys:
                self._seen_dedup_keys.move_to_end(epoch_key)
                return None
            self._seen_dedup_keys[epoch_key] = None
            while len(self._seen_dedup_keys) > self._max_dedup_keys:
                self._seen_dedup_keys.popitem(last=False)
        return self._engine.ingest_event(
            payload,
            dedup_key=dedup_key,
            coalesceable=coalesceable,
            session_generation=session_generation,
        )

    def ingest_interactive_event(
        self,
        event_name: str,
        raw_payload: Any,
    ) -> list[StreamEventEnvelope]:
        """Normalize an official XTS Interactive Socket.IO event (`order`, `trade`, `position`)."""
        ev = str(event_name or "").strip().lower()
        if ev == "joined":
            self._ack_interactive_topics()
            return []
        if ev == "logout":
            self._engine.trigger_single_flight_reconnect(reason="iifl_interactive_logout")
            return []

        row = _decode_socketio_payload(raw_payload)
        if row is None:
            return []

        gen = self._current_generation()
        emitted: list[StreamEventEnvelope] = []

        if ev in {"order", "orders"}:
            ord_snap = self._project_ws_order(row)
            if ord_snap is not None:
                dedup = (
                    f"order:{ord_snap.order_id}:{ord_snap.status.value}:"
                    f"{ord_snap.filled_quantity}:{ord_snap.price}"
                )
                env = self._ingest_deduplicated(
                    ord_snap,
                    dedup_key=dedup,
                    coalesceable=False,
                    session_generation=gen,
                )
                if env is not None:
                    emitted.append(env)
        elif ev in {"trade", "trades"}:
            fill_snap = self._project_ws_trade(row)
            if fill_snap is not None:
                env = self._ingest_deduplicated(
                    fill_snap,
                    dedup_key=f"fill:{fill_snap.fill_id}",
                    coalesceable=False,
                    session_generation=gen,
                )
                if env is not None:
                    emitted.append(env)
        elif ev in {"position", "positions", "tradeconversion"}:
            pos_snap = self._project_ws_position(row)
            if pos_snap is not None:
                dedup_pos = (
                    f"pos:{pos_snap.symbol}:{pos_snap.position_side}:"
                    f"{pos_snap.quantity}:{pos_snap.avg_entry_price}"
                )
                env = self._ingest_deduplicated(
                    pos_snap,
                    dedup_key=dedup_pos,
                    coalesceable=False,
                    session_generation=gen,
                )
                if env is not None:
                    emitted.append(env)
        return emitted

    def ingest_marketdata_event(
        self,
        event_name: str,
        raw_payload: Any,
    ) -> StreamEventEnvelope | None:
        """Normalize an official XTS Market Data Socket.IO event (`1501`/`1502`/`1505`/`1512`)."""
        parsed = parse_xts_marketdata_event(
            event_name,
            raw_payload,
            route=self.route,
            codec=self._codec,
        )
        if parsed is None:
            return None
        gen = self._current_generation()
        if isinstance(parsed, BarSnapshot):
            ts_ms = int(parsed.open_time_utc.timestamp() * 1000)
            bar_dedup = (
                f"bar:{parsed.symbol}:{ts_ms}:{parsed.open}:{parsed.high}:"
                f"{parsed.low}:{parsed.close}:{parsed.volume}"
            )
            return self._ingest_deduplicated(
                parsed,
                dedup_key=bar_dedup,
                coalesceable=False,
                session_generation=gen,
            )
        ts_ms = int(parsed.observed_at_utc.timestamp() * 1000)
        if isinstance(parsed, OrderBookSnapshot):
            dedup_key = f"depth:{parsed.symbol}:{ts_ms}:{parsed.bids}:{parsed.asks}"
        else:
            dedup_key = (
                f"ticker:{parsed.symbol}:{ts_ms}:{parsed.last_price}:"
                f"{parsed.bid_price}:{parsed.ask_price}:{parsed.bid_size}:{parsed.ask_size}"
            )
        return self._ingest_deduplicated(
            parsed,
            dedup_key=dedup_key,
            coalesceable=True,
            session_generation=gen,
        )

    def trigger_disconnect(self, reason: str = "disconnect") -> bool:
        return self._engine.trigger_single_flight_reconnect(reason=reason)

    def _project_ws_order(self, row: Mapping[str, Any]) -> OrderSnapshot | None:
        oid = str(row.get("AppOrderID") or row.get("appOrderID") or "").strip()
        resolved = resolve_row_canonical_symbol(row)
        if not oid or not resolved:
            return None
        return project_iifl_order_snapshot(
            row,
            route=self.route,
            account_id=self._account_id,
            codec=self._codec,
            symbol_fallback=resolved,
            fallback_order_id=oid,
        )

    def _project_ws_trade(self, row: Mapping[str, Any]) -> FillSnapshot | None:
        fid = str(row.get("ExecutionID") or row.get("TradeID") or "").strip()
        oid = str(row.get("AppOrderID") or row.get("appOrderID") or "").strip()
        resolved = resolve_row_canonical_symbol(row)
        if not fid or not oid or not resolved:
            return None
        canon = self._codec.to_canonical_symbol(resolved)
        side = (
            OrderSide.SELL
            if str(row.get("OrderSide") or "").strip().upper() == "SELL"
            else OrderSide.BUY
        )
        px = to_decimal(row.get("LastTradedPrice"), "0")
        qty = to_decimal(row.get("LastTradedQuantity"), "0")
        if px <= Decimal("0") or qty <= Decimal("0"):
            return None
        uniq = str(row.get("OrderUniqueIdentifier") or "").strip() or None
        ts_utc = parse_iifl_timestamp_utc(
            row.get("LastExecutionTransactTime") or row.get("ExchangeTransactTime")
        )
        return FillSnapshot(
            route=self.route,
            account_id=self._account_id,
            symbol=canon,
            fill_id=fid,
            order_id=oid,
            client_order_id=uniq,
            side=side,
            price=px,
            quantity=qty,
            quantity_unit="shares",
            fee=Decimal("0"),
            fee_currency="INR",
            occurred_at_utc=ts_utc,
            venue_extensions={
                "exchange": "IIFL",
                "source": "interactive_socketio",
                "product_type": str(row.get("ProductType") or "").upper(),
            },
        )

    def _project_ws_position(self, row: Mapping[str, Any]) -> PositionSnapshot | None:
        resolved = resolve_row_canonical_symbol(row)
        if not resolved:
            return None
        canon = self._codec.to_canonical_symbol(resolved)
        qty_raw = row.get("Quantity")
        if qty_raw is not None:
            net_qty = to_decimal(qty_raw, "0")
        else:
            net_qty = to_decimal(row.get("OpenBuyQuantity"), "0") - to_decimal(
                row.get("OpenSellQuantity"), "0"
            )
        if net_qty == Decimal("0"):
            pos_side = "NET"
        elif net_qty < Decimal("0"):
            pos_side = "SHORT"
        else:
            pos_side = "LONG"
        avg_px = first_positive_decimal(
            row,
            "BuyAveragePrice" if pos_side == "LONG" else "SellAveragePrice",
            "NetAveragePrice",
            "BEP",
            "AveragePrice",
        )
        ltp = to_decimal(row.get("LastTradedPrice", row.get("LTP")), "0")
        unrl_raw = (
            row.get("UnrealizedMTM") if row.get("UnrealizedMTM") is not None else row.get("MTM")
        )
        return PositionSnapshot(
            route=self.route,
            account_id=self._account_id,
            symbol=canon,
            position_side=pos_side,  # type: ignore[arg-type]
            quantity=abs(net_qty),
            quantity_unit="shares",
            avg_entry_price=avg_px if avg_px > Decimal("0") else None,
            mark_price=ltp if ltp > Decimal("0") else None,
            unrealized_pnl=to_decimal(unrl_raw, "0") if unrl_raw is not None else Decimal("0"),
            observed_at_utc=datetime.now(UTC),
            venue_extensions={
                "exchange": "IIFL",
                "source": "interactive_socketio",
                "product_type": str(row.get("ProductType") or "").upper(),
            },
        )

    def poll_events(self, *, after_sequence: int = 0, limit: int = 256) -> EventPage:
        return self._engine.poll_events(after_sequence=after_sequence, limit=limit)


def market_batch_keys(batch: Sequence[tuple[str, int, str]]) -> set[str]:
    return {it[0] for it in batch}
