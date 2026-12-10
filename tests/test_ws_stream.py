"""Socket.IO stream normalizer (`IiflSocketIoStreamAdapter` / `MarketStreamPort`) tests."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

import pytest
from bt_api_base.contracts.errors import CapabilityNotSupportedError
from bt_api_base.contracts.models import (
    BarSnapshot,
    FillSnapshot,
    OrderBookSnapshot,
    OrderSnapshot,
    PositionSnapshot,
    TickerSnapshot,
)

from bt_api_iifl.ws_stream import IiflSocketIoStreamAdapter
from tests.conftest import build_golden_mock_feed, load_golden_json


def test_socketio_interactive_and_marketdata_frame_ingestion() -> None:
    frames = load_golden_json("socketio_frames.json")
    stream = IiflSocketIoStreamAdapter("IIFL___STK", account_id="IIFL0001", connect_network=False)
    stream.start()
    try:
        assert stream.is_healthy is True
        acked = stream.subscribe(
            ["orders", "trades", "positions", "1501:NSE:RELIANCE", "1502:NSECM:RELIANCE-EQ"]
        )
        assert "orders" in acked
        assert "1501:NSECM:RELIANCE-EQ" in acked

        ord_evs = stream.ingest_interactive_event("order", frames["interactive_order"])
        assert len(ord_evs) == 1
        assert ord_evs[0].coalesceable is False
        assert isinstance(ord_evs[0].payload, OrderSnapshot)
        assert ord_evs[0].payload.order_id == "1200043151"

        trd_evs = stream.ingest_interactive_event("trade", frames["interactive_trade"])
        assert len(trd_evs) == 1
        assert trd_evs[0].coalesceable is False
        assert isinstance(trd_evs[0].payload, FillSnapshot)
        assert trd_evs[0].payload.fill_id == "1320599196389901"

        pos_evs = stream.ingest_interactive_event("position", frames["interactive_position"])
        assert len(pos_evs) == 1
        assert pos_evs[0].coalesceable is False
        assert isinstance(pos_evs[0].payload, PositionSnapshot)
        assert pos_evs[0].payload.quantity == Decimal("10")

        tk_ev = stream.ingest_marketdata_event(
            "1501-json-full",
            frames["market_1501_touchline_str"],
        )
        assert tk_ev is not None
        assert tk_ev.coalesceable is True
        assert isinstance(tk_ev.payload, TickerSnapshot)
        assert tk_ev.payload.last_price == Decimal("1285.55")

        dp_ev = stream.ingest_marketdata_event("1502-json-full", frames["market_1502_depth"])
        assert dp_ev is not None
        assert dp_ev.coalesceable is True
        assert isinstance(dp_ev.payload, OrderBookSnapshot)
        assert dp_ev.payload.bids[0] == (Decimal("1285.50"), Decimal("500"))

        bar_ev = stream.ingest_marketdata_event("1505-json-full", frames["market_1505_candle"])
        assert bar_ev is not None
        assert bar_ev.coalesceable is False
        assert isinstance(bar_ev.payload, BarSnapshot)
        assert bar_ev.payload.close == Decimal("1286.75")

        page = stream.poll_events(after_sequence=0, limit=50)
        assert len(page.events) == 6
        assert page.next_after_sequence == 6
    finally:
        stream.stop()
        assert stream.is_healthy is False


def test_socketio_network_connect_fails_closed_without_socketio_and_supports_factory() -> None:
    feed = build_golden_mock_feed()
    try:
        # Force missing python-socketio check via unsupported topic & missing factory
        adapter_missing = IiflSocketIoStreamAdapter(
            "IIFL___STK",
            feed=feed,
            connect_network=True,
        )
        adapter_missing._resolve_socketio_factory = lambda: None  # type: ignore[method-assign]
        with pytest.raises(CapabilityNotSupportedError):
            adapter_missing.start()

        # Verify injected socketio_client_factory wiring
        connected_urls: list[tuple[str, str]] = []

        class _FakeSioClient:
            def __init__(self, **_kwargs: Any) -> None:
                self.handlers: dict[str, Any] = {}
                self.disconnected = False

            def on(self, event: str, handler: Any) -> None:
                self.handlers[event] = handler

            def connect(self, url: str, *, socketio_path: str, transports: list[str]) -> None:
                del transports
                connected_urls.append((url, socketio_path))

            def disconnect(self) -> None:
                self.disconnected = True

        adapter_injected = IiflSocketIoStreamAdapter(
            "IIFL___STK",
            feed=feed,
            connect_network=True,
            socketio_client_factory=_FakeSioClient,
        )
        adapter_injected.start()
        try:
            adapter_injected.subscribe(["orders", "1502:NSECM:RELIANCE-EQ"])
            assert len(connected_urls) == 2
            assert connected_urls[0][1] == "interactive/socket.io"
            assert "apiType=INTERACTIVE" in connected_urls[0][0]
            assert connected_urls[1][1] == "apimarketdata/socket.io"
            assert "publishFormat=JSON" in connected_urls[1][0]
        finally:
            adapter_injected.stop()
    finally:
        feed.disconnect()
