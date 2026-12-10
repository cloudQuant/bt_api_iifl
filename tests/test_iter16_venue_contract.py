"""L1 venue contract tests (`BaseVenueContractSuite`), packaging, L1 purity, and containers."""

from __future__ import annotations

import ast
import tomllib
from decimal import Decimal
from pathlib import Path

import pytest
from bt_api_base.containers.auto_init_mixin import FrozenContainerError
from bt_api_base.containers.orders.order import OrderStatus
from bt_api_base.contracts.models import InstrumentSpec
from bt_api_base.testing.contract_suite import BaseVenueContractSuite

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
from bt_api_iifl.instrument_rules import project_iifl_instrument_rules
from bt_api_iifl.manifest import build_manifest
from tests.conftest import load_golden_json

REPO_ROOT = Path(__file__).resolve().parents[1]


class TestIiflVenueContract(BaseVenueContractSuite):
    """Official `BaseVenueContractSuite` for `bt_api_iifl` (`IIFL___STK`)."""

    manifest_factory = staticmethod(build_manifest)
    expected_venue = "IIFL"

    def test_honest_capability_declarations(self) -> None:
        manifest = self.build_manifest()
        assert set(manifest.routes.keys()) == {"IIFL___STK"}
        desc = manifest.routes["IIFL___STK"]
        assert desc.amend_semantics == "amend_atomic"
        assert desc.execution_ids_trading_day_scoped is False
        # Must NOT falsely declare market_stream (Socket.IO dependency) or account-wide cancel_all
        assert "market_stream" not in desc.capabilities
        assert "cancel_all" not in desc.capabilities
        assert desc.market_stream_ref is None
        assert (
            desc.route_driver_ref == "bt_api_iifl.live_route_driver:create_iifl_live_route_driver"
        )
        assert (
            desc.direct_write_provider_ref
            == "bt_api_iifl.direct_write_provider:create_iifl_direct_write_provider"
        )
        assert desc.capabilities == frozenset(
            {
                "kline_history",
                "account_snapshot",
                "positions_snapshot",
                "orders_snapshot",
                "place_order",
                "cancel_order",
                "amend_order",
            }
        )

    def test_pyproject_single_entry_point_and_python_311(self) -> None:
        pyproject = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
        project = pyproject["project"]
        assert project["requires-python"] == ">=3.11"
        deps = " ".join(project["dependencies"])
        assert "bt_api_base>=1.0.0,<2.0.0" in deps
        assert "bt_api_py" not in deps

        eps = project["entry-points"]
        assert "bt_api.plugins" not in eps
        assert eps == {"bt_api.providers": {"iifl": "bt_api_iifl.manifest:build_manifest"}}

    def test_zero_bt_api_py_imports_in_src(self) -> None:
        src_dir = REPO_ROOT / "src" / "bt_api_iifl"
        py_files = sorted(src_dir.rglob("*.py"))
        assert len(py_files) >= 25
        for path in py_files:
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        assert not alias.name.startswith("bt_api_py"), f"L2 leak in {path}"
                elif isinstance(node, ast.ImportFrom) and node.module:
                    assert not node.module.startswith("bt_api_py"), f"L2 leak in {path}"

    def test_all_frozen_containers_against_golden_fixtures(self) -> None:
        quotes = load_golden_json("quotes_1502.json")
        tk = IiflTickerData(quotes, "NSECM:RELIANCE-EQ", "STK", True)
        tk_dict = self.assert_container_contract(tk)
        assert tk_dict["last_price"] == pytest.approx(1285.50)
        assert tk_dict["bid_price"] == pytest.approx(1285.45)
        assert tk_dict["ask_price"] == pytest.approx(1285.55)
        assert tk_dict["last_volume"] == pytest.approx(25.0)
        assert tk.extract_decimals_inr()["last_price"] == Decimal("1285.50")

        ob = IiflOrderBookData(quotes, "NSECM:RELIANCE-EQ", "STK", True)
        ob_dict = self.assert_container_contract(ob)
        assert len(ob_dict["bid_price_list"]) == 5
        assert len(ob_dict["ask_price_list"]) == 5
        bids, asks = ob.extract_decimal_levels()
        assert bids[0] == (Decimal("1285.45"), Decimal("450"))
        assert asks[0] == (Decimal("1285.55"), Decimal("320"))

        ohlc = load_golden_json("ohlc.json")
        bar = IiflBarData(ohlc, "NSECM:RELIANCE-EQ", "STK", True)
        bar_dict = self.assert_container_contract(bar)
        assert bar_dict["open_price"] == pytest.approx(1280.00)
        assert bar_dict["close_price"] == pytest.approx(1285.50)
        assert bar_dict["bar_status"] is True

        obook = load_golden_json("order_book.json")
        od_open = IiflOrderData(
            obook, "NSECM:RELIANCE-EQ", "STK", True, target_order_id="1200043151"
        )
        od_dict = self.assert_container_contract(od_open)
        assert od_dict["order_id"] == "1200043151"
        assert od_dict["client_order_id"] == "stratAlpha01"
        assert od_open.get_order_status() == OrderStatus.ACCEPTED

        # Placement ACK must stay SUBMITTED (executed_qty == 0), never fake COMPLETED!
        place_ack = load_golden_json("place_order_ack.json")
        od_ack = IiflOrderData(place_ack, "NSECM:RELIANCE-EQ", "STK", True)
        ack_dict = self.assert_container_contract(od_ack)
        assert ack_dict["order_id"] == "1200043151"
        assert od_ack.get_order_status() == OrderStatus.SUBMITTED
        assert od_ack.get_executed_qty() in (None, 0.0)

        tbook = load_golden_json("trade_book.json")
        td = IiflTradeData(tbook, "NSECM:SBIN-EQ", "STK", True)
        td_dict = self.assert_container_contract(td)
        assert td_dict["trade_id"] == "1320599196383056"
        assert td_dict["client_order_id"] == "stratBeta02"
        assert td_dict["trade_price"] == pytest.approx(842.55)

        pos_raw = load_golden_json("positions.json")
        pos = IiflPositionData(pos_raw, "NSECM:RELIANCE-EQ", "STK", True)
        pos_dict = self.assert_container_contract(pos)
        assert pos_dict["position_volume"] == pytest.approx(20.0)
        assert pos_dict["position_side"] == "LONG"

        hld_raw = load_golden_json("holdings.json")
        hld = IiflPositionData(hld_raw, "NSECM:SBIN-EQ", "STK", True)
        hld_dict = self.assert_container_contract(hld)
        assert hld_dict["position_volume"] == pytest.approx(30.0)
        assert hld_dict["position_id"] == "INE062A01020"

        bal_raw = load_golden_json("balance.json")
        bal = IiflBalanceData(bal_raw, "INR", "STK", True, account_id="IIFL0001")
        bal_dict = self.assert_container_contract(bal)
        assert bal_dict["margin"] == pytest.approx(400000.50)
        assert bal_dict["available_margin"] == pytest.approx(350000.25)
        assert bal_dict["used_margin"] == pytest.approx(50000.25)

        prof_raw = load_golden_json("profile.json")
        acct = IiflAccountData(prof_raw, "INR", "STK", True)
        acct_dict = self.assert_container_contract(acct)
        assert acct_dict["client_id"] == "IIFL0001"
        assert acct_dict["is_investor_client"] is True

        master_raw = load_golden_json("master_nsecm.json")
        sym = IiflSymbolData(
            master_raw,
            True,
            asset_type="STK",
            target_symbol="NSEFO:NIFTY26DEC24500CE",
        )
        sym_dict = self.assert_container_contract(sym)
        assert sym_dict["symbol_name"] == "NSEFO:NIFTY26DEC24500CE"
        assert sym_dict["qty_unit"] == pytest.approx(75.0)
        assert sym_dict["max_qty"] == pytest.approx(1800.0)
        with pytest.raises(FrozenContainerError):
            sym.exchange_name = "MUTATED"

        specs = project_iifl_instrument_rules(master_raw, market_type="STK")
        assert len(specs) == 2
        assert all(isinstance(s, InstrumentSpec) for s in specs)
        opt_spec = next(
            s for s in specs if s.instrument_id.canonical_symbol == "NSEFO:NIFTY26DEC24500CE"
        )
        assert opt_spec.lot_size == Decimal("75")
        assert opt_spec.max_qty == Decimal("1800")
        assert opt_spec.tick_size == Decimal("0.05")
        assert opt_spec.instrument_id.option_right == "C"
        assert opt_spec.instrument_id.strike == Decimal("24500")
