"""Frozen-safe IIFL Blaze XTS Balance (`/interactive/user/balance`) & Account (`/user/profile`)."""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.accounts.account import AccountData
from bt_api_base.containers.balances.balance import BalanceData

from bt_api_iifl.containers._helpers import (
    decode_iifl_json,
    extract_xts_balance_metrics,
    snapshot_payload,
    unwrap_xts_result,
)

__all__ = [
    "IiflAccountData",
    "IiflBalanceData",
]


class IiflBalanceData(BalanceData):
    """Frozen-safe IIFL Blaze XTS INR RMS balance & margin container."""

    def __init__(
        self,
        balance_info: Any,
        symbol_name: str = "INR",
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        account_id: str | None = None,
    ) -> None:
        isolated = snapshot_payload(balance_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "IIFL"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._explicit_account_id = account_id
        self.balance_data: Any = isolated if has_been_json_encoded else None
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.balance_data = decode_iifl_json(
                self.balance_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        metrics = extract_xts_balance_metrics(self.balance_data)
        res = unwrap_xts_result(self.balance_data)
        row = res if isinstance(res, Mapping) else {}
        self.account_id = self._explicit_account_id or str(
            row.get("ClientId")
            or row.get("ClientID")
            or row.get("account_id")
            or row.get("client_code")
            or ""
        )
        self.account_type = str(row.get("currency") or self.symbol_name or "INR")
        self.margin = float(metrics["total_margin"])
        self.available_margin = float(metrics["available_margin"])
        self.used_margin = float(metrics["used_margin"])
        self.unrealized_profit = float(metrics["unrealized_pnl"])
        self.max_withdraw_amount = float(metrics["cash_available"])
        self.has_been_init_data = True
        return self


class IiflAccountData(AccountData):
    """Frozen-safe IIFL Blaze XTS Account container (`/interactive/user/{profile,balance}`)."""

    def __init__(
        self,
        account_info: Any,
        symbol_name: str = "INR",
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        account_id: str | None = None,
    ) -> None:
        isolated = snapshot_payload(account_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "IIFL"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._explicit_account_id = account_id
        self.account_data: Any = isolated if has_been_json_encoded else None
        self.total_margin: float = 0.0
        self.total_available_margin: float = 0.0
        self.total_used_margin: float = 0.0
        self.total_unrealized_profit: float = 0.0
        self.total_wallet_balance: float = 0.0
        self.client_id: str | None = None
        self.client_name: str | None = None
        self.is_investor_client: bool | None = None
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.account_data = decode_iifl_json(
                self.account_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        res = unwrap_xts_result(self.account_data)
        row: Mapping[str, Any] = res if isinstance(res, Mapping) else {}
        metrics = extract_xts_balance_metrics(self.account_data)

        self.client_id = (
            str(
                row.get("ClientId")
                or row.get("ClientID")
                or row.get("userID")
                or row.get("client_code")
                or ""
            ).strip()
            or None
        )
        self.client_name = str(row.get("ClientName") or "").strip() or None
        if isinstance(row.get("IsInvestorClient"), bool):
            self.is_investor_client = bool(row["IsInvestorClient"])
        elif isinstance(row.get("isInvestorClient"), bool):
            self.is_investor_client = bool(row["isInvestorClient"])

        self.account_id = (
            self._explicit_account_id or self.client_id or str(row.get("account_id") or "")
        )
        self.account_type = str(row.get("currency") or self.symbol_name or "INR")
        self.total_margin = float(metrics["total_margin"])
        self.total_available_margin = float(metrics["available_margin"])
        self.total_used_margin = float(metrics["used_margin"])
        self.total_unrealized_profit = float(metrics["unrealized_pnl"])
        self.total_wallet_balance = float(metrics["total_margin"] + metrics["unrealized_pnl"])
        self.all_data = {
            "exchange_name": self.exchange_name,
            "symbol_name": self.symbol_name,
            "asset_type": self.asset_type,
            "local_update_time": self.local_update_time,
            "account_id": self.account_id,
            "client_id": self.client_id,
            "client_name": self.client_name,
            "is_investor_client": self.is_investor_client,
            "account_type": self.account_type,
            "total_margin": self.total_margin,
            "total_available_margin": self.total_available_margin,
            "total_used_margin": self.total_used_margin,
            "total_unrealized_profit": self.total_unrealized_profit,
            "total_wallet_balance": self.total_wallet_balance,
        }
        self.has_been_init_data = True
        return self

    def get_all_data(self) -> dict[str, Any]:
        if not self.has_been_init_data:
            self.init_data()
        return dict(self.all_data or {})

    def get_exchange_name(self) -> str:
        return str(self.exchange_name or "IIFL")

    def get_symbol_name(self) -> str | None:
        return self.symbol_name

    def get_asset_type(self) -> str:
        return str(self.asset_type or "STK")

    def get_server_time(self) -> float | None:
        return self.server_time

    def get_local_update_time(self) -> float:
        return float(self.local_update_time or 0.0)

    def get_account_id(self) -> str | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.account_id

    def get_account_type(self) -> str | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.account_type

    def get_margin(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.total_margin

    def get_total_margin(self) -> float | None:
        return self.get_margin()

    def get_used_margin(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.total_used_margin

    def get_total_used_margin(self) -> float | None:
        return self.get_used_margin()

    def get_available_margin(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.total_available_margin

    def get_total_available_margin(self) -> float | None:
        return self.get_available_margin()

    def get_unrealized_profit(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.total_unrealized_profit

    def get_total_unrealized_profit(self) -> float | None:
        return self.get_unrealized_profit()

    def get_total_wallet_balance(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.total_wallet_balance

    def get_client_id(self) -> str | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.client_id
