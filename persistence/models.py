from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from typing import Literal


Side = Literal["LONG", "SHORT"]
StrategyStatus = Literal["ACTIVE", "PAUSED", "DEGRADED", "KILLED"]


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def to_dec(value: str | int | float | Decimal) -> Decimal:
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value))


@dataclass
class Position:
    position_id: str
    strategy_id: str
    chain: str
    market_or_pair: str
    side: Side
    quantity: Decimal
    avg_entry_price: Decimal
    unrealized_pnl: Decimal = Decimal("0")
    realized_pnl_acc: Decimal = Decimal("0")
    stop_loss_price: Decimal | None = None
    take_profit_price: Decimal | None = None
    opened_at: str = field(default_factory=utc_now_iso)
    updated_at: str = field(default_factory=utc_now_iso)
    state_version: int = 1


@dataclass
class Fill:
    fill_id: str
    order_id: str
    position_id: str
    strategy_id: str
    side: Side
    fill_qty: Decimal
    fill_price: Decimal
    fee_cost: Decimal
    gas_cost: Decimal
    slippage_cost: Decimal
    net_fill_value: Decimal
    executed_at: str = field(default_factory=utc_now_iso)


@dataclass
class StrategyState:
    strategy_id: str
    status: StrategyStatus = "ACTIVE"
    realized_pnl: Decimal = Decimal("0")
    unrealized_pnl: Decimal = Decimal("0")
    peak_equity: Decimal = Decimal("0")
    current_drawdown_pct: Decimal = Decimal("0")
    rolling_edge_net: Decimal = Decimal("0")
    rolling_win_rate: Decimal = Decimal("0")
    rolling_payoff_ratio: Decimal = Decimal("0")
    sample_count: int = 0
    last_mark_at: str = field(default_factory=utc_now_iso)
    state_version: int = 1


@dataclass
class EngineCheckpoint:
    engine_id: str
    mode: str
    run_id: str
    last_processed_block: int
    last_event_seq: int
    checkpoint_at: str
    checksum: str
