from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

from persistence.models import Side


BPS_DIVISOR = Decimal("10000")


@dataclass(frozen=True)
class CostBreakdown:
    exec_price: Decimal
    slippage_cost: Decimal
    fee_cost: Decimal
    gas_cost: Decimal
    total_cost: Decimal
    net_edge: Decimal


def evaluate_execution_costs(
    *,
    side: Side,
    fill_qty: Decimal,
    reference_price: Decimal,
    slippage_bps: Decimal,
    fee_rate: Decimal,
    gas_cost_quote: Decimal,
    gross_edge_quote: Decimal,
) -> CostBreakdown:
    slip_ratio = slippage_bps / BPS_DIVISOR
    if side == "LONG":
        exec_price = reference_price * (Decimal("1") + slip_ratio)
    else:
        exec_price = reference_price * (Decimal("1") - slip_ratio)

    if exec_price <= Decimal("0"):
        exec_price = Decimal("0")

    slippage_cost = fill_qty * abs(exec_price - reference_price)
    fee_cost = fill_qty * exec_price * fee_rate
    total_cost = slippage_cost + fee_cost + gas_cost_quote
    net_edge = gross_edge_quote - total_cost

    return CostBreakdown(
        exec_price=exec_price,
        slippage_cost=slippage_cost,
        fee_cost=fee_cost,
        gas_cost=gas_cost_quote,
        total_cost=total_cost,
        net_edge=net_edge,
    )
