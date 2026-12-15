from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from execution.cost_model import CostBreakdown, evaluate_execution_costs
from execution.models import ExecutionContext, PaperOrder
from persistence.models import Fill, Position, Side, StrategyState, to_dec, utc_now_iso
from persistence.store_sqlite import SQLiteStateStore


def _parse_iso(ts: str) -> datetime:
    return datetime.fromisoformat(ts)


def _to_iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat()


@dataclass
class StepExecutionResult:
    order: PaperOrder
    fill: Fill | None
    costs: CostBreakdown | None
    action: str  # "QUEUED_WAIT" | "PARTIAL_FILL" | "FILLED" | "CANCELED" | "EXPIRED" | "REJECTED_NEGATIVE_EDGE"


class PaperExecutor:
    def __init__(
        self,
        store: SQLiteStateStore,
        *,
        liquidity_cap_ratio: Decimal = Decimal("0.15"),
        default_ttl_seconds: int = 30,
    ) -> None:
        self.store = store
        self.liquidity_cap_ratio = to_dec(liquidity_cap_ratio)
        self.default_ttl_seconds = default_ttl_seconds

    def create_order(
        self,
        *,
        strategy_id: str,
        chain: str,
        market_or_pair: str,
        side: Side,
        qty: Decimal,
        reference_price: Decimal,
        ctx: ExecutionContext,
        ttl_seconds: int | None = None,
    ) -> PaperOrder:
        now = _parse_iso(ctx.observed_at_utc)
        eligible = now + timedelta(milliseconds=max(0, ctx.latency_ms))
        expires = now + timedelta(seconds=max(1, ttl_seconds or self.default_ttl_seconds))
        qty_dec = to_dec(qty)
        return PaperOrder(
            order_id=str(uuid.uuid4()),
            strategy_id=strategy_id,
            chain=chain,
            market_or_pair=market_or_pair,
            side=side,
            requested_qty=qty_dec,
            remaining_qty=qty_dec,
            reference_price=to_dec(reference_price),
            status="QUEUED",
            created_at_utc=_to_iso(now),
            eligible_at_utc=_to_iso(eligible),
            expires_at_utc=_to_iso(expires),
            updated_at_utc=_to_iso(now),
        )

    def process_order_step(
        self,
        *,
        order: PaperOrder,
        ctx: ExecutionContext,
        position: Position | None,
        strategy: StrategyState,
        run_id: str,
        event_seq: int,
        engine_id: str = "quantum-engine-falcon",
        mode: str = "PAPER",
    ) -> StepExecutionResult:
        now = _parse_iso(ctx.observed_at_utc)
        now_iso = _to_iso(now)

        if order.status in ("FILLED", "CANCELED", "EXPIRED", "REJECTED"):
            return StepExecutionResult(order=order, fill=None, costs=None, action=order.status)

        if now > _parse_iso(order.expires_at_utc):
            order.status = "EXPIRED"
            order.reject_reason = "TTL_EXPIRED"
            order.updated_at_utc = now_iso
            return StepExecutionResult(order=order, fill=None, costs=None, action="EXPIRED")

        if not ctx.signal_still_valid:
            order.status = "CANCELED"
            order.reject_reason = "SIGNAL_INVALIDATED"
            order.updated_at_utc = now_iso
            return StepExecutionResult(order=order, fill=None, costs=None, action="CANCELED")

        if now < _parse_iso(order.eligible_at_utc):
            order.updated_at_utc = now_iso
            return StepExecutionResult(order=order, fill=None, costs=None, action="QUEUED_WAIT")

        max_pool_qty = ctx.available_liquidity * self.liquidity_cap_ratio
        exec_qty = min(order.remaining_qty, max_pool_qty)
        if exec_qty <= Decimal("0"):
            order.updated_at_utc = now_iso
            return StepExecutionResult(order=order, fill=None, costs=None, action="QUEUED_WAIT")

        costs = evaluate_execution_costs(
            side=order.side,
            fill_qty=exec_qty,
            reference_price=order.reference_price,
            slippage_bps=ctx.slippage_bps,
            fee_rate=ctx.fee_rate,
            gas_cost_quote=ctx.gas_cost_quote,
            gross_edge_quote=ctx.gross_edge_quote,
        )

        # Regla inversa de ventaja neta: si los costos anulan el edge, no se ejecuta.
        if costs.net_edge <= Decimal("0"):
            order.status = "REJECTED"
            order.reject_reason = "NEGATIVE_NET_EDGE"
            order.updated_at_utc = now_iso
            return StepExecutionResult(order=order, fill=None, costs=costs, action="REJECTED_NEGATIVE_EDGE")

        prev_filled = order.filled_qty
        new_filled = prev_filled + exec_qty
        if new_filled > Decimal("0"):
            order.avg_fill_price = (
                (order.avg_fill_price * prev_filled) + (costs.exec_price * exec_qty)
            ) / new_filled
        order.filled_qty = new_filled
        order.remaining_qty = max(Decimal("0"), order.requested_qty - new_filled)
        order.updated_at_utc = now_iso

        is_complete = order.remaining_qty == Decimal("0")
        order.status = "FILLED" if is_complete else "PARTIAL_FILL"

        pos_id = position.position_id if position else f"pos-{order.strategy_id}-{order.market_or_pair}"
        if position is None:
            position = Position(
                position_id=pos_id,
                strategy_id=order.strategy_id,
                chain=order.chain,
                market_or_pair=order.market_or_pair,
                side=order.side,
                quantity=exec_qty,
                avg_entry_price=costs.exec_price,
                state_version=1,
            )
        else:
            total_qty = position.quantity + exec_qty
            position.avg_entry_price = (
                (position.avg_entry_price * position.quantity) + (costs.exec_price * exec_qty)
            ) / total_qty
            position.quantity = total_qty
            position.state_version += 1

        fill = Fill(
            fill_id=f"fill-{order.order_id}-{event_seq}",
            order_id=order.order_id,
            position_id=position.position_id,
            strategy_id=order.strategy_id,
            side=order.side,
            fill_qty=exec_qty,
            fill_price=costs.exec_price,
            fee_cost=costs.fee_cost,
            gas_cost=costs.gas_cost,
            slippage_cost=costs.slippage_cost,
            net_fill_value=(exec_qty * costs.exec_price) - costs.total_cost,
            executed_at=now_iso,
        )

        strategy.rolling_edge_net = costs.net_edge
        strategy.sample_count += 1
        strategy.state_version += 1

        self.store.commit_cycle_atomic(
            engine_id=engine_id,
            mode=mode,
            run_id=run_id,
            block_number=ctx.block_number,
            event_seq=event_seq,
            fill=fill,
            position=position,
            close_position_id=None,
            strategy=strategy,
        )

        return StepExecutionResult(
            order=order,
            fill=fill,
            costs=costs,
            action="FILLED" if is_complete else "PARTIAL_FILL",
        )
