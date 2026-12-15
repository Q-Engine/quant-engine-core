from __future__ import annotations

from decimal import Decimal

from persistence.models import EngineCheckpoint, Position, StrategyState


def build_safe_hud_projection(
    mode_state: str,
    run_id: str,
    cp: EngineCheckpoint | None,
    strategies: dict[str, StrategyState],
    positions: dict[str, Position],
) -> dict:
    """Proyección de solo lectura: sin secretos, claves privadas ni lógica de mutación."""
    total_realized = sum((s.realized_pnl for s in strategies.values()), Decimal("0"))
    total_unrealized = sum((s.unrealized_pnl for s in strategies.values()), Decimal("0"))
    return {
        "mode_state": mode_state,
        "run_id": run_id,
        "last_event_seq": cp.last_event_seq if cp else 0,
        "last_processed_block": cp.last_processed_block if cp else 0,
        "checkpoint_at": cp.checkpoint_at if cp else None,
        "total_realized_pnl": str(total_realized),
        "total_unrealized_pnl": str(total_unrealized),
        "open_positions_count": len(positions),
        "strategies": [
            {
                "strategy_id": s.strategy_id,
                "status": s.status,
                "realized_pnl": str(s.realized_pnl),
                "unrealized_pnl": str(s.unrealized_pnl),
                "rolling_edge_net": str(s.rolling_edge_net),
            }
            for s in strategies.values()
        ],
    }
