from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

from persistence.models import EngineCheckpoint, Position, StrategyState, utc_now_iso
from persistence.store_sqlite import SQLiteStateStore


@dataclass
class RecoveryResult:
    ok: bool
    mode_state: str  # "RUNNING_READY" | "SAFE_MODE_HALTED"
    reason: str
    run_id: str
    checkpoint: EngineCheckpoint | None
    positions: dict[str, Position]
    strategies: dict[str, StrategyState]


def append_structured_log(log_path: str | Path, event: dict) -> None:
    path = Path(log_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    record = {"ts_utc": utc_now_iso(), **event}
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(record, default=str) + "\n")


def recover_engine_state(
    store: SQLiteStateStore,
    log_path: str | Path,
    default_strategies: list[str],
) -> RecoveryResult:
    run_id = str(uuid.uuid4())
    healthy, reason = store.verify_integrity()
    if not healthy:
        append_structured_log(
            log_path,
            {"level": "CRITICAL", "event_type": "SAFE_MODE_ENTERED", "run_id": run_id, "reason": reason},
        )
        return RecoveryResult(
            ok=False,
            mode_state="SAFE_MODE_HALTED",
            reason=reason,
            run_id=run_id,
            checkpoint=None,
            positions={},
            strategies={},
        )

    store.init_schema()
    cp = store.load_checkpoint()
    positions = store.load_positions()
    strategies = store.load_strategies()

    for sid in default_strategies:
        if sid not in strategies:
            strategies[sid] = StrategyState(strategy_id=sid)

    append_structured_log(
        log_path,
        {
            "level": "INFO",
            "event_type": "BOOT_RECOVERY",
            "run_id": run_id,
            "reason": reason,
            "last_event_seq": cp.last_event_seq if cp else 0,
            "last_processed_block": cp.last_processed_block if cp else 0,
            "open_positions": len(positions),
        },
    )
    return RecoveryResult(
        ok=True,
        mode_state="RUNNING_READY",
        reason=reason,
        run_id=run_id,
        checkpoint=cp,
        positions=positions,
        strategies=strategies,
    )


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
