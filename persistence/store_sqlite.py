from __future__ import annotations

import hashlib
import json
import sqlite3
from decimal import Decimal
from pathlib import Path

from persistence.models import (
    EngineCheckpoint,
    Fill,
    Position,
    StrategyState,
    to_dec,
    utc_now_iso,
)


SCHEMA_SQL = """
PRAGMA journal_mode = WAL;
PRAGMA synchronous = FULL;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS positions (
    position_id TEXT PRIMARY KEY,
    strategy_id TEXT NOT NULL,
    chain TEXT NOT NULL,
    market_or_pair TEXT NOT NULL,
    side TEXT NOT NULL,
    quantity TEXT NOT NULL,
    avg_entry_price TEXT NOT NULL,
    unrealized_pnl TEXT NOT NULL,
    realized_pnl_acc TEXT NOT NULL,
    stop_loss_price TEXT,
    take_profit_price TEXT,
    opened_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    state_version INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS fills (
    fill_id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    position_id TEXT NOT NULL,
    strategy_id TEXT NOT NULL,
    side TEXT NOT NULL,
    fill_qty TEXT NOT NULL,
    fill_price TEXT NOT NULL,
    fee_cost TEXT NOT NULL,
    gas_cost TEXT NOT NULL,
    slippage_cost TEXT NOT NULL,
    net_fill_value TEXT NOT NULL,
    executed_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS strategy_state (
    strategy_id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    realized_pnl TEXT NOT NULL,
    unrealized_pnl TEXT NOT NULL,
    peak_equity TEXT NOT NULL,
    current_drawdown_pct TEXT NOT NULL,
    rolling_edge_net TEXT NOT NULL,
    rolling_win_rate TEXT NOT NULL,
    rolling_payoff_ratio TEXT NOT NULL,
    sample_count INTEGER NOT NULL,
    last_mark_at TEXT NOT NULL,
    state_version INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS engine_checkpoint (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    engine_id TEXT NOT NULL,
    mode TEXT NOT NULL,
    run_id TEXT NOT NULL,
    last_processed_block INTEGER NOT NULL,
    last_event_seq INTEGER NOT NULL,
    checkpoint_at TEXT NOT NULL,
    checksum TEXT NOT NULL
);
"""


def compute_checkpoint_checksum(
    engine_id: str,
    mode: str,
    last_processed_block: int,
    last_event_seq: int,
) -> str:
    payload = json.dumps(
        {
            "engine_id": engine_id,
            "mode": mode,
            "last_processed_block": last_processed_block,
            "last_event_seq": last_event_seq,
        },
        sort_keys=True,
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


class SQLiteStateStore:
    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)

    def connect(self) -> sqlite3.Connection:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(self.db_path), timeout=30.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        return conn

    def init_schema(self) -> None:
        with self.connect() as conn:
            conn.executescript(SCHEMA_SQL)

    def verify_integrity(self) -> tuple[bool, str]:
        if not self.db_path.exists():
            return True, "NEW_STORE"
        try:
            with self.connect() as conn:
                row = conn.execute("PRAGMA quick_check;").fetchone()
                if not row or row[0] != "ok":
                    return False, f"SQLITE_CORRUPT: {row[0] if row else 'none'}"

                cp_row = conn.execute(
                    "SELECT * FROM engine_checkpoint WHERE id = 1;"
                ).fetchone()
                if cp_row:
                    expected = compute_checkpoint_checksum(
                        cp_row["engine_id"],
                        cp_row["mode"],
                        int(cp_row["last_processed_block"]),
                        int(cp_row["last_event_seq"]),
                    )
                    if expected != cp_row["checksum"]:
                        return False, "CHECKPOINT_CHECKSUM_MISMATCH"
            return True, "OK"
        except sqlite3.Error as exc:
            return False, f"DB_ERROR: {exc}"

    def load_checkpoint(self) -> EngineCheckpoint | None:
        with self.connect() as conn:
            row = conn.execute(
                "SELECT * FROM engine_checkpoint WHERE id = 1;"
            ).fetchone()
            if not row:
                return None
            return EngineCheckpoint(
                engine_id=row["engine_id"],
                mode=row["mode"],
                run_id=row["run_id"],
                last_processed_block=int(row["last_processed_block"]),
                last_event_seq=int(row["last_event_seq"]),
                checkpoint_at=row["checkpoint_at"],
                checksum=row["checksum"],
            )

    def load_positions(self) -> dict[str, Position]:
        result: dict[str, Position] = {}
        with self.connect() as conn:
            rows = conn.execute("SELECT * FROM positions;").fetchall()
            for r in rows:
                pos = Position(
                    position_id=r["position_id"],
                    strategy_id=r["strategy_id"],
                    chain=r["chain"],
                    market_or_pair=r["market_or_pair"],
                    side=r["side"],
                    quantity=to_dec(r["quantity"]),
                    avg_entry_price=to_dec(r["avg_entry_price"]),
                    unrealized_pnl=to_dec(r["unrealized_pnl"]),
                    realized_pnl_acc=to_dec(r["realized_pnl_acc"]),
                    stop_loss_price=to_dec(r["stop_loss_price"])
                    if r["stop_loss_price"] is not None
                    else None,
                    take_profit_price=to_dec(r["take_profit_price"])
                    if r["take_profit_price"] is not None
                    else None,
                    opened_at=r["opened_at"],
                    updated_at=r["updated_at"],
                    state_version=int(r["state_version"]),
                )
                result[pos.position_id] = pos
        return result

    def load_strategies(self) -> dict[str, StrategyState]:
        result: dict[str, StrategyState] = {}
        with self.connect() as conn:
            rows = conn.execute("SELECT * FROM strategy_state;").fetchall()
            for r in rows:
                st = StrategyState(
                    strategy_id=r["strategy_id"],
                    status=r["status"],
                    realized_pnl=to_dec(r["realized_pnl"]),
                    unrealized_pnl=to_dec(r["unrealized_pnl"]),
                    peak_equity=to_dec(r["peak_equity"]),
                    current_drawdown_pct=to_dec(r["current_drawdown_pct"]),
                    rolling_edge_net=to_dec(r["rolling_edge_net"]),
                    rolling_win_rate=to_dec(r["rolling_win_rate"]),
                    rolling_payoff_ratio=to_dec(r["rolling_payoff_ratio"]),
                    sample_count=int(r["sample_count"]),
                    last_mark_at=r["last_mark_at"],
                    state_version=int(r["state_version"]),
                )
                result[st.strategy_id] = st
        return result

    def commit_cycle_atomic(
        self,
        *,
        engine_id: str,
        mode: str,
        run_id: str,
        block_number: int,
        event_seq: int,
        fill: Fill | None,
        position: Position | None,
        close_position_id: str | None,
        strategy: StrategyState,
    ) -> bool:
        """
        Retorna True si se aplicó el ciclo, o False si fill_id ya existía (idempotencia).
        """
        now_iso = utc_now_iso()
        checksum = compute_checkpoint_checksum(engine_id, mode, block_number, event_seq)

        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                if fill is not None:
                    cur = conn.execute(
                        """
                        INSERT OR IGNORE INTO fills (
                            fill_id, order_id, position_id, strategy_id, side,
                            fill_qty, fill_price, fee_cost, gas_cost, slippage_cost,
                            net_fill_value, executed_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                        """,
                        (
                            fill.fill_id,
                            fill.order_id,
                            fill.position_id,
                            fill.strategy_id,
                            fill.side,
                            str(fill.fill_qty),
                            str(fill.fill_price),
                            str(fill.fee_cost),
                            str(fill.gas_cost),
                            str(fill.slippage_cost),
                            str(fill.net_fill_value),
                            fill.executed_at,
                        ),
                    )
                    if cur.rowcount == 0:
                        conn.execute("ROLLBACK;")
                        return False

                if close_position_id is not None:
                    conn.execute(
                        "DELETE FROM positions WHERE position_id = ?;",
                        (close_position_id,),
                    )
                elif position is not None:
                    position.updated_at = now_iso
                    conn.execute(
                        """
                        INSERT INTO positions (
                            position_id, strategy_id, chain, market_or_pair, side,
                            quantity, avg_entry_price, unrealized_pnl, realized_pnl_acc,
                            stop_loss_price, take_profit_price, opened_at, updated_at,
                            state_version
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(position_id) DO UPDATE SET
                            quantity = excluded.quantity,
                            avg_entry_price = excluded.avg_entry_price,
                            unrealized_pnl = excluded.unrealized_pnl,
                            realized_pnl_acc = excluded.realized_pnl_acc,
                            stop_loss_price = excluded.stop_loss_price,
                            take_profit_price = excluded.take_profit_price,
                            updated_at = excluded.updated_at,
                            state_version = excluded.state_version;
                        """,
                        (
                            position.position_id,
                            position.strategy_id,
                            position.chain,
                            position.market_or_pair,
                            position.side,
                            str(position.quantity),
                            str(position.avg_entry_price),
                            str(position.unrealized_pnl),
                            str(position.realized_pnl_acc),
                            str(position.stop_loss_price)
                            if position.stop_loss_price is not None
                            else None,
                            str(position.take_profit_price)
                            if position.take_profit_price is not None
                            else None,
                            position.opened_at,
                            position.updated_at,
                            position.state_version,
                        ),
                    )

                strategy.last_mark_at = now_iso
                conn.execute(
                    """
                    INSERT INTO strategy_state (
                        strategy_id, status, realized_pnl, unrealized_pnl,
                        peak_equity, current_drawdown_pct, rolling_edge_net,
                        rolling_win_rate, rolling_payoff_ratio, sample_count,
                        last_mark_at, state_version
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(strategy_id) DO UPDATE SET
                        status = excluded.status,
                        realized_pnl = excluded.realized_pnl,
                        unrealized_pnl = excluded.unrealized_pnl,
                        peak_equity = excluded.peak_equity,
                        current_drawdown_pct = excluded.current_drawdown_pct,
                        rolling_edge_net = excluded.rolling_edge_net,
                        rolling_win_rate = excluded.rolling_win_rate,
                        rolling_payoff_ratio = excluded.rolling_payoff_ratio,
                        sample_count = excluded.sample_count,
                        last_mark_at = excluded.last_mark_at,
                        state_version = excluded.state_version;
                    """,
                    (
                        strategy.strategy_id,
                        strategy.status,
                        str(strategy.realized_pnl),
                        str(strategy.unrealized_pnl),
                        str(strategy.peak_equity),
                        str(strategy.current_drawdown_pct),
                        str(strategy.rolling_edge_net),
                        str(strategy.rolling_win_rate),
                        str(strategy.rolling_payoff_ratio),
                        strategy.sample_count,
                        strategy.last_mark_at,
                        strategy.state_version,
                    ),
                )

                conn.execute(
                    """
                    INSERT INTO engine_checkpoint (
                        id, engine_id, mode, run_id, last_processed_block,
                        last_event_seq, checkpoint_at, checksum
                    ) VALUES (1, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(id) DO UPDATE SET
                        engine_id = excluded.engine_id,
                        mode = excluded.mode,
                        run_id = excluded.run_id,
                        last_processed_block = excluded.last_processed_block,
                        last_event_seq = excluded.last_event_seq,
                        checkpoint_at = excluded.checkpoint_at,
                        checksum = excluded.checksum;
                    """,
                    (
                        engine_id,
                        mode,
                        run_id,
                        block_number,
                        event_seq,
                        now_iso,
                        checksum,
                    ),
                )

                conn.execute("COMMIT;")
                return True
            except Exception:
                conn.execute("ROLLBACK;")
                raise
