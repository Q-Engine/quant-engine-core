from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from typing import Literal

from persistence.models import Side, to_dec, utc_now_iso


OrderStatus = Literal[
    "QUEUED",
    "PARTIAL_FILL",
    "FILLED",
    "CANCELED",
    "EXPIRED",
    "REJECTED",
]


@dataclass
class ExecutionContext:
    block_number: int
    available_liquidity: Decimal
    latency_ms: int
    slippage_bps: Decimal
    fee_rate: Decimal
    gas_cost_quote: Decimal
    gross_edge_quote: Decimal
    signal_still_valid: bool = True
    observed_at_utc: str = field(default_factory=utc_now_iso)


@dataclass
class PaperOrder:
    order_id: str
    strategy_id: str
    chain: str
    market_or_pair: str
    side: Side
    requested_qty: Decimal
    remaining_qty: Decimal
    reference_price: Decimal
    filled_qty: Decimal = Decimal("0")
    avg_fill_price: Decimal = Decimal("0")
    status: OrderStatus = "QUEUED"
    reject_reason: str | None = None
    created_at_utc: str = field(default_factory=utc_now_iso)
    eligible_at_utc: str = ""
    expires_at_utc: str = ""
    updated_at_utc: str = field(default_factory=utc_now_iso)

    def __post_init__(self) -> None:
        self.requested_qty = to_dec(self.requested_qty)
        self.remaining_qty = to_dec(self.remaining_qty)
        self.reference_price = to_dec(self.reference_price)
        self.filled_qty = to_dec(self.filled_qty)
        self.avg_fill_price = to_dec(self.avg_fill_price)
