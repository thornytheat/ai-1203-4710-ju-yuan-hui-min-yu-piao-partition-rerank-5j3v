"""Order fulfillment quota governance (M8).

The rerank pipeline (M6 ``quota_conservation``) produces a Hamilton largest-
remainder plan that decides how much subsidy budget and how many benefit seats
each price tier is entitled to.  This package connects that plan to the actual
order-confirmation stage:

* every batch draws from one persistent campaign balance (budget + seats);
* concurrent confirmations are serialized by ``BEGIN IMMEDIATE`` SQLite
  transactions plus a per-database process lock, so cumulative write-offs can
  never exceed the campaign totals;
* confirmation retries carrying the same idempotency key return the original
  receipt and never deduct twice;
* refunds append reversal records (the original write-off flow is immutable)
  and release the exact quota back to the source tier envelope first;
* the :class:`TierQuotaAdjudicator` rules the waterfall
  ``own-tier primary entitlement -> cross-tier idle spillover`` and stamps
  every charge with its source tier, so the receipt shows exactly where the
  quota went.
"""

from __future__ import annotations

from decimal import Decimal, ROUND_HALF_UP
from enum import Enum
from typing import Any, Mapping, NamedTuple, Tuple

POLICY_VERSION = "tier-quota-adjudicator-v1"


class OrderFulfillmentError(ValueError):
    """Business/transport error for the order fulfillment subsystem."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        http_status: int = 400,
        details: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.http_status = int(http_status)
        self.details: dict[str, Any] = dict(details or {})

    def serialize(self) -> dict[str, Any]:
        payload: dict[str, Any] = {"error_code": self.code, "message": self.message}
        if self.details:
            payload["details"] = dict(self.details)
        return payload


class ChargeKind(str, Enum):
    """Provenance of a quota charge on an order line."""

    PRIMARY = "PRIMARY_ENTITLEMENT"
    SPILLOVER = "CROSS_TIER_SPILLOVER"


class OrderStatus(str, Enum):
    CONFIRMED = "CONFIRMED"
    PARTIALLY_REFUNDED = "PARTIALLY_REFUNDED"
    REFUNDED = "REFUNDED"


class AdjudicationDecision(str, Enum):
    ACCEPTED = "ACCEPTED"
    REJECTED = "REJECTED"


def parse_money_cents(raw: object, *, field: str = "amount") -> int:
    """Parse a CNY amount (str/Decimal/int/float) to exact integer cents."""
    if isinstance(raw, bool):
        raise OrderFulfillmentError("INVALID_MONEY", f"{field} must be a money amount, got bool")
    try:
        dec = Decimal(str(raw).strip())
    except Exception as exc:  # InvalidOperation
        raise OrderFulfillmentError(
            "INVALID_MONEY", f"Cannot parse {field} as CNY amount: {raw!r}"
        ) from exc
    if not dec.is_finite() or dec < Decimal("0"):
        raise OrderFulfillmentError(
            "INVALID_MONEY", f"{field} must be a finite non-negative amount, got {raw!r}"
        )
    return int(dec.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP) * Decimal("100"))


def format_cents(cents: int) -> str:
    return f"{Decimal(int(cents)) / Decimal(100):.2f}"


def parse_seat_count(raw: object, *, field: str = "quantity") -> int:
    if isinstance(raw, bool):
        raise OrderFulfillmentError("INVALID_QUANTITY", f"{field} must be a positive integer")
    try:
        dec = Decimal(str(raw).strip())
    except Exception as exc:
        raise OrderFulfillmentError(
            "INVALID_QUANTITY", f"Cannot parse {field} as integer seats: {raw!r}"
        ) from exc
    if not dec.is_finite() or dec < Decimal("1") or dec != dec.to_integral_value():
        raise OrderFulfillmentError(
            "INVALID_QUANTITY", f"{field} must be a positive integer, got {raw!r}"
        )
    return int(dec)


class RawLineSpec(NamedTuple):
    """Normalized request line before catalog price resolution."""

    line_no: int
    ticket_id: str
    tier: str | None
    quantity_seats: int
    unit_subsidy_cents: int | None = None
    line_subsidy_cents: int | None = None
    list_price_cents: int | None = None
    benefit_price_cents: int | None = None


class ParsedOrderRequest(NamedTuple):
    idempotency_key: str
    client_order_id: str | None
    batch_id: str
    campaign_id: str
    source_run_id: str
    operator: str
    as_of_utc: str | None
    lines: Tuple[RawLineSpec, ...]
    fingerprint: str


class ResolvedOrderLine(NamedTuple):
    """A request line enriched with authoritative catalog pricing."""

    line_no: int
    ticket_id: str
    beneficiary_tier: str
    quantity_seats: int
    unit_subsidy_cents: int
    subsidy_cents: int
    list_price_cents: int
    benefit_price_cents: int
    curtain_utc_iso: str
    minutes_to_curtain: float | None
    performance_id: str
    floor: str
    seat_label: str
    catalog_remaining: int | None


class ChargeAllocation(NamedTuple):
    """One slice of an order line charged against one tier entitlement fence."""

    source_tier: str
    charge_kind: str
    seq: int
    seats: int
    budget_cents: int

    def as_record(self) -> dict[str, Any]:
        return {
            "source_tier": self.source_tier,
            "charge_kind": self.charge_kind,
            "seq": self.seq,
            "seats": self.seats,
            "budget_cny": format_cents(self.budget_cents),
            "budget_cents": self.budget_cents,
        }


class PlannedLine(NamedTuple):
    line: ResolvedOrderLine
    charges: Tuple[ChargeAllocation, ...]

    @property
    def charged_seats(self) -> int:
        return sum(c.seats for c in self.charges)

    @property
    def charged_budget_cents(self) -> int:
        return sum(c.budget_cents for c in self.charges)


class TierQuotaView(NamedTuple):
    """Runtime view of one tier's entitlement fence and active charges."""

    tier: str
    entitled_budget_cents: int
    entitled_seats: int
    charged_budget_cents: int
    charged_seats: int
    ticket_available_seats: int | None

    @property
    def free_budget_cents(self) -> int:
        return max(0, self.entitled_budget_cents - self.charged_budget_cents)

    @property
    def free_seats(self) -> int:
        return max(0, self.entitled_seats - self.charged_seats)

    @property
    def stranded_no_tickets(self) -> bool:
        """True when the tier has quota but no currently sellable seats."""
        return self.ticket_available_seats is not None and self.ticket_available_seats <= 0

    def lendable_seats_at_unit(self, unit_subsidy_cents: int) -> int:
        seat_bound = self.free_seats
        if unit_subsidy_cents <= 0:
            return seat_bound
        budget_bound = self.free_budget_cents // unit_subsidy_cents
        return min(seat_bound, budget_bound)


class Shortfall(NamedTuple):
    line_no: int
    ticket_id: str
    beneficiary_tier: str
    requested_seats: int
    unit_subsidy_cny: str
    unmet_seats: int
    unmet_budget_cents: int
    reason: str
    tier_free: Mapping[str, dict[str, Any]]

    def as_record(self) -> dict[str, Any]:
        return {
            "line_no": self.line_no,
            "ticket_id": self.ticket_id,
            "beneficiary_tier": self.beneficiary_tier,
            "requested_seats": self.requested_seats,
            "unit_subsidy_cny": self.unit_subsidy_cny,
            "unmet_seats": self.unmet_seats,
            "unmet_budget_cny": format_cents(self.unmet_budget_cents),
            "reason": self.reason,
            "tier_free": dict(self.tier_free),
        }


class AdjudicationReport(NamedTuple):
    accepted: bool
    policy_version: str
    planned_lines: Tuple[PlannedLine, ...]
    tier_views_after: Mapping[str, dict[str, Any]]
    shortfalls: Tuple[Shortfall, ...]
    spillover_used: bool
    donor_tiers: Tuple[str, ...]

    def as_record(self) -> dict[str, Any]:
        return {
            "policy_version": self.policy_version,
            "decision": AdjudicationDecision.ACCEPTED.value if self.accepted else AdjudicationDecision.REJECTED.value,
            "spillover_used": self.spillover_used,
            "donor_tiers": list(self.donor_tiers),
            "charge_flow": [
                {
                    "line_no": pl.line.line_no,
                    "ticket_id": pl.line.ticket_id,
                    "beneficiary_tier": pl.line.beneficiary_tier,
                    "quantity_seats": pl.line.quantity_seats,
                    "unit_subsidy_cny": format_cents(pl.line.unit_subsidy_cents),
                    "subsidy_cny": format_cents(pl.line.subsidy_cents),
                    "charges": [c.as_record() for c in pl.charges],
                }
                for pl in self.planned_lines
            ],
            "tier_views_after": dict(self.tier_views_after),
            "shortfalls": [s.as_record() for s in self.shortfalls],
        }


class ConfirmCommand(NamedTuple):
    idempotency_key: str
    client_order_id: str | None
    batch_id: str
    campaign_id: str
    source_run_id: str
    operator: str
    as_of_utc: str | None
    lines: Tuple[ResolvedOrderLine, ...]
    request_fingerprint: str
    request_payload: Mapping[str, Any]


class RefundCommand(NamedTuple):
    order_ref: str
    refund_key: str | None
    refund_id: str | None
    reason: str
    operator: str
    refund_by_line: Mapping[Any, int] | None
    request_payload: Mapping[str, Any]


class ReversalSlice(NamedTuple):
    charge_id: str
    source_tier: str
    charge_kind: str
    seq: int
    seats: int
    budget_cents: int
