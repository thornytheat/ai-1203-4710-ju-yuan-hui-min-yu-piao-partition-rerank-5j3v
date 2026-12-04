"""Pure tier-quota adjudication policy.

The policy answers the operational question in the task brief:
"which price tier may spend how much of the shared campaign balance, and how
do refunds feed the balance back?"

Waterfall for one order line (``N`` seats, uniform per-seat subsidy ``u``):

1. **Own primary entitlement** -- the beneficiary tier's Hamilton share
   (M6 ``allocate_decimal_budget`` / ``allocate_integer_quota``) is charged
   first, up to the smaller of its free seat envelope and its free budget
   envelope converted at ``u``.
2. **Cross-tier idle spillover** -- any residual need is covered by other
   tiers' *unencumbered* entitlement fences.  A donor may only lend balance
   that no active write-off has charged to its fence; therefore lending can
   never consume capacity backing an already-confirmed order of the donor
   tier itself.  Donors are ordered deterministically:
   (a) tiers that currently have zero sellable tickets but still hold quota
       ("没票却仍有额度" -- their balance would otherwise expire at curtain)
       first;
   (b) largest lendable seat capacity;
   (c) tier key (stable tie-break).
3. **Reject atomically** -- if every fence together cannot cover the line,
   the whole order is rejected with a full per-tier free-balance report; the
   ledger writes nothing.

Refund replenishment is provenance-preserving: a refund slices the original
charge allocations (FIFO across the line's charge sequence) and reverses the
exact same source-tier fences, so released quota returns to the envelope that
funded it -- the original tier is made whole before any further spillover is
considered.  Because spillover grants are bounded by a donor's idle fence at
grant time, refund-driven re-sales in the donor tier always have their
restored capacity available again; early调剂 cannot permanently crowd them
out.
"""

from __future__ import annotations

from typing import Mapping, Sequence

from .types import (
    AdjudicationReport,
    ChargeAllocation,
    ChargeKind,
    PlannedLine,
    ReversalSlice,
    Shortfall,
    TierQuotaView,
    POLICY_VERSION,
    format_cents,
)


class TierQuotaAdjudicator:
    """Stateless planner; all state arrives as :class:`TierQuotaView`."""

    policy_version = POLICY_VERSION

    def plan_order(
        self,
        lines: Sequence["object"],
        views: Mapping[str, TierQuotaView],
        *,
        spillover_enabled: bool = True,
        strand_first: bool = True,
    ) -> AdjudicationReport:
        # Mutable remaining fences for the duration of this order so that
        # multiple lines of one order stack correctly.
        free_budget = {tier: view.free_budget_cents for tier, view in views.items()}
        free_seats = {tier: view.free_seats for tier, view in views.items()}
        available_tickets = {tier: view.ticket_available_seats for tier, view in views.items()}

        planned: list[PlannedLine] = []
        shortfalls: list[Shortfall] = []
        donors_used: set[str] = set()
        spillover_used = False

        for line in lines:
            need_seats = int(line.quantity_seats)
            unit = int(line.unit_subsidy_cents)
            beneficiary = str(line.beneficiary_tier)
            charges: list[ChargeAllocation] = []
            seq = 0
            remaining = need_seats

            def take_from(source: str, kind: ChargeKind) -> int:
                nonlocal remaining, seq
                if source not in free_seats:
                    return 0
                budget_cap = (
                    free_budget[source] // unit if unit > 0 else free_seats[source]
                )
                k = min(remaining, free_seats[source], budget_cap)
                if k <= 0:
                    return 0
                charges.append(
                    ChargeAllocation(
                        source_tier=source,
                        charge_kind=kind.value,
                        seq=seq,
                        seats=k,
                        budget_cents=k * unit,
                    )
                )
                seq += 1
                free_seats[source] -= k
                free_budget[source] -= k * unit
                remaining -= k
                if kind is ChargeKind.SPILLOVER:
                    spillover_used = True
                    donors_used.add(source)
                return k

            if beneficiary not in views:
                shortfalls.append(
                    self._shortfall(
                        line,
                        need_seats,
                        remaining,
                        unit,
                        reason="UNKNOWN_BENEFICIARY_TIER",
                        free_budget=free_budget,
                        free_seats=free_seats,
                        views=views,
                    )
                )
                continue

            # 1) Own primary entitlement first.
            take_from(beneficiary, ChargeKind.PRIMARY)

            # 2) Cross-tier spillover from idle fences.
            if remaining > 0 and spillover_enabled:
                donors = [
                    tier
                    for tier in views
                    if tier != beneficiary
                    and free_seats[tier] > 0
                    and (unit <= 0 or free_budget[tier] >= unit)
                ]

                def donor_sort_key(tier: str) -> tuple[int, int, str]:
                    stranded = 0 if strand_first and available_tickets.get(tier) == 0 else 1
                    capacity = min(
                        free_seats[tier],
                        free_budget[tier] // unit if unit > 0 else free_seats[tier],
                    )
                    return (stranded, -capacity, tier)

                for donor in sorted(donors, key=donor_sort_key):
                    if remaining == 0:
                        break
                    take_from(donor, ChargeKind.SPILLOVER)

            if remaining > 0:
                shortfalls.append(
                    self._shortfall(
                        line,
                        need_seats,
                        remaining,
                        unit,
                        reason="TIER_FENCE_AND_SPILLOVER_EXHAUSTED",
                        free_budget=free_budget,
                        free_seats=free_seats,
                        views=views,
                    )
                )
                # Atomic order: discard the partial plan for this line and
                # mark the whole decision rejected.  Earlier lines are kept
                # in `planned` for the report only; the ledger writes nothing.
                continue

            planned.append(PlannedLine(line=line, charges=tuple(charges)))

        accepted = not shortfalls and len(planned) == len(lines)
        # Charged-after is simply entitlement minus the remaining fence that
        # the planner mutated while allocating this order.
        tier_views_after = {
            tier: {
                "tier": tier,
                "entitled_budget_cny": format_cents(views[tier].entitled_budget_cents),
                "entitled_seats": views[tier].entitled_seats,
                "charged_budget_cny": format_cents(
                    views[tier].entitled_budget_cents - free_budget[tier]
                ),
                "charged_seats": views[tier].entitled_seats - free_seats[tier],
                "free_budget_cny": format_cents(free_budget[tier]),
                "free_seats": free_seats[tier],
                "ticket_available_seats": available_tickets.get(tier),
            }
            for tier in views
        }

        return AdjudicationReport(
            accepted=accepted,
            policy_version=self.policy_version,
            planned_lines=tuple(planned),
            tier_views_after=tier_views_after,
            shortfalls=tuple(shortfalls),
            spillover_used=spillover_used,
            donor_tiers=tuple(sorted(donors_used)),
        )

    @staticmethod
    def _shortfall(
        line: object,
        requested_seats: int,
        unmet_seats: int,
        unit: int,
        *,
        reason: str,
        free_budget: Mapping[str, int],
        free_seats: Mapping[str, int],
        views: Mapping[str, TierQuotaView],
    ) -> Shortfall:
        tier_free = {
            tier: {
                "free_budget_cny": format_cents(free_budget.get(tier, 0)),
                "free_seats": free_seats.get(tier, 0),
                "ticket_available_seats": views[tier].ticket_available_seats
                if tier in views
                else None,
            }
            for tier in sorted(set(free_budget) | set(views))
        }
        return Shortfall(
            line_no=int(line.line_no),
            ticket_id=str(line.ticket_id),
            beneficiary_tier=str(line.beneficiary_tier),
            requested_seats=requested_seats,
            unit_subsidy_cny=format_cents(unit),
            unmet_seats=unmet_seats,
            unmet_budget_cents=unmet_seats * unit,
            reason=reason,
            tier_free=tier_free,
        )

    @staticmethod
    def slice_refund_charges(
        charge_rows: Sequence[Mapping[str, object]],
        refund_seats: int,
        unit_subsidy_cents: int,
    ) -> tuple[ReversalSlice, ...]:
        """Slice ``refund_seats`` across a line's charge allocations FIFO.

        ``charge_rows`` must be ordered by ``seq`` and carry
        ``charge_id/source_tier/charge_kind/seats/active_seats``.
        """
        left = int(refund_seats)
        slices: list[ReversalSlice] = []
        for row in charge_rows:
            if left <= 0:
                break
            active = int(row["active_seats"])
            if active <= 0:
                continue
            take = min(left, active)
            slices.append(
                ReversalSlice(
                    charge_id=str(row["charge_id"]),
                    source_tier=str(row["source_tier"]),
                    charge_kind=str(row["charge_kind"]),
                    seq=int(row["seq"]),
                    seats=take,
                    budget_cents=take * int(unit_subsidy_cents),
                )
            )
            left -= take
        if left > 0:
            raise ValueError(
                f"Refund slicing requested {refund_seats} seats but only "
                f"{refund_seats - left} active charge seats available"
            )
        return tuple(slices)
