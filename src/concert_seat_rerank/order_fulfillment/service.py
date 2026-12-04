"""Application service wiring order requests to the quota ledger.

Responsibilities:

* normalize the many natural request shapes used by CLI/HTTP/SDK callers
  (``idempotency_key``/``request_id``/``client_token``, ``ticket_ids``, ...);
* resolve ticket ids against the ingested near-curtain pool so the subsidy per
  seat is the authoritative ``list_price - benefit_price`` gap;
* provision the shared campaign envelope from the same Hamilton allocator the
  rerank stage uses (M6), so both stages rule on identical tier entitlements;
* apply the curtain sales gate against the pool reference clock (the same
  business-as-of clock the rerank pipeline uses, never wall-clock);
* delegate atomic confirm/refund to :class:`OrderQuotaLedger`.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from typing import Any, Callable, Sequence

from concert_seat_rerank.quota_conservation import (
    allocate_decimal_budget,
    allocate_integer_quota,
)
from concert_seat_rerank.showtime_pool_ingest import parse_utc_timestamp

from .order_ledger import OrderQuotaLedger
from .types import (
    ConfirmCommand,
    OrderFulfillmentError,
    ParsedOrderRequest,
    RawLineSpec,
    RefundCommand,
    ResolvedOrderLine,
    format_cents,
    parse_money_cents,
    parse_seat_count,
)


class OrderCatalogTicket:
    __slots__ = (
        "ticket_id",
        "tier",
        "floor",
        "seat_label",
        "performance_id",
        "curtain_utc_iso",
        "minutes_to_curtain",
        "list_price_cents",
        "benefit_price_cents",
        "unit_subsidy_cents",
        "remaining_in_section",
    )

    def __init__(self, **kwargs: Any) -> None:
        for slot in self.__slots__:
            setattr(self, slot, kwargs[slot])


class OrderCatalog:
    def __init__(
        self,
        *,
        reference_utc_iso: str,
        tickets: Mapping[str, OrderCatalogTicket],
        tier_seats: Mapping[str, int],
    ) -> None:
        self.reference_utc_iso = reference_utc_iso
        self.tickets = dict(tickets)
        self.tier_seats = dict(tier_seats)


CampaignProvider = Callable[[], Mapping[str, Any]]
CatalogProvider = Callable[[], OrderCatalog]
PolicyConfig = Mapping[str, Any]


_KEY_ALIASES = (
    "idempotency_key",
    "idempotencyKey",
    "idempotency-key",
    "request_id",
    "requestId",
    "confirmation_key",
    "confirmationKey",
    "client_request_id",
    "clientRequestId",
    "client_token",
    "clientToken",
    "dedup_key",
    "dedupKey",
    "confirm_key",
    "confirmKey",
)
_ORDER_ID_ALIASES = ("order_id", "orderId", "order_no", "orderNo", "order_number", "orderNumber")
_BATCH_ALIASES = ("batch_id", "batchId", "batch", "batch_no")
_OPERATOR_ALIASES = ("operator", "operator_id", "operatorId", "clerk", "agent")
_RUN_ALIASES = ("source_run_id", "sourceRunId", "run_id", "runId", "rerank_run_id")
_AS_OF_ALIASES = ("as_of_utc", "asOfUtc", "as_of", "reference_iso", "referenceIso", "now_iso", "now")


def _first_present(body: Mapping[str, Any], keys: Sequence[str]) -> Any:
    for key in keys:
        if key in body and body[key] is not None:
            return body[key]
    return None


def _canonical_fingerprint(payload: Mapping[str, Any]) -> str:
    canonical = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _unwrap_request_body(body: Mapping[str, Any], item_keys: Sequence[str]) -> Mapping[str, Any]:
    """Accept envelopes like ``{"order": {...}}`` / ``{"confirmation": {...}}``."""
    if any(key in body for key in item_keys):
        return body
    for wrap in ("order", "confirmation", "request", "payload", "order_request"):
        inner = body.get(wrap)
        if isinstance(inner, Mapping):
            return inner
    return body


def parse_order_request(body: Mapping[str, Any]) -> ParsedOrderRequest:
    if not isinstance(body, Mapping):
        raise OrderFulfillmentError("INVALID_ORDER_REQUEST", "Order request body must be a JSON object")
    body = _unwrap_request_body(
        body, ("items", "lines", "order_items", "tickets", "ticket_ids", "ticket_id")
    )

    raw_key = _first_present(body, _KEY_ALIASES)
    client_order_id = _first_present(body, _ORDER_ID_ALIASES)
    # Retry safety falls back to the client order id: a confirmation retry
    # that only carries the stable order number is still deduplicated.
    idempotency_key = str(raw_key).strip() if raw_key is not None else (
        str(client_order_id).strip() if client_order_id is not None else ""
    )
    if not idempotency_key:
        # No client-supplied dedupe token: mint one. Such a request cannot be
        # replayed by the caller, but the ledger still enforces uniqueness.
        import uuid

        idempotency_key = f"AUTO-{uuid.uuid4().hex[:16].upper()}"

    campaign_id = str(body.get("campaign_id") or body.get("campaignId") or "")
    batch_id = str(_first_present(body, _BATCH_ALIASES) or "")
    operator = str(_first_present(body, _OPERATOR_ALIASES) or "api_operator")
    source_run_id = str(_first_present(body, _RUN_ALIASES) or "")
    as_of = _first_present(body, _AS_OF_ALIASES)
    as_of_utc = str(as_of) if as_of is not None else None

    raw_lines = _extract_raw_lines(body)
    if not raw_lines:
        raise OrderFulfillmentError(
            "INVALID_ORDER_REQUEST",
            "Order must contain at least one item: provide 'items'/'lines' or 'ticket_ids'",
            http_status=400,
        )

    specs: list[RawLineSpec] = []
    fingerprint_lines: list[dict[str, Any]] = []
    for idx, raw_line in enumerate(raw_lines, start=1):
        spec = _parse_raw_line(raw_line, line_no=idx)
        specs.append(spec)
        fingerprint_lines.append(
            {
                "line_no": spec.line_no,
                "ticket_id": spec.ticket_id,
                "tier": spec.tier,
                "quantity_seats": spec.quantity_seats,
                "unit_subsidy_cents": spec.unit_subsidy_cents,
                "line_subsidy_cents": spec.line_subsidy_cents,
                "list_price_cents": spec.list_price_cents,
                "benefit_price_cents": spec.benefit_price_cents,
            }
        )
    # The idempotency fingerprint covers only the content that moves quota:
    # the client order id and the normalized line specifications (ticket,
    # tier, quantity, explicit pricing).  Attribution fields such as
    # batch/operator may be omitted or refreshed on a transport retry without
    # turning the replay into a conflicting request.
    fingerprint = _canonical_fingerprint(
        {
            "order_id": str(client_order_id) if client_order_id is not None else None,
            "lines": fingerprint_lines,
        }
    )
    return ParsedOrderRequest(
        idempotency_key=idempotency_key,
        client_order_id=str(client_order_id) if client_order_id is not None else None,
        batch_id=batch_id,
        campaign_id=campaign_id,
        source_run_id=source_run_id,
        operator=operator,
        as_of_utc=as_of_utc,
        lines=tuple(specs),
        fingerprint=fingerprint,
    )


def _extract_raw_lines(body: Mapping[str, Any]) -> list[Any]:
    for key in ("items", "lines", "order_items", "tickets"):
        value = body.get(key)
        if isinstance(value, list):
            return list(value)
    ticket_ids = body.get("ticket_ids") or body.get("ticketIds")
    if isinstance(ticket_ids, list):
        return list(ticket_ids)
    if isinstance(body.get("ticket_id"), str):
        return [
            {
                "ticket_id": body["ticket_id"],
                "quantity": body.get("quantity", body.get("seats", 1)),
                "tier": body.get("tier"),
                "unit_subsidy": body.get("unit_subsidy", body.get("subsidy_amount")),
            }
        ]
    return []


def _parse_raw_line(raw_line: Any, *, line_no: int) -> RawLineSpec:
    if isinstance(raw_line, str):
        return RawLineSpec(line_no=line_no, ticket_id=raw_line.strip(), quantity_seats=1)
    if not isinstance(raw_line, Mapping):
        raise OrderFulfillmentError(
            "INVALID_ORDER_ITEM", f"Line {line_no} must be a ticket id string or an object"
        )
    ticket_id = raw_line.get("ticket_id") or raw_line.get("ticketId") or raw_line.get("id")
    if not ticket_id or not str(ticket_id).strip():
        raise OrderFulfillmentError(
            "MISSING_TICKET_ID", f"Line {line_no} is missing ticket_id"
        )
    quantity_raw = (
        raw_line.get("quantity")
        if raw_line.get("quantity") is not None
        else raw_line.get("seats", raw_line.get("count", raw_line.get("qty", 1)))
    )
    quantity = parse_seat_count(quantity_raw, field=f"line {line_no} quantity")
    tier = raw_line.get("tier") or raw_line.get("price_tier")
    tier_text = str(tier).strip() if tier is not None and str(tier).strip() else None

    unit_subsidy = raw_line.get("unit_subsidy") or raw_line.get("unitSubsidy") or raw_line.get(
        "subsidy_per_seat"
    ) or raw_line.get("subsidy_per_ticket")
    line_subsidy = raw_line.get("subsidy_amount") or raw_line.get("subsidyAmount") or raw_line.get(
        "subsidy_cny"
    )
    list_price = raw_line.get("list_price") or raw_line.get("listPrice")
    benefit_price = raw_line.get("benefit_price") or raw_line.get("benefitPrice")

    unit_cents = parse_money_cents(unit_subsidy, field=f"line {line_no} unit_subsidy") if unit_subsidy is not None else None
    line_cents = parse_money_cents(line_subsidy, field=f"line {line_no} subsidy_amount") if line_subsidy is not None else None
    if line_cents is not None:
        if line_cents % quantity != 0:
            raise OrderFulfillmentError(
                "INVALID_SUBSIDY_AMOUNT",
                f"Line {line_no}: line subsidy {format_cents(line_cents)} is not divisible by "
                f"{quantity} seats",
            )
        derived_unit = line_cents // quantity
        unit_cents = unit_cents if unit_cents is not None else derived_unit
        if unit_cents != derived_unit:
            raise OrderFulfillmentError(
                "INVALID_SUBSIDY_AMOUNT",
                f"Line {line_no}: unit subsidy and line total are inconsistent",
            )
    list_cents = parse_money_cents(list_price, field=f"line {line_no} list_price") if list_price is not None else None
    benefit_cents = parse_money_cents(benefit_price, field=f"line {line_no} benefit_price") if benefit_price is not None else None
    return RawLineSpec(
        line_no=line_no,
        ticket_id=str(ticket_id).strip(),
        tier=tier_text,
        quantity_seats=quantity,
        unit_subsidy_cents=unit_cents,
        line_subsidy_cents=line_cents,
        list_price_cents=list_cents,
        benefit_price_cents=benefit_cents,
    )


def parse_refund_request(body: Mapping[str, Any]) -> RefundCommand:
    if not isinstance(body, Mapping):
        raise OrderFulfillmentError("INVALID_REFUND_REQUEST", "Refund request body must be a JSON object")
    body = _unwrap_request_body(
        body, ("order_id", "orderId", "order_ref", "confirmation_id", "refund_key")
    )
    order_ref = _first_present(
        body,
        ("order_id", "orderId", "order_ref", "orderRef", "confirmation_id", "confirmationId", "idempotency_key", "idempotencyKey"),
    )
    if order_ref is None or not str(order_ref).strip():
        raise OrderFulfillmentError(
            "MISSING_ORDER_REF", "Refund requires order_id (or the original idempotency_key)"
        )
    refund_key = _first_present(
        body, ("refund_key", "refundKey", "refund_request_id", "refundRequestId", "refund_idempotency_key")
    )
    refund_id = _first_present(body, ("refund_id", "refundId"))
    reason = str(body.get("reason") or body.get("refund_reason") or "customer_refund")
    operator = str(_first_present(body, _OPERATOR_ALIASES) or "api_operator")

    refund_by_line: dict[Any, int] | None = None
    raw_items = body.get("refund_items") or body.get("refund_lines") or body.get("items")
    if isinstance(raw_items, list) and raw_items:
        refund_by_line = {}
        for idx, item in enumerate(raw_items, start=1):
            if isinstance(item, str):
                raise OrderFulfillmentError(
                    "INVALID_REFUND_ITEM",
                    "Partial refund items must be objects with line_no/ticket_id and quantity",
                )
            if not isinstance(item, Mapping):
                raise OrderFulfillmentError("INVALID_REFUND_ITEM", f"Refund item {idx} invalid")
            qty_raw = item.get("quantity") if item.get("quantity") is not None else item.get("seats", 1)
            qty = parse_seat_count(qty_raw, field=f"refund item {idx} quantity")
            line_no_raw = item.get("line_no") or item.get("lineNo")
            if line_no_raw is not None:
                line_no = int(line_no_raw)
                refund_by_line[line_no] = qty
            else:
                ticket_id = item.get("ticket_id") or item.get("ticketId")
                if not ticket_id:
                    raise OrderFulfillmentError(
                        "INVALID_REFUND_ITEM", f"Refund item {idx} needs line_no or ticket_id"
                    )
                # String keys are ticket ids; integer keys are line numbers.
                # The service resolves ticket ids to line numbers against the
                # stored order receipt before entering the ledger transaction.
                refund_by_line[str(ticket_id)] = qty
    return RefundCommand(
        order_ref=str(order_ref).strip(),
        refund_key=str(refund_key).strip() if refund_key is not None else None,
        refund_id=str(refund_id).strip() if refund_id is not None else None,
        reason=reason,
        operator=operator,
        refund_by_line=refund_by_line,
        request_payload=dict(body),
    )


class OrderFulfillmentService:
    """High-level facade used by the app, HTTP gateway and CLI."""

    def __init__(
        self,
        *,
        db_path: str | None = None,
        ledger: OrderQuotaLedger | None = None,
        campaign_provider: CampaignProvider | None = None,
        campaign_doc: Mapping[str, Any] | None = None,
        catalog_provider: CatalogProvider | None = None,
        policy_config: PolicyConfig | Mapping[str, Any] | None = None,
    ) -> None:
        if ledger is None:
            if db_path is None:
                raise OrderFulfillmentError(
                    "INVALID_CONFIG", "OrderFulfillmentService requires db_path or ledger", http_status=500
                )
            ledger = OrderQuotaLedger(db_path)
        self.ledger = ledger
        self._campaign_provider = campaign_provider
        self._campaign_doc = dict(campaign_doc) if campaign_doc is not None else None
        self._catalog_provider = catalog_provider
        self._policy = dict(policy_config or {})
        self._active_campaign_id: str | None = None

    # ------------------------------------------------------------------
    def reset_state(self) -> None:
        """Drop all persisted M8 state and forget the provisioned campaign."""
        self.ledger.reset_all()
        self._active_campaign_id = None

    def ensure_campaign(self) -> dict[str, Any]:
        if self._active_campaign_id is not None:
            row = self.ledger.fetch_campaign(self._active_campaign_id)
            if row is not None:
                return row
        doc: Mapping[str, Any] | None = self._campaign_doc
        if doc is None and self._campaign_provider is not None:
            doc = self._campaign_provider()
        if not doc:
            raise OrderFulfillmentError(
                "CAMPAIGN_NOT_LOADED",
                "No subsidy campaign document is available; run load-pool first",
                http_status=503,
            )
        budget_plan = allocate_decimal_budget(
            str(doc.get("total_budget_cny", "0")),
            dict(doc.get("tier_weights", {})),
            campaign_id=str(doc.get("campaign_id", "CULTURE-SUBSIDY")),
            currency=str(doc.get("currency", "CNY")),
            precision=str(doc.get("subsidy_precision", "0.01")),
        )
        quota_plan = allocate_integer_quota(
            int(doc.get("total_quota_tickets", 0)),
            dict(doc.get("tier_weights", {})),
            campaign_id=str(doc.get("campaign_id", "CULTURE-SUBSIDY")),
        )
        row = self.ledger.provision_campaign(doc, budget_plan, quota_plan)
        self._active_campaign_id = str(row["campaign_id"])
        return row

    def campaign_balance(self) -> dict[str, Any]:
        self.ensure_campaign()
        catalog = self._safe_catalog()
        return self.ledger.balance_snapshot(
            self._active_campaign_id,
            catalog_tier_seats=catalog.tier_seats if catalog else None,
        )

    def adjudicate_order(self, body: Mapping[str, Any]) -> dict[str, Any]:
        """Read-only ruling: how the proposed order would be charged.

        Performs the same waterfall as confirmation but writes nothing, so
        operators can inspect each tier's usable envelope and the planned
        PRIMARY/SPILLOVER charge destination before committing.
        """
        _parsed, command, catalog = self._build_confirm_command(body)
        preview = self.ledger.preview_order(
            command,
            catalog_tier_seats=catalog.tier_seats if catalog else None,
        )
        preview["ok"] = preview["adjudication"]["decision"] == "ACCEPTED"
        return preview

    def list_orders(self, *, limit: int = 20) -> list[dict[str, Any]]:
        return self.ledger.list_orders(limit=limit)

    def get_order(self, order_ref: str) -> dict[str, Any] | None:
        return self.ledger.get_order(order_ref)

    def list_writeoffs(self, *, limit: int = 200) -> list[dict[str, Any]]:
        return self.ledger.list_writeoffs(limit=limit)

    def list_reversals(self, *, limit: int = 200) -> list[dict[str, Any]]:
        return self.ledger.list_reversals(limit=limit)

    def list_refunds(self, *, limit: int = 200) -> list[dict[str, Any]]:
        return self.ledger.list_refunds(limit=limit)

    def export_sections(self) -> dict[str, Any]:
        return self.ledger.export_sections()

    # ------------------------------------------------------------------
    def _build_confirm_command(
        self, body: Mapping[str, Any]
    ) -> tuple[ParsedOrderRequest, ConfirmCommand, OrderCatalog | None]:
        parsed = parse_order_request(body)
        campaign = self.ensure_campaign()
        cid = str(campaign["campaign_id"])
        catalog = self._safe_catalog()
        as_of_iso = parsed.as_of_utc or (catalog.reference_utc_iso if catalog else None)
        close_lead = int(self._policy.get("close_before_curtain_minutes", 0) or 0)

        resolved: list[ResolvedOrderLine] = []
        for spec in parsed.lines:
            resolved.append(
                self._resolve_line(
                    spec,
                    catalog=catalog,
                    as_of_iso=as_of_iso,
                    close_lead_minutes=close_lead,
                )
            )

        command = ConfirmCommand(
            idempotency_key=parsed.idempotency_key,
            client_order_id=parsed.client_order_id,
            batch_id=parsed.batch_id,
            campaign_id=cid,
            source_run_id=parsed.source_run_id,
            operator=parsed.operator,
            as_of_utc=as_of_iso,
            lines=tuple(resolved),
            request_fingerprint=parsed.fingerprint,
            request_payload=dict(body),
        )
        return parsed, command, catalog

    def confirm_order(self, body: Mapping[str, Any]) -> dict[str, Any]:
        parsed, command, catalog = self._build_confirm_command(body)
        receipt = self.ledger.confirm_order(
            command,
            catalog_tier_seats=catalog.tier_seats if catalog else None,
        )
        # Surface the requested campaign even if it differed from the seed id.
        if parsed.campaign_id and parsed.campaign_id != command.campaign_id:
            receipt["requested_campaign_id"] = parsed.campaign_id
        return receipt

    def refund_order(self, body: Mapping[str, Any]) -> dict[str, Any]:
        command = parse_refund_request(body)
        self.ensure_campaign()
        # Resolve ticket-id-keyed partial refund items to line numbers.
        if command.refund_by_line:
            mapped: dict[int, int] = {}
            ticket_keys = {k: v for k, v in command.refund_by_line.items() if isinstance(k, str)}
            line_keys = {k: v for k, v in command.refund_by_line.items() if isinstance(k, int)}
            mapped.update(line_keys)
            if ticket_keys:
                order = self.ledger.get_order(command.order_ref)
                if order is None:
                    raise OrderFulfillmentError(
                        "ORDER_NOT_FOUND",
                        f"No confirmed order matches {command.order_ref!r}",
                        http_status=404,
                    )
                ticket_to_line = {
                    item["ticket_id"]: int(item["line_no"]) for item in order.get("items", [])
                }
                for ticket_id, qty in ticket_keys.items():
                    line_no = ticket_to_line.get(ticket_id)
                    if line_no is None:
                        raise OrderFulfillmentError(
                            "INVALID_REFUND_ITEM",
                            f"Order {command.order_ref} has no line for ticket {ticket_id}",
                        )
                    mapped[line_no] = int(qty)
            command = RefundCommand(
                order_ref=command.order_ref,
                refund_key=command.refund_key,
                refund_id=command.refund_id,
                reason=command.reason,
                operator=command.operator,
                refund_by_line=mapped or None,
                request_payload=command.request_payload,
            )
        return self.ledger.refund_order(command)

    # ------------------------------------------------------------------
    def _safe_catalog(self) -> OrderCatalog | None:
        if self._catalog_provider is None:
            return None
        try:
            return self._catalog_provider()
        except OrderFulfillmentError:
            raise
        except Exception as exc:  # catalog is enrichment only for custom wiring
            raise OrderFulfillmentError(
                "CATALOG_UNAVAILABLE", f"Failed to resolve ticket catalog: {exc}", http_status=503
            ) from exc

    def _resolve_line(
        self,
        spec: RawLineSpec,
        *,
        catalog: OrderCatalog | None,
        as_of_iso: str | None,
        close_lead_minutes: int,
    ) -> ResolvedOrderLine:
        catalog_ticket = catalog.tickets.get(spec.ticket_id) if catalog else None
        if catalog_ticket is not None:
            tier = spec.tier or catalog_ticket.tier
            if spec.tier and spec.tier != catalog_ticket.tier:
                # The pool is authoritative for a known ticket; an explicit
                # mismatched tier would break the quota fence mapping.
                raise OrderFulfillmentError(
                    "TIER_MISMATCH",
                    f"Ticket {spec.ticket_id} belongs to {catalog_ticket.tier}, "
                    f"requested tier {spec.tier}",
                    http_status=400,
                )
            list_cents = spec.list_price_cents if spec.list_price_cents is not None else catalog_ticket.list_price_cents
            benefit_cents = (
                spec.benefit_price_cents
                if spec.benefit_price_cents is not None
                else catalog_ticket.benefit_price_cents
            )
            unit = spec.unit_subsidy_cents
            if unit is None:
                unit = list_cents - benefit_cents
            if unit < 0:
                raise OrderFulfillmentError(
                    "INVALID_PRICE",
                    f"Ticket {spec.ticket_id}: benefit price exceeds list price",
                )
            curtain_iso = catalog_ticket.curtain_utc_iso
            minutes = catalog_ticket.minutes_to_curtain
            performance_id = catalog_ticket.performance_id
            floor = catalog_ticket.floor
            seat_label = catalog_ticket.seat_label
            remaining = catalog_ticket.remaining_in_section
        else:
            if spec.tier is None:
                raise OrderFulfillmentError(
                    "UNKNOWN_TICKET",
                    f"Ticket {spec.ticket_id!r} is not in the ingested pool and no inline "
                    "tier/pricing was supplied",
                    http_status=400,
                )
            if spec.unit_subsidy_cents is None and spec.line_subsidy_cents is None:
                raise OrderFulfillmentError(
                    "UNKNOWN_TICKET",
                    f"Ticket {spec.ticket_id!r} is not in the pool; inline unit_subsidy is required",
                    http_status=400,
                )
            tier = spec.tier
            unit = spec.unit_subsidy_cents or (
                (spec.line_subsidy_cents or 0) // spec.quantity_seats
            )
            list_cents = spec.list_price_cents or 0
            benefit_cents = spec.benefit_price_cents or 0
            curtain_iso = ""
            minutes = None
            performance_id = ""
            floor = ""
            seat_label = ""
            remaining = None

        if close_lead_minutes > 0 or (curtain_iso and as_of_iso):
            self._check_curtain_gate(
                curtain_iso=curtain_iso,
                as_of_iso=as_of_iso,
                close_lead_minutes=close_lead_minutes,
                ticket_id=spec.ticket_id,
            )

        return ResolvedOrderLine(
            line_no=spec.line_no,
            ticket_id=spec.ticket_id,
            beneficiary_tier=tier,
            quantity_seats=spec.quantity_seats,
            unit_subsidy_cents=unit,
            subsidy_cents=unit * spec.quantity_seats,
            list_price_cents=list_cents,
            benefit_price_cents=benefit_cents,
            curtain_utc_iso=curtain_iso,
            minutes_to_curtain=minutes,
            performance_id=performance_id,
            floor=floor,
            seat_label=seat_label,
            catalog_remaining=remaining,
        )

    @staticmethod
    def _check_curtain_gate(
        *,
        curtain_iso: str,
        as_of_iso: str | None,
        close_lead_minutes: int,
        ticket_id: str,
    ) -> None:
        if not curtain_iso:
            return
        if not as_of_iso:
            return
        try:
            curtain_dt = parse_utc_timestamp(curtain_iso, ticket_id=ticket_id)
            as_of_dt = parse_utc_timestamp(as_of_iso)
        except OrderFulfillmentError:
            raise
        except Exception as exc:
            raise OrderFulfillmentError(
                "INVALID_TIMESTAMP", f"Unparseable curtain/as-of time for {ticket_id}: {exc}"
            ) from exc
        delta_min = (curtain_dt - as_of_dt).total_seconds() / 60.0
        if delta_min <= float(close_lead_minutes):
            raise OrderFulfillmentError(
                "SALES_CLOSED",
                f"Ticket {ticket_id}: curtain gate closed "
                f"({delta_min:.1f} min to curtain, lead={close_lead_minutes} min)",
                http_status=409,
                details={
                    "curtain_utc_iso": curtain_iso,
                    "as_of_utc": as_of_iso,
                    "minutes_to_curtain": round(delta_min, 3),
                    "close_before_curtain_minutes": close_lead_minutes,
                },
            )
