"""SQLite WAL ledger for shared campaign quota and order write-offs.

Tables
------
* ``order_campaign_state``      -- one row per campaign: totals + cached active
                                  consumption counters (authoritative sums live
                                  in the flow tables and are reconciled).
* ``tier_quota_entitlement``   -- Hamilton per-tier budget/seat envelopes that
                                  the adjudicator may spend against.
* ``order_confirmations``      -- one row per confirmed order;
                                  ``idempotency_key`` is the retry guard.
* ``subsidy_writeoff_records`` -- immutable original write-off flow, one row
                                  per order line (never updated or deleted).
* ``subsidy_quota_charge_records`` -- per-line charge slices naming the source
                                  tier envelope and PRIMARY/SPILLOVER kind.
* ``order_refund_records``     -- refund confirmations (refund-key idempotent).
* ``subsidy_reversal_records`` -- append-only reversal flow linked to the
                                  original write-off/charge; refunds never
                                  mutate the original write-off rows.
* ``quota_adjudication_log``   -- decision audit trail.

All state-changing operations run inside ``BEGIN IMMEDIATE`` transactions so
concurrent batches (threads in the HTTP gateway, or separate processes) are
serialized at the SQLite write lock; a per-database process re-entrant lock
adds in-process serialization and avoids lock contention.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping

from concert_seat_rerank.quota_conservation import BudgetAllocationPlan, IntegerQuotaPlan

from .policy import TierQuotaAdjudicator
from .types import (
    ChargeKind,
    ConfirmCommand,
    OrderFulfillmentError,
    OrderStatus,
    RefundCommand,
    TierQuotaView,
    format_cents,
    parse_money_cents,
)

_DB_LOCKS: dict[str, threading.RLock] = {}
_DB_LOCKS_GUARD = threading.Lock()


def db_lock_for(db_path: str | Path) -> threading.RLock:
    key = str(Path(db_path).resolve())
    with _DB_LOCKS_GUARD:
        lock = _DB_LOCKS.get(key)
        if lock is None:
            lock = threading.RLock()
            _DB_LOCKS[key] = lock
        return lock


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _new_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:12].upper()}"


def _canonical_digest(payload: Mapping[str, Any]) -> str:
    canonical = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


_SCHEMA = """
CREATE TABLE IF NOT EXISTS order_campaign_state (
    campaign_id TEXT PRIMARY KEY,
    currency TEXT NOT NULL DEFAULT 'CNY',
    total_budget_cents INTEGER NOT NULL,
    total_quota_tickets INTEGER NOT NULL,
    precision_cents INTEGER NOT NULL DEFAULT 1,
    weights_json TEXT NOT NULL,
    plan_digest TEXT NOT NULL,
    consumed_budget_cents INTEGER NOT NULL DEFAULT 0,
    consumed_seats INTEGER NOT NULL DEFAULT 0,
    refunded_budget_cents INTEGER NOT NULL DEFAULT 0,
    refunded_seats INTEGER NOT NULL DEFAULT 0,
    confirmed_order_count INTEGER NOT NULL DEFAULT 0,
    confirmed_line_count INTEGER NOT NULL DEFAULT 0,
    provisioned_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS tier_quota_entitlement (
    campaign_id TEXT NOT NULL,
    tier TEXT NOT NULL,
    weight TEXT NOT NULL,
    entitled_budget_cents INTEGER NOT NULL,
    entitled_seats INTEGER NOT NULL,
    budget_extra_unit INTEGER NOT NULL DEFAULT 0,
    seats_extra INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (campaign_id, tier)
);

CREATE TABLE IF NOT EXISTS order_confirmations (
    idempotency_key TEXT PRIMARY KEY,
    order_id TEXT UNIQUE NOT NULL,
    campaign_id TEXT NOT NULL,
    batch_id TEXT NOT NULL DEFAULT '',
    source_run_id TEXT NOT NULL DEFAULT '',
    operator TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL,
    item_count INTEGER NOT NULL,
    total_seats INTEGER NOT NULL,
    total_subsidy_cents INTEGER NOT NULL,
    refunded_seats INTEGER NOT NULL DEFAULT 0,
    refunded_subsidy_cents INTEGER NOT NULL DEFAULT 0,
    request_fingerprint TEXT NOT NULL,
    request_json TEXT NOT NULL,
    receipt_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    confirmed_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS subsidy_writeoff_records (
    writeoff_id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    campaign_id TEXT NOT NULL,
    batch_id TEXT NOT NULL DEFAULT '',
    source_run_id TEXT NOT NULL DEFAULT '',
    line_no INTEGER NOT NULL,
    ticket_id TEXT NOT NULL,
    performance_id TEXT NOT NULL DEFAULT '',
    beneficiary_tier TEXT NOT NULL,
    floor TEXT NOT NULL DEFAULT '',
    seat_label TEXT NOT NULL DEFAULT '',
    quantity_seats INTEGER NOT NULL,
    unit_subsidy_cents INTEGER NOT NULL,
    subsidy_cents INTEGER NOT NULL,
    list_price_cents INTEGER NOT NULL DEFAULT 0,
    benefit_price_cents INTEGER NOT NULL DEFAULT 0,
    curtain_utc_iso TEXT NOT NULL DEFAULT '',
    minutes_to_curtain REAL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_writeoff_order ON subsidy_writeoff_records(order_id);
CREATE INDEX IF NOT EXISTS idx_writeoff_campaign_tier
    ON subsidy_writeoff_records(campaign_id, beneficiary_tier);
CREATE INDEX IF NOT EXISTS idx_writeoff_ticket ON subsidy_writeoff_records(ticket_id);

CREATE TABLE IF NOT EXISTS subsidy_quota_charge_records (
    charge_id TEXT PRIMARY KEY,
    writeoff_id TEXT NOT NULL,
    order_id TEXT NOT NULL,
    campaign_id TEXT NOT NULL,
    source_tier TEXT NOT NULL,
    charge_kind TEXT NOT NULL,
    seq INTEGER NOT NULL,
    seats INTEGER NOT NULL,
    budget_cents INTEGER NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_charge_writeoff ON subsidy_quota_charge_records(writeoff_id);
CREATE INDEX IF NOT EXISTS idx_charge_source ON subsidy_quota_charge_records(campaign_id, source_tier);
CREATE INDEX IF NOT EXISTS idx_charge_order ON subsidy_quota_charge_records(order_id);

CREATE TABLE IF NOT EXISTS order_refund_records (
    refund_key TEXT PRIMARY KEY,
    refund_id TEXT UNIQUE NOT NULL,
    order_id TEXT NOT NULL,
    campaign_id TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    operator TEXT NOT NULL DEFAULT '',
    full_refund INTEGER NOT NULL,
    refunded_seats INTEGER NOT NULL,
    refunded_subsidy_cents INTEGER NOT NULL,
    receipt_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_refund_order ON order_refund_records(order_id);

CREATE TABLE IF NOT EXISTS subsidy_reversal_records (
    reversal_id TEXT PRIMARY KEY,
    refund_id TEXT NOT NULL,
    refund_key TEXT NOT NULL,
    order_id TEXT NOT NULL,
    writeoff_id TEXT NOT NULL,
    charge_id TEXT NOT NULL,
    campaign_id TEXT NOT NULL,
    source_tier TEXT NOT NULL,
    charge_kind TEXT NOT NULL,
    beneficiary_tier TEXT NOT NULL,
    ticket_id TEXT NOT NULL,
    reversed_seats INTEGER NOT NULL,
    reversed_budget_cents INTEGER NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_reversal_order ON subsidy_reversal_records(order_id);
CREATE INDEX IF NOT EXISTS idx_reversal_charge ON subsidy_reversal_records(charge_id);

CREATE TABLE IF NOT EXISTS quota_adjudication_log (
    decision_id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    campaign_id TEXT NOT NULL,
    policy_version TEXT NOT NULL,
    decision TEXT NOT NULL,
    snapshot_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_decision_order ON quota_adjudication_log(order_id);
"""


class OrderQuotaLedger:
    """Persistence + atomic state transitions for the order quota ledger."""

    def __init__(self, db_path: str | Path) -> None:
        self._db_path = Path(db_path)
        if str(self._db_path) != ":memory:":
            self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = db_lock_for(self._db_path)
        self._bootstrap()

    @property
    def db_path(self) -> Path:
        return self._db_path

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self._db_path), timeout=15.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute("PRAGMA busy_timeout=15000;")
        return conn

    def _bootstrap(self) -> None:
        conn = self._connect()
        try:
            with conn:
                conn.executescript(_SCHEMA)
        finally:
            conn.close()

    def reset_all(self) -> None:
        """Clear all M8 tables (used by ``load-pool --overwrite`` reseeding).

        Normal refund operations never call this; the append-only flow tables
        are otherwise retained for the lifetime of the database.
        """
        with self._lock:
            conn = self._connect()
            try:
                with conn:
                    for table in (
                        "subsidy_reversal_records",
                        "order_refund_records",
                        "quota_adjudication_log",
                        "subsidy_quota_charge_records",
                        "subsidy_writeoff_records",
                        "order_confirmations",
                        "tier_quota_entitlement",
                        "order_campaign_state",
                    ):
                        conn.execute(f"DELETE FROM {table}")
            finally:
                conn.close()

    # ------------------------------------------------------------------
    # Campaign provisioning
    # ------------------------------------------------------------------
    def provision_campaign(
        self,
        campaign_doc: Mapping[str, Any],
        budget_plan: BudgetAllocationPlan,
        quota_plan: IntegerQuotaPlan,
    ) -> dict[str, Any]:
        campaign_id = str(campaign_doc["campaign_id"])
        now = _utc_now_iso()
        weights = {str(k): str(v) for k, v in dict(campaign_doc.get("tier_weights", {})).items()}
        plan_digest = _canonical_digest(
            {
                "campaign_id": campaign_id,
                "total_budget": f"{budget_plan.total_budget:.2f}",
                "total_quota_tickets": quota_plan.total_seats,
                "weights": weights,
                "budget_shares": [s.as_record() for s in budget_plan.shares],
                "quota_shares": [s.as_record() for s in quota_plan.shares],
            }
        )
        budget_by_tier = {s.bucket_key: s for s in budget_plan.shares}
        quota_by_tier = {s.bucket_key: s for s in quota_plan.shares}

        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT OR IGNORE INTO order_campaign_state (
                        campaign_id, currency, total_budget_cents, total_quota_tickets,
                        precision_cents, weights_json, plan_digest,
                        provisioned_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        campaign_id,
                        str(campaign_doc.get("currency", budget_plan.currency or "CNY")),
                        parse_money_cents(f"{budget_plan.total_budget:.2f}", field="total_budget"),
                        int(quota_plan.total_seats),
                        parse_money_cents(str(budget_plan.precision), field="precision"),
                        json.dumps(weights, ensure_ascii=False, sort_keys=True),
                        plan_digest,
                        now,
                        now,
                    ),
                )
                for tier in sorted(set(budget_by_tier) | set(quota_by_tier)):
                    b_share = budget_by_tier.get(tier)
                    q_share = quota_by_tier.get(tier)
                    entitled_budget = (
                        parse_money_cents(f"{b_share.allocated_amount:.2f}", field=f"budget[{tier}]")
                        if b_share is not None
                        else 0
                    )
                    entitled_seats = int(q_share.allocated_seats) if q_share is not None else 0
                    weight = weights.get(tier, str(b_share.weight if b_share else (q_share.weight if q_share else "0")))
                    conn.execute(
                        """
                        INSERT OR IGNORE INTO tier_quota_entitlement (
                            campaign_id, tier, weight, entitled_budget_cents, entitled_seats,
                            budget_extra_unit, seats_extra
                        ) VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            campaign_id,
                            tier,
                            weight,
                            entitled_budget,
                            entitled_seats,
                            1 if b_share is not None and b_share.received_extra_unit else 0,
                            1 if q_share is not None and q_share.received_extra_seat else 0,
                        ),
                    )
                conn.commit()
            except Exception:
                if conn.in_transaction:
                    conn.rollback()
                raise
            finally:
                conn.close()
        row = self.fetch_campaign(campaign_id)
        assert row is not None
        return row

    def fetch_campaign(self, campaign_id: str | None = None) -> dict[str, Any] | None:
        conn = self._connect()
        try:
            if campaign_id is None:
                row = conn.execute(
                    "SELECT * FROM order_campaign_state ORDER BY provisioned_at ASC LIMIT 1"
                ).fetchone()
            else:
                row = conn.execute(
                    "SELECT * FROM order_campaign_state WHERE campaign_id = ?",
                    (campaign_id,),
                ).fetchone()
            return dict(row) if row is not None else None
        finally:
            conn.close()

    def fetch_entitlements(self, campaign_id: str) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT * FROM tier_quota_entitlement WHERE campaign_id = ? ORDER BY tier ASC",
                (campaign_id,),
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # Aggregation / balance snapshots
    # ------------------------------------------------------------------
    def _active_charge_aggregates(
        self, conn: sqlite3.Connection, campaign_id: str
    ) -> dict[str, dict[str, int]]:
        rows = conn.execute(
            """
            SELECT c.source_tier AS tier,
                   COALESCE(SUM(c.seats), 0) AS gross_seats,
                   COALESCE(SUM(c.budget_cents), 0) AS gross_budget,
                   COALESCE(SUM(
                       c.seats - COALESCE((
                           SELECT SUM(r.reversed_seats) FROM subsidy_reversal_records r
                           WHERE r.charge_id = c.charge_id
                       ), 0)
                   ), 0) AS active_seats,
                   COALESCE(SUM(
                       c.budget_cents - COALESCE((
                           SELECT SUM(r.reversed_budget_cents) FROM subsidy_reversal_records r
                           WHERE r.charge_id = c.charge_id
                       ), 0)
                   ), 0) AS active_budget
            FROM subsidy_quota_charge_records c
            WHERE c.campaign_id = ?
            GROUP BY c.source_tier
            """,
            (campaign_id,),
        ).fetchall()
        return {
            str(r["tier"]): {
                "gross_seats": int(r["gross_seats"]),
                "gross_budget_cents": int(r["gross_budget"]),
                "active_seats": int(r["active_seats"]),
                "active_budget_cents": int(r["active_budget"]),
            }
            for r in rows
        }

    def _beneficiary_aggregates(
        self, conn: sqlite3.Connection, campaign_id: str
    ) -> dict[str, dict[str, int]]:
        written = {
            str(r["beneficiary_tier"]): {"seats": int(r["q"]), "budget": int(r["b"])}
            for r in conn.execute(
                """
                SELECT beneficiary_tier, SUM(quantity_seats) AS q, SUM(subsidy_cents) AS b
                FROM subsidy_writeoff_records WHERE campaign_id = ?
                GROUP BY beneficiary_tier
                """,
                (campaign_id,),
            ).fetchall()
        }
        reversed_agg = {
            str(r["beneficiary_tier"]): {"seats": int(r["q"]), "budget": int(r["b"])}
            for r in conn.execute(
                """
                SELECT beneficiary_tier, SUM(reversed_seats) AS q, SUM(reversed_budget_cents) AS b
                FROM subsidy_reversal_records WHERE campaign_id = ?
                GROUP BY beneficiary_tier
                """,
                (campaign_id,),
            ).fetchall()
        }
        tiers = set(written) | set(reversed_agg)
        return {
            tier: {
                "active_seats": written.get(tier, {}).get("seats", 0)
                - reversed_agg.get(tier, {}).get("seats", 0),
                "active_budget_cents": written.get(tier, {}).get("budget", 0)
                - reversed_agg.get(tier, {}).get("budget", 0),
            }
            for tier in tiers
        }

    def build_tier_views(
        self,
        conn: sqlite3.Connection,
        campaign_id: str,
        catalog_tier_seats: Mapping[str, int] | None = None,
    ) -> dict[str, TierQuotaView]:
        entitlements = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM tier_quota_entitlement WHERE campaign_id = ? ORDER BY tier ASC",
                (campaign_id,),
            ).fetchall()
        ]
        charge_agg = self._active_charge_aggregates(conn, campaign_id)
        beneficiary = self._beneficiary_aggregates(conn, campaign_id)
        catalog = dict(catalog_tier_seats or {})
        views: dict[str, TierQuotaView] = {}
        for ent in entitlements:
            tier = str(ent["tier"])
            charged = charge_agg.get(tier, {"active_seats": 0, "active_budget_cents": 0})
            benef = beneficiary.get(tier, {"active_seats": 0, "active_budget_cents": 0})
            catalog_seats = catalog.get(tier)
            available: int | None
            if catalog_seats is None:
                available = None
            else:
                # Active subsidized sales in this tier have returned to
                # inventory via reversals (beneficiary active seats).
                available = max(0, int(catalog_seats) - int(benef["active_seats"]))
            views[tier] = TierQuotaView(
                tier=tier,
                entitled_budget_cents=int(ent["entitled_budget_cents"]),
                entitled_seats=int(ent["entitled_seats"]),
                charged_budget_cents=int(charged["active_budget_cents"]),
                charged_seats=int(charged["active_seats"]),
                ticket_available_seats=available,
            )
        return views

    def balance_snapshot(
        self,
        campaign_id: str | None = None,
        *,
        catalog_tier_seats: Mapping[str, int] | None = None,
    ) -> dict[str, Any]:
        campaign = self.fetch_campaign(campaign_id)
        if campaign is None:
            raise OrderFulfillmentError(
                "CAMPAIGN_NOT_PROVISIONED",
                "No subsidy campaign has been provisioned for order issuance",
                http_status=503,
            )
        conn = self._connect()
        try:
            return self._balance_snapshot_conn(conn, campaign, catalog_tier_seats)
        finally:
            conn.close()

    def _balance_snapshot_conn(
        self,
        conn: sqlite3.Connection,
        campaign: Mapping[str, Any] | sqlite3.Row,
        catalog_tier_seats: Mapping[str, int] | None = None,
    ) -> dict[str, Any]:
        campaign = dict(campaign) if not isinstance(campaign, dict) else campaign
        cid = str(campaign["campaign_id"])
        weights = json.loads(str(campaign.get("weights_json") or "{}"))
        views = self.build_tier_views(conn, cid, catalog_tier_seats)
        beneficiary = self._beneficiary_aggregates(conn, cid)
        tier_records: list[dict[str, Any]] = []
        for tier, view in views.items():
            primary_budget = 0
            primary_seats = 0
            spill_budget = 0
            spill_seats = 0
            for r in conn.execute(
                """
                SELECT charge_kind,
                       COALESCE(SUM(
                           c.budget_cents - COALESCE((
                               SELECT SUM(rv.reversed_budget_cents)
                               FROM subsidy_reversal_records rv
                               WHERE rv.charge_id = c.charge_id
                           ), 0)
                       ), 0) AS active_budget,
                       COALESCE(SUM(
                           c.seats - COALESCE((
                               SELECT SUM(rv.reversed_seats)
                               FROM subsidy_reversal_records rv
                               WHERE rv.charge_id = c.charge_id
                           ), 0)
                       ), 0) AS active_seats
                FROM subsidy_quota_charge_records c
                WHERE c.campaign_id = ? AND c.source_tier = ?
                GROUP BY charge_kind
                """,
                (cid, tier),
            ).fetchall():
                if r["charge_kind"] == ChargeKind.PRIMARY.value:
                    primary_budget = int(r["active_budget"])
                    primary_seats = int(r["active_seats"])
                else:
                    spill_budget = int(r["active_budget"])
                    spill_seats = int(r["active_seats"])
            benef = beneficiary.get(tier, {"active_seats": 0, "active_budget_cents": 0})
            tier_records.append(
                {
                    "tier": tier,
                    "weight": str(weights.get(tier, "")),
                    "entitled_budget_cny": format_cents(view.entitled_budget_cents),
                    "entitled_seats": view.entitled_seats,
                    "charged_budget_cny": format_cents(view.charged_budget_cents),
                    "charged_seats": view.charged_seats,
                    "primary_charged_budget_cny": format_cents(primary_budget),
                    "primary_charged_seats": primary_seats,
                    "spillover_charged_budget_cny": format_cents(spill_budget),
                    "spillover_charged_seats": spill_seats,
                    "free_budget_cny": format_cents(view.free_budget_cents),
                    "free_seats": view.free_seats,
                    "beneficiary_consumed_budget_cny": format_cents(benef["active_budget_cents"]),
                    "beneficiary_consumed_seats": benef["active_seats"],
                    "ticket_available_seats": view.ticket_available_seats,
                    "stranded_no_tickets": view.stranded_no_tickets,
                }
            )
        active_budget = sum(v.charged_budget_cents for v in views.values())
        active_seats = sum(v.charged_seats for v in views.values())
        reconciliation = self._reconcile_conn(conn, cid, campaign)
        return {
            "campaign_id": cid,
            "currency": str(campaign["currency"]),
            "campaign": {
                "total_budget_cny": format_cents(int(campaign["total_budget_cents"])),
                "available_budget_cny": format_cents(
                    int(campaign["total_budget_cents"]) - active_budget
                ),
                "consumed_budget_cny": format_cents(active_budget),
                "counter_consumed_budget_cny": format_cents(int(campaign["consumed_budget_cents"])),
                "refunded_budget_cny": format_cents(int(campaign["refunded_budget_cents"])),
                "total_quota_tickets": int(campaign["total_quota_tickets"]),
                "available_seats": int(campaign["total_quota_tickets"]) - active_seats,
                "consumed_seats": active_seats,
                "counter_consumed_seats": int(campaign["consumed_seats"]),
                "refunded_seats": int(campaign["refunded_seats"]),
                "confirmed_order_count": int(campaign["confirmed_order_count"]),
                "confirmed_line_count": int(campaign["confirmed_line_count"]),
                "provisioned_at": str(campaign["provisioned_at"]),
                "updated_at": str(campaign["updated_at"]),
            },
            "tiers": tier_records,
            "reconciliation": reconciliation,
        }

    def _reconcile_conn(
        self, conn: sqlite3.Connection, campaign_id: str, campaign: sqlite3.Row | dict[str, Any] | None = None
    ) -> dict[str, Any]:
        if campaign is None:
            campaign = self.fetch_campaign(campaign_id)
        camp = dict(campaign) if campaign is not None and not isinstance(campaign, dict) else campaign
        charge_agg = self._active_charge_aggregates(conn, campaign_id)
        flow = conn.execute(
            """
            SELECT
                COALESCE(SUM(subsidy_cents), 0) AS writeoff_budget,
                COALESCE(SUM(quantity_seats), 0) AS writeoff_seats
            FROM subsidy_writeoff_records WHERE campaign_id = ?
            """,
            (campaign_id,),
        ).fetchone()
        reversal = conn.execute(
            """
            SELECT COALESCE(SUM(reversed_budget_cents), 0) AS rev_budget,
                   COALESCE(SUM(reversed_seats), 0) AS rev_seats
            FROM subsidy_reversal_records WHERE campaign_id = ?
            """,
            (campaign_id,),
        ).fetchone()
        charge_budget = sum(v["active_budget_cents"] for v in charge_agg.values())
        charge_seats = sum(v["active_seats"] for v in charge_agg.values())
        writeoff_net_budget = int(flow["writeoff_budget"]) - int(reversal["rev_budget"])
        writeoff_net_seats = int(flow["writeoff_seats"]) - int(reversal["rev_seats"])
        ent_rows = conn.execute(
            "SELECT COALESCE(SUM(entitled_budget_cents),0) AS b, COALESCE(SUM(entitled_seats),0) AS s "
            "FROM tier_quota_entitlement WHERE campaign_id = ?",
            (campaign_id,),
        ).fetchone()
        checks = {
            "entitlement_budget_equals_total": int(ent_rows["b"]) == int(camp["total_budget_cents"]) if camp else False,
            "entitlement_seats_equals_total": int(ent_rows["s"]) == int(camp["total_quota_tickets"]) if camp else False,
            "charge_sum_equals_writeoff_net_budget": charge_budget == writeoff_net_budget,
            "charge_sum_equals_writeoff_net_seats": charge_seats == writeoff_net_seats,
            "charge_within_campaign_budget": charge_budget <= int(camp["total_budget_cents"]) if camp else False,
            "charge_within_campaign_seats": charge_seats <= int(camp["total_quota_tickets"]) if camp else False,
            "counter_matches_charge_budget": int(camp["consumed_budget_cents"]) == charge_budget if camp else False,
            "counter_matches_charge_seats": int(camp["consumed_seats"]) == charge_seats if camp else False,
        }
        return {
            "ok": all(checks.values()),
            "checks": checks,
            "active_charge_budget_cents": charge_budget,
            "active_charge_seats": charge_seats,
            "writeoff_net_budget_cents": writeoff_net_budget,
            "writeoff_net_seats": writeoff_net_seats,
        }

    # ------------------------------------------------------------------
    # Confirmation
    # ------------------------------------------------------------------
    def fetch_confirmation_by_key(self, key: str) -> dict[str, Any] | None:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT receipt_json FROM order_confirmations WHERE idempotency_key = ?", (key,)
            ).fetchone()
            return json.loads(str(row["receipt_json"])) if row else None
        finally:
            conn.close()

    def preview_order(
        self,
        command: ConfirmCommand,
        *,
        catalog_tier_seats: Mapping[str, int] | None = None,
    ) -> dict[str, Any]:
        """Read-only adjudication ruling for a prospective order (no writes)."""
        campaign = self.fetch_campaign(command.campaign_id)
        if campaign is None:
            raise OrderFulfillmentError(
                "CAMPAIGN_NOT_PROVISIONED",
                f"Campaign {command.campaign_id!r} is not provisioned",
                http_status=503,
            )
        cid = str(campaign["campaign_id"])
        conn = self._connect()
        try:
            views = self.build_tier_views(conn, cid, catalog_tier_seats)
            report = TierQuotaAdjudicator().plan_order(command.lines, views)
            snapshot = self._balance_snapshot_conn(conn, campaign, catalog_tier_seats)
            return {"adjudication": report.as_record(), "balance": snapshot}
        finally:
            conn.close()

    def confirm_order(
        self,
        command: ConfirmCommand,
        *,
        catalog_tier_seats: Mapping[str, int] | None = None,
    ) -> dict[str, Any]:
        adjudicator = TierQuotaAdjudicator()
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")

                # --- Idempotent replay on confirmation key -------------
                existing = conn.execute(
                    "SELECT receipt_json, request_fingerprint FROM order_confirmations "
                    "WHERE idempotency_key = ?",
                    (command.idempotency_key,),
                ).fetchone()
                if existing is not None:
                    conn.commit()
                    receipt = json.loads(str(existing["receipt_json"]))
                    if str(existing["request_fingerprint"]) != command.request_fingerprint:
                        raise OrderFulfillmentError(
                            "IDEMPOTENCY_KEY_PAYLOAD_MISMATCH",
                            "The same idempotency_key was reused with a different order payload",
                            http_status=409,
                            details={"idempotency_key": command.idempotency_key},
                        )
                    receipt["replayed"] = True
                    receipt["replay_reason"] = "IDEMPOTENCY_KEY"
                    return receipt

                # --- Order-id uniqueness replay -----------------------
                if command.client_order_id:
                    clash = conn.execute(
                        "SELECT idempotency_key, receipt_json FROM order_confirmations WHERE order_id = ?",
                        (command.client_order_id,),
                    ).fetchone()
                    if clash is not None:
                        conn.commit()
                        receipt = json.loads(str(clash["receipt_json"]))
                        receipt["replayed"] = True
                        receipt["replay_reason"] = "ORDER_ID"
                        return receipt

                campaign = self.fetch_campaign(command.campaign_id)
                if campaign is None:
                    conn.rollback()
                    raise OrderFulfillmentError(
                        "CAMPAIGN_NOT_PROVISIONED",
                        f"Campaign {command.campaign_id!r} is not provisioned",
                        http_status=503,
                    )
                cid = str(campaign["campaign_id"])
                before = self._campaign_counter_snapshot(campaign)

                views = self.build_tier_views(conn, cid, catalog_tier_seats)
                report = adjudicator.plan_order(command.lines, views)
                decision_id = _new_id("DEC")
                if not report.accepted:
                    conn.execute(
                        """
                        INSERT INTO quota_adjudication_log (
                            decision_id, order_id, idempotency_key, campaign_id,
                            policy_version, decision, snapshot_json, created_at
                        ) VALUES (?, ?, ?, ?, ?, 'REJECTED', ?, ?)
                        """,
                        (
                            decision_id,
                            command.client_order_id or "(pending)",
                            command.idempotency_key,
                            cid,
                            report.policy_version,
                            json.dumps(report.as_record(), ensure_ascii=False, sort_keys=True),
                            _utc_now_iso(),
                        ),
                    )
                    conn.commit()
                    raise OrderFulfillmentError(
                        "QUOTA_EXHAUSTED",
                        "Cumulative subsidy budget or seat quota would exceed the campaign total; "
                        "the order was rejected atomically and no write-off was recorded",
                        http_status=409,
                        details=report.as_record(),
                    )

                order_id = command.client_order_id or _new_id("ORD")
                now = _utc_now_iso()
                total_seats = sum(l.quantity_seats for l in command.lines)
                total_subsidy = sum(l.subsidy_cents for l in command.lines)

                conn.execute(
                    """
                    INSERT INTO order_confirmations (
                        idempotency_key, order_id, campaign_id, batch_id, source_run_id,
                        operator, status, item_count, total_seats, total_subsidy_cents,
                        request_fingerprint, request_json, receipt_json, created_at, confirmed_at
                    ) VALUES (?, ?, ?, ?, ?, ?, 'CONFIRMED', ?, ?, ?, ?, ?, '{}', ?, ?)
                    """,
                    (
                        command.idempotency_key,
                        order_id,
                        cid,
                        command.batch_id,
                        command.source_run_id,
                        command.operator,
                        len(command.lines),
                        total_seats,
                        total_subsidy,
                        command.request_fingerprint,
                        json.dumps(dict(command.request_payload), ensure_ascii=False, sort_keys=True),
                        now,
                        now,
                    ),
                )

                item_records: list[dict[str, Any]] = []
                for planned_line in report.planned_lines:
                    line = planned_line.line
                    writeoff_id = _new_id("WFO")
                    conn.execute(
                        """
                        INSERT INTO subsidy_writeoff_records (
                            writeoff_id, order_id, idempotency_key, campaign_id, batch_id,
                            source_run_id, line_no, ticket_id, performance_id,
                            beneficiary_tier, floor, seat_label, quantity_seats,
                            unit_subsidy_cents, subsidy_cents, list_price_cents,
                            benefit_price_cents, curtain_utc_iso, minutes_to_curtain, created_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            writeoff_id,
                            order_id,
                            command.idempotency_key,
                            cid,
                            command.batch_id,
                            command.source_run_id,
                            line.line_no,
                            line.ticket_id,
                            line.performance_id,
                            line.beneficiary_tier,
                            line.floor,
                            line.seat_label,
                            line.quantity_seats,
                            line.unit_subsidy_cents,
                            line.subsidy_cents,
                            line.list_price_cents,
                            line.benefit_price_cents,
                            line.curtain_utc_iso,
                            line.minutes_to_curtain,
                            now,
                        ),
                    )
                    charge_records: list[dict[str, Any]] = []
                    for allocation in planned_line.charges:
                        charge_id = _new_id("CHG")
                        conn.execute(
                            """
                            INSERT INTO subsidy_quota_charge_records (
                                charge_id, writeoff_id, order_id, campaign_id, source_tier,
                                charge_kind, seq, seats, budget_cents, created_at
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                charge_id,
                                writeoff_id,
                                order_id,
                                cid,
                                allocation.source_tier,
                                allocation.charge_kind,
                                allocation.seq,
                                allocation.seats,
                                allocation.budget_cents,
                                now,
                            ),
                        )
                        charge_records.append(
                            {
                                "charge_id": charge_id,
                                **allocation.as_record(),
                            }
                        )
                    item_records.append(
                        {
                            "line_no": line.line_no,
                            "writeoff_id": writeoff_id,
                            "ticket_id": line.ticket_id,
                            "performance_id": line.performance_id,
                            "performance_title": "",
                            "tier": line.beneficiary_tier,
                            "floor": line.floor,
                            "seat_label": line.seat_label,
                            "curtain_utc_iso": line.curtain_utc_iso,
                            "minutes_to_curtain": round(line.minutes_to_curtain, 3)
                            if line.minutes_to_curtain is not None
                            else None,
                            "quantity_seats": line.quantity_seats,
                            "unit_subsidy_cny": format_cents(line.unit_subsidy_cents),
                            "subsidy_cny": format_cents(line.subsidy_cents),
                            "subsidy_cents": line.subsidy_cents,
                            "list_price_cny": format_cents(line.list_price_cents),
                            "benefit_price_cny": format_cents(line.benefit_price_cents),
                            "quota_destination": {
                                "beneficiary_tier": line.beneficiary_tier,
                                "charges": charge_records,
                                "spillover": any(
                                    c.charge_kind == "CROSS_TIER_SPILLOVER" for c in planned_line.charges
                                ),
                            },
                        }
                    )

                conn.execute(
                    """
                    UPDATE order_campaign_state
                    SET consumed_budget_cents = consumed_budget_cents + ?,
                        consumed_seats = consumed_seats + ?,
                        confirmed_order_count = confirmed_order_count + 1,
                        confirmed_line_count = confirmed_line_count + ?,
                        updated_at = ?
                    WHERE campaign_id = ?
                    """,
                    (total_subsidy, total_seats, len(command.lines), now, cid),
                )

                conn.execute(
                    """
                    INSERT INTO quota_adjudication_log (
                        decision_id, order_id, idempotency_key, campaign_id,
                        policy_version, decision, snapshot_json, created_at
                    ) VALUES (?, ?, ?, ?, ?, 'ACCEPTED', ?, ?)
                    """,
                    (
                        decision_id,
                        order_id,
                        command.idempotency_key,
                        cid,
                        report.policy_version,
                        json.dumps(report.as_record(), ensure_ascii=False, sort_keys=True),
                        now,
                    ),
                )

                campaign_after = conn.execute(
                    "SELECT * FROM order_campaign_state WHERE campaign_id = ?", (cid,)
                ).fetchone()
                after_snapshot = self._balance_snapshot_conn(
                    conn, campaign_after, catalog_tier_seats
                )
                reconciliation = after_snapshot["reconciliation"]
                if not reconciliation["ok"]:
                    raise OrderFulfillmentError(
                        "LEDGER_CONSERVATION_VIOLATION",
                        f"Post-confirmation reconciliation failed: {reconciliation['checks']}",
                        http_status=500,
                        details=reconciliation,
                    )

                receipt = self._build_confirmation_receipt(
                    command=command,
                    order_id=order_id,
                    now=now,
                    report=report,
                    item_records=item_records,
                    total_seats=total_seats,
                    total_subsidy=total_subsidy,
                    before=before,
                    after=after_snapshot["campaign"],
                    tier_balances=after_snapshot["tiers"],
                    reconciliation=reconciliation,
                )
                conn.execute(
                    "UPDATE order_confirmations SET receipt_json = ? WHERE idempotency_key = ?",
                    (json.dumps(receipt, ensure_ascii=False, sort_keys=True), command.idempotency_key),
                )
                conn.commit()
                receipt["replayed"] = False
                return receipt
            except Exception:
                if conn.in_transaction:
                    conn.rollback()
                raise
            finally:
                conn.close()

    @staticmethod
    def _campaign_counter_snapshot(campaign: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "total_budget_cny": format_cents(int(campaign["total_budget_cents"])),
            "consumed_budget_cny": format_cents(int(campaign["consumed_budget_cents"])),
            "available_budget_cny": format_cents(
                int(campaign["total_budget_cents"]) - int(campaign["consumed_budget_cents"])
            ),
            "total_quota_tickets": int(campaign["total_quota_tickets"]),
            "consumed_seats": int(campaign["consumed_seats"]),
            "available_seats": int(campaign["total_quota_tickets"]) - int(campaign["consumed_seats"]),
            "refunded_budget_cny": format_cents(int(campaign["refunded_budget_cents"])),
            "refunded_seats": int(campaign["refunded_seats"]),
        }

    def _build_confirmation_receipt(
        self,
        *,
        command: ConfirmCommand,
        order_id: str,
        now: str,
        report,
        item_records: list[dict[str, Any]],
        total_seats: int,
        total_subsidy: int,
        before: dict[str, Any],
        after: dict[str, Any],
        tier_balances: list[dict[str, Any]],
        reconciliation: dict[str, Any],
    ) -> dict[str, Any]:
        return {
            "order_id": order_id,
            "idempotency_key": command.idempotency_key,
            "batch_id": command.batch_id,
            "campaign_id": command.campaign_id,
            "source_run_id": command.source_run_id,
            "operator": command.operator,
            "status": OrderStatus.CONFIRMED.value,
            "confirmed_at": now,
            "policy_version": report.policy_version,
            "replayed": False,
            "items": item_records,
            "totals": {
                "item_count": len(item_records),
                "total_seats": total_seats,
                "total_subsidy_cny": format_cents(total_subsidy),
                "total_subsidy_cents": total_subsidy,
                "currency": "CNY",
            },
            "campaign_balance": {"before": before, "after": after},
            "tier_balances_after": tier_balances,
            "adjudication": report.as_record(),
            "reconciliation": {
                "ok": reconciliation["ok"],
                "active_charge_budget_cny": format_cents(reconciliation["active_charge_budget_cents"]),
                "active_charge_seats": reconciliation["active_charge_seats"],
            },
        }

    # ------------------------------------------------------------------
    # Refund
    # ------------------------------------------------------------------
    def refund_order(self, command: RefundCommand) -> dict[str, Any]:
        adjudicator = TierQuotaAdjudicator()
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")

                # Refund-key idempotency replay.
                if command.refund_key:
                    existing_refund = conn.execute(
                        "SELECT receipt_json FROM order_refund_records WHERE refund_key = ?",
                        (command.refund_key,),
                    ).fetchone()
                    if existing_refund is not None:
                        conn.commit()
                        receipt = json.loads(str(existing_refund["receipt_json"]))
                        receipt["replayed"] = True
                        receipt["replay_reason"] = "REFUND_KEY"
                        return receipt
                if command.refund_id:
                    existing_refund = conn.execute(
                        "SELECT receipt_json FROM order_refund_records WHERE refund_id = ?",
                        (command.refund_id,),
                    ).fetchone()
                    if existing_refund is not None:
                        conn.commit()
                        receipt = json.loads(str(existing_refund["receipt_json"]))
                        receipt["replayed"] = True
                        receipt["replay_reason"] = "REFUND_ID"
                        return receipt

                confirmation = conn.execute(
                    """
                    SELECT * FROM order_confirmations
                    WHERE order_id = ? OR idempotency_key = ?
                    """,
                    (command.order_ref, command.order_ref),
                ).fetchone()
                if confirmation is None:
                    conn.rollback()
                    raise OrderFulfillmentError(
                        "ORDER_NOT_FOUND",
                        f"No confirmed order matches order_id or idempotency_key {command.order_ref!r}",
                        http_status=404,
                    )
                order_id = str(confirmation["order_id"])
                cid = str(confirmation["campaign_id"])
                campaign = self.fetch_campaign(cid)
                assert campaign is not None
                before = self._campaign_counter_snapshot(campaign)

                writeoff_rows = conn.execute(
                    "SELECT * FROM subsidy_writeoff_records WHERE order_id = ? ORDER BY line_no ASC",
                    (order_id,),
                ).fetchall()
                if not writeoff_rows:
                    raise OrderFulfillmentError(
                        "ORDER_HAS_NO_WRITEOFFS", f"Order {order_id} has no write-off records", http_status=409
                    )

                # Resolve per-line refund seat counts.
                refund_by_line: dict[int, int] = {}
                for wf in writeoff_rows:
                    line_no = int(wf["line_no"])
                    already_reversed = int(
                        conn.execute(
                            "SELECT COALESCE(SUM(reversed_seats),0) AS q FROM subsidy_reversal_records WHERE writeoff_id = ?",
                            (wf["writeoff_id"],),
                        ).fetchone()["q"]
                    )
                    active_qty = int(wf["quantity_seats"]) - already_reversed
                    if command.refund_by_line is None:
                        refund_by_line[line_no] = active_qty
                    else:
                        wanted = int(command.refund_by_line.get(line_no, 0))
                        if wanted < 0 or wanted > active_qty:
                            raise OrderFulfillmentError(
                                "INVALID_REFUND_QUANTITY",
                                f"Line {line_no} of order {order_id}: refund {wanted} seats exceeds active {active_qty}",
                                http_status=400,
                                details={"line_no": line_no, "active_seats": active_qty},
                            )
                        refund_by_line[line_no] = wanted

                total_refund_seats = sum(refund_by_line.values())
                if total_refund_seats <= 0:
                    conn.rollback()
                    raise OrderFulfillmentError(
                        "ORDER_ALREADY_REFUNDED",
                        f"Order {order_id} has no active quota left to refund",
                        http_status=409,
                    )

                refund_id = command.refund_id or _new_id("RFD")
                refund_key = command.refund_key or _new_id("RFK")
                now = _utc_now_iso()
                reversal_rows: list[dict[str, Any]] = []
                replenish_source: dict[str, dict[str, int]] = {}
                replenish_beneficiary: dict[str, dict[str, int]] = {}
                total_refund_budget = 0
                touched_writeoff_ids: list[str] = []

                for wf in writeoff_rows:
                    line_no = int(wf["line_no"])
                    r_seats = refund_by_line.get(line_no, 0)
                    if r_seats <= 0:
                        continue
                    touched_writeoff_ids.append(str(wf["writeoff_id"]))
                    unit = int(wf["unit_subsidy_cents"])
                    charge_rows = [
                        dict(r)
                        for r in conn.execute(
                            """
                            SELECT c.charge_id, c.source_tier, c.charge_kind, c.seq, c.seats,
                                   c.budget_cents,
                                   COALESCE((
                                       SELECT SUM(rv.reversed_seats) FROM subsidy_reversal_records rv
                                       WHERE rv.charge_id = c.charge_id
                                   ), 0) AS reversed_seats
                            FROM subsidy_quota_charge_records c
                            WHERE c.writeoff_id = ?
                            ORDER BY c.seq ASC, c.charge_id ASC
                            """,
                            (wf["writeoff_id"],),
                        ).fetchall()
                    ]
                    for row in charge_rows:
                        row["active_seats"] = int(row["seats"]) - int(row["reversed_seats"])
                    slices = adjudicator.slice_refund_charges(charge_rows, r_seats, unit)
                    for sl in slices:
                        reversal_id = _new_id("REV")
                        conn.execute(
                            """
                            INSERT INTO subsidy_reversal_records (
                                reversal_id, refund_id, refund_key, order_id, writeoff_id,
                                charge_id, campaign_id, source_tier, charge_kind,
                                beneficiary_tier, ticket_id, reversed_seats,
                                reversed_budget_cents, created_at
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                reversal_id,
                                refund_id,
                                refund_key,
                                order_id,
                                str(wf["writeoff_id"]),
                                sl.charge_id,
                                cid,
                                sl.source_tier,
                                sl.charge_kind,
                                str(wf["beneficiary_tier"]),
                                str(wf["ticket_id"]),
                                sl.seats,
                                sl.budget_cents,
                                now,
                            ),
                        )
                        reversal_rows.append(
                            {
                                "reversal_id": reversal_id,
                                "writeoff_id": str(wf["writeoff_id"]),
                                "charge_id": sl.charge_id,
                                "ticket_id": str(wf["ticket_id"]),
                                "beneficiary_tier": str(wf["beneficiary_tier"]),
                                "source_tier": sl.source_tier,
                                "charge_kind": sl.charge_kind,
                                "reversed_seats": sl.seats,
                                "reversed_budget_cny": format_cents(sl.budget_cents),
                            }
                        )
                        total_refund_budget += sl.budget_cents
                        src = replenish_source.setdefault(
                            sl.source_tier, {"seats": 0, "budget_cents": 0}
                        )
                        src["seats"] += sl.seats
                        src["budget_cents"] += sl.budget_cents
                        ben = replenish_beneficiary.setdefault(
                            str(wf["beneficiary_tier"]), {"seats": 0, "budget_cents": 0}
                        )
                        ben["seats"] += sl.seats
                        ben["budget_cents"] += sl.budget_cents

                # Determine new order status from remaining active quantities.
                fully_refunded = True
                for wf in writeoff_rows:
                    already = int(
                        conn.execute(
                            "SELECT COALESCE(SUM(reversed_seats),0) AS q FROM subsidy_reversal_records WHERE writeoff_id = ?",
                            (wf["writeoff_id"],),
                        ).fetchone()["q"]
                    )
                    if already < int(wf["quantity_seats"]):
                        fully_refunded = False
                        break
                new_status = (
                    OrderStatus.REFUNDED.value
                    if fully_refunded
                    else OrderStatus.PARTIALLY_REFUNDED.value
                )

                conn.execute(
                    """
                    UPDATE order_confirmations
                    SET status = ?,
                        refunded_seats = refunded_seats + ?,
                        refunded_subsidy_cents = refunded_subsidy_cents + ?
                    WHERE order_id = ?
                    """,
                    (new_status, total_refund_seats, total_refund_budget, order_id),
                )
                conn.execute(
                    """
                    UPDATE order_campaign_state
                    SET consumed_budget_cents = consumed_budget_cents - ?,
                        consumed_seats = consumed_seats - ?,
                        refunded_budget_cents = refunded_budget_cents + ?,
                        refunded_seats = refunded_seats + ?,
                        updated_at = ?
                    WHERE campaign_id = ?
                    """,
                    (
                        total_refund_budget,
                        total_refund_seats,
                        total_refund_budget,
                        total_refund_seats,
                        now,
                        cid,
                    ),
                )

                campaign_after = conn.execute(
                    "SELECT * FROM order_campaign_state WHERE campaign_id = ?", (cid,)
                ).fetchone()
                after_snapshot = self._balance_snapshot_conn(conn, campaign_after)
                reconciliation = after_snapshot["reconciliation"]
                if not reconciliation["ok"]:
                    raise OrderFulfillmentError(
                        "LEDGER_CONSERVATION_VIOLATION",
                        f"Post-refund reconciliation failed: {reconciliation['checks']}",
                        http_status=500,
                        details=reconciliation,
                    )

                receipt = {
                    "refund_id": refund_id,
                    "refund_key": refund_key,
                    "order_id": order_id,
                    "idempotency_key": str(confirmation["idempotency_key"]),
                    "campaign_id": cid,
                    "status": new_status,
                    "reason": command.reason,
                    "operator": command.operator,
                    "created_at": now,
                    "replayed": False,
                    "full_refund": fully_refunded,
                    "refunded": {
                        "seats": total_refund_seats,
                        "subsidy_cny": format_cents(total_refund_budget),
                        "subsidy_cents": total_refund_budget,
                    },
                    "released_balance": {"before": before, "after": after_snapshot["campaign"]},
                    "replenishment_by_source_tier": [
                        {
                            "source_tier": tier,
                            "seats": agg["seats"],
                            "released_budget_cny": format_cents(agg["budget_cents"]),
                        }
                        for tier, agg in sorted(replenish_source.items())
                    ],
                    "replenishment_by_beneficiary_tier": [
                        {
                            "beneficiary_tier": tier,
                            "seats": agg["seats"],
                            "released_subsidy_cny": format_cents(agg["budget_cents"]),
                        }
                        for tier, agg in sorted(replenish_beneficiary.items())
                    ],
                    "reversal_records": reversal_rows,
                    "original_writeoff_ids_retained": touched_writeoff_ids,
                    "original_writeoff_records_immutable": True,
                    "tier_balances_after": after_snapshot["tiers"],
                    "reconciliation": {
                        "ok": reconciliation["ok"],
                        "active_charge_budget_cny": format_cents(
                            reconciliation["active_charge_budget_cents"]
                        ),
                        "active_charge_seats": reconciliation["active_charge_seats"],
                    },
                }
                conn.execute(
                    """
                    INSERT INTO order_refund_records (
                        refund_key, refund_id, order_id, campaign_id, reason, operator,
                        full_refund, refunded_seats, refunded_subsidy_cents, receipt_json, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        refund_key,
                        refund_id,
                        order_id,
                        cid,
                        command.reason,
                        command.operator,
                        1 if fully_refunded else 0,
                        total_refund_seats,
                        total_refund_budget,
                        json.dumps(receipt, ensure_ascii=False, sort_keys=True),
                        now,
                    ),
                )
                conn.commit()
                return receipt
            except Exception:
                if conn.in_transaction:
                    conn.rollback()
                raise
            finally:
                conn.close()

    # ------------------------------------------------------------------
    # Queries / export
    # ------------------------------------------------------------------
    def list_orders(self, *, limit: int = 20) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT receipt_json FROM order_confirmations ORDER BY confirmed_at DESC, order_id DESC LIMIT ?",
                (max(1, min(500, int(limit))),),
            ).fetchall()
            return [json.loads(str(r["receipt_json"])) for r in rows]
        finally:
            conn.close()

    def get_order(self, order_ref: str) -> dict[str, Any] | None:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT receipt_json FROM order_confirmations WHERE order_id = ? OR idempotency_key = ?",
                (order_ref, order_ref),
            ).fetchone()
            return json.loads(str(row["receipt_json"])) if row is not None else None
        finally:
            conn.close()

    def list_writeoffs(self, *, limit: int = 200) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT * FROM subsidy_writeoff_records ORDER BY created_at ASC, writeoff_id ASC LIMIT ?",
                (max(1, min(2000, int(limit))),),
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def list_reversals(self, *, limit: int = 200) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT * FROM subsidy_reversal_records ORDER BY created_at ASC, reversal_id ASC LIMIT ?",
                (max(1, min(2000, int(limit))),),
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def list_refunds(self, *, limit: int = 200) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT receipt_json FROM order_refund_records ORDER BY created_at ASC, refund_id ASC LIMIT ?",
                (max(1, min(2000, int(limit))),),
            ).fetchall()
            return [json.loads(str(r["receipt_json"])) for r in rows]
        finally:
            conn.close()

    def export_sections(self) -> dict[str, Any]:
        return {
            "exported_at": _utc_now_iso(),
            "campaigns": self._export_campaigns(),
            "tier_entitlements": self._export_entitlements(),
            "orders": self.list_orders(limit=500),
            "writeoff_records": self.list_writeoffs(limit=2000),
            "charge_allocations": self._export_charges(),
            "refunds": self.list_refunds(limit=2000),
            "reversal_records": self.list_reversals(limit=2000),
            "reconciliation": self.reconcile_all(),
        }

    def _export_campaigns(self) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            return [dict(r) for r in conn.execute(
                "SELECT * FROM order_campaign_state ORDER BY provisioned_at ASC"
            ).fetchall()]
        finally:
            conn.close()

    def _export_entitlements(self) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            return [dict(r) for r in conn.execute(
                "SELECT * FROM tier_quota_entitlement ORDER BY campaign_id ASC, tier ASC"
            ).fetchall()]
        finally:
            conn.close()

    def _export_charges(self) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            return [dict(r) for r in conn.execute(
                "SELECT * FROM subsidy_quota_charge_records ORDER BY created_at ASC, charge_id ASC"
            ).fetchall()]
        finally:
            conn.close()

    def reconcile_all(self) -> dict[str, Any]:
        conn = self._connect()
        try:
            rows = conn.execute("SELECT campaign_id FROM order_campaign_state").fetchall()
            results = {}
            for row in rows:
                cid = str(row["campaign_id"])
                results[cid] = self._reconcile_conn(conn, cid)
            return results
        finally:
            conn.close()
