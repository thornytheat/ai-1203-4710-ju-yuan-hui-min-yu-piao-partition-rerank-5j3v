from __future__ import annotations

import io
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from contextlib import redirect_stdout
from decimal import Decimal
from pathlib import Path

from concert_seat_rerank.cli_runner import main as cli_main
from concert_seat_rerank.http_gateway import create_boxoffice_server
from concert_seat_rerank.order_fulfillment import (
    OrderCatalog,
    OrderCatalogTicket,
    OrderFulfillmentError,
    OrderFulfillmentService,
    OrderQuotaLedger,
    TierQuotaAdjudicator,
    TierQuotaView,
)
from concert_seat_rerank.ranker_app import ConcertRerankApp, RuntimeConfigPaths

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = PROJECT_ROOT / "sample_data"
CFG_DIR = PROJECT_ROOT / "configs"


def synthetic_campaign(*, budget: str = "500.00", seats: int = 5, weights: dict | None = None) -> dict:
    return {
        "campaign_id": "CAMP-TEST",
        "total_budget_cny": budget,
        "total_quota_tickets": seats,
        "tier_weights": weights or {"A": "3", "B": "2"},
    }


def synthetic_catalog(*, a_remaining: int = 1, b_remaining: int = 99, unit_cents: int = 10000) -> OrderCatalog:
    tickets = {
        "TA": OrderCatalogTicket(
            ticket_id="TA", tier="A", floor="F1_STALLS", seat_label="A-1",
            performance_id="PERF-TEST", curtain_utc_iso="2026-12-03T19:30:00Z",
            minutes_to_curtain=90.0, list_price_cents=unit_cents + 5000,
            benefit_price_cents=5000, unit_subsidy_cents=unit_cents,
            remaining_in_section=a_remaining,
        ),
        "TB": OrderCatalogTicket(
            ticket_id="TB", tier="B", floor="F2_DRESS", seat_label="B-1",
            performance_id="PERF-TEST", curtain_utc_iso="2026-12-03T19:30:00Z",
            minutes_to_curtain=90.0, list_price_cents=unit_cents + 5000,
            benefit_price_cents=5000, unit_subsidy_cents=unit_cents,
            remaining_in_section=b_remaining,
        ),
    }
    return OrderCatalog(
        reference_utc_iso="2026-12-03T10:00:00Z",
        tickets=tickets,
        tier_seats={"A": a_remaining, "B": b_remaining},
    )


def make_service(tmpdir: str, *, campaign: dict | None = None, catalog: OrderCatalog | None = None) -> OrderFulfillmentService:
    return OrderFulfillmentService(
        db_path=Path(tmpdir) / "order_quota.db",
        campaign_doc=campaign or synthetic_campaign(),
        catalog_provider=lambda: catalog or synthetic_catalog(),
    )


class TestCampaignProvisioningAndReceipt(unittest.TestCase):
    def _app(self, tmpdir: str) -> ConcertRerankApp:
        app = ConcertRerankApp(
            RuntimeConfigPaths(
                db_path=Path(tmpdir) / "boxoffice.db",
                data_dir=DATA_DIR,
                config_dir=CFG_DIR,
            )
        )
        app.initialize_pool(overwrite=True)
        return app

    def test_rerank_hamilton_envelopes_become_order_governor_entitlements(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            app = self._app(tmpdir)
            rerank = app.run_rerank(top_k=6)
            handoff = rerank["order_fulfillment_handoff"]
            self.assertEqual(handoff["policy_version"], "tier-quota-adjudicator-v1")
            self.assertEqual(handoff["campaign_id"], "CULTURE-SUBSIDY-2026W49")
            # weights 3:3:3:1 over 1000.00 / 10 seats -> exact envelopes
            balance = app.order_campaign_balance()
            by_tier = {t["tier"]: t for t in balance["tiers"]}
            self.assertEqual(by_tier["ORCHESTRA_A"]["entitled_budget_cny"], "300.00")
            self.assertEqual(by_tier["MEZZANINE_B"]["entitled_budget_cny"], "300.00")
            self.assertEqual(by_tier["BALCONY_C"]["entitled_budget_cny"], "300.00")
            self.assertEqual(by_tier["BOX_SIDE"]["entitled_budget_cny"], "100.00")
            self.assertEqual(by_tier["ORCHESTRA_A"]["entitled_seats"], 3)
            self.assertEqual(by_tier["MEZZANINE_B"]["entitled_seats"], 3)
            self.assertEqual(by_tier["BALCONY_C"]["entitled_seats"], 3)
            self.assertEqual(by_tier["BOX_SIDE"]["entitled_seats"], 1)
            self.assertTrue(balance["reconciliation"]["ok"])
            # Handoff carries the same conservation-exact plans.
            budget_envelopes = {s["bucket_key"]: Decimal(s["allocated_amount"]) for s in handoff["tier_budget_envelopes"]}
            self.assertEqual(sum(budget_envelopes.values(), Decimal("0.00")), Decimal("1000.00"))

    def test_receipt_shows_where_quota_went_and_balance_before_after(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            app = self._app(tmpdir)
            receipt = app.confirm_order(
                {
                    "idempotency_key": "CONFIRM-1",
                    "batch_id": "BATCH-001",
                    "operator": "ops_lin",
                    "items": [{"ticket_id": "TKT-SYM-101", "quantity": 1}],
                }
            )
            self.assertEqual(receipt["status"], "CONFIRMED")
            self.assertFalse(receipt["replayed"])
            item = receipt["items"][0]
            # 480.00 list - 180.00 benefit = 300.00 campaign subsidy per seat
            self.assertEqual(item["subsidy_cny"], "300.00")
            self.assertEqual(item["quantity_seats"], 1)
            charges = item["quota_destination"]["charges"]
            self.assertEqual(len(charges), 1)
            self.assertEqual(charges[0]["source_tier"], "ORCHESTRA_A")
            self.assertEqual(charges[0]["charge_kind"], "PRIMARY_ENTITLEMENT")
            self.assertEqual(charges[0]["budget_cny"], "300.00")
            self.assertFalse(item["quota_destination"]["spillover"])
            # Balance moved exactly once, with explicit before/after snapshots.
            before = receipt["campaign_balance"]["before"]
            after = receipt["campaign_balance"]["after"]
            self.assertEqual(before["consumed_budget_cny"], "0.00")
            self.assertEqual(before["available_seats"], 10)
            self.assertEqual(after["consumed_budget_cny"], "300.00")
            self.assertEqual(after["available_budget_cny"], "700.00")
            self.assertEqual(after["consumed_seats"], 1)
            self.assertEqual(after["available_seats"], 9)
            tier = next(t for t in receipt["tier_balances_after"] if t["tier"] == "ORCHESTRA_A")
            self.assertEqual(tier["charged_budget_cny"], "300.00")
            self.assertEqual(tier["free_budget_cny"], "0.00")
            self.assertEqual(tier["free_seats"], 2)
            self.assertTrue(receipt["reconciliation"]["ok"])
            # Receipt is retrievable later by order id and by key.
            self.assertIsNotNone(app.get_order(receipt["order_id"]))
            self.assertIsNotNone(app.get_order("CONFIRM-1"))


class TestIdempotencyAndConcurrency(unittest.TestCase):
    def test_same_confirmation_retry_never_double_deducts(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = make_service(tmpdir, campaign=synthetic_campaign(budget="1000.00", seats=50))
            body = {"idempotency_key": "RETRY-KEY", "batch_id": "B", "items": [{"ticket_id": "TA"}]}
            first = svc.confirm_order(body)
            second = svc.confirm_order(dict(body, operator="different_operator_on_retry"))
            self.assertTrue(second["replayed"])
            self.assertEqual(second["order_id"], first["order_id"])
            self.assertEqual(len(svc.list_orders()), 1)
            balance = svc.campaign_balance()
            self.assertEqual(balance["campaign"]["consumed_budget_cny"], "100.00")
            self.assertEqual(balance["campaign"]["consumed_seats"], 1)
            # Same key with different deducting content is a conflict, not a
            # second order.
            with self.assertRaises(OrderFulfillmentError) as ctx:
                svc.confirm_order(
                    {"idempotency_key": "RETRY-KEY", "items": [{"ticket_id": "TB"}]}
                )
            self.assertEqual(ctx.exception.code, "IDEMPOTENCY_KEY_PAYLOAD_MISMATCH")
            self.assertEqual(len(svc.list_orders()), 1)

    def test_concurrent_batches_cumulative_writeoff_caps_never_exceed_totals(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            # 100.00 / 10 seats, equal weights -> A and B envelopes 50.00 / 5,
            # and every seat carries a uniform 10.00 subsidy.
            campaign = synthetic_campaign(budget="100.00", seats=10, weights={"A": "1", "B": "1"})
            catalog = synthetic_catalog(a_remaining=999, b_remaining=999, unit_cents=1000)
            svc = make_service(tmpdir, campaign=campaign, catalog=catalog)
            outcomes: list[dict] = []
            errors: list[OrderFulfillmentError] = []
            lock = threading.Lock()

            def worker(i: int) -> None:
                tier = "A" if i % 2 == 0 else "B"
                try:
                    receipt = svc.confirm_order(
                        {
                            "idempotency_key": f"BATCH-K-{i:03d}",
                            "batch_id": "CONCURRENT-BATCHES",
                            "items": [{"ticket_id": f"T{tier}"}],
                        }
                    )
                    with lock:
                        outcomes.append(receipt)
                except OrderFulfillmentError as exc:
                    with lock:
                        errors.append(exc)

            threads = [threading.Thread(target=worker, args=(i,)) for i in range(40)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()

            quota_errors = [e for e in errors if e.code == "QUOTA_EXHAUSTED"]
            other_errors = [e for e in errors if e.code != "QUOTA_EXHAUSTED"]
            self.assertEqual(other_errors, [])
            self.assertEqual(len(outcomes), 10)
            self.assertEqual(len(quota_errors), 30)
            total_budget = sum(int(r["totals"]["total_subsidy_cents"]) for r in outcomes)
            total_seats = sum(r["totals"]["total_seats"] for r in outcomes)
            self.assertEqual(total_budget, 10000)  # 10 * 10.00
            self.assertEqual(total_seats, 10)
            balance = svc.campaign_balance()
            camp = balance["campaign"]
            self.assertEqual(camp["consumed_budget_cny"], "100.00")
            self.assertEqual(camp["consumed_seats"], 10)
            self.assertEqual(camp["available_budget_cny"], "0.00")
            self.assertEqual(camp["available_seats"], 0)
            self.assertTrue(balance["reconciliation"]["ok"])
            # Per-tier fences also respected under contention.
            for tier in balance["tiers"]:
                self.assertLessEqual(_cents(tier["charged_budget_cny"]), _cents(tier["entitled_budget_cny"]))
                self.assertLessEqual(tier["charged_seats"], tier["entitled_seats"])
            # Exactly ten immutable write-off lines survived.
            self.assertEqual(len(svc.list_writeoffs(limit=500)), 10)

    def test_concurrent_same_key_hammered_by_many_threads_dedupes_to_one(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = make_service(
                tmpdir,
                campaign=synthetic_campaign(budget="1000.00", seats=50),
            )
            barrier = threading.Barrier(24)
            receipts: list[dict] = []
            failures: list[BaseException] = []

            def worker() -> None:
                barrier.wait()
                try:
                    receipts.append(
                        svc.confirm_order(
                            {"idempotency_key": "HAMMER-KEY", "items": [{"ticket_id": "TA"}]}
                        )
                    )
                except BaseException as exc:  # noqa: BLE001 - collect everything
                    failures.append(exc)

            threads = [threading.Thread(target=worker) for _ in range(24)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            self.assertEqual(failures, [])
            self.assertEqual(len({r["order_id"] for r in receipts}), 1)
            self.assertEqual(sum(1 for r in receipts if not r.get("replayed")), 1)
            stored = [o for o in svc.list_orders(limit=100) if o["idempotency_key"] == "HAMMER-KEY"]
            self.assertEqual(len(stored), 1)
            balance = svc.campaign_balance()
            self.assertEqual(balance["campaign"]["consumed_seats"], 1)
            self.assertEqual(balance["campaign"]["consumed_budget_cny"], "100.00")
            self.assertTrue(balance["reconciliation"]["ok"])


class TestSpilloverAdjudicationAndRefundReplenishment(unittest.TestCase):
    def test_stranded_tier_idle_quota_spills_to_neighbor_and_refund_restores_original(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = make_service(tmpdir)  # A=300/3, B=200/2; unit subsidy 100
            # 1) Original tier A sells its only ticket (TA remaining=1) and is
            #    now "没票却仍有额度": 100 charged of 300, one seat of 3 used.
            order_a = svc.confirm_order({"idempotency_key": "A-1", "items": [{"ticket_id": "TA"}]})
            a_charge = order_a["items"][0]["quota_destination"]["charges"][0]
            self.assertEqual((a_charge["source_tier"], a_charge["charge_kind"]), ("A", "PRIMARY_ENTITLEMENT"))

            # 2) Neighbor B exhausts its own primary envelope (200 / 2 seats).
            b1 = svc.confirm_order({"idempotency_key": "B-1", "items": [{"ticket_id": "TB"}]})
            b2 = svc.confirm_order({"idempotency_key": "B-2", "items": [{"ticket_id": "TB"}]})
            self.assertTrue(
                all(c["charge_kind"] == "PRIMARY_ENTITLEMENT"
                    for o in (b1, b2) for c in o["items"][0]["quota_destination"]["charges"])
            )

            # 3) Third B order cannot use B primary; the adjudicator rules that
            #    stranded A idle fence may fund it as documented spillover.
            b3 = svc.confirm_order({"idempotency_key": "B-3", "items": [{"ticket_id": "TB"}]})
            charges = b3["items"][0]["quota_destination"]["charges"]
            self.assertEqual(len(charges), 1)
            self.assertEqual(charges[0]["source_tier"], "A")
            self.assertEqual(charges[0]["charge_kind"], "CROSS_TIER_SPILLOVER")
            self.assertEqual(charges[0]["seats"], 1)
            self.assertEqual(charges[0]["budget_cny"], "100.00")
            self.assertEqual(b3["adjudication"]["donor_tiers"], ["A"])
            balance = svc.campaign_balance()
            tier_a = next(t for t in balance["tiers"] if t["tier"] == "A")
            self.assertTrue(tier_a["stranded_no_tickets"])
            self.assertEqual(tier_a["spillover_charged_budget_cny"], "100.00")
            self.assertEqual(tier_a["charged_budget_cny"], "200.00")
            self.assertEqual(tier_a["free_budget_cny"], "100.00")

            # 4) Refund the original A order: its write-off is reversed and the
            #    released 100.00 / 1 seat is replenished back to A's fence.
            refund_a = svc.refund_order(
                {"order_id": order_a["order_id"], "refund_key": "RF-A-1", "reason": "audience_cancel"}
            )
            self.assertEqual(refund_a["status"], "REFUNDED")
            self.assertEqual(refund_a["replenishment_by_source_tier"], [
                {"source_tier": "A", "seats": 1, "released_budget_cny": "100.00"}
            ])
            balance_after_refund = svc.campaign_balance()
            tier_a_after = next(t for t in balance_after_refund["tiers"] if t["tier"] == "A")
            # Only the spillover charge from B-3 remains against A; the
            # refunded primary slice is gone -> A is made whole again.
            self.assertEqual(tier_a_after["primary_charged_budget_cny"], "0.00")
            self.assertEqual(tier_a_after["spillover_charged_budget_cny"], "100.00")
            self.assertEqual(tier_a_after["charged_budget_cny"], "100.00")
            self.assertEqual(tier_a_after["free_budget_cny"], "200.00")
            self.assertEqual(tier_a_after["free_seats"], 2)
            self.assertEqual(tier_a_after["ticket_available_seats"], 1)  # ticket returned

            # 5) The refunded A seat can be re-issued with subsidy: early
            #    spillover did not crowd out the original tier's opportunity.
            reissue = svc.confirm_order({"idempotency_key": "A-2", "items": [{"ticket_id": "TA"}]})
            re_charge = reissue["items"][0]["quota_destination"]["charges"][0]
            self.assertEqual((re_charge["source_tier"], re_charge["charge_kind"]), ("A", "PRIMARY_ENTITLEMENT"))
            self.assertTrue(reissue["reconciliation"]["ok"])

    def test_exhausted_all_fences_rejects_atomically_with_adjudication_report(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            # Tiny campaign: A gets the whole 10.00 / 1 seat.
            svc = make_service(
                tmpdir,
                campaign=synthetic_campaign(budget="10.00", seats=1, weights={"A": "1"}),
                catalog=synthetic_catalog(a_remaining=5, b_remaining=5, unit_cents=1000),
            )
            first = svc.confirm_order({"idempotency_key": "ONLY-1", "items": [{"ticket_id": "TA"}]})
            self.assertEqual(first["totals"]["total_subsidy_cny"], "10.00")
            before_orders = len(svc.list_orders())
            before_writeoffs = len(svc.list_writeoffs())
            with self.assertRaises(OrderFulfillmentError) as ctx:
                svc.confirm_order({"idempotency_key": "OVER-1", "items": [{"ticket_id": "TA"}]})
            self.assertEqual(ctx.exception.code, "QUOTA_EXHAUSTED")
            details = ctx.exception.details
            self.assertEqual(details["decision"], "REJECTED")
            self.assertIn("shortfalls", details)
            self.assertEqual(details["shortfalls"][0]["unmet_seats"], 1)
            # Atomic: nothing was persisted for the rejected attempt.
            self.assertEqual(len(svc.list_orders()), before_orders)
            self.assertEqual(len(svc.list_writeoffs()), before_writeoffs)
            balance = svc.campaign_balance()
            self.assertEqual(balance["campaign"]["consumed_budget_cny"], "10.00")
            self.assertTrue(balance["reconciliation"]["ok"])

    def test_adjudicate_preview_rules_waterfall_without_writing(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = make_service(tmpdir)
            ruling = svc.adjudicate_order(
                {"idempotency_key": "PREVIEW-1", "items": [{"ticket_id": "TA"}]}
            )
            self.assertTrue(ruling["ok"])
            self.assertEqual(ruling["adjudication"]["decision"], "ACCEPTED")
            charge = ruling["adjudication"]["charge_flow"][0]["charges"][0]
            self.assertEqual((charge["source_tier"], charge["charge_kind"]), ("A", "PRIMARY_ENTITLEMENT"))
            # Preview is strictly read-only.
            self.assertEqual(svc.list_orders(), [])
            self.assertEqual(len(svc.list_writeoffs()), 0)

            # An oversized proposal is ruled REJECTED with the shortfall report,
            # still without persisting anything.
            rejected = svc.adjudicate_order(
                {"idempotency_key": "PREVIEW-BIG", "items": [{"ticket_id": "TA", "quantity": 99}]}
            )
            self.assertFalse(rejected["ok"])
            self.assertEqual(rejected["adjudication"]["decision"], "REJECTED")
            self.assertTrue(rejected["adjudication"]["shortfalls"])
            self.assertEqual(svc.list_orders(), [])
            self.assertEqual(len(svc.list_writeoffs()), 0)

    def test_adjudicator_splits_one_line_across_primary_and_spillover(self) -> None:
        adjudicator = TierQuotaAdjudicator()
        views = {
            "A": TierQuotaView("A", 200, 2, charged_budget_cents=100, charged_seats=1,
                               ticket_available_seats=0),
            "B": TierQuotaView("B", 200, 2, charged_budget_cents=0, charged_seats=0,
                               ticket_available_seats=9),
        }

        class _Line:
            line_no = 1
            ticket_id = "TA"
            beneficiary_tier = "A"
            quantity_seats = 2
            unit_subsidy_cents = 100

        report = adjudicator.plan_order([_Line()], views)
        self.assertTrue(report.accepted)
        charges = report.planned_lines[0].charges
        self.assertEqual([(c.source_tier, c.charge_kind, c.seats) for c in charges],
                         [("A", "PRIMARY_ENTITLEMENT", 1),
                          ("B", "CROSS_TIER_SPILLOVER", 1)])
        self.assertEqual(sum(c.budget_cents for c in charges), 200)


class TestRefundFlowAndPersistence(unittest.TestCase):
    def test_refund_releases_balance_but_original_writeoff_flow_is_retained(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = make_service(tmpdir)
            order = svc.confirm_order({"idempotency_key": "ORD-FLOW-1", "items": [{"ticket_id": "TA"}]})
            writeoff_id = order["items"][0]["writeoff_id"]
            self.assertEqual(len(svc.list_writeoffs()), 1)

            refund = svc.refund_order(
                {"order_id": order["order_id"], "refund_key": "RF-FLOW-1", "reason": "refund"}
            )
            self.assertEqual(refund["status"], "REFUNDED")
            self.assertEqual(refund["refunded"]["seats"], 1)
            self.assertEqual(refund["refunded"]["subsidy_cny"], "100.00")
            self.assertTrue(refund["original_writeoff_records_immutable"])
            self.assertIn(writeoff_id, refund["original_writeoff_ids_retained"])

            # Original write-off row is still there, unchanged.
            writeoffs = svc.list_writeoffs(limit=500)
            self.assertEqual(len(writeoffs), 1)
            self.assertEqual(writeoffs[0]["writeoff_id"], writeoff_id)
            self.assertEqual(writeoffs[0]["subsidy_cents"], 10000)
            self.assertEqual(writeoffs[0]["quantity_seats"], 1)
            # A linked reversal was appended.
            reversals = svc.list_reversals(limit=500)
            self.assertEqual(len(reversals), 1)
            self.assertEqual(reversals[0]["writeoff_id"], writeoff_id)
            self.assertEqual(reversals[0]["reversed_budget_cents"], 10000)
            # Balance is fully restored and reconciles.
            balance = svc.campaign_balance()
            self.assertEqual(balance["campaign"]["consumed_budget_cny"], "0.00")
            self.assertEqual(balance["campaign"]["consumed_seats"], 0)
            self.assertEqual(balance["campaign"]["refunded_budget_cny"], "100.00")
            self.assertEqual(balance["campaign"]["refunded_seats"], 1)
            self.assertTrue(balance["reconciliation"]["ok"])
            # Order receipt status reflects the refund.
            stored = svc.get_order(order["order_id"])
            self.assertEqual(stored["status"], "CONFIRMED")  # original receipt snapshot immutable
            refunds = svc.list_refunds()
            self.assertEqual(refunds[0]["status"], "REFUNDED")

    def test_refund_retry_with_same_refund_key_replays_without_second_reversal(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = make_service(tmpdir)
            order = svc.confirm_order({"idempotency_key": "ORD-RF-KEY", "items": [{"ticket_id": "TB"}]})
            rf1 = svc.refund_order({"order_id": order["order_id"], "refund_key": "RF-IDEM"})
            rf2 = svc.refund_order({"order_id": order["order_id"], "refund_key": "RF-IDEM"})
            self.assertFalse(rf1.get("replayed", False))
            self.assertTrue(rf2["replayed"])
            self.assertEqual(rf2["refund_id"], rf1["refund_id"])
            self.assertEqual(len(svc.list_reversals()), 1)
            balance = svc.campaign_balance()
            self.assertEqual(balance["campaign"]["consumed_seats"], 0)
            self.assertEqual(balance["campaign"]["refunded_seats"], 1)
            self.assertTrue(balance["reconciliation"]["ok"])

    def test_balance_and_idempotency_persist_across_service_instances(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "persist.db"
            campaign = synthetic_campaign()
            catalog = synthetic_catalog()
            svc1 = OrderFulfillmentService(db_path=db_path, campaign_doc=campaign, catalog_provider=lambda: catalog)
            order = svc1.confirm_order({"idempotency_key": "PERSIST-KEY", "items": [{"ticket_id": "TA"}]})

            svc2 = OrderFulfillmentService(
                ledger=OrderQuotaLedger(db_path),
                campaign_doc=campaign,
                catalog_provider=lambda: catalog,
            )
            replay = svc2.confirm_order({"idempotency_key": "PERSIST-KEY", "items": [{"ticket_id": "TA"}]})
            self.assertTrue(replay["replayed"])
            self.assertEqual(replay["order_id"], order["order_id"])
            balance = svc2.campaign_balance()
            self.assertEqual(balance["campaign"]["consumed_budget_cny"], "100.00")
            self.assertEqual(balance["campaign"]["consumed_seats"], 1)
            self.assertTrue(balance["reconciliation"]["ok"])

    def test_partial_refunds_slice_charge_allocations_and_close_to_full(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            # A envelope 225.00/5 seats, B 75.00/1 seat (Hamilton 3:1 over 300/6);
            # a 5-seat line at 50.00/seat splits A PRIMARY 4 + B SPILLOVER 1.
            campaign = synthetic_campaign(budget="300.00", seats=6, weights={"A": "3", "B": "1"})
            catalog = synthetic_catalog(a_remaining=10, b_remaining=10, unit_cents=5000)
            svc = make_service(tmpdir, campaign=campaign, catalog=catalog)
            order = svc.confirm_order(
                {"idempotency_key": "PART-1", "items": [{"ticket_id": "TA", "quantity": 5}]}
            )
            charges = order["items"][0]["quota_destination"]["charges"]
            self.assertEqual(
                [(c["source_tier"], c["charge_kind"], c["seats"]) for c in charges],
                [("A", "PRIMARY_ENTITLEMENT", 4), ("B", "CROSS_TIER_SPILLOVER", 1)],
            )

            r1 = svc.refund_order(
                {"order_id": order["order_id"], "refund_key": "PART-R1",
                 "refund_items": [{"line_no": 1, "quantity": 1}]}
            )
            self.assertEqual(r1["status"], "PARTIALLY_REFUNDED")
            self.assertEqual([(x["source_tier"], x["reversed_seats"]) for x in r1["reversal_records"]],
                             [("A", 1)])

            r2 = svc.refund_order(
                {"order_id": order["order_id"], "refund_key": "PART-R2",
                 "refund_items": [{"ticket_id": "TA", "quantity": 1}]}
            )
            self.assertEqual(r2["status"], "PARTIALLY_REFUNDED")
            self.assertEqual([(x["source_tier"], x["reversed_seats"]) for x in r2["reversal_records"]],
                             [("A", 1)])

            r3 = svc.refund_order({"order_id": order["order_id"], "refund_key": "PART-R3"})
            self.assertEqual(r3["status"], "REFUNDED")
            self.assertEqual(
                sorted((x["source_tier"], x["reversed_seats"]) for x in r3["reversal_records"]),
                [("A", 2), ("B", 1)],
            )
            balance = svc.campaign_balance()
            self.assertEqual(balance["campaign"]["consumed_seats"], 0)
            self.assertEqual(balance["campaign"]["consumed_budget_cny"], "0.00")
            self.assertEqual(balance["campaign"]["refunded_seats"], 5)
            self.assertTrue(balance["reconciliation"]["ok"])
            # The single original write-off flow is still intact.
            self.assertEqual(len(svc.list_writeoffs()), 1)
            self.assertEqual(len(svc.list_refunds()), 3)

    def test_unknown_order_refund_returns_404_domain_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            svc = make_service(tmpdir)
            with self.assertRaises(OrderFulfillmentError) as ctx:
                svc.refund_order({"order_id": "ORD-DOES-NOT-EXIST"})
            self.assertEqual(ctx.exception.code, "ORDER_NOT_FOUND")
            self.assertEqual(ctx.exception.http_status, 404)

    def test_load_pool_overwrite_resets_order_quota_state(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            app = ConcertRerankApp(
                RuntimeConfigPaths(
                    db_path=Path(tmpdir) / "reset.db",
                    data_dir=DATA_DIR,
                    config_dir=CFG_DIR,
                )
            )
            app.initialize_pool(overwrite=True)
            app.confirm_order({"idempotency_key": "BEFORE-RESET", "items": [{"ticket_id": "TKT-SYM-105"}]})
            self.assertEqual(len(app.list_orders()), 1)

            app.initialize_pool(overwrite=True)
            self.assertEqual(app.list_orders(), [])
            balance = app.order_campaign_balance()
            self.assertEqual(balance["campaign"]["consumed_budget_cny"], "0.00")
            self.assertEqual(balance["campaign"]["consumed_seats"], 0)
            # The old idempotency key is free again after a reseed reset.
            again = app.confirm_order({"idempotency_key": "BEFORE-RESET", "items": [{"ticket_id": "TKT-SYM-105"}]})
            self.assertFalse(again.get("replayed"))
            self.assertEqual(len(app.list_orders()), 1)


class TestHttpAndCliSurface(unittest.TestCase):
    def _paths(self, tmpdir: str) -> RuntimeConfigPaths:
        return RuntimeConfigPaths(
            db_path=Path(tmpdir) / "http_cli.db",
            data_dir=DATA_DIR,
            config_dir=CFG_DIR,
        )

    def test_http_confirm_retry_refund_balance_and_ledger_routes(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            server = create_boxoffice_server("127.0.0.1", 0, paths=self._paths(tmpdir))
            port = server.server_address[1]
            worker = threading.Thread(target=server.serve_forever, daemon=True)
            worker.start()
            try:
                base = f"http://127.0.0.1:{port}"

                def post(path: str, payload: dict) -> tuple[int, dict]:
                    req = urllib.request.Request(
                        base + path, data=json.dumps(payload).encode("utf-8"),
                        headers={"Content-Type": "application/json"}, method="POST",
                    )
                    try:
                        with urllib.request.urlopen(req, timeout=5) as resp:
                            return resp.status, json.loads(resp.read().decode("utf-8"))
                    except urllib.error.HTTPError as exc:
                        return exc.code, json.loads(exc.read().decode("utf-8"))

                def get(path: str) -> dict:
                    with urllib.request.urlopen(base + path, timeout=5) as resp:
                        return json.loads(resp.read().decode("utf-8"))

                balance = get("/api/v1/campaign/balance")
                self.assertTrue(balance["ok"])
                self.assertEqual(balance["balance"]["campaign"]["total_budget_cny"], "1000.00")

                code, ruling = post(
                    "/api/v1/orders/adjudicate",
                    {"idempotency_key": "HTTP-PREVIEW", "items": [{"ticket_id": "TKT-SYM-103"}]},
                )
                self.assertEqual(code, 200, ruling)
                self.assertTrue(ruling["ok"])
                self.assertEqual(ruling["adjudication"]["decision"], "ACCEPTED")
                preview_charge = ruling["adjudication"]["charge_flow"][0]["charges"][0]
                self.assertEqual(preview_charge["source_tier"], "MEZZANINE_B")
                self.assertEqual(preview_charge["budget_cny"], "260.00")

                code, order = post(
                    "/api/v1/orders/confirm",
                    {"idempotency_key": "HTTP-K1", "batch_id": "HTTP-B",
                     "items": [{"ticket_id": "TKT-SYM-103"}]},
                )
                self.assertEqual(code, 200, order)
                self.assertEqual(order["items"][0]["tier"], "MEZZANINE_B")
                self.assertEqual(order["totals"]["total_subsidy_cny"], "260.00")
                charge = order["items"][0]["quota_destination"]["charges"][0]
                self.assertEqual(charge["source_tier"], "MEZZANINE_B")

                code, retry = post(
                    "/api/v1/orders",
                    {"idempotency_key": "HTTP-K1", "batch_id": "HTTP-B",
                     "items": [{"ticket_id": "TKT-SYM-103"}]},
                )
                self.assertEqual(code, 200)
                self.assertTrue(retry["replayed"])
                self.assertEqual(retry["order_id"], order["order_id"])

                code, mismatch = post(
                    "/api/v1/orders",
                    {"idempotency_key": "HTTP-K1", "items": [{"ticket_id": "TKT-SYM-104"}]},
                )
                self.assertEqual(code, 409)
                self.assertEqual(mismatch["error_code"], "IDEMPOTENCY_KEY_PAYLOAD_MISMATCH")

                code, unknown = post("/api/v1/orders", {"idempotency_key": "KX", "items": [{"ticket_id": "GHOST"}]})
                self.assertEqual(code, 400)
                self.assertEqual(unknown["error_code"], "UNKNOWN_TICKET")

                code, refund = post(
                    "/api/v1/orders/refund",
                    {"order_id": order["order_id"], "refund_key": "HTTP-RF-1"},
                )
                self.assertEqual(code, 200, refund)
                self.assertEqual(refund["status"], "REFUNDED")
                code, refund_retry = post(
                    "/api/v1/order/refund",
                    {"order_id": order["order_id"], "refund_key": "HTTP-RF-1"},
                )
                self.assertEqual(code, 200)
                self.assertTrue(refund_retry["replayed"])

                listed = get("/api/v1/orders?limit=10")
                self.assertTrue(any(o["order_id"] == order["order_id"] for o in listed["orders"]))
                writeoffs = get("/api/v1/order-ledger/writeoffs")
                reversals = get("/api/v1/order-ledger/reversals")
                self.assertGreaterEqual(len(writeoffs["writeoff_records"]), 1)
                self.assertGreaterEqual(len(reversals["reversal_records"]), 1)
                routes = get("/routes")
                route_paths = {r["path"] for r in routes["routes"]}
                for expected in ("/api/v1/orders", "/api/v1/orders/confirm", "/api/v1/orders/adjudicate",
                                 "/api/v1/orders/refund", "/api/v1/campaign/balance",
                                 "/api/v1/order-ledger/reversals"):
                    self.assertIn(expected, route_paths)
            finally:
                server.shutdown()
                server.server_close()

    def test_cli_order_issue_refund_balance_and_export_seal(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = str(Path(tmpdir) / "cli_order.db")
            req_file = Path(tmpdir) / "order_req.json"
            req_file.write_text(
                json.dumps({
                    "idempotency_key": "CLI-KEY-1",
                    "batch_id": "CLI-BATCH",
                    "operator": "cli_tester",
                    "items": [{"ticket_id": "TKT-SYM-105"}],
                }),
                encoding="utf-8",
            )
            base = ["--db", db_path, "--data-dir", str(DATA_DIR), "--config-dir", str(CFG_DIR)]

            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = cli_main(base + ["order-issue", "--request-file", str(req_file)])
            self.assertEqual(rc, 0, buf.getvalue())
            issued = json.loads(buf.getvalue())
            self.assertTrue(issued["ok"])
            self.assertEqual(issued["totals"]["total_subsidy_cny"], "160.00")
            order_id = issued["order_id"]

            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = cli_main(base + ["order-refund", "--order-id", order_id, "--refund-key", "CLI-RF-1"])
            self.assertEqual(rc, 0, buf.getvalue())
            refunded = json.loads(buf.getvalue())
            self.assertTrue(refunded["ok"])
            self.assertEqual(refunded["status"], "REFUNDED")

            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = cli_main(base + ["campaign-balance"])
            self.assertEqual(rc, 0, buf.getvalue())
            balance_doc = json.loads(buf.getvalue())
            self.assertTrue(balance_doc["ok"])
            self.assertTrue(balance_doc["balance"]["reconciliation"]["ok"])

            export_path = str(Path(tmpdir) / "trace_with_orders.json")
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = cli_main(base + ["dump-ledger", "--out", export_path])
            self.assertEqual(rc, 0, buf.getvalue())
            envelope = json.loads(Path(export_path).read_text(encoding="utf-8"))
            self.assertIn("order_fulfillment", envelope["ledger_body"])
            self.assertGreaterEqual(len(envelope["ledger_body"]["order_fulfillment"]["orders"]), 1)
            self.assertTrue(envelope["sha256_seal"])


def _cents(money_cny: str) -> int:
    return int(Decimal(money_cny) * 100)


if __name__ == "__main__":
    unittest.main()
