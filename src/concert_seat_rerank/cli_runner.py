from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Sequence

from concert_seat_rerank.http_gateway import create_boxoffice_server
from concert_seat_rerank.ranker_app import ConcertRerankApp, RuntimeConfigPaths
from concert_seat_rerank.seat_bias_estimator import StaleBiasVersionError


def _print_json(data: dict[str, object]) -> None:
    print(json.dumps(data, ensure_ascii=False, indent=2, sort_keys=True))


def build_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="concert-rerank",
        description="Municipal theater near-curtain benefit ticket reranking CLI",
    )
    parser.add_argument("--db", dest="db_path", default=None, help="SQLite WAL state database path")
    parser.add_argument("--data-dir", dest="data_dir", default=None, help="Sample data directory")
    parser.add_argument("--config-dir", dest="config_dir", default=None, help="Config directory")

    sub = parser.add_subparsers(dest="action", required=True)

    p_load = sub.add_parser("load-pool", help="Initialize showtime pool and propensity model into SQLite WAL")
    p_load.add_argument("--overwrite", action="store_true", help="Reset existing database rows")

    p_rank = sub.add_parser("rerank", help="Run near-curtain reranking, diversity packing, and quota conservation")
    p_rank.add_argument("--tickets-file", default=None, help="Optional custom JSON file with showtime tickets")
    p_rank.add_argument("--reference-iso", default=None, help="Optional UTC/offset reference timestamp")
    p_rank.add_argument("--top-k", type=int, default=8, help="Maximum seats in ranked recommendation list")

    p_bias = sub.add_parser("publish-bias", help="Update position propensity model with optimistic locking")
    p_bias.add_argument("--expected-version", type=int, required=True, help="Expected propensity model version")
    p_bias.add_argument("--slot", type=int, required=True, help="Exposure slot index (>=1)")
    p_bias.add_argument("--propensity", type=float, required=True, help="Updated slot propensity in (0, 1]")
    p_bias.add_argument("--operator", default="cli_ops", help="Operator identity")

    sub.add_parser("check-traps", help="Execute built-in dirty-data and trap resilience verification")

    p_order = sub.add_parser("order-issue", help="Confirm a benefit order against the shared campaign quota balance")
    p_order.add_argument("--request-file", default=None, help="JSON file with the full order request body")
    p_order.add_argument("--ticket", default=None, help="Single ticket_id (inline shortcut)")
    p_order.add_argument("--quantity", type=int, default=1, help="Seats for the inline ticket")
    p_order.add_argument("--idempotency-key", default=None, help="Retry-safe confirmation key")
    p_order.add_argument("--order-id", default=None, help="Client order id (also used for dedupe)")
    p_order.add_argument("--batch-id", default="CLI-BATCH", help="Batch identifier shared by a release")
    p_order.add_argument("--operator", default="cli_ops", help="Operator identity")
    p_order.add_argument("--source-run-id", default=None, help="Optional rerank run id linking the recommendation")

    p_refund = sub.add_parser("order-refund", help="Refund an order and release quota back to the campaign balance")
    p_refund.add_argument("--request-file", default=None, help="JSON file with the refund request body")
    p_refund.add_argument("--order-id", default=None, help="Order id or original idempotency key")
    p_refund.add_argument("--refund-key", default=None, help="Retry-safe refund key")
    p_refund.add_argument("--reason", default="customer_refund", help="Refund reason")
    p_refund.add_argument("--operator", default="cli_ops", help="Operator identity")

    sub.add_parser("campaign-balance", help="Show shared campaign balance and per-tier quota adjudication")

    p_dump = sub.add_parser("dump-ledger", help="Inspect WAL ledger overview and write atomic JSON export")
    p_dump.add_argument("--out", required=True, help="Output file path for atomic sealed JSON export")

    p_srv = sub.add_parser("serve", help="Run standard-library HTTP API gateway")
    p_srv.add_argument("--host", default="0.0.0.0", help="Bind host")
    p_srv.add_argument("--port", type=int, default=8000, help="Bind port")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_cli_parser().parse_args(argv)
    paths = RuntimeConfigPaths.from_env(
        db_path=args.db_path,
        data_dir=args.data_dir,
        config_dir=args.config_dir,
    )
    app = ConcertRerankApp(paths)

    if args.action == "load-pool":
        state = app.initialize_pool(overwrite=args.overwrite)
        _print_json({"ok": True, "pool": state})
        return 0

    if args.action == "rerank":
        raw_tickets = None
        ref_iso = args.reference_iso
        if args.tickets_file:
            doc = json.loads(Path(args.tickets_file).read_text(encoding="utf-8"))
            raw_tickets = doc.get("tickets", [])
            ref_iso = ref_iso or doc.get("snapshot_utc")
        result = app.run_rerank(raw_tickets=raw_tickets, reference_iso=ref_iso, top_k=args.top_k)
        _print_json({"ok": True, **result})
        return 0

    if args.action == "publish-bias":
        try:
            snap = app.publish_propensity(
                expected_version=args.expected_version,
                slot_updates={args.slot: args.propensity},
                updated_by=args.operator,
            )
            _print_json({"ok": True, "bias_model": snap})
            return 0
        except StaleBiasVersionError as exc:
            _print_json({"ok": False, **exc.serialize()})
            return 3

    if args.action == "check-traps":
        report = app.verify_all_traps()
        _print_json({"ok": bool(report["all_passed"]), **report})
        return 0 if report["all_passed"] else 4

    if args.action == "order-issue":
        if args.request_file:
            body = json.loads(Path(args.request_file).read_text(encoding="utf-8"))
        elif args.ticket:
            body = {
                "ticket_id": args.ticket,
                "quantity": args.quantity,
                "idempotency_key": args.idempotency_key,
                "order_id": args.order_id,
                "batch_id": args.batch_id,
                "operator": args.operator,
                "source_run_id": args.source_run_id,
            }
            body = {k: v for k, v in body.items() if v is not None}
        else:
            _print_json({"ok": False, "error_code": "MISSING_ORDER_INPUT",
                         "message": "Provide --request-file or --ticket"})
            return 2
        try:
            receipt = app.confirm_order(body)
            _print_json({"ok": True, **receipt})
            return 0
        except Exception as exc:  # noqa: BLE001 - CLI surface maps domain errors to JSON
            serialize = getattr(exc, "serialize", None)
            _print_json({"ok": False, **(serialize() if callable(serialize) else {"error_code": "ORDER_FAILED", "message": str(exc)})})
            return 3 if getattr(exc, "http_status", 400) in (409, 404) else 2

    if args.action == "order-refund":
        if args.request_file:
            body = json.loads(Path(args.request_file).read_text(encoding="utf-8"))
        elif args.order_id:
            body = {
                "order_id": args.order_id,
                "refund_key": args.refund_key,
                "reason": args.reason,
                "operator": args.operator,
            }
            body = {k: v for k, v in body.items() if v is not None}
        else:
            _print_json({"ok": False, "error_code": "MISSING_ORDER_REF",
                         "message": "Provide --request-file or --order-id"})
            return 2
        try:
            receipt = app.refund_order(body)
            _print_json({"ok": True, **receipt})
            return 0
        except Exception as exc:  # noqa: BLE001
            serialize = getattr(exc, "serialize", None)
            _print_json({"ok": False, **(serialize() if callable(serialize) else {"error_code": "REFUND_FAILED", "message": str(exc)})})
            return 3 if getattr(exc, "http_status", 400) in (409, 404) else 2

    if args.action == "campaign-balance":
        balance = app.order_campaign_balance()
        _print_json({"ok": True, "balance": balance})
        return 0

    if args.action == "dump-ledger":
        export_info = app.export_ledger_snapshot(args.out)
        overview = app.ledger.overview().as_record()
        _print_json({"ok": bool(export_info["seal_verified"]), "overview": overview, "export": export_info})
        return 0 if export_info["seal_verified"] else 5

    if args.action == "serve":
        server = create_boxoffice_server(args.host, args.port, paths=paths)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
        return 0

    return 1


if __name__ == "__main__":
    sys.exit(main())
