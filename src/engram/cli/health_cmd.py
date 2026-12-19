"""Read-only operational health summary."""
from __future__ import annotations

from ..health import report
from .common import _external_parents, _print_json


def register_health(sub):
    parser = sub.add_parser(
        "health", help="read-only full ledger verification and derived/outbox status; no repairs")
    parser.add_argument("--ledger", default="ledger")
    parser.add_argument("--derived-root", default=None)
    parser.add_argument("--external-parent", action="append", default=[],
                        help="allowed pre-migration parent id (repeatable or comma-separated)")
    parser.add_argument("--format", choices=("json", "text"), default="json")


def run_health(args, led, parser, ai_config=None):
    result = report(led, args.derived_root, external_parents=_external_parents(args))
    if args.format == "json":
        _print_json(result, pretty=True)
    else:
        print(f"health: {result['status']} (read-only; full ledger verify)")
        for name, check in result["checks"].items():
            print(f"- {name}: {check['status']} — {check['impact']}")
            for problem in check.get("problems", []):
                print(f"  problem: {problem}")
            if check.get("reason"):
                print(f"  reason: {check['reason']}")
            if check.get("next_step"):
                print(f"  next: {check['next_step']}")
        print("Not checked: " + ", ".join(result["not_checked"]))
        print(result["consistency"])
    if result["status"] == "error":
        raise SystemExit(1)


PARSERS = {"health": register_health}
RUNS = {"health": run_health}
