"""python -m engram_web — serve the animated web surface."""
from __future__ import annotations

import argparse
from pathlib import Path


def configure_parser(ap) -> None:
    """Register the server-web arguments on any argparse parser — the CLI's
    `engram serve` subcommand and `python -m engram_web` share this one
    definition so the two entry points can never drift."""
    ap.add_argument("--ledger", default=None,
                    help="ledger directory (default: ./ledger;"
                         " --demo uses ./.demo-ledger)")
    ap.add_argument("--derived-root", default=None,
                    help="derived artifacts root (default:"
                         " <ledger-parent>/.cache/engram) — the server"
                         " reads packages/vectors ONLY from here, never"
                         " from the ledger directory")
    ap.add_argument("--demo", action="store_true",
                    help="generate + serve the synthetic demo ledger")
    ap.add_argument("--force-demo", action="store_true",
                    help="regenerate the demo ledger even if it exists")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8321)


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(
        prog="engram-web",
        description="Local animated web surface over an engram ledger")
    configure_parser(ap)
    args = ap.parse_args(argv)

    ledger = Path(args.ledger or ("ledger" if not args.demo else ".demo-ledger"))
    if args.demo or args.force_demo:
        from .demo import build
        if args.force_demo:
            for f in ledger.glob("*.jsonl"):
                f.unlink()
        existing = list(ledger.glob("*.jsonl"))
        if not existing or args.force_demo:
            info = build(ledger)
            print(f"demo ledger built: {info}")
    elif not ledger.exists():
        raise SystemExit(f"ledger directory not found: {ledger}")

    import uvicorn

    from .app import create_app
    app = create_app(ledger, derived_root=args.derived_root)
    print(f"engram server-web: http://{args.host}:{args.port}"
          f"  ledger={ledger}")
    uvicorn.run(app, host=args.host, port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
