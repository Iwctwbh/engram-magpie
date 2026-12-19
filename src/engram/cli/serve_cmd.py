"""`engram serve` — forwards to the server-web surface (optional [web] extra).

The six shared arguments are registered by engram_web itself
(``configure_parser``) so the CLI and ``python -m engram_web`` can never
drift apart. A web-less install gets a parse-compatible minimal copy so
the honest "needs the extra" error still fires at run time."""
from __future__ import annotations


def register_serve(sub):
    p_serve = sub.add_parser(
        "serve", help="start the server-web surface (optional [web] extra)")
    try:
        from engram_web.__main__ import configure_parser
    except ImportError:
        # degraded copy: parse-compatible, run_serve raises the honest error
        p_serve.add_argument("--ledger", default=None)
        p_serve.add_argument("--derived-root", default=None)
        p_serve.add_argument("--demo", action="store_true")
        p_serve.add_argument("--force-demo", action="store_true")
        p_serve.add_argument("--host", default="127.0.0.1")
        p_serve.add_argument("--port", type=int, default=8321)
        return
    configure_parser(p_serve)


def run_serve(args, led, parser, ai_config=None):
    try:
        from engram_web.__main__ import main as serve_main
    except ImportError as exc:
        raise SystemExit(
            "server-web needs the optional extra:"
            " pip install -e \".[web]\"") from exc
    serve_args: list[str] = []
    if args.demo:
        serve_args.append("--demo")
    if args.force_demo:
        serve_args.append("--force-demo")
    if args.ledger:
        serve_args += ["--ledger", args.ledger]
    if args.derived_root:
        serve_args += ["--derived-root", args.derived_root]
    serve_args += ["--host", args.host, "--port", str(args.port)]
    serve_main(serve_args)


PARSERS = {"serve": register_serve}
RUNS = {"serve": run_serve}

