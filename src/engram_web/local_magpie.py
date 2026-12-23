"""Register or run a loopback-only Web instance for this user's Magpie."""

import argparse
import errno
import json
import os
import secrets
import socket
import sys
import tempfile
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import uvicorn

from engram.paths import byte_lock, config_path

from .app import create_app


def publish(path, data):
    fd, temp = tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf8") as file:
            json.dump(data, file)
        os.replace(temp, path)
    finally:
        Path(temp).unlink(missing_ok=True)


def startup_status(base, stage, port, message):
    """Publish only fixed startup messages, never paths, CLI output or credentials."""
    status = base / "bootstrap-status.json"
    try:
        try:
            previous = json.loads(status.read_text("utf8"))
        except (ValueError, OSError):
            previous = {}
        if not isinstance(previous, dict):
            previous = {}
        stamp = datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        line = f"{stamp} [{stage}] {message}"
        history = previous.get("log")
        previous.update(
            schema=1, stage=stage, port=port, time=stamp,
            log=(history[-59:] if isinstance(history, list) else []) + [line],
        )
        publish(status, previous)
        with (base / "bootstrap.log").open("a", encoding="utf8") as log:
            log.write(line + "\n")
    except OSError:
        pass  # A diagnostics write must not prevent a healthy service from starting.


def bind_loopback(sock, port, *, auto_dir=None):
    """Allow POSIX restarts without sharing a port with a live listener."""
    address = ("127.0.0.1", port)
    if os.name == "posix":
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    # An older Linux release didn't set SO_REUSEADDR. Its closing connections
    # may still reserve the paired port for about one minute during an upgrade.
    deadline = time.monotonic() + 75
    waiting = False
    while True:
        try:
            sock.bind(address)
            return
        except OSError as exc:
            if (exc.errno != errno.EADDRINUSE or not sys.platform.startswith("linux")
                    or not port or auto_dir is None or time.monotonic() >= deadline):
                raise
            with socket.socket() as probe:
                probe.settimeout(0.5)
                if probe.connect_ex(address) != errno.ECONNREFUSED:
                    raise  # Someone is listening. Never stop them or silently change ports.
            if not waiting:
                startup_status(auto_dir, "waiting-for-port", port, "旧连接尚未释放端口，正在原端口重试，最长 75 秒")
                waiting = True
            time.sleep(1)


def capture(ledger, config=None):
    from engram.machine_config import space_config
    """Accept a single event on stdin while the web snapshot is still loading."""
    from .api.center import Event, bridge_scope
    from .core.center import Center
    from .core.gateway_evidence import capture as capture_turn

    event = Event.model_validate_json(sys.stdin.buffer.read(160 * 1024))
    from .core.spaces import authorize, identity, owner_name, user_folder

    authorize(event.key)
    identity(event.key_name)
    global_options = ledger.parent / ".engram-global-options.json"
    if event.key_name != owner_name(ledger):
        ledger = user_folder(ledger, event.key_name) / "ledger"
        config = space_config(ledger.parent)
    center = Center(SimpleNamespace(ledger_dir=ledger, config_path=config or config_path(),
                                    global_options_path=global_options))
    scope = bridge_scope(center, event)
    result, source = capture_turn(center, event, scope)
    center.track_gateway("capture", scope, result, source)
    if result == "full":
        raise SystemExit(1)
    center.put("last", str(int(time.time())))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ledger", type=Path)
    parser.add_argument("--port", type=int, default=8321)
    parser.add_argument("--probe", help="Only handle this exact synthetic query for diagnostics")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--enable-auto", action="store_true")
    mode.add_argument("--disable-auto", action="store_true")
    mode.add_argument("--auto", action="store_true")
    mode.add_argument("--capture", metavar="PROFILE")
    args = parser.parse_args()
    base = Path.home() / ".config" / "engram"
    base.mkdir(parents=True, exist_ok=True, mode=0o700)
    auto = base / "magpie-auto.json"
    path = base / "magpie-local.json"
    if args.disable_auto:
        auto.unlink(missing_ok=True)
        return
    profile = None
    config = None
    if args.auto or args.capture:
        settings = json.loads(auto.read_text(encoding="utf8"))
        args.ledger = Path(settings["ledger"])
        args.port = settings["port"]
        config = Path(settings["config"])
        profile = settings["profile"]
    else:
        config = config_path()
    os.environ["ENGRAM_CONFIG_PATH"] = str(config)
    if not args.ledger or not args.ledger.is_dir():
        parser.error("ledger directory not found")
    if args.capture:
        if args.capture != profile:
            parser.error("local profile changed")
        capture(args.ledger, config)
        return
    if args.enable_auto:
        if args.probe or not 1 <= args.port <= 65535:
            parser.error("automatic mode needs a fixed port and no probe")
        publish(
            auto,
            {
                "python": sys.executable,
                "ledger": str(args.ledger.resolve()),
                "config": str(config.resolve()),
                "port": args.port,
                "profile": secrets.token_hex(16),
                "panelKey": secrets.token_hex(32),
                "managerKey": secrets.token_hex(32),
            },
        )
        return
    try:
        with byte_lock(base / "magpie-local.lock", timeout=0):
            while True:
                next_ledger = serve(args, path, profile, config)
                if not next_ledger:
                    break
                args.ledger = next_ledger
                profile = json.loads(auto.read_text("utf8"))["profile"]
    except TimeoutError:
        if not args.auto:
            raise


def serve(args, path, profile, config):
    with socket.socket() as sock:
        bind_loopback(sock, args.port, auto_dir=path.parent if profile else None)
        port = sock.getsockname()[1]
        token = secrets.token_hex(32)
        os.environ["ENGRAM_BRIDGE_TOKEN"] = token
        app = create_app(args.ledger, config_path=config)
        if profile:
            paired = json.loads((path.parent / "magpie-auto.json").read_text("utf8"))
            app.state.magpie_panel_key = paired.get("panelKey", "")
            app.state.manager_key = paired.get("managerKey", "")
            app.state.first_run = paired.get("first", False)
            # Completing gateway onboarding does not select a local restore folder.
            app.state.local_pending = paired.get("local_pending", app.state.first_run)
            setup_lock = threading.RLock()

            def finish_setup(*, local=True):
                with setup_lock:
                    pending = not local and app.state.local_pending
                    publish(path.parent / "magpie-auto.json", dict(paired, first=False, local_pending=pending))
                    app.state.first_run = False
                    app.state.local_pending = pending

            def switch_ledger(target):
                from engram.machine_config import set_memory_root
                with setup_lock:
                    if getattr(app.state, "next_ledger", None):
                        raise ValueError("正在切换目录")
                    set_memory_root(config, target)
                    paired["ledger"] = str(target)
                    paired["profile"] = secrets.token_hex(16)
                    finish_setup()
                    app.state.next_ledger = target
                threading.Timer(0.5, lambda: setattr(server, "should_exit", True)).start()

            app.state.finish_setup = finish_setup
            app.state.switch_ledger = switch_ledger
        cfg = {
            "port": port,
            "token": token,
            "pid": os.getpid(),
            "probe": args.probe,
            "profile": profile,
            "version": os.environ.get("ENGRAM_PLUGIN_VERSION", ""),
        }

        class Server(uvicorn.Server):
            async def startup(self, sockets=None):
                await super().startup(sockets)
                if self.started:
                    publish(path, cfg)
                    if sys.stdout:
                        print(f"Engram local bridge http://127.0.0.1:{port}", flush=True)

        try:
            server = Server(
                uvicorn.Config(
                    app,
                    host="127.0.0.1",
                    port=port,
                    log_level="warning",
                    timeout_graceful_shutdown=2,
                )
            )
            server.run(sockets=[sock])
        finally:
            if path.exists() and json.loads(path.read_text(encoding="utf8")) == cfg:
                path.unlink()
        return getattr(app.state, "next_ledger", None)


if __name__ == "__main__":
    main()
