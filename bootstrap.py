"""Pair the Python runtime with this user’s local Magpie plugin."""

import json
import os
import secrets
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
PACKAGE = ROOT if (ROOT / "src").is_dir() else ROOT.parents[1]
sys.path.insert(0, str(PACKAGE / "src"))

from engram.paths import byte_lock, machine_path
from engram.machine_config import migrate, raw, set_memory_root
from engram_web.api.storage import default_ledger
from engram_web.local_magpie import main, publish


def pair(root, data):
    cli = (
        (shutil.which("magpie.com") if os.name == "nt" else None)
        or shutil.which("magpie")
        or (
            str(Path(os.environ.get("LOCALAPPDATA", "")) / "Programs" / "magpie" / "magpie.com")
            if os.name == "nt"
            else str(Path.home() / ".local/bin/magpie")
        )
    )

    def run(*args):
        p = subprocess.run(
            [cli, "plugin", *args],
            capture_output=True,
            check=False,
            timeout=20,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        if p.returncode:
            raise ValueError("Magpie CLI failed")
        return p.stdout.decode("utf8")

    result = json.loads(run("list", "--json"))
    entries = result.get("plugins", []) if isinstance(result, dict) else result
    # Git packages are listed by their install spec. Match Magpie's actual
    # loaded hook path, never hand a manager key to a name-only match.
    loaded = result.get("loaded", []) if isinstance(result, dict) else []
    hook = (root / "engram.hooks.mjs").resolve()
    specs = {item["spec"] for item in loaded or []
             if any(Path(file).resolve() == hook for file in item.get("files") or [])}
    # Some Magpie releases omit files for Git packages. Verify the Bun
    # install directory and its exact dependency spec before pairing.
    if PACKAGE.parent.name == "node_modules":
        manifest = json.loads((PACKAGE / "package.json").read_text("utf8"))
        deps = json.loads((PACKAGE.parent.parent / "package.json").read_text("utf8"))
        spec = deps.get("dependencies", {}).get(PACKAGE.name)
        if manifest["name"] == PACKAGE.name and spec:
            specs.add(spec)
    for entry in entries or []:
        spec = entry["spec"]
        if entry.get("off") or (spec not in specs and (not Path(spec).is_absolute() or Path(spec).resolve() not in (root, PACKAGE))):
            continue
        options = entry.get("options") or {}
        wanted = {
            **options,
            "gatewayTimeoutMs": 8000,
            "managerKey": data["managerKey"],
            "panelKey": data["panelKey"],
            "port": data["port"],
        }
        if wanted != options:
            run("options", spec, json.dumps(wanted))
        return True
    return False


def bootstrap():
    base = Path.home() / ".config" / "engram"
    base.mkdir(parents=True, exist_ok=True)
    path = base / "magpie-auto.json"
    try:
        with byte_lock(base / "bootstrap.lock", timeout=0):
            if path.exists():
                data = json.loads(path.read_text("utf8"))
            else:
                config = migrate(machine_path(), base / "config.local.json")
                memory = raw(config).get("memory_root")
                ledger = Path(memory) / "ledger" if memory and Path(memory).is_absolute() else default_ledger()
                ledger.mkdir(parents=True, exist_ok=True)
                with socket.socket() as sock:
                    try:
                        sock.bind(("127.0.0.1", 8321))
                    except OSError:
                        sock.bind(("127.0.0.1", 0))
                    port = sock.getsockname()[1]
                data = {
                    "ledger": str(ledger),
                    "config": str(base / "config.local.json"),
                    "port": port,
                    "profile": secrets.token_hex(16),
                    "first": True,
                }
            data["config"] = str(migrate(machine_path(), Path(data["config"])))
            if not raw(machine_path()).get("memory_root"):
                set_memory_root(machine_path(), Path(data["ledger"]))
            data.setdefault("managerKey", secrets.token_hex(32))
            data.setdefault("panelKey", secrets.token_hex(32))
            data.pop("backend", None)
            data["python"] = sys.executable
            data["entry"] = str(ROOT / "bootstrap.py")
            publish(path, data)
            paired = False
            for _ in range(5):
                try:
                    if pair(ROOT, data):
                        paired = True
                        break
                except (OSError, ValueError, subprocess.SubprocessError):
                    pass
                time.sleep(1)
            final_status = {"stage": "paired" if paired else "pairing-failed", "port": data["port"]}
            # Keep the installer diagnostics and its log history. The page
            # reads the progress asset, while this file remains useful to
            # service/API clients after Python takes over.
            status_path = base / "bootstrap-status.json"
            try:
                previous = json.loads(status_path.read_text("utf8"))
            except (OSError, ValueError):
                previous = {"schema": 1, "log": []}
            if not isinstance(previous, dict):
                previous = {"schema": 1, "log": []}
            previous.update(final_status)
            previous["schema"] = 1
            previous.setdefault("log", [])
            publish(status_path, previous)
    except TimeoutError:
        return
    sys.argv[1:] = ["--auto"]
    main()


def repair_pair():
    base = Path.home() / ".config" / "engram"
    path = base / "magpie-auto.json"
    try:
        data = json.loads(path.read_text("utf8"))
        return 0 if pair(ROOT, data) else 1
    except (OSError, ValueError, subprocess.SubprocessError):
        return 1


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--repair-pair":
        raise SystemExit(repair_pair())
    if len(sys.argv) > 1:
        main()
    else:
        bootstrap()
