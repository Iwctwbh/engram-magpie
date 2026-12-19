"""Print a single-use, short-lived local management link. Run as the gateway OS user."""

import hmac
import json
import secrets
import time
from pathlib import Path


def admin_link():
    base = Path.home() / ".config" / "engram"
    config = json.loads((base / "magpie-auto.json").read_text("utf8"))
    key = config["managerKey"]
    port = config["port"]
    payload = str(int(time.time())) + "." + secrets.token_hex(16)
    signature = hmac.digest(key.encode(), payload.encode(), "sha256").hex()
    return f"http://127.0.0.1:{port}/magpie/app/#{payload}.{signature}"


if __name__ == "__main__":
    import argparse
    import sys

    parser = argparse.ArgumentParser()
    parser.add_argument("--bind-owner", metavar="NAME")
    args = parser.parse_args()
    if args.bind_owner is None:
        print(admin_link())
    else:
        root = Path(__file__).resolve().parent
        sys.path.insert(0, str(root / "src" if (root / "src").is_dir() else root.parents[1] / "src"))
        from engram_web.core.spaces import bind_owner

        cfg = json.loads((Path.home() / ".config/engram/magpie-auto.json").read_text("utf8"))
        bind_owner(Path(cfg["ledger"]), args.bind_owner)
        print("已绑定本机账本，请重启插件。")
