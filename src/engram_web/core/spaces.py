"""Route authenticated Magpie key names to persistent, separate memory spaces."""

import hashlib
import json
import os
import re
import threading
from pathlib import Path

from engram.machine_config import space_config
from engram.paths import atomic_write_text


def authorize(key: str) -> None:
    # Only trusted Magpie hook metadata supplies this ID. Never use a key as a path.
    if not re.fullmatch(r"[^\s,\x00-\x1f\x7f]{1,160}", key) or key.startswith(
        ("sk-", "github_pat_")
    ):
        raise ValueError("无效的网关 Key ID")
    allowed = os.getenv("ENGRAM_MAGPIE_KEYS", "").strip()
    if allowed and key not in {part.strip() for part in allowed.split(",")}:
        raise ValueError("网关 Key 未授权")


def identity(name: str) -> str:
    # Domain separation prevents a name matching an old key ID from taking its data.
    if (
        not isinstance(name, str)
        or not name
        or len(name) > 240
        or name != name.strip()
        or not name.isprintable()
        or name.startswith(("sk-", "github_pat_"))
    ):
        raise ValueError("无效的网关密钥名称")
    return hashlib.sha256(b"magpie-name-v1\0" + name.encode()).hexdigest()


def owner_name(ledger):
    ledger = ledger.resolve()
    root = ledger.parent / ".engram-users"
    if not root.exists():
        return ""
    marker = private_dir(root) / "owner.json"
    if marker.is_symlink():
        raise ValueError("账本归属禁止使用链接")
    if not marker.exists():
        return ""
    data = json.loads(marker.read_text("utf8"))
    if data["ledger"] != ledger.name:
        return ""
    identity(data["name"])
    return data["name"]


def bind_owner(ledger, name):
    ledger = ledger.resolve(strict=True)
    uid = identity(name)
    root = private_dir(ledger.parent / ".engram-users")
    marker = root / "owner.json"
    if owner_name(ledger) == name:
        return
    if marker.exists() or (root / uid).exists():
        raise ValueError("已有归属或同名独立空间，拒绝覆盖")
    with marker.open("x", encoding="utf8") as f:
        json.dump({"ledger": ledger.name, "name": name}, f)


def private_dir(path):
    path.mkdir(mode=0o700, exist_ok=True)
    if path.is_symlink() or path.resolve() != path:
        raise ValueError("记忆空间禁止使用链接目录")
    return path


def user_folder(ledger: Path, name: str) -> Path:
    uid = identity(name)
    root = private_dir(ledger.resolve().parent / ".engram-users")
    folder = private_dir(root / uid)
    private_dir(folder / "ledger")
    metadata = folder / "identity.json"
    if not metadata.exists():
        atomic_write_text(metadata, json.dumps({"name": name}))
    if metadata.is_symlink() or json.loads(metadata.read_text("utf8"))["name"] != name:
        raise ValueError("记忆空间标识不一致")
    return folder


class Spaces:
    def __init__(self, ledger, factory, start, stop):
        self.ledger = ledger
        self.owner = owner_name(ledger)
        self.factory, self.start, self.stop = factory, start, stop
        self.lock = threading.RLock()
        self.apps = {}
        self.closed = False

    def load(self):
        root = self.ledger.resolve().parent / ".engram-users"
        if not root.exists():
            return
        private_dir(root)
        for path in root.glob("*/identity.json"):
            try:
                if path.is_symlink() or path.parent.resolve() != path.parent:
                    continue
                name = json.loads(path.read_text("utf8"))["name"]
                if identity(name) == path.parent.name and name != self.owner:
                    self._open(name)
            except (OSError, ValueError, KeyError, TypeError):
                # Legacy ID-only directories cannot prove name ownership.
                continue

    def for_key(self, key, name, local):
        authorize(key)
        identity(name)
        if name == self.owner:
            return local
        return self._open(name)

    def _open(self, name):
        uid = identity(name)
        with self.lock:
            if self.closed:
                raise ValueError("记忆服务已停止")
            if uid not in self.apps:
                folder = user_folder(self.ledger, name)
                app = self.factory(
                    folder / "ledger", config_path=space_config(folder), space_id=uid
                )
                app.state.global_options_path = self.ledger.resolve().parent / ".engram-global-options.json"
                app.state.user_name = name
                self.start(app)
                self.apps[uid] = app
            return self.apps[uid]

    def open_name(self, name):
        """Open an administrator-selected gateway identity on demand.

        This creates only the local runtime directory. The identity and its
        sync branch already belong to Magpie and are never registered here.
        """
        identity(name)
        if name == self.owner:
            return identity(name)
        self._open(name)
        return identity(name)

    def choices(self):
        with self.lock:
            return [{"id": uid, "label": app.state.user_name} for uid, app in self.apps.items()]

    def get(self, uid):
        with self.lock:
            return self.apps.get(uid)

    def close(self):
        with self.lock:
            self.closed = True
            for app in self.apps.values():
                app.state.center.halt.set()
            for app in self.apps.values():
                self.stop(app)
            self.apps.clear()
