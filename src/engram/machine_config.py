"""Machine settings shared by the CLI, web service and Magpie."""
import copy
import json
import os
import re
import secrets
from pathlib import Path

from . import paths
from .provenance import config_lock


def managed(path):
    return path is not None and (path == paths.machine_path() or (
        path.name == "config.json" and path.parent.parent.name == ".engram-users"))


def raw(path):
    return json.loads(path.read_text("utf-8-sig")) if path.exists() else {}


def _entries(data):
    if data.get("ai"):
        yield "ai", data["ai"]
    for item in data.get("connections", []):
        yield "connection:" + item["id"], item


def _file(path, token):
    if not re.fullmatch("[a-f0-9]{32}", token):
        raise ValueError("Invalid credentials reference")
    return path.with_name("credentials-" + token + ".json")


def hydrate(path, data):
    token = data.get("credentials_id")
    if managed(path) and token:
        keys = json.loads(_file(path, token).read_text("utf8"))
        for name, entry in _entries(data):
            saved = keys.get(name)
            if saved and entry.get("base_url") == saved["base_url"]:
                entry["api_key"] = saved["api_key"]
    return data


def _write(path, data):
    paths.atomic_write_text(path, json.dumps(data, ensure_ascii=False, indent=2) + "\n")


def save(path, data):
    """Caller holds config_lock. Publish the credential snapshot before its reference."""
    if not managed(path):
        return _write(path, data)
    data = copy.deepcopy(data)
    keys = {}
    for name, entry in _entries(data):
        key = entry.pop("api_key", None)
        if key:
            keys[name] = {"api_key": key, "base_url": entry.get("base_url")}
    old = data.pop("credentials_id", None)
    if keys:
        if old and raw(_file(path, old)) == keys:
            data["credentials_id"] = old
        else:
            data["credentials_id"] = secrets.token_hex(16)
            _write(_file(path, data["credentials_id"]), keys)
    _write(path, data)
    if old and old != data.get("credentials_id"):
        try:
            _file(path, old).unlink(missing_ok=True)
        except OSError:
            pass


def migrate(target, legacy):
    if not target.exists() and legacy != target and legacy.is_file():
        with config_lock(target):
            if not target.exists():
                save(target, raw(legacy))
    return target


def set_memory_root(path, ledger):
    if managed(path):
        with config_lock(path):
            data = raw(path)
            data["memory_root"] = str(ledger.parent)
            _write(path, data)


def space_config(folder):
    return migrate(folder / "config.json", folder / "config.local.json")


def ledger_setting(path, ledger, key, value=None, *, initialize=False):
    """Keep sync approval and automation scoped to the selected physical ledger."""
    scope = os.path.normcase(str(Path(ledger).resolve()))
    def lookup(data):
        return data.setdefault("ledgers", {}).setdefault(scope, {})
    if value is None:
        record = lookup(raw(path))
        if key not in record:
            return None
        return json.dumps(record[key]) if key == "options" else record[key]
    with config_lock(path):
        data = raw(path)
        record = lookup(data)
        if not initialize or key not in record:
            record[key] = json.loads(value) if key == "options" else value
            _write(path, data)
