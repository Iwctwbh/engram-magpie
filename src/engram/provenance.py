"""Caller identity at the CLI boundary, separate from semantic payloads."""
import json
import os
import re
import socket
import sys
import unicodedata
import uuid
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path

from .paths import config_path

writer_context = ContextVar("writer_context", default=None)

_REASONING_EFFORTS = frozenset({
    "none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra",
})


def validate_writer_identity(agent=None, model=None, reasoning_effort=None):
    """Validate and normalize a host-agnostic AI writer identity.

    ``model/effort`` remains accepted as a compatibility input, but provenance
    stores model and effort separately. An entirely absent identity is allowed
    for human/operator CLI use; a partially declared AI identity is rejected.
    """
    agent = agent.strip() if isinstance(agent, str) else ""
    model = model.strip() if isinstance(model, str) else ""
    effort = (reasoning_effort.strip().casefold()
              if isinstance(reasoning_effort, str) else "")
    if not agent and not model and not effort:
        return "", "", ""
    if not agent:
        raise ValueError("writer provenance requires --agent")
    if not model:
        raise ValueError(
            "writer provenance requires --model and --reasoning-effort")
    base, separator, suffix = model.rpartition("/")
    combined_effort = suffix.casefold() if separator else ""
    if combined_effort in _REASONING_EFFORTS:
        if effort and effort != combined_effort:
            raise ValueError("reasoning effort conflicts with --model suffix")
        model, effort = base, combined_effort
    if effort not in _REASONING_EFFORTS:
        allowed = ", ".join(sorted(_REASONING_EFFORTS))
        raise ValueError(
            "writer identity needs the host-reported reasoning effort via"
            " --reasoning-effort (use 'none' when the host has no reasoning"
            f" control); allowed values: {allowed}")
    return agent, model, effort


def machine_slug(device: str) -> str:
    """Return a readable, portable fragment derived from a device name."""
    normalized = unicodedata.normalize("NFKD", device).encode(
        "ascii", "ignore").decode("ascii").lower()
    return re.sub(r"[^a-z0-9]+", "-", normalized).strip("-")[:48] or "machine"


def new_machine_id(device: str, *, suffix: str | None = None) -> str:
    """Create ``m-<device>-<random>`` once; callers persist the result."""
    suffix = suffix or uuid.uuid4().hex[:6]
    return f"m-{machine_slug(device)}-{suffix.lower()}"


def existing_machine_ids(ledger_dir, device: str) -> list[str]:
    """Find identities that may already represent this named device."""
    if ledger_dir is None:
        return []
    ledger_dir = Path(ledger_dir)
    if not ledger_dir.is_dir():
        return []
    prefix = f"m-{machine_slug(device)}"
    found: set[str] = set()
    for path in sorted(ledger_dir.glob("*.jsonl")):
        for line in path.read_text(encoding="utf-8-sig").splitlines():
            if not line.strip():
                continue
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue  # a crash tail is repair's concern, not identity setup
            provenance = event.get("provenance")
            if not isinstance(provenance, dict):
                continue
            machine_id = provenance.get("machine_id")
            same_name = str(provenance.get("device", "")).casefold() == \
                device.casefold()
            name_shaped = isinstance(machine_id, str) and (
                machine_id == prefix or machine_id.startswith(prefix + "-"))
            if isinstance(machine_id, str) and (same_name or name_shaped):
                found.add(machine_id)
    return sorted(found)


def _select_machine_id(candidates: list[str], device: str) -> str | None:
    """Interactively select an old identity; blank means a different device."""
    if not sys.stdin.isatty():
        joined = ", ".join(candidates)
        raise RuntimeError(
            f"machine identity needs confirmation for {device!r}; existing: "
            f"{joined}. Set machine_id in the local config or ENGRAM_MACHINE_ID "
            "to reuse one, or choose a new explicit id")
    print(f"Existing machine identity found for {device}: ", file=sys.stderr)
    for index, machine_id in enumerate(candidates, 1):
        print(f"  {index}. {machine_id}", file=sys.stderr)
    answer = input(
        "Same machine? Enter its number to reuse it; press Enter for a new ID: "
    ).strip()
    if not answer:
        return None
    if answer.isdigit() and 1 <= int(answer) <= len(candidates):
        return candidates[int(answer) - 1]
    raise ValueError("invalid machine selection")


@contextmanager
def config_lock(path=None):
    """Serialize config read-modify-write operations across processes."""
    from .paths import byte_lock

    target = config_path(path)
    lock = target.with_name(f".{target.name}.lock")
    with byte_lock(lock, busy="config"):
        yield target


def register_writer_profile(path=None, *, agent=None, model=None,
                            reasoning_effort=None,
                            ledger_dir=None, machine_selector=None) -> Path:
    """Remember a caller-declared writer locally, without choosing defaults.

    The registry is informational: the actual event identity still comes from
    this invocation's ``--agent``/``--model`` arguments.  This avoids stale
    attribution when several agents share one machine and one config file.
    """
    target = config_path(path)
    agent = agent.strip() if isinstance(agent, str) else ""
    model = model.strip() if isinstance(model, str) else ""
    effort = (reasoning_effort.strip().casefold()
              if isinstance(reasoning_effort, str) else "")
    if not agent:
        return target

    from .paths import atomic_write_text

    with config_lock(target):
        if target.exists():
            data = json.loads(target.read_text(encoding="utf-8-sig"))
            if not isinstance(data, dict):
                raise ValueError(f"{target.name} must contain an object")
        else:
            data = {}
        changed = False

        # Self-heal old configs with a readable but collision-safe identity.
        # A lost config may belong to a device already represented in the
        # shared Hub: never silently create a second identity in that case.
        if not data.get("machine_id") and not os.environ.get("ENGRAM_MACHINE_ID"):
            device = str(data.get("device") or socket.gethostname()).strip()
            candidates = existing_machine_ids(ledger_dir, device)
            selector = machine_selector or _select_machine_id
            selected = selector(candidates, device) if candidates else None
            data["machine_id"] = selected or new_machine_id(device)
            data.setdefault("device", device)
            changed = True

        profiles = data.get("writer_profiles")
        if profiles is None:
            profiles = {}
            data["writer_profiles"] = profiles
            changed = True
        if not isinstance(profiles, dict):
            raise TypeError(f"{target.name} writer_profiles must be an object")
        profile = profiles.get(agent)
        if profile is None:
            profile = {"models": []}
            profiles[agent] = profile
            changed = True
        if not isinstance(profile, dict):
            raise TypeError(f"writer profile {agent!r} must be an object")
        models = profile.get("models")
        if models is None:
            models = []
            profile["models"] = models
            changed = True
        if not isinstance(models, list) or any(
                not isinstance(value, str) for value in models):
            raise ValueError(f"writer profile {agent!r} models must be a string list")
        if model and model not in models:
            models.append(model)
            changed = True
        if model and effort:
            efforts = profile.get("reasoning_efforts")
            if efforts is None:
                efforts = {}
                profile["reasoning_efforts"] = efforts
                changed = True
            if not isinstance(efforts, dict):
                raise ValueError(
                    f"writer profile {agent!r} reasoning_efforts must be an object")
            observed = efforts.get(model)
            if observed is None:
                observed = []
                efforts[model] = observed
                changed = True
            if not isinstance(observed, list) or any(
                    not isinstance(value, str) for value in observed):
                raise ValueError(
                    f"writer profile {agent!r} effort list must contain strings")
            if effort not in observed:
                observed.append(effort)
                changed = True

        if changed:
            atomic_write_text(target, json.dumps(
                data, ensure_ascii=False, indent=2) + "\n")
    return target


def from_config(path=None, *, agent=None, model=None, reasoning_effort=None):
    path = config_path(path)
    data = json.loads(path.read_text(encoding="utf-8-sig")) if path.exists() else {}
    result = {}
    for key in ("device", "machine_id"):
        value = os.environ.get("ENGRAM_" + key.upper()) or data.get(key)
        if isinstance(value, str) and value.strip():
            result[key] = value.strip()
    for key, value in (("agent", agent), ("model", model)):
        if isinstance(value, str) and value.strip():
            result[key] = value.strip()
    if isinstance(reasoning_effort, str) and reasoning_effort.strip():
        result["reasoning_effort"] = reasoning_effort.strip().casefold()
    return result
