"""Dream package publication — files land as atomics, current.json flips LAST."""
from __future__ import annotations

import json
from pathlib import Path

from .. import paths

# ------------------------------------------------------------- publish

def write_view_and_flip(droot: Path, pkg_id: str, memory_md: str,
                        l2: dict | None, pointer: dict) -> dict:
    """Write the L2 request + Memory.md view, then flip current.json LAST
    (PLAN P0-D: the web follows this pointer only — it never guesses
    "latest" by filename order). The package file itself must already be
    durable. Shared by publish_package and the DeepDream flip."""
    pkg_dir = Path(droot) / "packages"
    pkg_dir.mkdir(parents=True, exist_ok=True)
    l2_path = None
    if l2 is not None:
        l2_path = pkg_dir / f"{pkg_id}.l2-request.json"
        paths.atomic_write_text(
            l2_path, json.dumps(l2, ensure_ascii=False, indent=2))
    md_path = paths.atomic_write_text(Path(droot) / "views" / "Memory.md",
                                      memory_md)
    current_path = paths.atomic_write_text(
        pkg_dir / "current.json",
        json.dumps(pointer, ensure_ascii=False, indent=2))
    return {"current": str(current_path), "memory": str(md_path),
            "l2_request": str(l2_path) if l2_path else None}


def publish_package(droot: Path, pkg: dict, l2: dict | None,
                    memory_md: str, provenance: dict | None = None) -> dict:
    """Write package (+ L2 request) + view, then flip current.json LAST.
    Returns the published paths."""
    pkg_dir = Path(droot) / "packages"
    pkg_dir.mkdir(parents=True, exist_ok=True)
    pkg_path = pkg_dir / f"{pkg['id']}.json"
    paths.atomic_write_text(pkg_path,
                            json.dumps(pkg, ensure_ascii=False, indent=2))

    pointer = {"schema_version": 2, "package": pkg_path.name,
               "content_digest": pkg["content_digest"],
               "semantic_input_digest": pkg.get("semantic_input_digest"),
               "algorithm_version": pkg["algorithm_version"]}
    # Full ledger identity is pointer/run provenance only.  It can advance
    # when a journal event arrives without changing this package's content.
    if provenance:
        pointer["provenance"] = dict(provenance)
        # Keep the pre-schema-3 pointer aliases readable for older clients;
        # these fields are still outside the immutable package body.
        pointer.update({key: value for key, value in provenance.items()
                        if key in ("ledger_fingerprint", "state_hash",
                                   "event_count", "ledger_lines",
                                   "input_digest")})
        if "state_hash" in provenance:
            pointer["projection_state_hash"] = provenance["state_hash"]
    out = write_view_and_flip(droot, pkg["id"], memory_md, l2, pointer)
    return {"package": str(pkg_path), **out}


