"""Validate an AI Agent L2 response before any ledger event is proposed."""
from __future__ import annotations

import json
from pathlib import Path

from .. import semantic_input
from ..l2_contract import aliases, content_review, digest
from ..l2_contract import item_id as l2_item_id
from ..package import hot_view, package_state, snapshot_from_meta
from ..replay import replay

_ACTIONS = {"synthesize", "keep-disputed", "reject"}
_DECISION_FIELDS = {
    "item_id", "action", "reason", "evidence_member_ids",
    "synthesized_text", "content_review",
}


def _object(path: str | Path) -> dict:
    value = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise TypeError(f"{path}: expected a JSON object")
    return value


def validate_group_decision(item: dict, decision: dict, *,
                            aliases_map: dict | None = None,
                            member_aliases: dict | None = None,
                            require_content_review: bool = True) -> dict:
    """Validate one L2 decision against one request item.

    This is the single group contract used by live AI processing, package
    validation, and historical recovery.  It deliberately performs no
    ledger or filesystem reads: callers bind the item to their current
    snapshot before invoking it.  Human-readable reason strings never affect
    validity or reusability.
    """
    if not isinstance(item, dict):
        raise TypeError("L2 request item must be an object")
    if not isinstance(decision, dict):
        raise TypeError("each L2 decision must be an object")
    if set(decision) - _DECISION_FIELDS:
        raise ValueError("unknown decision fields")
    item_id = decision.get("item_id")
    if aliases_map:
        item_id = aliases_map.get(item_id, item_id)
    expected_id = item.get("item_id")
    if item_id != expected_id:
        raise ValueError(f"unknown L2 item_id {item_id!r}")
    action = decision.get("action")
    if action not in _ACTIONS:
        raise ValueError(f"{item_id}: invalid action {action!r}")
    reason_text = decision.get("reason")
    if not isinstance(reason_text, str) or not reason_text.strip():
        raise ValueError(f"{item_id}: reason must be non-empty")
    expected_members = set(item.get("members") or [])
    evidence_members = decision.get("evidence_member_ids")
    if member_aliases and isinstance(evidence_members, list):
        evidence_members = [member_aliases.get(mid, mid)
                            for mid in evidence_members]
    if not isinstance(evidence_members, list) or \
            len(evidence_members) != len(set(evidence_members)) or \
            set(evidence_members) != expected_members:
        raise ValueError(f"{item_id}: evidence must cite every member")
    synthesis = decision.get("synthesized_text")
    if action == "synthesize" and (
            not isinstance(synthesis, str) or not synthesis.strip()):
        raise ValueError(f"{item_id}: synthesize requires synthesized_text")
    review_result = None
    if action == "synthesize":
        review_result = content_review(item.get("texts") or {}, synthesis)
        if review_result["review_required"] and require_content_review:
            supplied = decision.get("content_review") or {}
            if supplied.get("review_digest") != review_result["review_digest"] \
                    or not isinstance(supplied.get("explanation"), str) \
                    or not supplied["explanation"].strip():
                raise ValueError(
                    f'{item_id}: content review required: '
                    f'{json.dumps(review_result, ensure_ascii=False)}')
    normalized = dict(decision)
    normalized["item_id"] = expected_id
    normalized["evidence_member_ids"] = sorted(evidence_members)
    return {"ok": True, "item_id": expected_id, "action": action,
            "decision": normalized, "review": review_result}


def validate_l2_response(ledger_dir: str | Path,
                         request_path: str | Path,
                         response_path: str | Path,
                         derived_root: str | Path | None = None) -> dict:
    """Fail closed if the request is stale or the response is incomplete."""
    request = _object(request_path)
    response = _object(response_path)
    if set(response) - {'package', 'package_content_digest', 'decisions', 'request_digest'}:
        raise ValueError('unknown response fields; response alias maps are not accepted')
    conn, meta = replay(Path(ledger_dir))
    snapshot = snapshot_from_meta(conn, meta)
    try:
        package, status, reason = package_state(
            Path(ledger_dir), derived_root, snapshot)
        if status != "fresh" or package is None:
            raise ValueError(f"L2 request is not applicable: package {status}: {reason}")
        if hot_view(package, snapshot):
            raise ValueError(
                "L2 request is not applicable: new hot memories appeared;"
                " re-run dream before adjudication")
        if request.get("package") != package.get("id") or \
                request.get("package_content_digest") != \
                package.get("content_digest"):
            raise ValueError("L2 request does not target the current package")
        if response.get("package") != request.get("package") or \
                response.get("package_content_digest") != \
                request.get("package_content_digest"):
            raise ValueError("L2 response package digest mismatch")

        items = {item.get("item_id"): item for item in request.get("items", [])
                 if isinstance(item, dict) and item.get("item_id")}
        if len(items) != len(request.get('items', [])):
            raise ValueError('duplicate or malformed request items')
        version = request.get('request_version', 1)
        if version not in (1, 2):
            raise ValueError('unsupported L2 request version')
        mapping = aliases(list(items.values()))
        if version == 2:
            if request.get("semantic_input_digest"):
                expected_semantic = semantic_input.semantic_input_digest(
                    conn, package.get("semantic_algorithm") or {})
                if request.get("semantic_input_digest") != expected_semantic:
                    raise ValueError(
                        'L2 request semantic input changed; re-run dream')
            elif request.get('projection_state_hash') != snapshot.state_hash:
                raise ValueError('L2 request materialized state changed; re-run dream')
            expected_digest = digest({k: v for k, v in request.items()
                                      if k not in ('request_digest', 'response_schema')})
            if request.get('aliases') != mapping or request.get('request_digest') != expected_digest \
                    or response.get('request_digest') != expected_digest:
                raise ValueError('L2 request digest or alias mapping mismatch')
        # Never trust request-provided source text or membership substitutions.
        watched = {mid for pair in package.get('watchlist', []) for mid in pair['members']}
        cited = {mid for item in items.values() for mid in item['members']}
        if cited != watched:
            raise ValueError('L2 request membership does not match current watchlist')
        groups = [{mid} for mid in watched]
        for pair in package.get('watchlist', []):
            joined = set(pair['members'])
            matching = [group for group in groups if group & joined]
            for group in matching:
                joined.update(group)
                groups.remove(group)
            groups.append(joined)
        actual = [frozenset(item['members']) for item in items.values()]
        if len(actual) != len(set(actual)) or set(actual) != {frozenset(group) for group in groups}:
            raise ValueError('L2 request groups do not match watchlist components')
        for item in items.values():
            expected_id = l2_item_id(item['members'])
            if item['item_id'] != expected_id or len(item['members']) != len(set(item['members'])):
                raise ValueError('L2 request item identity mismatch')
            for mid in item['members']:
                row = conn.execute('SELECT text FROM memory_nodes WHERE memory_id=?', (mid,)).fetchone()
                if row is None or item.get('texts', {}).get(mid) != row[0]:
                    raise ValueError('L2 request source text mismatch')
            # v3 requests carry a complete semantic member binding.  It is
            # checked against the current replay so evidence, relationships
            # and validity changes cannot be hidden behind unchanged text.
            expected_hashes = item.get("membership_semantic_hashes")
            if expected_hashes is not None:
                current_hashes = semantic_input.member_bindings(conn)
                for mid in item["members"]:
                    if expected_hashes.get(mid) != current_hashes.get(mid):
                        raise ValueError(
                            'L2 request semantic member context changed;'
                            ' re-run dream')
        decisions = response.get("decisions")
        if not isinstance(decisions, list):
            raise TypeError("L2 response decisions must be an array")
        seen: set[str] = set()
        counts = {action: 0 for action in sorted(_ACTIONS)}
        for decision in decisions:
            if not isinstance(decision, dict):
                raise TypeError("each L2 decision must be an object")
            if set(decision) - {'item_id','action','reason','evidence_member_ids','synthesized_text','content_review'}:
                raise ValueError('unknown decision fields')
            item_id = decision.get("item_id")
            if version == 2:
                item_id = mapping['items'].get(item_id, item_id)
            if item_id not in items or item_id in seen:
                raise ValueError(f"unknown or duplicate L2 item_id {item_id!r}")
            seen.add(item_id)
            aliases_for_item = mapping['items'] if version == 2 else None
            checked = validate_group_decision(
                items[item_id], decision,
                aliases_map=aliases_for_item,
                member_aliases=mapping['members'] if version == 2 else None)
            action = checked["action"]
            counts[action] += 1
        missing = sorted(set(items) - seen)
        if missing:
            raise ValueError(f"L2 response omitted items: {', '.join(missing)}")
        return {"ok": True, "package": package["id"],
                "decisions": len(decisions), "actions": counts}
    finally:
        conn.close()
