"""DeepDream audit engine — read-only full audit over a frozen input set.
Same input + same audit version + same as_of => same finding ids and the same
report summary digest, because ids hash rule + subjects + measurements only."""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import numpy as np

from .. import embed as embed_mod
from .. import paths as paths_mod
from .. import verify as verify_mod
from ..domain.codec import canonical_json, content_sha256
from ..domain.times import parse_ts
from ..fingerprints import memory_state_hash
from ..replay import replay
from . import runtime
from .candidate import _structural_gate, select_candidate_pairs
from .publish_recovery import _package_id
from .thresholds import BAND_LO, FLOOR, TH_MERGE, K

AUDIT_VERSION = "deepdream-audit/1"
SEVERITIES = ("error", "warning", "info")
_SEVERITY_ORDER = {s: i for i, s in enumerate(SEVERITIES)}
# per-rule finding cap: reports stay reviewable at 10k-node scale; the
# counts say how many existed, the list says which ones (deterministic
# first-N after sorting)
FINDING_CAP = 200
_ISOLATED_SAMPLE = 20

_DAG_RELATIONS = ("supersedes", "derived_from", "before", "after",
                  "part_of")


# ------------------------------------------------------------- findings

@dataclass
class Finding:
    rule: str
    severity: str
    explanation: str
    recommendation: str
    subjects: list[str] = field(default_factory=list)
    event_ids: list[str] = field(default_factory=list)
    evidence_ids: list[str] = field(default_factory=list)
    measurement: dict = field(default_factory=dict)

    def build(self) -> dict:
        """Assign the stable id and freeze into a plain dict."""
        if self.severity not in _SEVERITY_ORDER:
            raise ValueError(f"bad severity {self.severity!r}")
        subjects = sorted(set(self.subjects))
        event_ids = sorted(set(self.event_ids))
        evidence_ids = sorted(set(self.evidence_ids))
        # Joined digest on purpose, NOT codec.sha256_joined: finding ids
        # suffix EVERY part with b"\x1f" (trailing separator included) and
        # are persisted in audit artifacts — re-encoding would re-id every
        # historical finding. The canonical_json parts do come from the codec.
        h = hashlib.sha256()
        for part in (self.rule, AUDIT_VERSION, canonical_json(subjects),
                     canonical_json(event_ids),
                     canonical_json(evidence_ids),
                     canonical_json(self.measurement)):
            h.update(part.encode("utf-8"))
            h.update(b"\x1f")
        fid = f"{self.rule}.{h.hexdigest()[:12]}"
        return {"id": fid, "rule": self.rule, "severity": self.severity,
                "rule_version": AUDIT_VERSION, "subjects": subjects,
                "event_ids": event_ids, "evidence_ids": evidence_ids,
                "measurement": self.measurement,
                "explanation": self.explanation,
                "recommendation": self.recommendation}


def _cap_findings(findings: list[dict]) -> tuple[list[dict], dict]:
    """Deterministically cap per rule; return (list, truncation map)."""
    by_rule: dict[str, list[dict]] = {}
    for f in findings:
        by_rule.setdefault(f["rule"], []).append(f)
    truncated: dict[str, int] = {}
    out: list[dict] = []
    for rule in sorted(by_rule):
        items = sorted(by_rule[rule], key=lambda f: f["id"])
        if len(items) > FINDING_CAP:
            truncated[rule] = len(items)
            items = items[:FINDING_CAP]
        out.extend(items)
    out.sort(key=lambda f: (_SEVERITY_ORDER[f["severity"]], f["rule"],
                            f["id"]))
    return out, truncated


# --------------------------------------------------------- graph helpers

def _sccs(edges: dict[str, list[str]]) -> list[list[str]]:
    """Iterative Tarjan strongly-connected components.

    Cycles of length ≥ 2 and self-loops both count (a self-loop in a
    DAG relation is a contract violation even though append validation
    normally rejects it)."""
    index: dict[str, int] = {}
    low: dict[str, int] = {}
    on_stack: set[str] = set()
    stack: list[str] = []
    result: list[list[str]] = []
    counter = [0]

    for start in sorted(edges):
        if start in index:
            continue
        work = [(start, iter(sorted(edges[start])))]
        index[start] = low[start] = counter[0]
        counter[0] += 1
        stack.append(start)
        on_stack.add(start)
        while work:
            node, it = work[-1]
            advanced = False
            for nxt in it:
                if nxt not in edges:
                    continue        # dangling target: other rules report
                if nxt not in index:
                    index[nxt] = low[nxt] = counter[0]
                    counter[0] += 1
                    stack.append(nxt)
                    on_stack.add(nxt)
                    work.append((nxt, iter(sorted(edges[nxt]))))
                    advanced = True
                    break
                if nxt in on_stack:
                    low[node] = min(low[node], index[nxt])
            if advanced:
                continue
            work.pop()
            if work:
                parent = work[-1][0]
                low[parent] = min(low[parent], low[node])
            if low[node] == index[node]:
                comp = []
                while True:
                    w = stack.pop()
                    on_stack.discard(w)
                    comp.append(w)
                    if w == node:
                        break
                if len(comp) > 1 or node in edges.get(node, []):
                    result.append(sorted(comp))
    return result


def _components(nodes: list[str],
                adjacency: dict[str, list[str]]) -> tuple[int, list[str]]:
    """Connected components over the undirected edge view."""
    seen: set[str] = set()
    components = 0
    isolated: list[str] = []
    for start in sorted(nodes):
        if start in seen:
            continue
        components += 1
        size = 0
        queue = [start]
        seen.add(start)
        while queue:
            n = queue.pop()
            size += 1
            for nxt in adjacency.get(n, []):
                if nxt in nodes and nxt not in seen:
                    seen.add(nxt)
                    queue.append(nxt)
        if size == 1:
            isolated.append(start)
    return components, isolated


# ------------------------------------------------------- audit sections

def structure_audit(conn) -> list[Finding]:
    findings: list[Finding] = []
    nodes = {r[0]: r[1] for r in conn.execute(
        "SELECT memory_id, status FROM memory_nodes")}
    edges = conn.execute(
        "SELECT src, dst, relation FROM memory_edges").fetchall()

    # -- cycles per DAG relation (relations allowed to cycle are skipped)
    for relation in _DAG_RELATIONS:
        graph: dict[str, list[str]] = {}
        for src, dst, rel in edges:
            if rel == relation:
                graph.setdefault(src, []).append(dst)
                graph.setdefault(dst, [])     # targets are vertices too
        for cycle in _sccs(graph):
            findings.append(Finding(
                rule="structure.dag-cycle", severity="error",
                subjects=cycle,
                measurement={"relation": relation, "size": len(cycle)},
                explanation=(f"{relation} edges form a cycle:"
                             f" {' -> '.join(cycle + cycle[:1])}"),
                recommendation=("break the cycle with a correcting"
                                " supersede edge; replay semantics for"
                                " DAG relations assume acyclicity")))

    # -- dangling edges (contract error) vs edges to retired nodes (hint)
    dangling: list[tuple[str, str, str]] = []
    to_retired: list[tuple[str, str, str]] = []
    retired = {"superseded", "expired", "retracted", "forgotten"}
    for src, dst, rel in edges:
        if src not in nodes or dst not in nodes:
            dangling.append((src, dst, rel))
        elif nodes[src] in retired or nodes[dst] in retired:
            to_retired.append((src, dst, rel))
    for src, dst, rel in dangling:
        findings.append(Finding(
            rule="structure.dangling-edge", severity="error",
            subjects=[s for s in (src, dst) if s in nodes] or [src],
            measurement={"src": src, "dst": dst, "relation": rel},
            explanation=(f"edge {src} -{rel}-> {dst} references a node"
                         " that no event ever created (contract error)"),
            recommendation="correct the edge via supersede or ignore if"
                           " pre-migration"))
    for src, dst, rel in to_retired:
        findings.append(Finding(
            rule="structure.edge-to-retired", severity="info",
            subjects=[src, dst],
            measurement={"src_status": nodes[src], "dst_status": nodes[dst],
                         "relation": rel},
            explanation=(f"edge {src} -{rel}-> {dst} points at retired"
                         " state — legitimate history, listed for"
                         " orientation"),
            recommendation="no action required unless the edge should"
                           " track the successor (then repoint it)"))

    # -- evidence links without evidence (contract) / explicit memories
    #    without evidence (advisory)
    evidence = {r[0] for r in conn.execute(
        "SELECT evidence_id FROM memory_evidence")}
    for (memory_id, evidence_id) in conn.execute(
            "SELECT memory_id, evidence_id FROM memory_evidence_links"):
        if evidence_id not in evidence:
            findings.append(Finding(
                rule="structure.missing-evidence", severity="error",
                subjects=[memory_id], evidence_ids=[evidence_id],
                measurement={"evidence_id": evidence_id},
                explanation=(f"memory {memory_id} links evidence"
                             f" {evidence_id} that no evidence_upsert"
                             " ever created"),
                recommendation="append the missing evidence or a"
                               " correcting supersede"))
    for (memory_id,) in conn.execute(
            "SELECT memory_id FROM memory_nodes WHERE source ="
            " 'user_explicit' AND status IN ('active','disputed')"
            " AND memory_id NOT IN"
            " (SELECT memory_id FROM memory_evidence_links)"):
        findings.append(Finding(
            rule="structure.explicit-without-evidence", severity="warning",
            subjects=[memory_id],
            measurement={},
            explanation=(f"user_explicit memory {memory_id} carries no"
                         " evidence link — provenance is weaker than its"
                         " source claims"),
            recommendation="attach the originating statement as evidence"
                           " (evidence_upsert)"))

    # -- broken supersede chains: retired target with no successor edge
    successors: dict[str, set[str]] = {}
    for src, dst, rel in edges:
        if rel in ("supersedes", "derived_from"):
            successors.setdefault(dst, set()).add(src)
    for (target,) in conn.execute(
            "SELECT memory_id FROM memory_nodes WHERE status ="
            " 'superseded' ORDER BY memory_id"):
        if target not in successors:
            findings.append(Finding(
                rule="structure.broken-supersede-chain", severity="warning",
                subjects=[target],
                measurement={"successors": 0},
                explanation=(f"{target} is superseded but no supersedes /"
                             " derived_from edge names a successor — the"
                             " replacement chain is broken at this link"),
                recommendation=("append the missing replacement"
                                " (memory_upsert + supersedes edge) or"
                                " record why coexistence ended")))

    # -- semantic-key conflicts among recallable rule-like memories
    key_rows = conn.execute(
        "SELECT semantic_key, memory_id, status FROM memory_nodes"
        " WHERE semantic_key IS NOT NULL AND type IN"
        " ('rule','preference','procedure')"
        " AND status IN ('active','disputed') ORDER BY semantic_key,"
        " memory_id").fetchall()
    by_key: dict[str, list[tuple[str, str]]] = {}
    for key, mid, status in key_rows:
        by_key.setdefault(key, []).append((mid, status))
    for key, members in sorted(by_key.items()):
        if len(members) > 1:
            findings.append(Finding(
                rule="structure.semantic-key-conflict", severity="warning",
                subjects=[m for m, _ in members],
                measurement={"semantic_key": key,
                             "statuses": {m: s for m, s in members}},
                explanation=(f"semantic key {key!r} is held by"
                             f" {len(members)} recallable memories"
                             " (disputed coexistence)"),
                recommendation=("adjudicate via L2/CLI update when"
                                " confident; coexistence is acceptable"
                                " while uncertain")))
    return findings


def temporal_audit(conn, as_of: datetime) -> list[Finding]:
    findings: list[Finding] = []

    def _ts(value):
        return parse_ts(value) if value else None

    for (mid, status, vf, vu) in conn.execute(
            "SELECT memory_id, status, valid_from, valid_until FROM"
            " memory_nodes WHERE valid_from IS NOT NULL OR valid_until"
            " IS NOT NULL ORDER BY memory_id"):
        lo, hi = _ts(vf), _ts(vu)
        if lo is not None and hi is not None and lo > hi:
            findings.append(Finding(
                rule="temporal.reversed-interval", severity="error",
                subjects=[mid],
                measurement={"valid_from": vf, "valid_until": vu},
                explanation=f"memory {mid} has valid_from after valid_until",
                recommendation="supersede with corrected validity"))
        elif (hi is not None and status in ("active", "disputed")
              and as_of > hi):
            as_of_txt = as_of.isoformat(timespec="seconds")
            findings.append(Finding(
                rule="temporal.expired-active", severity="info",
                subjects=[mid],
                measurement={"valid_until": vu, "as_of": as_of_txt},
                explanation=(f"{mid} is recallable but its validity ended"
                             f" at {vu} (as_of {as_of_txt})"),
                recommendation=("consider status_change to expired via the"
                                " CLI when the fact is truly stale —"
                                " never automatic")))

    for (src, dst, rel, vf, vu) in conn.execute(
            "SELECT src, dst, relation, valid_from, valid_until FROM"
            " memory_edges WHERE valid_from IS NOT NULL OR valid_until"
            " IS NOT NULL ORDER BY src, dst, relation"):
        lo, hi = _ts(vf), _ts(vu)
        if lo is not None and hi is not None and lo > hi:
            findings.append(Finding(
                rule="temporal.reversed-edge-interval", severity="error",
                subjects=[src, dst],
                measurement={"relation": rel, "valid_from": vf,
                             "valid_until": vu},
                explanation=(f"edge {src} -{rel}-> {dst} has valid_from"
                             " after valid_until"),
                recommendation="correct the edge validity via supersede"))

    # before/after contradictions (both endpoints bounded)
    node_val = {r[0]: (r[1], r[2]) for r in conn.execute(
        "SELECT memory_id, valid_from, valid_until FROM memory_nodes")}
    for src, dst, rel in conn.execute(
            "SELECT src, dst, relation FROM memory_edges WHERE relation"
            " IN ('before','after') ORDER BY src, dst"):
        a, b = node_val.get(src), node_val.get(dst)
        if not a or not b:
            continue
        src_lo = _ts(a[0]) or _ts(a[1])
        dst_hi = _ts(b[1]) or _ts(b[0])
        if rel == "before" and src_lo and dst_hi and src_lo > dst_hi:
            findings.append(Finding(
                rule="temporal.before-contradiction", severity="warning",
                subjects=[src, dst],
                measurement={"relation": rel,
                             "src_valid_from": a[0], "dst_valid_until": b[1]},
                explanation=(f"{src} -before-> {dst} contradicts their"
                             " validity intervals"),
                recommendation="verify which interval is wrong and"
                               " supersede"))
        elif rel == "after":
            dst_lo = _ts(b[0]) or _ts(b[1])
            src_hi = _ts(a[1]) or _ts(a[0])
            if dst_lo and src_hi and dst_lo > src_hi:
                findings.append(Finding(
                    rule="temporal.after-contradiction", severity="warning",
                    subjects=[src, dst],
                    measurement={"relation": rel,
                                 "dst_valid_from": b[0],
                                 "src_valid_until": a[1]},
                    explanation=(f"{src} -after-> {dst} contradicts their"
                                 " validity intervals"),
                    recommendation="verify which interval is wrong and"
                                   " supersede"))

    # supersede events that predate their target's own recording
    for event_id, ts, target in conn.execute(
            "SELECT event_id, ts, json_extract(payload_json, '$.target')"
            " FROM memory_events WHERE kind = 'supersede'"):
        row = conn.execute(
            "SELECT recorded_at FROM memory_nodes WHERE memory_id = ?",
            (target,)).fetchone()
        if row and row[0] and parse_ts(ts) < parse_ts(row[0]):
            findings.append(Finding(
                rule="temporal.supersede-precedes-record", severity="info",
                subjects=[target], event_ids=[event_id],
                measurement={"event_ts": ts, "recorded_at": row[0]},
                explanation=(f"supersede {event_id} predates its target's"
                             f" recorded_at {row[0]} — clock skew or a"
                             " backdated correction"),
                recommendation="informational; verify actor provenance if"
                               " unexpected"))
    return findings


def connectivity_audit(conn) -> list[Finding]:
    findings: list[Finding] = []
    all_nodes = [r[0] for r in conn.execute(
        "SELECT memory_id FROM memory_nodes")]
    recallable = {r[0] for r in conn.execute(
        "SELECT memory_id FROM memory_nodes WHERE status IN"
        " ('active','disputed')")}
    adjacency: dict[str, list[str]] = {}
    for src, dst in conn.execute(
            "SELECT src, dst FROM memory_edges"):
        adjacency.setdefault(src, []).append(dst)
        adjacency.setdefault(dst, []).append(src)
    components, isolated_all = _components(all_nodes, adjacency)
    isolated = [m for m in isolated_all if m in recallable]
    if isolated:
        findings.append(Finding(
            rule="connectivity.isolated-memory", severity="info",
            subjects=isolated,
            measurement={"isolated_total": len(isolated_all),
                         "isolated_recallable": len(isolated),
                         "listed": isolated[:_ISOLATED_SAMPLE]},
            explanation=(f"{len(isolated)} recallable memories have no"
                         " edges at all (of {len(isolated_all)} including"
                         " retired); isolated is location info, not a"
                         " verdict — isolated ≠ useless"),
            recommendation=("link related memories with edges when a real"
                            " relationship exists; never delete merely for"
                            " being isolated")))
    findings.append(Finding(
        rule="connectivity.components", severity="info",
        subjects=[],
        measurement={"nodes": len(all_nodes), "components": components,
                     "edges": sum(len(v) for v in adjacency.values()) // 2},
        explanation=(f"the edge graph splits into {components} connected"
                     f" components over {len(all_nodes)} nodes"),
        recommendation="large disconnected clusters may deserve scoping"
                      " review"))
    return findings


def similarity_audit(conn, nodes: list[dict], index: dict | None,
                     pairs: set[tuple[int, int]] | None,
                     table) -> list[Finding]:
    """Duplicate / conflict / uncertain-association candidates.

    Uses the SAME thresholds as dream (shared constants) so audit and
    consolidation cannot disagree about what counts as similar; the
    report records the candidate strategy so nobody mistakes blocked
    top-k for all-pairs coverage."""
    findings: list[Finding] = []

    # exact text duplicates (deterministic, complete)
    for norm_text, cnt, first_id, member_ids in conn.execute(
            "SELECT norm_text, cnt, first_id, member_ids FROM v_dedup"
            " WHERE cnt > 1"):
        members = sorted(member_ids.split(","))
        findings.append(Finding(
            rule="similarity.exact-duplicate", severity="info",
            subjects=members,
            measurement={"count": cnt, "norm_text": norm_text},
            explanation=(f"{cnt} recallable memories share the exact"
                         f" normalized text (first: {first_id})"),
            recommendation="dream merges these automatically; listed for"
                           " audit traceability"))

    # explicit conflicts
    for src, dst in conn.execute(
            "SELECT src, dst FROM memory_edges WHERE relation ="
            " 'contradicts' ORDER BY src, dst"):
        statuses = dict(conn.execute(
            "SELECT memory_id, status FROM memory_nodes WHERE memory_id"
            " IN (?, ?)", (src, dst)).fetchall())
        findings.append(Finding(
            rule="similarity.explicit-conflict", severity="warning",
            subjects=[src, dst],
            measurement={"statuses": statuses},
            explanation=(f"explicit contradicts edge {src} <-> {dst}"
                         " — both sides stay recallable until adjudicated"),
            recommendation=("adjudicate at the CLI boundary when evidence"
                            " resolves the conflict; coexistence is"
                            " acceptable")))

    if index is None or pairs is None or table is None or not nodes:
        return findings
    node_by_idx = {i: nd for i, nd in enumerate(nodes)}
    for a, b in sorted(pairs):
        cos = table.pair(a, b)
        if cos < FLOOR:
            continue
        left, right = node_by_idx[a], node_by_idx[b]
        compatible, reason = _structural_gate(left, right)
        if not compatible:
            rule, severity, why = "similarity.uncertain-pair", "info", reason
        elif cos < TH_MERGE:
            rule, severity, why = (
                "similarity.uncertain-pair", "info",
                (f"cosine {cos:.3f} inside uncertainty"
                 f" band [{BAND_LO}, {TH_MERGE})"))
        else:
            rule, severity, why = (
                "similarity.merge-candidate", "info",
                (f"all-pairs merge gate satisfied"
                 f" (cos {cos:.3f} ≥ {TH_MERGE})"))
        findings.append(Finding(
            rule=rule, severity=severity,
            subjects=[left["id"], right["id"]],
            measurement={"min_cos": round(float(cos), 3), "gate": why},
            explanation=(f"{left['id']} + {right['id']}: {why}"
                         " — similarity is a candidate signal, never"
                         " proof of entailment or correctness"),
            recommendation=("dream's watchlist carries band pairs to L2;"
                            " verify before adjudicating")))
    return findings


def acceptance_audit(conn, current_pkg: dict | None,
                     derived_root: Path | None = None) -> list[Finding]:
    """Replay acceptance/override receipts against the current package.

    ``publish_receipt`` is now a derived run record and therefore is not
    present in ``conn``.  Historical ledger receipts remain readable as a
    ``legacy-ledger`` source, while independent run records are merged when
    a derived root is supplied.  Neither source is a memory node or a new
    candidate input.
    """
    findings: list[Finding] = []
    records: dict[str, dict] = {}
    rows = conn.execute(
        "SELECT event_id, kind, ts, payload_json FROM memory_events WHERE"
        " kind IN ('publish_receipt', 'override_receipt',"
        " 'rollback_receipt') ORDER BY event_id").fetchall()
    for event_id, kind, ts, payload_json in rows:
        try:
            payload = json.loads(payload_json)
        except (TypeError, ValueError):
            payload = {}
        records[event_id] = {"id": event_id, "kind": kind, "ts": ts,
                             "payload": payload,
                             "source": "legacy-ledger"}

    if derived_root is not None:
        # A migrated run may carry the same deterministic id as its old
        # ledger event.  Prefer the run record so it is reported once.
        for receipt in runtime.publish_receipt_records(derived_root):
            receipt_id = receipt.get("receipt_id") or receipt.get("id")
            if not isinstance(receipt_id, str) or not receipt_id:
                continue
            records[receipt_id] = {
                "id": receipt_id,
                "kind": receipt.get("kind", "publish_receipt"),
                "ts": receipt.get("recorded_at") or receipt.get("ts"),
                "payload": receipt.get("payload") or {},
                "source": "run-record",
                "run_id": receipt.get("run_id"),
            }

    for event_id in sorted(records):
        record = records[event_id]
        kind = record["kind"]
        payload = record["payload"]
        if not isinstance(payload, dict):
            payload = {}
        target = (payload.get("package") or payload.get("package_id")
                  or payload.get("target"))
        source = record.get("source", "legacy-ledger")
        findings.append(Finding(
            rule=f"acceptance.{kind}", severity="info",
            subjects=[target] if isinstance(target, str) else [],
            event_ids=[event_id],
            measurement={
                "ts": record.get("ts"),
                "source": source,
                "run_id": record.get("run_id"),
                "payload_keys": sorted(payload),
            },
            explanation=(f"{kind} recorded at {record.get('ts')}"
                         + (f" targeting {target}" if target else "")
                         + f" ({source})"),
            recommendation="receipt replay is informational for audit"))

    if current_pkg is not None:
        pkg_id = current_pkg.get("id")
        pkg_key = _package_id(pkg_id)
        covered = {
            record_id for record_id, record in records.items()
            if record.get("kind") == "publish_receipt"
            and isinstance(record.get("payload"), dict)
            and _package_id(record["payload"].get("package")) == pkg_key
        }
        if not covered:
            findings.append(Finding(
                rule="acceptance.missing-receipt", severity="info",
                subjects=[pkg_id],
                measurement={"package": pkg_id},
                explanation=(f"current baseline {pkg_id} has NO"
                             " publish_receipt — its acceptance state is"
                             " explicitly UNKNOWN (legacy Dream packages"
                             " may have no receipt), never silently treated"
                             " as approved"),
                recommendation=("record algorithmic acceptance going"
                                " forward; audit treats this baseline as"
                                " accepted-by-construction-unverified")))
    return findings


def baseline_audit(conn, current_pkg: dict | None, as_of: datetime,
                   index: dict | None) -> list[Finding]:
    """Coverage and drift of the PUBLISHED artifact vs the frozen state.

    Member drift uses the same state-hash function the package carries
    (membership_state_hashes), so audit and freshness checks can never
    disagree. Model version change is reported SEPARATELY from data
    drift (plan: 模型版本变化单独展示)."""
    findings: list[Finding] = []
    if current_pkg is None:
        findings.append(Finding(
            rule="baseline.missing", severity="info", subjects=[],
            measurement={},
            explanation="no current.json — no published baseline to audit",
            recommendation="run `engram dream` to publish one"))
        return findings

    current_states = {mid: memory_state_hash(
        memory_id=mid, text=text, level=level, status=status, scope=scope,
        memory_type=mtype, semantic_key=semantic_key, source=source)
        for mid, text, level, status, scope, mtype, semantic_key, source
        in conn.execute(
            "SELECT memory_id, text, level, status, scope, type,"
            " semantic_key, source FROM memory_nodes WHERE status IN"
            " ('active','disputed')")}

    recorded: dict[str, str] = {}
    for row in current_pkg.get("rows", []):
        hashes = row.get("membership_state_hashes") or {}
        for mid in row.get("membership") or []:
            if isinstance(hashes.get(mid), str):
                recorded[mid] = hashes[mid]

    changed = sorted(mid for mid, digest in recorded.items()
                     if current_states.get(mid) != digest)
    retired = sorted(mid for mid in changed if mid not in current_states)
    hot = sorted(set(current_states) - set(recorded))
    for mid in changed:
        findings.append(Finding(
            rule="baseline.member-drift", severity="warning",
            subjects=[mid],
            measurement={"retired": mid in retired,
                         "recorded_hash": recorded.get(mid, "")[:16],
                         "current_hash":
                             (current_states.get(mid) or "")[:16]},
            explanation=(f"baseline member {mid} changed or retired since"
                         f" the package was published (package"
                         f" {current_pkg.get('id')})"),
            recommendation="re-run dream to rebuild the baseline"))
    if hot:
        findings.append(Finding(
            rule="baseline.hot-growth", severity="info",
            subjects=hot[:_ISOLATED_SAMPLE],
            measurement={"count": len(hot), "listed":
                         hot[:_ISOLATED_SAMPLE]},
            explanation=(f"{len(hot)} recallable memories are newer than"
                         f" the baseline watermark (hot view)"),
            recommendation="re-run dream to absorb them"))

    # L0 invariant of the published artifact: locked + explicit covered
    levels = {mid: (level, source) for mid, level, source in conn.execute(
        "SELECT memory_id, level, source FROM memory_nodes")}
    locked = {mid for mid in current_states
              if levels.get(mid, (None, None))[0] == "locked"}
    explicit = {mid for mid in current_states
                if levels.get(mid, (None, None))[1] == "user_explicit"}
    dropped = sorted((locked | explicit) - set(recorded))
    if dropped:
        findings.append(Finding(
            rule="baseline.coverage-violation", severity="error",
            subjects=dropped,
            measurement={"locked_or_explicit_dropped": dropped},
            explanation=(f"published baseline {current_pkg.get('id')}"
                         " drops locked / explicit-user memories that are"
                         " currently recallable — L0 violation of the"
                         " published artifact"),
            recommendation="re-run dream immediately; investigate the"
                           " package provenance if it reproduces"))

    if index is not None:
        pkg_model = (current_pkg.get("embedding") or {}).get("model_digest")
        if pkg_model and pkg_model != index.get("digest"):
            findings.append(Finding(
                rule="baseline.model-changed", severity="info",
                subjects=[current_pkg.get("id")],
                measurement={"package_model": pkg_model,
                             "audit_model": index.get("digest")},
                explanation=(f"baseline was rendered by model {pkg_model}"
                             f" but the audit measured with"
                             f" {index.get('digest')} — model version"
                             " change, reported separately from data"
                             " drift"),
                recommendation=("treat similarity findings as"
                                " cross-model candidates; a full-diff"
                                " audit is expected on model upgrades")))
    return findings


# ------------------------------------------------------------- report

def render_report_md(report: dict) -> str:
    inp = report["input"]
    fp = inp.get("ledger_fingerprint") or "(不可用：硬失败)"
    sh = inp.get("state_hash") or "(不可用：硬失败)"
    ev = inp.get("event_count")
    out = ["# DeepDream 审计报告", "",
           (f"> run {report['run_id']} · {AUDIT_VERSION} · as_of"
            f" {report['as_of']} · 摘要 {report['summary_digest']}"), "",
           (f"- 输入：{ev if ev is not None else '?'} events ·"
            f" fingerprint {fp[:19]}… · state {sh[:19]}…"),
           (f"- 发现：{report['counts']['findings']} 项"
            f"（error {report['counts']['by_severity'].get('error', 0)} ·"
            f" warning {report['counts']['by_severity'].get('warning', 0)}"
            f" · info {report['counts']['by_severity'].get('info', 0)}）")]
    if report.get("hard_failed"):
        out.append("- **硬失败**：账本验证未通过，以下发现不构成发布依据")
    if report.get("similarity"):
        sim = report["similarity"]
        out.append(f"- 相似候选：{sim['strategy']} · k={sim['k']}"
                   f" · floor={sim['floor']} · θ={sim['theta_merge']}"
                   f"（分块候选，不宣称全对全检查）")
    out.append("")
    for severity in SEVERITIES:
        group = [f for f in report["findings"]
                 if f["severity"] == severity]
        if not group:
            continue
        label = {"error": "错误（契约违反）", "warning": "警告",
                 "info": "提示"}[severity]
        out.append(f"## {label}（{len(group)}）")
        out.append("")
        for f in group:
            out.append(f"- `{f['id']}` **{f['rule']}** — {f['explanation']}")
            if f["subjects"]:
                out.append(f"  - members: {', '.join(f['subjects'])}")
            if f["event_ids"]:
                out.append(f"  - events: {', '.join(f['event_ids'])}")
            if f["measurement"]:
                out.append("  - 测量: " + json.dumps(
                    f["measurement"], ensure_ascii=False, sort_keys=True))
            out.append(f"  - 建议: {f['recommendation']}")
        out.append("")
    return "\n".join(out)



# ------------------------------------------------------ orchestration

def _resolve_as_of(as_of) -> datetime:
    if as_of is None:
        return datetime.now(UTC)
    if isinstance(as_of, str):
        as_of = parse_ts(as_of)
    if as_of.tzinfo is None:
        raise ValueError("as_of must be timezone-aware")
    return as_of


def resolve_as_of(as_of) -> datetime:
    """Public parse/validate for API boundaries so a bad as_of is a
    400 before the job starts, not an async failure after 202."""
    return _resolve_as_of(as_of)


def _audit_core(frozen: Path, droot: Path, as_of_dt: datetime,
                backend: str | None, report_cb) -> dict:
    """Every audit section over one frozen input set.

    Returns the raw pieces both modes need: findings, replay meta,
    embedding index, similarity table/pairs, the current published
    package, and the hard verify problems (None sections when the
    input is not replayable)."""
    verify_report = verify_mod.verify_ledger(frozen)
    hard_problems = verify_report.get("problems") or []

    findings: list[Finding] = []
    meta: dict = {}
    index = None
    table = None
    pairs = None
    strategy = None
    nodes: list[dict] = []
    current_pkg = None

    if hard_problems:
        for problem in hard_problems:
            findings.append(Finding(
                rule="verify.ledger-problem", severity="error",
                subjects=[],
                measurement={"problem": problem},
                explanation=f"verify: {problem}",
                recommendation="repair the ledger before any publication;"
                               " audit findings are informational only"))
        return {"findings": findings, "meta": meta, "index": None,
                "table": None, "pairs": None, "strategy": None,
                "nodes": [], "current_pkg": None,
                "hard_problems": hard_problems,
                "semantic_input_event_ids": []}

    report_cb("replay", 15)
    conn, meta = replay(frozen)
    try:
        from .. import semantic_input
        nodes = semantic_input.recallable_nodes(conn)

        report_cb("structure", 30)
        findings.extend(structure_audit(conn))
        report_cb("temporal", 40)
        findings.extend(temporal_audit(conn, as_of_dt))
        report_cb("connectivity", 50)
        findings.extend(connectivity_audit(conn))

        report_cb("similarity", 65)
        if nodes:
            index = embed_mod.ensure_index(
                frozen, [x["id"] for x in nodes], [x["text"] for x in nodes],
                backend=backend, derived_override=droot)
            vecs = np.asarray(index["vec"], dtype=np.float32)
            strategy, pairs, table = select_candidate_pairs(
                vecs, [x["id"] for x in nodes])
        findings.extend(similarity_audit(conn, nodes, index, pairs, table))

        report_cb("baseline", 80)

        from ..package import package_state, snapshot_from_meta
        snap = snapshot_from_meta(conn, meta)
        current_pkg, _state, _reason = package_state(frozen, droot, snap)
        findings.extend(acceptance_audit(conn, current_pkg, droot))
        findings.extend(baseline_audit(conn, current_pkg, as_of_dt, index))
        from ..scheduling import semantic_input_events
        semantic_event_ids = semantic_input_events(conn)
    finally:
        conn.close()
    return {"findings": findings, "meta": meta, "index": index,
            "table": table, "pairs": pairs, "strategy": strategy,
            "nodes": nodes, "current_pkg": current_pkg,
            "hard_problems": hard_problems,
            "semantic_input_event_ids": semantic_event_ids}


def _build_report(run_id: str, mode: str, as_of_dt: datetime,
                  frozen: Path, core: dict) -> dict:
    """Assemble the deterministic report document from an audit core."""
    findings = core["findings"]
    meta = core["meta"]
    index = core["index"]
    pairs = core["pairs"]
    strategy = core["strategy"]
    hard_problems = core["hard_problems"]

    built = [f.build() for f in findings]
    capped, truncated = _cap_findings(built)
    by_severity = {s: sum(1 for f in capped if f["severity"] == s)
                   for s in SEVERITIES}
    summary_digest = content_sha256({
        "audit_version": AUDIT_VERSION,
        "as_of": as_of_dt.isoformat(timespec="seconds"),
        "input": {
            "fingerprint": meta.get("ledger_fingerprint"),
            "state_hash": meta.get("state_hash"),
            "events": meta.get("event_count"),
            "verify_ok": not hard_problems,
        },
        "counts": {**by_severity, "findings_total": len(built)},
        "finding_ids": [f["id"] for f in capped],
    })
    return {
        "report_version": 1,
        "audit_version": AUDIT_VERSION,
        "run_id": run_id,
        "task_type": "deepdream",
        "mode": mode,
        "as_of": as_of_dt.isoformat(timespec="seconds"),
        "input": {
            "ledger_fingerprint": meta.get("ledger_fingerprint"),
            "state_hash": meta.get("state_hash"),
            "event_count": (int(meta["event_count"]) if meta else None),
            "ledger_lines": runtime.ledger_lines(frozen),
        },
        "similarity": ({
            "strategy": strategy,
            "k": K, "floor": FLOOR,
            "theta_merge": TH_MERGE,
            "band": [BAND_LO, TH_MERGE],
            "model": index.get("model") if index else None,
            "model_digest": index.get("digest") if index else None,
            "candidate_pairs": len(pairs) if pairs else 0,
            "note": "blocked candidate strategy — 全对全检查未宣称",
        } if strategy else None),
        "counts": {"findings": len(capped), "findings_total": len(built),
                   "by_severity": by_severity,
                   "truncated_rules": truncated},
        "findings": capped,
        "summary_digest": summary_digest,
        "hard_failed": bool(hard_problems),
        "current_package": (core["current_pkg"].get("id")
                            if core["current_pkg"] else None),
    }


def _write_report_files(run_dir: Path, report: dict) -> tuple[Path, Path]:
    json_path = run_dir / "report.json"
    md_path = run_dir / "report.md"
    paths_mod.atomic_write_text(
        json_path, json.dumps(report, ensure_ascii=False, indent=2))
    paths_mod.atomic_write_text(md_path, render_report_md(report))
    return json_path, md_path


# ------------------------------------------------------------------ diff

def diff_baselines(old_pkg: dict | None, new_pkg: dict) -> dict:
    """Compare a candidate against the published baseline (P2).

    The old baseline is COMPARISON MATERIAL, never authority (PLAN
    §目标与现状). Jaccard runs over the member sets eligible for recall
    (every row membership); the empty-set distance is defined as 0.
    Model version change is reported SEPARATELY from data drift so a
    re-embed can never masquerade as content churn."""
    new_rows = new_pkg.get("rows") or []
    old_rows = (old_pkg or {}).get("rows") or []

    old_members = {m for r in old_rows for m in r.get("membership") or []}
    new_members = {m for r in new_rows for m in r.get("membership") or []}
    union = old_members | new_members
    inter = old_members & new_members
    jaccard = len(inter) / len(union) if union else 1.0
    distance = 0.0 if not union else 1.0 - jaccard

    # grouping: merged = a new group absorbing >1 old groups; split = an
    # old group scattered into >1 new groups; text drift = identical
    # membership whose rendered text changed
    new_groups: dict[frozenset, str] = {}
    for r in new_rows:
        members = frozenset(r.get("membership") or [])
        new_groups.setdefault(members, r.get("text") or "")
    old_groups: dict[frozenset, str] = {}
    for r in old_rows:
        members = frozenset(r.get("membership") or [])
        old_groups.setdefault(members, r.get("text") or "")

    old_member_index: dict[str, set[frozenset]] = {}
    for members in old_groups:
        for m in members:
            old_member_index.setdefault(m, set()).add(members)
    new_member_index: dict[str, set[frozenset]] = {}
    for members in new_groups:
        for m in members:
            new_member_index.setdefault(m, set()).add(members)

    merged = sum(
        1 for members in new_groups
        if len({g for m in members
                for g in old_member_index.get(m, set())}) > 1)
    split = 0
    unchanged_groups = 0
    changed_text = 0
    changed_text_rows: list[dict] = []
    for members, old_text in old_groups.items():
        targets: set[frozenset] = set()
        for m in members:
            targets |= new_member_index.get(m, set())
        if len(targets) > 1:
            split += 1
        elif len(targets) == 1:
            target = next(iter(targets))
            if target == members:
                unchanged_groups += 1
                if new_groups[target] != old_text:
                    changed_text += 1
                    if len(changed_text_rows) < 50:
                        changed_text_rows.append({
                            "membership": sorted(members),
                            "old_text": old_text,
                            "new_text": new_groups[target]})

    old_watch = {frozenset(w.get("members") or []) for w in
                 (old_pkg.get("watchlist") or [])} if old_pkg else set()
    new_watch = {frozenset(w.get("members") or []) for w in
                 new_pkg.get("watchlist") or []}

    def level_members(pkg, want):
        out = set()
        for r in pkg.get("rows") or []:
            if r.get("level") == want:
                out.update(r.get("membership") or [])
        return out

    old_model = ((old_pkg or {}).get("embedding") or {}).get("model_digest")
    new_model = (new_pkg.get("embedding") or {}).get("model_digest")
    return {
        "old_package": (old_pkg or {}).get("id"),
        "new_package": new_pkg.get("id"),
        "members": {
            "old_count": len(old_members), "new_count": len(new_members),
            "added": sorted(new_members - old_members)[:200],
            "removed": sorted(old_members - new_members)[:200],
            "added_count": len(new_members - old_members),
            "removed_count": len(old_members - new_members),
            "jaccard": round(jaccard, 6),
            "distance": round(distance, 6),
            "empty_set_note": "both empty → distance 0" if not union else "",
        },
        "groups": {
            "old_rows": len(old_groups), "new_rows": len(new_groups),
            "unchanged": unchanged_groups, "merged": merged,
            "split": split, "text_changed": changed_text,
            "changed_text_rows": changed_text_rows,
        },
        "watchlist": {
            "old_count": len(old_watch), "new_count": len(new_watch),
            "added": len(new_watch - old_watch),
            "removed": len(old_watch - new_watch),
            "stable": len(new_watch & old_watch),
        },
        "coverage": {
            "locked": {"old": len(level_members(old_pkg or {}, "locked")),
                       "new": len(level_members(new_pkg, "locked"))},
            "user_explicit": {
                "old": 0, "new": 0},   # filled by caller from replay state
        },
        "model": {
            "old": old_model, "new": new_model,
            "changed": bool(old_model and new_model
                            and old_model != new_model),
            "note": "model version change tracked separately from data"
                    " drift — never merged into one conclusion",
        },
    }


