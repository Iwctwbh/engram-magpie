"""Reproducible work summaries, relations and read-only audit. No external calls."""
import json
import time
from collections import Counter, defaultdict
from pathlib import Path

from engram.paths import atomic_write_text

from . import interactions

VERSION = "engram.work-report/1"


def _path(root, audit):
    return Path(root) / "work" / ("audit.json" if audit else "topics.json")


def read(root, audit=False):
    try:
        data = json.loads(_path(root, audit).read_text("utf8"))
        if (isinstance(data, dict) and data.get("version") == VERSION and isinstance(data.get("items"), dict)
                and isinstance(data.get("fingerprint"), str) and type(data.get("ts")) is int
                and isinstance(data.get("counts"), dict) and all(type(n) is int for n in data["counts"].values())
                and all(isinstance(item, dict) and isinstance(item.get("flags"), list)
                        and all(isinstance(f, str) for f in item["flags"]) for item in data["items"].values())):
            return data
    except (OSError, ValueError):
        pass
    return {}


def relations(snap):
    """Build a bounded graph within a scope. A shared document or source is a link, not identity."""
    shared = defaultdict(list)
    for tid, c in snap.topics.items():
        for source in c["sources"]:
            shared[c["scope"], c["audience"], "turn", source].append(tid)
        docs = interactions.references("\n".join(p["quote"] for p in c["points"]))["documents"]
        for name in {n.casefold() for n in docs} - {"readme.md", "package.json", "config.json"}:
            shared[c["scope"], c["audience"], "doc", name].append(tid)
    graph = defaultdict(set)
    for group in shared.values():
        if 1 < len(group) <= 16:
            for tid in group:
                graph[tid].update(set(group) - {tid})
    return graph


def _facts(snap):
    by_source = defaultdict(list)
    for mid, scope, text, status, key, raw in snap.conn.execute("""
        SELECT memory_id,scope,text,status,semantic_key,payload_json FROM memory_nodes
        WHERE status IN ('active','disputed') AND json_type(payload_json,'$.source_event_ids')='array'"""):
        for source in json.loads(raw)["source_event_ids"]:
            if isinstance(source, str):
                by_source[source].append((mid, scope, text, status, key))
    return by_source


def publish(snap, root, *, audit=False, run_id=""):
    """Refresh changed cards after Dream. DeepDream always examines the full generation."""
    from .center import digest

    previous = {} if audit else read(root).get("items", {})
    graph = relations(snap)
    known = _facts(snap)
    now = int(time.time())
    items = {}
    counts = Counter(changed=0)
    for tid, c in snap.topics.items():
        facts = sorted({f for sid in c["sources"] for f in known.get(sid, ()) if f[1] == c["scope"]})
        related = sorted(graph[tid])[:12]
        revision = digest(c["points"], c["sources"], c["summary"], facts, related, c["status"], c["updated"])
        old = previous.get(tid)
        if isinstance(old, dict) and old.get("revision") == revision:
            items[tid] = old
            continue
        counts["changed"] += 1
        item = {"revision": revision, "summary": c["summary"], "related": related,
                    "memories": [f[0] for f in facts], "flags": []}
        if audit:
            flags = item["flags"]
            if now-c["updated"] > 90*86400 and c["status"] != "resolved":
                flags.append("stale")
            if not facts and any(p["type"] in ("decision", "finding", "constraint") for p in c["points"]):
                flags.append("unlinked")
            if len({f[2].strip().casefold() for f in facts}) < len(facts):
                flags.append("duplicate")
            if (any(f[3] == "disputed" for f in facts)
                    or len([f for f in facts if f[4]]) > len({f[4] for f in facts if f[4]})):
                flags.append("conflict")
            if c["sessions"] > 1 and c["status"] == "open":
                flags.append("ongoing")
            counts.update(flags)
        items[tid] = item
    untouched = snap.conn.execute("""SELECT count(*) FROM turn_index t JOIN turn_reviews r ON t.id=r.turn
        WHERE r.outcome IN ('"no_facts"','"filtered"') AND NOT EXISTS
        (SELECT 1 FROM topic_links l WHERE l.source=t.id)""").fetchone()[0]
    counts.update(topics=len(items), open=sum(c["status"] == "open" for c in snap.topics.values()),
                  open_items=sum(c["open_items"] for c in snap.topics.values()),
                  resolved_items=sum(c["resolved_items"] for c in snap.topics.values()),
                  edges=sum(len(links) for links in graph.values()) // 2, unclassified=untouched)
    data = {"version": VERSION, "fingerprint": snap.fingerprint, "ts": now, "run": run_id, "counts": dict(counts)}
    atomic_write_text(_path(root, audit), json.dumps({**data, "items": items}, ensure_ascii=False))
    return data


def latest(snap, root):
    reports = {}
    for key, audit in (("dream", False), ("deepdream", True)):
        report = read(root, audit)
        if report:
            items = report.pop("items")
            report["stale"] = report["fingerprint"] != snap.fingerprint
            report["findings"] = [
                {"id": tid, "title": snap.topics[tid]["title"], "flags": item["flags"]}
                for tid, item in items.items() if tid in snap.topics and item.get("flags")][:50]
            reports[key] = report
    return reports
