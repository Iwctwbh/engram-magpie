"""Bounded, ledger-local diagnostics, independent of the immutable memory events."""

import json
import time
from contextlib import contextmanager
from contextvars import ContextVar

current_turn = ContextVar("engram_log_turn", default="")
_UNCHANGED = "拉取 0，推送 0 条事件"


@contextmanager
def turn(event_id):
    token = current_turn.set(event_id)
    try:
        yield
    finally:
        current_turn.reset(token)


def public_source(source):
    return {key: value for key, value in source.items() if not key.startswith("_")}


def record(db, kind, action, reason, scope="", *, meta=None, score=None, turns=()):
    source = {k: v for k, v in (meta or {}).items() if k in ("device", "workspace", "project") and v}
    if turns:
        source["_turns"] = list(turns)
    if kind == "sync" and meta:
        source.update({k: meta[k] for k in ("_target", "checks", "since") if k in meta})
    db.execute("INSERT INTO operation_log VALUES(?,?,?,?,?,?,?)",
               (int(time.time()), kind, scope, action, reason, json.dumps(source, ensure_ascii=False), score))
    db.execute("DELETE FROM operation_log WHERE rowid <= (SELECT max(rowid) FROM operation_log)-300")


def synced(db, result, target):
    """Compact idle checks in place without hiding a failure or a real transfer."""
    reason = f"拉取 {result['pulled']}，推送 {result['pushed']} 条事件"
    meta = {"_target": target}
    if reason == _UNCHANGED:
        prev = db.execute("SELECT rowid,* FROM operation_log WHERE kind='sync' ORDER BY rowid DESC LIMIT 1").fetchone()
        if prev and prev["action"] == "success" and prev["reason"] == _UNCHANGED:
            old = json.loads(prev["source"])
            if old.get("_target") == target:
                meta.update(checks=old.get("checks", 1) + 1, since=old.get("since", prev["ts"]))
                db.execute("UPDATE operation_log SET ts=?,source=? WHERE rowid=?",
                           (int(time.time()), json.dumps(meta), prev["rowid"]))
                return
        meta.update(checks=1, since=int(time.time()))
    record(db, "sync", "success", reason, meta=meta)


def _link(event, source, links):
    if any(source.get(k) for k in ("_turns", "_results", "_appended", "_topic_refs", "_memory")):
        from .center import digest

        # A matching capture may attach a turn after the recall was displayed.
        ref = digest(event["kind"], event["ts"], source.get("_trace") or source)
        event["detail"] = ref
        if links is not None:
            links[ref] = source


def timeline(center, links=None):
    events = []
    with center.db() as db:
        for row in db.execute("SELECT * FROM gateway_log ORDER BY rowid DESC LIMIT 20"):
            source = json.loads(row["source"] or "{}")
            events.append({
                "kind": "gateway", "ts": row["ts"], "scope": row["scope"],
                "action": row["result"], "operation": row["operation"], "hits": row["hits"],
                "searched": source.pop("searched", []), "matched": source.pop("matched", []),
                "source": public_source(source),
            })
            _link(events[-1], source, links)
        for row in db.execute("""SELECT a.ts,a.scope,a.action,a.reason,a.score,l.turn_id,a.id,a.rowid AS seq FROM ai_log a
                                 LEFT JOIN ai_log_links l ON l.seq=a.rowid ORDER BY a.rowid DESC LIMIT 200"""):
            event = dict(row)
            turn_id = event.pop("turn_id")
            mid = event.pop("id")
            seq = event.pop("seq")
            events.append({"kind": "ai", **event})
            if turn_id:
                _link(events[-1], {"_turns": [turn_id], "_seq": seq}, links)
            elif event["action"] == "accepted":
                _link(events[-1], {"_memory": "mem-" + mid[:32], "_seq": seq}, links)
        for row in db.execute("""SELECT created,scope FROM inbox i WHERE state='duplicate' AND
                                 NOT EXISTS (SELECT 1 FROM ai_log a WHERE a.id=i.id AND a.action='duplicate')
                                 ORDER BY created DESC LIMIT 100"""):
            events.append({"kind": "ai", "ts": row["created"], "scope": row["scope"],
                           "action": "duplicate", "reason": "已有相同记忆，未重复写入"})
        idle = None
        for row in db.execute("SELECT * FROM operation_log ORDER BY rowid DESC LIMIT 300"):
            source = json.loads(row["source"])
            event = {**dict(row), "source": public_source(source)}
            if row["kind"] == "sync":
                if row["action"] == "success" and row["reason"] == _UNCHANGED:
                    # Fold uncompressed rows written by older releases as well.
                    if idle and idle[0] == source.get("_target"):
                        idle[1]["checks"] += source.get("checks", 1)
                        idle[1]["since"] = source.get("since", row["ts"])
                        continue
                    event.update(checks=source.get("checks", 1), since=source.get("since", row["ts"]))
                    idle = (source.get("_target"), event)
                else:
                    idle = None
            _link(event, source, links)
            events.append(event)
    events.sort(key=lambda x: x["ts"], reverse=True)
    return events


def preview(center, ref):
    """Resolve an opaque, recent reference in this ledger only; no text is stored in logs."""
    from datetime import UTC, datetime

    from engram.domain.temporal import validity

    from .center import digest
    from .gateway_evidence import clean
    from .journal import ACTOR, VERSIONS, WORK, read_turn

    links = {}
    timeline(center, links)
    if ref not in links:
        raise ValueError("日志已更新或过期，请刷新")
    link = links[ref]
    rows = []

    def add(label, text, scope=""):
        body = clean(text, 121)
        if body:
            rows.append({"label": label, "text": " ".join(body[:120].split()) +
                         ("…" if len(body) > 120 else ""), "scope": scope})

    turns = link.get("_turns", [])
    # A capture can be committed before the snapshot watcher runs. Read a
    # verified journal location only, never the uncommitted queue's prompt.
    refreshed = False
    def projected(event_id):
        with center.state.snapshots.lease() as snap:
            return snap.conn.execute("""SELECT payload_json FROM memory_events
                WHERE event_id=? AND actor=? AND kind='session_note'""", (event_id, ACTOR)).fetchone()

    for event_id in turns[:8]:
        row = projected(event_id)
        if not row:
            with center.db() as db:
                location = db.execute("SELECT * FROM job_events WHERE event_id=?", (event_id,)).fetchone()
            if not location and not refreshed:
                # A fast extraction may have retired the job before the first
                # projection of the committed turn. Catch up once per preview.
                center.state.snapshots.refresh()
                refreshed = True
                row = projected(event_id)
        if row:
            turn_data = json.loads(row[0])
        else:
            if not location or not location["stored"]:
                continue
            try:
                turn_data = read_turn(center, location["id"], location)
            except (OSError, ValueError, KeyError, TypeError):
                continue
        if turn_data.get("schema_version") == WORK:
            for part in turn_data["topics"]:
                add("工作进展", part["title"] + " · " + "、".join(p["text"] for p in part["points"]), part["scope"])
        elif turn_data.get("schema_version") in VERSIONS:
            add("用户消息", turn_data.get("message"))
            from .interactions import valid

            detail = turn_data.get("interaction")
            if valid(detail):
                for item in detail["tools"]:
                    add(item["name"] or "工具结果", item["text"])
                add("可见回答" if detail["completion"] == "success" else "回答片段", detail["reply"])
    with center.state.snapshots.lease() as snap:
        now = datetime.now(UTC)
        if link.get("_memory"):
            row = snap.conn.execute("""SELECT text,scope FROM memory_nodes
                WHERE memory_id=? AND status='active'""", (link["_memory"],)).fetchone()
            if row:
                add("已写入记忆", *row)
        for tid, rev in link.get("_topic_refs", ()):
            card = snap.topics.get(tid)
            if card and card["rev"] == rev:
                add("工作主题", card["summary"], card["scope"])
        for field, label in (("_results", "检索匹配"), ("_appended", "附加核心摘要")):
            for mid, revision in link.get(field, ()):
                row = snap.conn.execute("""SELECT scope,text,valid_from,valid_until FROM memory_nodes
                    WHERE memory_id=? AND status='active'""", (mid,)).fetchone()
                if (row and digest(*row[:2]) == revision and
                        validity({"valid_from": row[2], "valid_until": row[3]}, now) not in ("past", "future")):
                    add(label, row[1], row[0])
    return {"rows": rows, "more": max(0, len(turns) - 8)}
