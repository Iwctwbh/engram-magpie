"""Read the selected account's committed turns, topic cards and ledger ancestry."""
import json

from . import journal, topic_report

PAGE = 20


def _part(card):
    return {k: card[k] for k in ("id", "scope", "ticket", "title", "status", "kind", "updated", "sessions",
                                  "open_items", "resolved_items")}


def _title(p):
    if p.get("schema_version") == journal.WORK:
        return " · ".join((t["ticket"] + " " + t["title"]).strip() for t in p["topics"])
    return p["message"]


def _scopes(conn, eid, scope, completion):
    # Preserve the request's original scope for authorisation and replay.
    # A working note may contain contributions to two different scopes.
    if completion == "work":
        scopes = [s for s, in conn.execute(
            "SELECT DISTINCT json_extract(body,'$.scope') FROM topic_parts WHERE turn=? ORDER BY 1", (eid,))]
        if scopes:
            return {"scope": scopes[0], "scopes": scopes}
    return {"scope": scope}


def _raw(center, conn, event):
    row = conn.execute("""
        SELECT l.chunk,l.line,l.byte_offset
        FROM memory_events e JOIN ledger_locations l USING(event_id) WHERE e.event_id=?""", (event,)).fetchone()
    if row:
        envelope = journal.read_event(center, {"event_id": event, "chunk": row[0], "byte_offset": row[2]})
        kind = "work" if envelope["payload"].get("schema_version") == journal.WORK else envelope["kind"]
        return {"id": event, "kind": kind, "event": envelope, "chunk": row[0], "line": row[1]}
    raise ValueError("本账本没有找到此事件")


def _memory_links(conn, ids):
    return [{"id": mid, "text": text, "scope": scope, "status": status}
            for mid, text, scope, status in conn.execute("""
                SELECT n.memory_id,n.text,n.scope,n.status FROM memory_nodes n
                WHERE EXISTS (SELECT 1 FROM json_each(n.payload_json,'$.source_event_ids') j
                              WHERE j.value IN (SELECT value FROM json_each(?)))
                ORDER BY n.sequence DESC LIMIT 30""", (json.dumps(ids),))]


def _details(center, snap, mode, event):
    conn = snap.conn
    if mode == "topics":
        card = snap.topics.get(event)
        if not card:
            raise ValueError("主题已更新，请刷新")
        related = sorted(topic_report.relations(snap).get(event, ()))[:12]
        return {**_part(card), "points": card["points"], "count": len(card["sources"]),
                "related": [_part(snap.topics[tid]) for tid in related],
                "memories": _memory_links(conn, card["sources"])}
    raw = _raw(center, conn, event)
    if mode == "all":
        return raw
    p = raw["event"]["payload"]
    info = conn.execute("""SELECT t.refs,t.session,r.outcome,r.receipt,r.replay,r.count
        FROM turn_index t LEFT JOIN turn_reviews r ON r.turn=t.id WHERE t.id=?""", (event,)).fetchone()
    if not info:
        raise ValueError("找不到原始对话事件")
    cards = [_part(snap.topics[tid]) for tid, in conn.execute(
        "SELECT DISTINCT id FROM topic_links WHERE source=?", (event,)) if tid in snap.topics]
    return {"id": event, "message": _title(p), "context": p["context"],
            "completion": "work" if raw["kind"] == "work" else p.get("interaction", {}).get("completion", "question"),
            "points": [point for part in p.get("topics", []) for point in part["points"]] if raw["kind"] == "work" else [],
            **_scopes(conn, event, p["scope"], raw["kind"]),
            "ts": p["received_at"], "session": info[1], "origin": p["origin"],
            "interaction": p.get("interaction"), "redacted": p.get("redacted", False),
            "reviews": info[5] or 0, "outcome": json.loads(info[2]) if info[2] else None,
            "refs": json.loads(info[0]), "receipt": info[3], "replay": bool(info[4]),
            "chunk": raw["chunk"], "line": raw["line"], "topics": cards,
            "memories": _memory_links(conn, [event])}


def _turns(conn, q, scope, session, topic, state, offset):
    where, params = ["1=1"], []
    if scope:
        where.append("""((t.completion<>'work' AND t.scope=?) OR (t.completion='work' AND EXISTS(
            SELECT 1 FROM topic_parts p WHERE p.turn=t.id AND json_extract(p.body,'$.scope')=?)))""")
        params.extend((scope, scope))
    if session:
        where.append("t.session=?")
        params.append(session)
    if topic:
        where.append("EXISTS(SELECT 1 FROM topic_links WHERE source=t.id AND id=?)")
        params.append(topic)
    if q:
        where.append("(instr(lower(e.payload_json),lower(?))>0 OR instr(t.id,?)>0)")
        params.extend((q, q))
    if state == "work":
        where.append("t.completion='work'")
    elif state == "legacy":
        where.append("t.completion<>'work'")
    elif state == "incomplete":
        where.append("t.completion NOT IN ('question','success','work')")
    elif state == "no_facts":
        where.append("r.outcome IN ('\"no_facts\"','\"filtered\"')")
    elif state == "unprocessed":
        where.append("r.turn IS NULL AND t.completion<>'work'")
    elif state == "linked":
        where.append("EXISTS(SELECT 1 FROM topic_links WHERE source=t.id)")
    elif state == "archived":
        where.append("t.completion NOT IN ('question','work')")
    elif state:
        raise ValueError("请选择有效的事件类型")
    statement = """ FROM turn_index t JOIN memory_events e ON e.event_id=t.id
                 LEFT JOIN turn_reviews r ON r.turn=t.id WHERE """ + " AND ".join(where)
    total = conn.execute("SELECT count(*)" + statement, params).fetchone()[0]
    return total, [
        {"id": eid, **_scopes(conn, eid, sc, status), "ts": ts, "completion": status,
         "title": _title(json.loads(payload))[:180],
         "context": json.loads(payload)["context"], "outcome": json.loads(result) if result else None,
         "linked": count, "replay": bool(replayed), "session": sid}
        for eid, sc, ts, status, payload, result, count, replayed, sid in conn.execute("""
            SELECT t.id,t.scope,t.ts,t.completion,e.payload_json,r.outcome,
                   (SELECT count(DISTINCT id) FROM topic_links WHERE source=t.id),r.replay,t.session"""
            + statement + " ORDER BY t.seq DESC LIMIT ? OFFSET ?", [*params, PAGE, offset])]


def view(center, *, mode, q="", event="", session="", topic="", scope="", state="", offset=0, refresh=False):
    """Pagination and event detail are distinct; never preload answer or tool bodies into a list."""
    if refresh:
        center.state.snapshots.refresh()
    with center.state.snapshots.lease() as snap:
        if event:
            return _details(center, snap, mode, event)
        conn = snap.conn
        q = q.strip()
        header = {"pageSize": PAGE, "events": conn.execute("SELECT count(*) FROM memory_events").fetchone()[0],
                  "topics": len(snap.topics),
                  "turns": conn.execute("SELECT count(*) FROM turn_index").fetchone()[0],
                  "fingerprint": snap.fingerprint}
        if mode == "topics":
            cards = list(snap.topics.values())
            header["scopes"] = sorted({c["scope"] for c in cards})
            if state:
                cards = [c for c in cards if c["status"] == state or c["kind"] == state]
            if scope:
                cards = [c for c in cards if c["scope"] == scope]
            if q:
                cards = [c for c in cards if q.casefold() in c["summary"].casefold()
                         or q in c["id"] or any(q.casefold() in (p["text"] + " " + p.get("subject", "")).casefold()
                                                for p in c["points"])]
            cards.sort(key=lambda c: (-c["updated"], c["id"]))
            return {**header, "total": len(cards),
                    "rows": [{**_part(c), "count": len(c["sources"]), "summary": c["summary"]}
                             for c in cards[offset:offset+PAGE]]}
        if mode == "turns":
            header["scopes"] = [r[0] for r in conn.execute("""
                SELECT scope FROM turn_index WHERE completion<>'work'
                UNION SELECT json_extract(p.body,'$.scope') FROM topic_parts p
                JOIN turn_index t ON p.turn=t.id WHERE t.completion='work' ORDER BY 1""")]
            total, rows = _turns(conn, q, scope, session, topic, state, offset)
        else:
            header["scopes"] = []
            match = " WHERE instr(lower(payload_json),lower(?))>0 OR instr(lower(event_id||kind||actor),lower(?))>0" if q else ""
            params = [q, q] if q else []
            total = conn.execute("SELECT count(*) FROM memory_events" + match, params).fetchone()[0]
            rows = [{"id": eid, "kind": kind, "ts": ts, "actor": actor} for eid, kind, ts, actor in conn.execute(
                """SELECT event_id,CASE WHEN kind='session_note' AND json_extract(payload_json,'$.schema_version')=?
                   THEN 'work' ELSE kind END,ts,actor FROM memory_events""" + match + " ORDER BY rowid DESC LIMIT ? OFFSET ?",
                [journal.WORK, *params, PAGE, offset])]
        return {**header, "total": total, "rows": rows}
