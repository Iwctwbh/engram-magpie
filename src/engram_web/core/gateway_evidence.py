"""Temporary, opt-in context for a tool-using gateway turn.

Only an exact continuation can consume a staged turn. Never read a caller's
files or transcript and never use an assistant message as a user statement.
"""

import json
import secrets
import time

from . import recall, routing
from .center import digest, sensitive

TTL = 1800
MAX_TOOLS = 8


def enabled(options):
    return options.learn and options.capture_context


def clean(value, limit):
    if not isinstance(value, str) or not value.strip() or recall.is_background_prompt(value) or sensitive(value):
        return ""
    if any(marker in value for marker in ("[engram-context]", "[engram-internal]", "data:image/")):
        return ""
    if value.lstrip().startswith(("# AGENTS.md", "<environment_context>", "<permissions instructions>",
                                 "<system-reminder>", "<developer_instructions>")):
        return ""
    return value.strip()[:limit]


def purge(db, *, active):
    if not active:
        db.execute("DELETE FROM gateway_meta WHERE stage='session'")
        db.execute("""UPDATE gateway_meta SET body=json_remove(body,'$._evidence')
                      WHERE stage='job' AND json_valid(body) AND json_type(body,'$._evidence') IS NOT NULL""")
        return
    db.execute("""DELETE FROM gateway_meta WHERE stage='session'
                  AND coalesce(json_extract(body,'$.updated'),0)<?""", (time.time() - TTL,))


def caller(event, scope, opt):
    # AI may identify the project between a tool call and its result. A
    # manual project remains a strict boundary throughout the tool turn.
    identity = routing.turn_scope(scope, opt, event.provenance(scope))
    return digest(event.key, event.session, identity, event.cwd, event.device, event.agent, event.model)


def tools(notes, values):
    unique = dict.fromkeys(notes)
    for value in values:
        text = clean(value, 1600)
        if text:
            unique[text] = None
    return list(unique)[-MAX_TOOLS:]


def stage(center, event, scope):
    """Stage only successful calls. A resume contains call IDs, never tool output."""
    denied = {"state": "skipped"}
    if not event.gateway or not event.session or not event.call_ids:
        return denied
    ids = [digest(value) for value in event.call_ids if value and len(value) <= 300]
    if not ids:
        return denied
    with center.lock, center.db() as db:
        options = center.options()
        if not enabled(options):
            return {"state": "disabled"}
        key = caller(event, scope, options)
        purge(db, active=True)
        if event.evidence_action == "begin":
            if not clean(event.text, 4000):
                return denied
            turn = secrets.token_hex(16)
            data = {"query": event.text, "tools": [], "source": event.provenance(scope)}
            if event.log_ref:
                data["source"]["_trace"] = event.log_ref
        elif event.evidence_action == "resume":
            matches = [
                row["session"] for row in db.execute(
                    "SELECT session,body FROM gateway_meta WHERE stage='session' AND id=?", (key,)
                )
                if set(ids) == set(json.loads(row["body"]).get("calls", []))
            ]
            if len(matches) != 1:
                return denied
            return {"state": "matched", "turn": matches[0]}
        elif event.evidence_action == "append":
            turn = event.turn
            row = db.execute(
                "SELECT body FROM gateway_meta WHERE stage='session' AND id=? AND session=?", (key, turn)
            ).fetchone()
            if not row:
                return denied
            data = json.loads(row[0])
            data["tools"] = tools(data["tools"], event.events)
        else:
            return denied
        data.update(calls=ids, updated=int(time.time()))
        db.execute(
            "INSERT OR REPLACE INTO gateway_meta VALUES('session',?,?,?)",
            (key, turn, json.dumps(data, ensure_ascii=False)),
        )
        db.execute("""DELETE FROM gateway_meta WHERE rowid IN
                      (SELECT rowid FROM gateway_meta WHERE stage='session'
                       ORDER BY rowid DESC LIMIT -1 OFFSET 128)""")
        return {"state": "staged", "turn": turn}


def capture(center, event, scope):
    """Do not treat an unmatched tool result or an expired turn as a new user message."""
    source = event.provenance(scope)
    if event.log_ref:
        source["_trace"] = event.log_ref
    query = event.text
    session = digest(event.session) if event.session else ""
    with center.lock:
        options = center.options()
        opt_in = event.gateway and enabled(options)
        notes = []
        if event.turn:
            if not opt_in or not session:
                return "skipped", {}
            key = caller(event, scope, options)
            with center.db() as db:
                row = db.execute(
                    "SELECT body FROM gateway_meta WHERE stage='session' AND id=? AND session=?",
                    (key, event.turn),
                ).fetchone()
            if not row:
                return "skipped", {}
            data = json.loads(row[0])
            if data["updated"] < time.time() - TTL:
                return "skipped", {}
            query = data["query"]
            source = {**data["source"], **source}
            notes = tools(data["tools"], event.events)
        evidence = []
        if opt_in:
            prefix = "gateway:" + (session or digest(event.key, query))
            evidence = [
                {"kind": "tool_event", "locator": f"{prefix}:event-{i}", "note": text}
                for i, text in enumerate(notes)
            ]
            reply = clean(event.reply, 2400)
            if reply:
                evidence.append({"kind": "assistant_response", "locator": prefix, "note": reply})
        if event.gateway:
            source["_turn_scope"] = routing.turn_scope(scope, options, source)
        status = center.enqueue(scope, query, session, provenance=source, evidence=evidence)
        if event.turn and status != "full":
            with center.db() as db:
                db.execute("DELETE FROM gateway_meta WHERE stage='session' AND id=? AND session=?",
                           (key, event.turn))
        return status, source


def support(item, quote, prompt, evidence, fields):
    """Persist only verbatim excerpts selected for this one fact, never entire answers or files."""
    excerpts = []
    for name, kind in (("tool_quote", "tool_event"), ("answer_quote", "assistant_response")):
        citation = item.get(name)
        if not isinstance(citation, str) or not 4 <= len(citation.strip()) <= 400 or sensitive(citation):
            continue
        for source in evidence:
            if source["kind"] == kind and citation in source["note"]:
                excerpts.append({**source, "note": citation})
                break
    if quote in prompt:
        return excerpts
    # A question alone cannot substantiate an answer. Require a real tool
    # result, and prohibit changes to user preferences, policy or permissions.
    if fields["type"] not in ("fact", "code_change", "state") or fields["level"] != "normal":
        raise ValueError("Only project facts can rely on tool output")
    if len(quote.strip()) < 4:
        raise ValueError("Insufficient tool quote")
    for source in evidence:
        if source["kind"] == "tool_event" and quote in source["note"]:
            return [{**source, "note": quote}, *[e for e in excerpts if e["kind"] == "assistant_response"]]
    raise ValueError("Missing tool evidence")
