"""Temporary, opt-in context for a tool-using gateway turn.

Only an exact continuation can consume a staged turn. Never read a caller's
files or transcript and never use an assistant message as a user statement.
"""

import json
import re
import secrets
import time

from . import feedback, interactions, recall, routing
from .center import digest, sensitive

TTL = 1800
MAX_TOOLS = 8
MASK = "[已脱敏]"
_BLOCK = re.compile(
    r"不要(?:记住|保存|记录|存储)|别(?:记住|记录|保存)|不记录|(?:do not|don't) (?:save|remember|record)"
    r"|-----BEGIN .*KEY|data:image/|<(?:think(?:ing)?|reasoning|system-reminder)\b|<\|(?:analysis\|>|channel\|>analysis)",
    re.IGNORECASE,
)
_OPAQUE = re.compile(
    r"\{\{[A-Za-z][\w-]{0,63}_[a-z0-9]{8}\}\}"
    r"|\b(?:sk-[\w-]{10,}|github_pat_[\w-]+|gh[pousr]_\w{12,}|AKIA[A-Z0-9]{16}|eyJ[\w-]{8,}\.[\w-]{8,}\.[\w-]{6,})\b",
    re.ASCII,
)
_ASSIGNMENT = re.compile(
    r"""(?:^|[\s?&"'])(?:authorization|cookie|set-cookie|access_token|signature|x-amz-signature|"""
    r"""private_key|client_secret|passwd|pwd|sessionid|refresh_token)["']?\s*[:=]|"""
    r"""(?:api[_ -]?key|token|secret|password|密钥|密码)["']?\s*[:=：]""", re.IGNORECASE)


def masked(value, limit):
    """Remove complete credential lines or delimited secrets *before* storage.

    Do not rewrite earlier ledger bytes. Never retain a reversible mapping.
    """
    if not isinstance(value, str) or _BLOCK.search(value):
        return ""
    value = _OPAQUE.sub(MASK, value)
    if sensitive(value) or _ASSIGNMENT.search(value):
        lines = value.splitlines()
        for index, line in enumerate(lines):
            if sensitive(line) or _ASSIGNMENT.search(line):
                if (re.search(r"""[:=：]\s*["']?\s*$|\\\s*$""", line)
                        or index+1 < len(lines) and lines[index+1][:1].isspace()):
                    return ""
                lines[index] = MASK
        value = "\n".join(lines)
    return clean(value, limit) if value.replace(MASK, "").strip() else ""


def reusable(value, limit):
    """Legacy input may predate a filter. Never edit its bytes or submit it if now unsafe."""
    return (isinstance(value, str) and len(value) <= limit and bool(value.strip())
            and masked(value, limit) == value.strip())


def enabled(options):
    return options.learn and options.capture_context


def clean(value, limit):
    if not isinstance(value, str) or not value.strip() or recall.is_background_prompt(value) or sensitive(value):
        return ""
    if any(marker in value.casefold() for marker in (
        "[engram-context]", "[engram-internal]", "data:image/", "<think>", "<thinking>",
        "<system-reminder", "<reasoning>", "<|analysis|>", "<|channel|>analysis",
    )):
        return ""
    if value.lstrip().startswith(("# AGENTS.md", "<environment_context>", "<permissions instructions>",
                                 "<system-reminder>", "<developer_instructions>")):
        return ""
    return value.strip()[:limit].rstrip()


def purge(db, *, active, archive=False):
    if not archive:
        db.execute("""UPDATE gateway_meta SET body=json_remove(body,'$._interaction')
                      WHERE stage='job' AND json_valid(body) AND json_type(body,'$._interaction') IS NOT NULL""")
        db.execute("""DELETE FROM gateway_meta WHERE stage='session'
                      AND json_extract(body,'$.archive')=1""")
    if not active:
        db.execute("DELETE FROM gateway_meta WHERE stage='session'")
        db.execute("""UPDATE gateway_meta SET body=json_remove(body,'$._evidence')
                      WHERE stage='job' AND json_valid(body) AND json_type(body,'$._evidence') IS NOT NULL""")
        return
    db.execute("""DELETE FROM gateway_meta WHERE stage='session' AND coalesce(json_extract(body,'$.archive'),0)=0
                  AND coalesce(json_extract(body,'$.updated'),0)<?""", (time.time() - TTL,))


def expire(center, options):
    """A tool request never followed by another frame is incomplete, never a success."""
    if not enabled(options) or not options.archive_context:
        return
    with center.db() as db:
        expired = db.execute("""SELECT id,session,body FROM gateway_meta WHERE stage='session'
            AND json_extract(body,'$.archive')=1 AND json_extract(body,'$.updated')<? LIMIT 8""",
                             (time.time() - TTL,)).fetchall()
    for key, turn, raw in expired:
        data = json.loads(raw)
        source = data["source"]
        status = center.enqueue(data["scope"], data["query"], source["session_digest"],
                                provenance=source, interaction=interactions.record(data))
        if status == "full" and data["updated"] > time.time() - 86400:
            return
        with center.db() as db:
            db.execute("DELETE FROM gateway_meta WHERE stage='session' AND id=? AND session=? AND body=?",
                       (key, turn, raw))


def caller(event, scope, opt):
    # AI may identify the project between a tool call and its result. A
    # manual project remains a strict boundary throughout the tool turn.
    identity = routing.turn_scope(scope, opt, event.provenance(scope))
    return digest(event.key, event.session, identity, event.cwd, event.device, event.agent, event.model)


def tools(notes, values):
    unique = dict.fromkeys(notes)
    for value in values:
        text = masked(value, 1600)
        if text:
            unique[text] = None
    return list(unique)[-MAX_TOOLS:]


def stage(center, event, scope):
    """Stage only successful calls. A resume contains call IDs, never tool output."""
    denied = {"state": "skipped"}
    if not event.gateway or not event.session or not event.call_ids:
        return denied
    ids = [digest(value) for value in event.call_ids if value and len(value) <= 300]
    if not ids or len(set(ids)) != len(event.call_ids):
        return denied
    with center.lock, center.db() as db:
        options = center.options()
        if not enabled(options):
            return {"state": "disabled"}
        key = caller(event, scope, options)
        purge(db, active=True, archive=options.archive_context)
        if event.evidence_action == "begin":
            query = masked(event.text, 4000)
            if not query:
                return denied
            for sid, body in db.execute("SELECT session,body FROM gateway_meta WHERE stage='session' AND id=?", (key,)):
                previous = json.loads(body)
                if (set(previous.get("calls", ())) == set(ids) and previous["updated"] >= time.time() - TTL
                        and previous["query"] == query):
                    return {"state": "staged", "turn": sid}
            turn = secrets.token_hex(16)
            data = {"query": query, "tools": [], "source": event.provenance(scope)}
            if options.archive_context and event.completion:
                data.update(archive=True, scope=scope)
                data["source"]["_turn_scope"] = routing.turn_scope(scope, options, data["source"])
            if event.log_ref:
                data["source"]["_trace"] = event.log_ref
                data["source"]["_injected"] = event.injected
        elif event.evidence_action == "resume":
            matches = [
                (row["session"], data) for row in db.execute(
                    "SELECT session,body FROM gateway_meta WHERE stage='session' AND id=?", (key,)
                )
                if set(ids) == set((data := json.loads(row["body"])).get("calls", []))
                and data["updated"] >= time.time() - TTL
            ]
            if len(matches) != 1:
                return denied
            return {"state": "matched", "turn": matches[0][0],
                    "archive_context": bool(matches[0][1].get("archive") and options.archive_context)}
        elif event.evidence_action == "append":
            turn = event.turn
            row = db.execute(
                "SELECT body FROM gateway_meta WHERE stage='session' AND id=? AND session=?", (key, turn)
            ).fetchone()
            if not row:
                return denied
            data = json.loads(row[0])
            if data["updated"] < time.time() - TTL:
                return denied
            data["tools"] = tools(data["tools"], event.events)
        else:
            return denied
        if data.get("archive"):
            interactions.record(data, event, pending=True)
            data["names"] = [interactions.name(n) for n in (event.call_names + [""] * len(ids))[:len(ids)]]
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
    query = masked(event.text, 4000)
    if not query:
        return "skipped", {}
    session = digest(event.session) if event.session else ""
    with center.lock:
        options = center.options()
        opt_in = event.gateway and enabled(options)
        archive = opt_in and options.archive_context and bool(event.completion)
        if event.completion and event.completion != "success" and not archive:
            return "skipped", {}
        data = {}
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
            archive = archive and data.get("archive", False)
            source = {**data["source"], **source}
            notes = tools(data["tools"], event.events)
        evidence = []
        if opt_in:
            prefix = "gateway:" + (session or digest(event.key, query))
            evidence = [
                {"kind": "tool_event", "locator": f"{prefix}:event-{i}", "note": text}
                for i, text in enumerate(notes)
            ]
            reply = masked(event.reply, 2400)
            if reply:
                evidence.append({"kind": "assistant_response", "locator": prefix, "note": reply})
        if event.gateway:
            source["_turn_scope"] = routing.turn_scope(scope, options, source)
        interaction = interactions.record(data, event) if archive else None
        if interaction:
            evidence = interactions.evidence(interaction, session or digest(event.key, query))
        feedback.acknowledge(center, event, source, query, options)
        status = center.enqueue(scope, query, session, provenance=source, evidence=evidence,
                                interaction=interaction)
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
        if (not isinstance(citation, str) or not 4 <= len(citation.strip()) <= 400
                or sensitive(citation) or MASK in citation):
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
