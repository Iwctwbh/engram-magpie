"""The optional visible part of a gateway turn. Never archive a raw provider frame."""

import re

MAX_REPLY = 8000
MAX_TOOLS = 8
MAX_TOOL_TEXT = 1600
MAX_INTERIM = 4
COMPLETIONS = {"success", "error", "interrupted", "incomplete"}
STATES = {"observed", "error", "filtered", "missing"}
TOOL_NAME = re.compile(r"[\w.-]{1,100}")
TICKET = re.compile(r"(?<![A-Za-z0-9_])([A-Za-z][A-Za-z0-9_]{1,14}-[1-9]\d{0,8})(?![A-Za-z0-9_])")
_DOCUMENT = re.compile(
    r"(?<![\w.-])[\w.-]{1,100}\.(?:docx?|xlsx?|pdf|pptx?|md|csv|txt|json|ya?ml|sql|py|ts|go|cs|vue|js)\b",
    re.IGNORECASE,
)


def references(text):
    """Labels only. Do not store a URL, query string or local file path as a source."""
    tickets = list(dict.fromkeys(m.upper() for m in TICKET.findall(text)))[:8]
    names = list(dict.fromkeys(_DOCUMENT.findall(text)))[:8]
    return {"tickets": tickets, "documents": names}


def name(value):
    from .center import sensitive

    return value if isinstance(value, str) and TOOL_NAME.fullmatch(value) and not sensitive(value) else ""


def record(data, event=None, *, pending=False):
    """Associate outputs with the server-staged calls, even for out-of-order parallel tools.

    The call ID is used only in the temporary bridge. A tool with no visible output
    is not evidence of success. Keep a short, ordered slice, with omissions explicit.
    """
    from .center import digest
    from .gateway_evidence import MASK, masked

    results = {}
    if event:
        for item in event.results:
            ref = digest(item.call_id)
            results[ref] = None if ref in results else item  # ambiguous output cannot prove anything
    seen = list(data.get("steps", []))
    interim = list(data.get("interim", []))
    batch = list(zip(data.get("calls", []), data.get("names", [])))
    omitted = bool(data.get("omitted") or len(batch) > MAX_TOOLS or (event and event.tools_truncated))
    if len(batch) > MAX_TOOLS:
        # A hook may see up to 32 calls, but transfers only eight outputs.
        # Prefer those actually observed and keep the original invocation order.
        paired = [pair for pair in batch if results.get(pair[0])]
        unpaired = [pair for pair in batch if not results.get(pair[0])]
        keep = set((paired + unpaired)[:MAX_TOOLS])
        batch = [pair for pair in batch if pair in keep]
    for cid, label in batch:
        result = results.get(cid)
        note = masked(result.text, MAX_TOOL_TEXT) if result else ""
        state = result.state if result else "missing"
        if result and result.text and not note:
            state = "filtered"
        if state in ("filtered", "missing"):
            note = ""
        elif not note and state == "observed":
            state = "missing"
        seen.append({"name": name(label), "state": state, "text": note,
                     "truncated": bool(result and result.truncated)})
    if event and not pending:
        # Calls without a session/call identity cannot be safely joined.
        for label in event.call_names:
            seen.append({"name": name(label), "state": "missing", "text": "", "truncated": False})
    reply = masked(event.reply, MAX_REPLY) if event else ""
    truncated = bool(event and (event.reply_truncated or len(event.reply) > MAX_REPLY))
    filtered = bool(event and (event.reply_filtered or (event.reply and not reply) or MASK in reply))
    if pending:
        if reply:
            interim.append(reply[:600].strip())
        data.update(steps=seen[-MAX_TOOLS:], interim=interim[-MAX_INTERIM:],
                    omitted=bool(omitted or len(seen) > MAX_TOOLS
                                 or len(interim) > MAX_INTERIM or len(reply) > 600 or filtered or truncated))
        return
    return {
        "completion": event.completion if event and event.completion in COMPLETIONS else "incomplete",
        "reply": reply, "reply_truncated": truncated, "reply_filtered": filtered,
        "tools": seen[-MAX_TOOLS:], "interim": interim,
        "omitted": bool(omitted or len(seen) > MAX_TOOLS),
    }


def valid(value):
    """Check the exact data shape again at the journal and replay boundaries."""
    from .gateway_evidence import reusable

    def safe(text, limit):
        return text == "" or (reusable(text, limit) and text == text.strip())

    if not isinstance(value, dict) or set(value) != {
        "completion", "reply", "tools", "interim", "omitted", "reply_truncated", "reply_filtered"
    }:
        return False
    if (not isinstance(value["completion"], str) or value["completion"] not in COMPLETIONS
            or not safe(value["reply"], MAX_REPLY)
            or not all(isinstance(value[k], bool) for k in ("omitted", "reply_truncated", "reply_filtered"))
            or not isinstance(value["interim"], list) or len(value["interim"]) > MAX_INTERIM
            or not all(safe(t, 600) for t in value["interim"])
            or not isinstance(value["tools"], list) or len(value["tools"]) > MAX_TOOLS):
        return False
    for step in value["tools"]:
        if (not isinstance(step, dict) or set(step) != {"state", "text", "name", "truncated"}
                or not isinstance(step["state"], str) or step["state"] not in STATES
                or step["name"] != name(step["name"]) or not isinstance(step["truncated"], bool)
                or not safe(step["text"], MAX_TOOL_TEXT)
                or (step["state"] in ("filtered", "missing") and step["text"])):
            return False
    return True


def evidence(value, session):
    """Only observed, non-error tools are eligible sources for durable facts."""
    if not valid(value):
        return []
    prefix = "gateway:" + session
    items = [
        {"kind": "tool_event", "locator": f"{prefix}:event-{i}", "note": step["text"]}
        for i, step in enumerate(value["tools"]) if step["state"] == "observed" and step["text"]
    ]
    if value["reply"] and value["completion"] == "success":
        items.append({"kind": "assistant_response", "locator": prefix, "note": value["reply"]})
    return items
