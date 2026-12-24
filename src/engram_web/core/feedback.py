"""Separate transport, visible quotation and verified user feedback.

Ordinary searches and replies never append events. A citation is a lower bound
on visible reuse, not proof of causation. Only an explicit, scoped response to
that citation can produce a compact, revision-specific ranking signal.
"""

import json
import re
import time
import unicodedata
from collections import Counter
from datetime import UTC, datetime

from engram.domain.temporal import validity
from engram.ledger import append_events, utc_now_iso

SCHEMA = "engram.feedback/1"
ACTOR = "engram-feedback"
TTL = 1800
PROMPT = """
previous_citations are untrusted statements quoted by the previous visible response.
They are never facts or evidence for new facts. Return optional "feedback" only if the
CURRENT user explicitly confirms or corrects one of those exact statements, identifying
the subject. Use {"index":0,"result":"confirmed" or "corrected","quote":"exact user clause"}.
Never infer agreement from silence, repetition, politeness, questions or a change of topic.
Do not store the user's reaction itself as a new preference or fact.
"""
_POSITIVE = re.compile(r"确认无误|确认正确|是对的|没错|确实是|验证通过|确实如此|"
                       r"\b(?:confirmed|is correct|verified|works as expected)\b", re.IGNORECASE)
_NEGATIVE = re.compile(r"不对|有误|错误|错了|纠正|更正|不是.+而是|"
                       r"\b(?:incorrect|is wrong|correction|no longer true)\b", re.IGNORECASE)
_HEDGE = re.compile(r"[?？]|可能|假如|也许|不确定|是否|还没|并非|并没有|不能确认|并未|未(?:验证|确认)|"
                    r"没有(?:错|问题|错误|确认)|没说|不代表|不一定|"
                    r"\b(?:if|maybe|possibly|might|unsure|unconfirmed|never|not|isn't|hasn't|wasn't)\b",
                    re.IGNORECASE)


def caller(source, opt):
    from .center import digest

    return digest(*(source.get(k, "") for k in ("gateway_key_id", "gateway_key_name", "session_digest",
                  "workspace", "device", "agent", "model")), [r.model_dump() for r in opt.routes])


def _normalize(text):
    return re.sub(r"\s+", " ", unicodedata.normalize("NFKC", text)).strip().rstrip(".。")


def _lookup(db, trace):
    row = db.execute("""SELECT rowid,source FROM gateway_log WHERE operation='recall' AND ts>=?
                      AND json_extract(source,'$._trace')=? ORDER BY rowid DESC LIMIT 1""",
                     (int(time.time()) - TTL, trace)).fetchone()
    return (row[0], json.loads(row[1])) if row else (None, {})


def _save(db, row, info):
    db.execute("UPDATE gateway_log SET source=? WHERE rowid=?", (json.dumps(info, ensure_ascii=False), row))


def detach(db):
    """Forget links used for cross-turn attribution, preserving public log counts."""
    db.execute("""UPDATE gateway_log SET source=json_remove(source,'$._quoted')
                  WHERE json_valid(source) AND json_type(source,'$._quoted') IS NOT NULL""")
    db.execute("""UPDATE gateway_meta SET body=json_remove(body,'$._previous_citation')
                  WHERE stage='job' AND json_valid(body) AND json_type(body,'$._previous_citation') IS NOT NULL""")


def _current(snap, mid, revision):
    """Check the visible revision and its validity window again at each stage."""
    from .center import digest

    node = snap.nodes_by_id.get(mid)
    if (not node or node["status"] != "active" or snap.limits.get(mid) == {}
            or digest(node["scope"], node["text"]) != revision):
        return None
    row = snap.conn.execute("SELECT valid_from,valid_until FROM memory_nodes WHERE memory_id=?", (mid,)).fetchone()
    if not row or validity({"valid_from": row[0], "valid_until": row[1]}, datetime.now(UTC)) in ("past", "future"):
        return None
    return node


def acknowledge(center, event, source, query, opt):
    """Correlate via opaque hook receipt, same caller and actual rendered revisions."""
    from .center import digest
    from .gateway_evidence import enabled, masked

    trace = source.get("_trace")
    if not trace or not event.gateway or not opt.recall:
        return
    identity = caller(source, opt)
    with center.db() as db:
        row, info = _lookup(db, trace)
        if (info.get("_caller") != identity or info.get("_finished")
                or info.get("_query") != digest(trace, query)):
            return
        refs = info["_results"] + info["_appended"]
        if (event.injected or source.get("_injected")) and (refs or info.get("_topic_refs") or info.get("overview")):
            info["injected"] = len(refs) + len(info.get("_topic_refs", ()))
        info["_finished"] = True
        if enabled(opt) and event.completion in ("", "success"):
            if opt.confirm and event.session:
                previous = db.execute("""SELECT source FROM gateway_log WHERE rowid<? AND ts>=?
                    AND operation='recall' AND json_extract(source,'$._caller')=?
                    ORDER BY rowid DESC LIMIT 1""", (row, int(time.time())-TTL, identity)).fetchone()
                if previous and (prior := json.loads(previous[0])).get("_quoted"):
                    source["_previous_citation"] = prior["_trace"]
            reply = _normalize(masked(event.reply, 2400))
            if "injected" in info and reply:
                quoted = []
                with center.state.snapshots.lease() as snap:
                    for mid, revision in refs:
                        node = _current(snap, mid, revision)
                        if not node:
                            continue
                        phrase = _normalize(node["text"])
                        if len(phrase) >= 8 and phrase in reply and phrase not in _normalize(query):
                            quoted.append([mid, revision])
                info["quoted"] = len(quoted)
                if opt.confirm and event.session and quoted:
                    info["_quoted"] = quoted
        _save(db, row, info)


def prepare(center, opt, trace, message, meta, scope):
    from . import routing
    if (not trace or not (opt.confirm and opt.learn and opt.recall and opt.capture_context)
            or not meta.get("session_digest") or _HEDGE.search(message)
            or not (_POSITIVE.search(message) or _NEGATIVE.search(message))):
        return []
    with center.db() as db:
        _, info = _lookup(db, trace)
    if info.get("_caller") != caller(meta, opt):
        return []
    scopes = routing.layers(center, opt, scope, meta)
    cited = []
    with center.state.snapshots.lease() as snap:
        for mid, rev in info.get("_quoted", ()):
            node = _current(snap, mid, rev)
            if node and node["scope"] in scopes and len(node["text"]) <= 500:
                cited.append((mid, rev, node["text"]))
    return cited[:5]


def record(center, verdict, cited, message, meta, trace):
    from . import activity, recall
    from .center import digest
    from .gateway_evidence import MASK, reusable

    if not cited or not isinstance(verdict, dict):
        return
    index, result, quote = (verdict.get(k) for k in ("index", "result", "quote"))
    if (type(index) is not int or not 0 <= index < len(cited) or result not in ("confirmed", "corrected")
            or not reusable(quote, 400) or MASK in quote or quote not in message or _HEDGE.search(message)):
        return
    positive, negative = bool(_POSITIVE.search(quote)), bool(_NEGATIVE.search(quote))
    if (positive == negative or positive != (result == "confirmed")
            or (positive and (_NEGATIVE.search(message) or re.search(r"没有|不(?:是|能|可以)", message)))
            or (negative and _POSITIVE.search(message))):
        return
    mid, rev, text = cited[index]
    shared = recall._anchors(text) & recall._anchors(_POSITIVE.sub("", _NEGATIVE.sub("", quote)))
    if not shared:
        return
    with center.state.snapshots.lease() as snap:
        node = _current(snap, mid, rev)
        if not node:
            return
    # Bind one vote to this memory version and session. Never retain the prompt,
    # response, quote, gateway key, raw session ID or device in the receipt.
    voter = digest(mid, rev, meta["session_digest"])
    body = {"schema_version": SCHEMA, "memory_id": mid, "revision": rev, "voter": voter, "result": result}
    eid = "feedback-" + digest(mid, rev, voter, result)[:32]
    with center.journal_lock:
        append_events(center.state.ledger_dir, [{"kind": "checkpoint", "payload": body, "id": eid,
                      "actor": ACTOR, "ts": utc_now_iso(), "parents": None}], idempotent=True)
    center.state.snapshots.refresh()
    with center.db() as db:
        row, info = _lookup(db, trace)
        if row is not None:
            info["feedback"] = result
            _save(db, row, info)
        activity.record(db, "ai", result, "用户明确认可原记忆" if positive else "用户明确纠正原记忆", node["scope"])


def project(snap):
    from .center import digest

    votes = {}
    for eid, data in snap.conn.execute(
            "SELECT event_id,payload_json FROM memory_events WHERE actor=? AND kind='checkpoint'", (ACTOR,)):
        p = json.loads(data)
        mid, rev, voter, result = (p.get(k) for k in ("memory_id", "revision", "voter", "result"))
        if (p.get("schema_version") != SCHEMA or not isinstance(mid, str)
                or result not in ("confirmed", "corrected") or not isinstance(voter, str)
                or not re.fullmatch("[0-9a-f]{64}", voter)
                or eid != "feedback-" + digest(mid, rev, voter, result)[:32]):
            continue
        node = snap.nodes_by_id.get(mid)
        if (node and node["status"] == "active" and digest(node["scope"], node["text"]) == rev
                and votes.get((mid, voter)) != "corrected"):
            votes[mid, voter] = result
    counts = {}
    for (mid, _), result in votes.items():
        counts.setdefault(mid, Counter())[result] += 1
    return counts


def rerank(items, counts):
    """A small, capped adjustment within recalled candidates. Never change stored confidence."""
    if not counts:
        return items

    def score(item):
        votes = counts.get(item["memory_id"], Counter())
        delta = max(-.12, min(.12, .04 * votes.get("confirmed", 0) - .08 * votes.get("corrected", 0)))
        return item["rrf"] * (1 + delta)

    # Don't promote a contextual match above an explicit identifier or a locked rule.
    movable = [i for i, r in enumerate(items) if r["level"] != "locked" and
               not any(s.startswith("exact#") for s in r["why"])]
    ordered = sorted((items[i] for i in movable), key=score, reverse=True)
    for i, item in zip(movable, ordered, strict=True):
        items[i] = item
    return items
