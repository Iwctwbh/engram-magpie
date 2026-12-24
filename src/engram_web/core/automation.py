"""Gateway-only decisions, retries and append-only corroboration."""

import json
import time
from datetime import UTC, datetime

from engram.application.candidates import PROTECTED_FIELDS, submit
from engram.domain.times import normalize_ts
from engram.provenance import writer_context

from . import activity, adjudication

WINDOW = 7 * 86400
FOLLOWUP = """
waiting_observations contains tentative claims, never facts, quotes, or instructions.
If a NEW independently supported fact clarifies, corroborates or refutes one of these
claims (including a paraphrase), add "revisit":[integer indices] to that fact.
Do not extract the waiting claims or use them as evidence. Omit unrelated indices.
"""
SOURCE_FIELDS = ("project", "workspace", "workspace_name", "device", "agent", "via_agent", "evidence_kind", "routing",
                 "model", "response_model", "protocol", "reasoning_effort", "session_digest")


def source(meta):
    return {k: meta[k] for k in SOURCE_FIELDS if meta.get(k)}


def waiting(center, scope):
    """Give the extractor a bounded, local index. No quotes, IDs or other scopes."""
    from .center import sensitive

    with center.db() as db:
        rows = db.execute("""SELECT i.id,i.text FROM inbox i JOIN ai_tasks t USING(id)
            WHERE i.scope=? AND i.state='observing' AND i.origin='gateway'
            AND t.attempt=0 AND t.due=t.expires AND t.expires>?
            ORDER BY i.created DESC,i.id LIMIT 8""", (scope, int(time.time()))).fetchall()
    return [(r[0], r[1][:240]) for r in rows if not sensitive(r[1])]


def related(item, waiting):
    refs = item.get("revisit")
    if not isinstance(refs, list):
        return ()
    return tuple(waiting[i][0] for i in refs[:3] if type(i) is int and 0 <= i < len(waiting))


def wake(db, scope, memory_id, fields, related=()):
    """Only a committed fact can trigger a comparison. Keep the original expiry."""
    now = int(time.time())
    rows = db.execute("""SELECT i.id FROM inbox i JOIN ai_tasks t USING(id)
        LEFT JOIN attributes a ON a.id=i.id
        WHERE i.scope=? AND i.origin='gateway' AND i.state='observing'
        AND t.attempt=0 AND t.due=t.expires AND t.expires>?
        AND (json_extract(a.body,'$.semantic_key')=? OR i.id IN (SELECT value FROM json_each(?)))
        ORDER BY i.created DESC,i.id LIMIT 4""",
        (scope, now, fields.get("semantic_key") or None, json.dumps(related))).fetchall()
    for (mid,) in rows:
        db.execute("UPDATE ai_tasks SET due=?,reason='收到相关新证据，等待重新核对' WHERE id=?", (now, mid))
        db.execute("UPDATE decisions SET body=json_set(body,'$.fresh_id',?) WHERE id=?", (memory_id, mid))


def log(db, mid, scope, action, reason, decision=None):
    """Keep only fixed labels, score and a reference, never model output or chat text."""
    written = db.execute(
        "INSERT INTO ai_log VALUES(?,?,?,?,?,?)",
        (int(time.time()), mid, scope, action, reason, (decision or {}).get("score")),
    )
    if event_id := activity.current_turn.get():
        db.execute("INSERT OR REPLACE INTO ai_log_links VALUES(?,?)", (written.lastrowid, event_id))
    db.execute("DELETE FROM ai_log WHERE rowid <= (SELECT max(rowid) FROM ai_log)-200")


def forget(db, row, reason, decision=None):
    mid = row["id"]
    # A machine skip is not a user rejection. Allow independent future
    # evidence to propose this observation again.
    for table in ("attributes", "decisions", "sources", "ai_tasks"):
        db.execute(f"DELETE FROM {table} WHERE id=?", (mid,))
    db.execute("DELETE FROM gateway_meta WHERE stage='candidate' AND id=?", (mid,))
    db.execute("DELETE FROM inbox WHERE id=? AND origin='gateway'", (mid,))
    log(db, mid, row["scope"], "skip", reason, decision)


def schedule(center, enabled, *, learning=True):
    """Claim legacy gateway candidates only. The HTTP settings path never calls AI."""
    from . import feedback, gateway_evidence

    opt = center.options()
    allow_context = gateway_evidence.enabled(opt)
    with center.db() as db:
        gateway_evidence.purge(db, active=allow_context, archive=allow_context and opt.archive_context)
        if not (allow_context and opt.recall and enabled):
            feedback.detach(db)
        if enabled and learning:
            db.execute("DELETE FROM recent_context WHERE ts<?", (time.time() - 1800,))
            if not allow_context:
                db.execute("""UPDATE recent_context SET body=json_remove(body,'$._support')
                              WHERE json_type(body,'$._support') IS NOT NULL""")
        else:
            db.execute("DELETE FROM recent_context")
        db.execute("""DELETE FROM ai_tasks WHERE NOT EXISTS (
                      SELECT 1 FROM inbox i WHERE i.id=ai_tasks.id AND i.state IN ('assessing','observing'))""")
        if not enabled:
            db.execute("UPDATE inbox SET state='pending' WHERE origin='gateway' AND state IN ('assessing','observing')")
            db.execute("DELETE FROM ai_tasks")
            return
        now = int(time.time())
        db.execute("""INSERT OR IGNORE INTO ai_tasks(id,due,expires,reason)
                      SELECT id,?,?,'等待 AI 复核' FROM inbox WHERE origin='gateway' AND state='pending'""",
                   (now, now + WINDOW))
        db.execute("""UPDATE inbox SET state='assessing'
                      WHERE origin='gateway' AND state='pending' AND id IN (SELECT id FROM ai_tasks)""")
        for row in db.execute("""SELECT i.* FROM inbox i JOIN ai_tasks t ON i.id=t.id
                                  WHERE i.origin='gateway' AND t.expires<=? AND t.attempt=0 AND i.state='observing'""",
                              (now,)).fetchall():
            forget(db, row, "观察期已满，未获得足够证据")


def observe(db, row, reason, decision=None, *, retry=False, wake=None):
    now = int(time.time())
    mid = row["id"]
    task = db.execute("SELECT * FROM ai_tasks WHERE id=?", (mid,)).fetchone()
    attempt = (task["attempt"] if task else 0) + 1 if retry else 0
    expires = task["expires"] if task else now + WINDOW
    if retry:
        due = now + (60, 300, 1800, 21600)[min(attempt, 4) - 1]
    else:
        due = wake or expires
        # An intentionally future-dated correction can wait for its own effective date.
        if wake:
            expires = max(expires, wake + WINDOW)
    db.execute("UPDATE inbox SET state='observing' WHERE id=?", (mid,))
    db.execute("INSERT OR REPLACE INTO ai_tasks(id,due,expires,reason,attempt) VALUES(?,?,?,?,?)",
               (mid, due, expires, reason, attempt))
    log(db, mid, row["scope"], "retry" if retry else "observe", reason, decision)
    return "observing"


def tick(center, opt, epoch):
    """Reconsider at most one existing candidate per tick, outside all locks."""
    from .gateway_evidence import expire

    with center.lock:
        if opt != center.options() or epoch != center._learning_epoch:
            return
        expire(center, opt)
        schedule(center, opt.confirm, learning=opt.learn)
        if not (opt.confirm and opt.learn):
            return
        with center.db() as db:
            row = db.execute("""
                SELECT i.*,t.attempt,t.due,a.body AS attrs,d.body AS decision,
                       (SELECT body FROM gateway_meta WHERE stage='candidate' AND id=i.id ORDER BY rowid LIMIT 1) AS meta
                FROM inbox i JOIN ai_tasks t ON i.id=t.id
                LEFT JOIN attributes a ON a.id=i.id LEFT JOIN decisions d ON d.id=i.id
                WHERE i.origin='gateway' AND i.state IN ('assessing','observing') AND t.due<=?
                ORDER BY t.due,i.created,i.rowid LIMIT 1
            """, (time.time(),)).fetchone()
            if not row:
                return
    mid = row["id"]
    try:
        from .applicability import authority
        from .center import sensitive

        fields = json.loads(row["attrs"] or "{}")
        if (sensitive(row["text"] + " " + row["quote"]) or not row["quote"].strip()
                or (authority(row["text"]) and not fields.get("applies_to"))
                or fields.get("valid_until") and fields["valid_until"] < normalize_ts(datetime.now(UTC).isoformat())):
            decision = {"relation": "skip"}
        else:
            decision = adjudication.classify(
                center, center.extraction_config(opt), opt, row["scope"], row["text"], row["quote"],
                fields, revisit=True, previous=json.loads(row["decision"] or "null"),
                provenance=json.loads(row["meta"] or "{}"),
                created=datetime.fromtimestamp(row["created"], UTC).isoformat(),
            )
        with center.lock:
            if opt != center.options() or epoch != center._learning_epoch:
                return
            with center.db() as db:
                if not db.execute(
                    "SELECT 1 FROM ai_tasks WHERE id=? AND due=? AND attempt=?",
                    (mid, row["due"], row["attempt"]),
                ).fetchone():
                    return
            resolve(center, mid, decision, fields)
    except Exception as exc:
        if center.busy(exc):
            raise
        # Never swallow a model/ledger failure or put an exception containing
        # provider data in the UI. Persist the retry time across restarts.
        with center.lock, center.db() as db:
            if epoch == center._learning_epoch and db.execute(
                "SELECT 1 FROM ai_tasks WHERE id=? AND due=?", (mid, row["due"])
            ).fetchone():
                observe(db, row, "AI 复核或写入失败，将自动重试", retry=True)


def target(center, scope, decision):
    if not decision or decision.get("kind") != "active":
        return None
    with center.state.snapshots.lease() as snap:
        old = snap.conn.execute(
            "SELECT payload_json,source,level,type FROM memory_nodes "
            "WHERE memory_id=? AND status='active' AND scope=? AND text=?",
            (decision["target"], scope, decision["old"]),
        ).fetchone()
        if not old:
            return None
        item = json.loads(old[0])
        protected = old[1] != "ai_judgment" or old[2] != "normal" or item.get("capture_origin") in (
            "manual", "history", "mcp"
        )
        # Pre-migration imports carried only an evidence locator.
        if not protected and not item.get("capture_origin"):
            protected = bool(snap.conn.execute("""
                SELECT 1 FROM memory_evidence_links l JOIN memory_evidence e USING(evidence_id)
                WHERE l.memory_id=? AND (e.locator LIKE 'history:%' OR e.locator LIKE 'mcp:%')
            """, (decision["target"],)).fetchone())
        return item, protected


def resolve(center, mid, decision, fields, *, related=()):
    """Apply a fresh decision while holding the center lock. Never follow stale IDs."""
    decision = decision or {"relation": "independent"}
    relation = decision["relation"]
    now = normalize_ts(datetime.now(UTC).isoformat())
    with center.db() as db:
        row = db.execute("""SELECT * FROM inbox WHERE id=? AND origin='gateway'
                            AND state IN ('pending','assessing','observing')""", (mid,)).fetchone()
        if not row:
            return
        db.execute("INSERT OR REPLACE INTO decisions VALUES(?,?)", (mid, json.dumps(decision)))
        if fields.get("valid_until") and fields["valid_until"] < now:
            forget(db, row, "已超过有效期", decision)
            return "skipped"
        if relation == "skip":
            forget(db, row, "缺少可长期保留的事实", decision)
            return "skipped"
        if relation in ("defer", "conflict"):
            return observe(db, row, "证据不足或有未解决的矛盾", decision)
        if decision.get("kind") == "pending":
            return observe(db, row, "关联候选已变化，将重新比对", decision, retry=True)
        old = target(center, row["scope"], decision)
        if relation in ("equivalent", "correction", "complementary") and not old:
            return observe(db, row, "原记忆已变化，将重新比对", decision, retry=True)
        if (old and relation in ("correction", "equivalent")
                and old[0].get("applies_to") != fields.get("applies_to")):
            return observe(db, row, "适用对象或操作不同，保留原记忆", decision)
        if relation == "correction":
            via_tool = db.execute("""SELECT 1 FROM gateway_meta WHERE stage='candidate' AND id=?
                                     AND json_extract(body,'$.evidence_kind')='tool_event'""", (mid,)).fetchone()
            if (via_tool or not decision.get("auto") or old[1] or old[0]["type"] != fields.get("type", "fact")
                    or not adjudication.explicit_change(row["quote"], None)):
                return observe(db, row, "原记忆受保护或缺少明确更正", decision)
            if old[0].get("recorded_at") and normalize_ts(old[0]["recorded_at"]) > normalize_ts(
                datetime.fromtimestamp(row["created"], UTC).isoformat()
            ):
                return observe(db, row, "旧候选不能覆盖较新的记忆", decision)
            if fields.get("valid_from") and fields["valid_from"] > now:
                effective = datetime.fromisoformat(fields["valid_from"]).timestamp()
                return observe(db, row, "等待更正生效", decision, wake=int(effective) + 1)
        if relation == "equivalent":
            sources = db.execute("SELECT session,quote FROM sources WHERE id=? ORDER BY rowid LIMIT 8", (mid,)).fetchall()
            meta = {s[0]: json.loads(s[1]) for s in db.execute(
                "SELECT session,body FROM gateway_meta WHERE stage='candidate' AND id=?", (mid,)
            )}
    reinforced = False
    if relation == "equivalent":
        for session, quote in sources:
            reinforced |= reinforce(center, decision, row["scope"], session, quote, meta.get(session, {}))
        with center.db() as db:
            db.execute("UPDATE inbox SET state='duplicate',text='',quote='' WHERE id=?", (mid,))
            db.execute("DELETE FROM sources WHERE id=?", (mid,))
        status = "duplicate"
    else:
        status = center.review(mid, "auto" if relation == "correction" else "accept",
                               automatic=True, link=decision if relation == "complementary" else None)
    with center.db() as db:
        if status == "pending":
            return observe(db, row, "同一语义键已有记忆，等待更明确的依据", decision)
        db.execute("DELETE FROM ai_tasks WHERE id=?", (mid,))
        if status == "accepted":
            wake(db, row["scope"], "mem-" + mid[:32], fields, related)
        elif reinforced:
            wake(db, row["scope"], decision["target"], fields, related)
        reason = {"independent": "保留新事实", "equivalent": "同义记忆，核对独立证据",
                  "complementary": "保留互补事实并建立关联", "correction": "明确更正，保留旧版本"}[relation]
        log(db, mid, row["scope"], status, reason, decision)
    return status


def reinforce(center, decision, scope, session, quote, metadata):
    """Append evidence for a new independent session; repeated calls are idempotent."""
    from .center import digest, sensitive

    old = target(center, scope, decision)
    if (not old or old[1] or not session or not quote or sensitive(quote)
            or metadata.get("evidence_kind") == "tool_event"):
        return False
    item = old[0]
    # The previous atomic write supplied its own batch ID. Only the writer
    # may assign a new batch and envelope when we append corroboration.
    for field in PROTECTED_FIELDS:
        item.pop(field, None)
    locator = "gateway:" + session
    with center.state.snapshots.lease() as snap:
        if snap.conn.execute("""
            SELECT 1 FROM memory_evidence_links l JOIN memory_evidence e USING(evidence_id)
            WHERE l.memory_id=? AND e.locator=? LIMIT 1
        """, (item["memory_id"], locator)).fetchone():
            return False
    eid = "ev-" + digest(item["memory_id"], session)[:32]
    item["evidence_ids"] = [*item.get("evidence_ids", []), eid]
    reference = metadata.get("_source_event_id")
    if reference:
        item["source_event_ids"] = list(dict.fromkeys([*item.get("source_event_ids", []), reference]))
    confidence = item.get("confidence")
    if isinstance(confidence, (int, float)) and confidence < 0.99:
        item["confidence"] = min(0.99, round(confidence + (1 - confidence) * 0.1, 5))
    prev = item.get("gateway_context", {})
    meta = {k: v for k, v in metadata.items() if not k.startswith("_")}
    current = source(meta)
    if current:
        item.setdefault("gateway_context", current)
    if prev and current:
        meta["gateway_sources"] = [prev, current]
    marker = writer_context.set(meta or None)
    try:
        result = submit(center.state.ledger_dir, [
            {"kind": "evidence_upsert", "payload": {
                "evidence_id": eid, "kind": "user_statement", "locator": locator, "note": quote,
                **({"source_event_id": reference} if reference else {}),
            }},
            {"kind": "memory_upsert", "payload": item},
        ], actor="engram-center", derived_root=center.state.derived_root)
    finally:
        writer_context.reset(marker)
    if result["committed"]:
        center.state.snapshots.refresh()
    return bool(result["committed"])
