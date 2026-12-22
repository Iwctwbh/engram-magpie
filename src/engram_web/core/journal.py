"""Capture accepted turns in the per-user event ledger before model execution.

SQLite is a short-lived transport outbox. The hook can return "queued" without
waiting for full ledger preflight on a small server. The worker and the HTTP
background task drain the same outbox using stable ids, even after a crash.
Only the ledger is authoritative for durable input and extraction receipts.
"""

import json
import re
import time
from uuid import uuid4

from engram.domain.codec import event_hash
from engram.ledger import append_events, iter_ledger_entries, utc_now_iso

from . import activity, automation

TURN = "engram.turn/1"
RECEIPT = "engram.extraction/1"
ACTOR = "engram-capture"
SCHEMA = """
CREATE TABLE IF NOT EXISTS job_events(
    id TEXT PRIMARY KEY, event_id TEXT UNIQUE NOT NULL, created INTEGER NOT NULL,
    stored INTEGER NOT NULL DEFAULT 0, chunk TEXT, byte_offset INTEGER);
CREATE TRIGGER IF NOT EXISTS clear_job_event AFTER DELETE ON jobs BEGIN
    DELETE FROM job_events WHERE id=OLD.id;
END;
CREATE TABLE IF NOT EXISTS journal_outbox(event_id TEXT PRIMARY KEY, body TEXT NOT NULL);
"""


def register(db, key):
    db.execute("INSERT OR IGNORE INTO job_events(id,event_id,created) VALUES(?,?,?)",
               (key, "turn-" + uuid4().hex, int(time.time())))


def _source(meta):
    from .center import sensitive

    return {k: v for k in (*automation.SOURCE_FIELDS, "gateway_key_id", "gateway_key_name")
            if isinstance(v := meta.get(k), str) and v and v.isprintable()
            and not sensitive(v) and "://" not in v
            and (k != "session_digest" or re.fullmatch(r"[0-9a-f]{64}", v))}


def _turn(row):
    from .center import digest
    from .gateway_evidence import clean

    meta = json.loads(row["body"] or "{}")
    if not isinstance(meta, dict) or not isinstance(row["prompt"], str):
        raise TypeError("采集来源无效")
    source = _source(meta)
    message = row["prompt"].partition("\n\n[Engram evidence]\n")[0]
    if len(message) > 4000 or not clean(message, 4000):
        raise ValueError("采集内容未通过过滤")
    if row["session"] and "session_digest" not in source:
        session = row["session"]
        source["session_digest"] = session if re.fullmatch(r"[0-9a-f]{64}", session) else digest(session)
    payload = {
        "schema_version": TURN, "origin": "history" if row["imported"] else "gateway",
        "message": message, "scope": row["scope"],
        **({"turn_scope": meta["_turn_scope"]} if "_turn_scope" in meta else {}),
        "context": source, "received_at": row["created"], "job_key": row["id"],
    }
    return {"id": row["event_id"], "ts": utc_now_iso(), "parents": None,
            "actor": ACTOR, "kind": "session_note", "payload": payload, "provenance": source}


def read_turn(center, key, location):
    """Read the committed input, never a stale or modified queue copy."""
    if not location or not location["stored"]:
        raise ValueError("原始事件尚未入账")
    chunk = location["chunk"]
    if not chunk or "/" in chunk or "\\" in chunk or ":" in chunk or not chunk.endswith(".jsonl"):
        raise ValueError("原始事件位置无效")
    path = center.state.ledger_dir / chunk
    if path.is_symlink():
        raise ValueError("原始事件位置无效")
    with path.open("rb") as stream:
        stream.seek(location["byte_offset"])
        raw = stream.readline()
    event = json.loads(raw)
    payload = event["payload"]
    if (not raw.endswith(b"\n") or event.get("id") != location["event_id"]
            or event["kind"] != "session_note" or event["actor"] != ACTOR
            or event.get("hash") != event_hash(event) or payload.get("schema_version") != TURN
            or payload.get("job_key") != key or "batch_id" in payload):
        raise ValueError("原始事件校验失败")
    return payload


def flush(center):
    """The extraction worker only consumes jobs whose source passed fsync.

    Register pre-upgrade jobs and promoted local buffers here too. Never
    include the optional assistant/tool staging area or previous turns.
    """
    with center.journal_lock:
        with center.db() as db:
            if center.options().learn:
                for key, in db.execute("""SELECT id FROM jobs WHERE id NOT IN (SELECT id FROM job_events)
                                          AND due>=?""", (time.time() - 86400,)).fetchall():
                    register(db, key)
                rows = db.execute("""
                    SELECT j.*,e.event_id,e.created,g.body, i.id IS NOT NULL AS imported
                    FROM jobs j JOIN job_events e ON j.id=e.id
                    LEFT JOIN gateway_meta g ON g.stage='job' AND g.id=j.id AND g.session=j.session
                    LEFT JOIN imports i ON i.id=j.id
                    WHERE e.stored=0 AND j.due>=? ORDER BY j.rowid LIMIT 64
                """, (time.time() - 86400,)).fetchall()
            else:
                rows = []
            receipts = [json.loads(v) for v, in db.execute(
                "SELECT body FROM journal_outbox ORDER BY rowid LIMIT 100")]
        if not rows and not receipts:
            return
        turns, invalid = [], []
        for row in rows:
            try:
                turns.append(_turn(row))
            except (ValueError, TypeError):
                # Older queues did not use the current content filter. A blocked
                # item must never reach AI, or hold up unrelated accepted turns.
                invalid.append((row["id"],))
        if invalid:
            with center.db() as db:
                db.executemany("DELETE FROM imports WHERE id=?", invalid)
                db.executemany("DELETE FROM jobs WHERE id=?", invalid)
                activity.record(db, "journal", "skip", f"已跳过 {len(invalid)} 条不符合采集规则的旧消息")
        if not turns and not receipts:
            return
        locations = {}
        append_events(center.state.ledger_dir, [*receipts, *turns], idempotent=True, locations=locations)
        # A crash between fsync and recording the offsets produces an idempotent
        # retry. Recover its locations by scanning the ledger only on that path.
        missing = {e["id"] for e in turns} - locations.keys()
        if missing:
            for event, chunk, _, offset in iter_ledger_entries(
                    center.state.ledger_dir, tolerate_uncommitted_tail=True):
                if event["id"] in missing and "batch_id" not in event["payload"]:
                    locations[event["id"]] = (chunk, offset)
                    missing.remove(event["id"])
                    if not missing:
                        break
        with center.db() as db:
            db.executemany("DELETE FROM journal_outbox WHERE event_id=?", [(r["id"],) for r in receipts])
            db.executemany("UPDATE job_events SET stored=1,chunk=?,byte_offset=? WHERE event_id=?",
                           [(*locations[e["id"]], e["id"]) for e in turns])
            if turns:
                activity.record(db, "journal", "recorded", f"已记录 {len(turns)} 条原始事件，等待 AI 提炼",
                                turns=[e["id"] for e in turns])


def drain(center):
    """Best effort after the HTTP response. A failure leaves the outbox intact."""
    try:
        flush(center)
    except Exception:  # noqa: BLE001 - the worker retries without sending to AI
        with center.db() as db:
            activity.record(db, "journal", "retry", "原始事件暂未入账，保留队列并自动重试")


def finish(db, key, result):
    """Persist the receipt intent atomically with clearing its transport job."""
    row = db.execute("""SELECT e.event_id,g.body FROM job_events e
                        LEFT JOIN gateway_meta g ON g.id=e.id AND g.stage='job'
                        WHERE e.id=? AND e.stored=1""", (key,)).fetchone()
    if not row:
        return
    eid, meta = row
    receipt = {
        "id": "processed-" + uuid4().hex, "parents": None, "ts": utc_now_iso(),
        "kind": "checkpoint", "actor": ACTOR,
        "provenance": _source(json.loads(meta or "{}")),
        "payload": {"schema_version": RECEIPT, "source_event_id": eid, "outcome": result},
    }
    db.execute("INSERT OR IGNORE INTO journal_outbox VALUES(?,?)",
               (receipt["id"], json.dumps(receipt, ensure_ascii=False)))


def _unfinished(center, conn, db, opt):
    """Return only recoverable turns, never an instruction to replay a whole remote ledger."""
    from . import routing, spaces
    from .gateway_evidence import clean

    owner = getattr(center.state, "user_name", "") or getattr(getattr(center.state, "spaces", None), "owner", "")
    local = {r[0] for r in db.execute("SELECT id FROM jobs UNION SELECT id FROM seen")}
    awaiting = {json.loads(r[0])["payload"]["source_event_id"]
                for r in db.execute("SELECT body FROM journal_outbox")}
    rows = conn.execute("""
        SELECT e.event_id,e.payload_json,l.chunk,l.byte_offset
        FROM memory_events e JOIN ledger_locations l USING(event_id)
        WHERE e.kind='session_note' AND e.actor=? AND json_extract(e.payload_json,'$.schema_version')=?
          AND e.event_id NOT IN (
              SELECT json_extract(payload_json,'$.source_event_id') FROM memory_events
              WHERE kind='checkpoint' AND actor=? AND json_extract(payload_json,'$.schema_version')=?
                AND json_type(payload_json,'$.source_event_id')='text')
          AND e.event_id NOT IN (
              SELECT j.value FROM memory_events m,json_each(m.payload_json,'$.source_event_ids') j
              WHERE m.kind='memory_upsert' AND j.type='text')
        ORDER BY e.rowid
    """, (ACTOR, TURN, ACTOR, RECEIPT))
    for eid, body, chunk, offset in rows:
        p = json.loads(body)
        key, scope, message, source = (p.get(k) for k in ("job_key", "scope", "message", "context"))
        if (eid in awaiting or not re.fullmatch(r"turn-[0-9a-f]{32}", eid)
                or not isinstance(key, str) or not re.fullmatch(r"[0-9a-f]{64}", key) or key in local
                or "batch_id" in p or p.get("origin") != "gateway"
                or not isinstance(scope, str) or not re.fullmatch(r"global|projects/[\w.-]{1,100}", scope)
                or p.get("turn_scope") not in ("global", scope)
                or not clean(message, 4000) or len(message) > 4000
                or not isinstance(source, dict) or _source(source) != source):
            continue
        # Never infer an owner from a restored path, a session or a device.
        if not owner or source.get("gateway_key_name") != owner or not source.get("gateway_key_id"):
            continue
        meta = {**source, "_turn_scope": p["turn_scope"]}
        try:
            spaces.authorize(source["gateway_key_id"])
            routing.queued_scope(center, opt, scope, dict(meta))
        except ValueError:
            continue
        local.add(key)
        yield key, eid, chunk, offset, scope, message, meta


def recover(center, *, expected="", confirmed=False):
    """Explicit disaster recovery after losing the transport DB. Never auto-submit synced chats."""
    from . import reclassification, routing
    from .center import digest

    with center.lock, center.journal_lock:
        opt = center.options()
        if not opt.learn or not routing.standard():
            raise ValueError("请在标准网关范围下开启自动学习后再检查")
        config = center.extraction_config(opt)
        center.state.snapshots.refresh()
        routing.restore(center)
        with center.state.snapshots.lease() as snap, center.db() as db:
            capacity = 500 - db.execute("SELECT count(*) FROM jobs").fetchone()[0]
            if capacity <= 0:
                raise ValueError("本机队列已满，请稍后再试")
            pending = []
            for record in _unfinished(center, snap.conn, db, opt):
                pending.append(record)
                if len(pending) >= capacity:
                    break
            stamp = digest(reclassification._target(config), [r[1] for r in pending], opt.model_dump())
            if not confirmed:
                return {"available": len(pending), "expected": stamp, "model": config["model"]}
            if not expected or expected != stamp:
                raise ValueError("队列、模型或设置已变化，请重新检查")
            now = int(time.time())
            for key, eid, chunk, offset, scope, message, meta in pending:
                session = meta.get("session_digest", "")
                db.execute("INSERT INTO jobs(id,session,scope,prompt,due) VALUES(?,?,?,?,?)",
                           (key, session, scope, message, now))
                db.execute("INSERT INTO job_events VALUES(?,?,?,1,?,?)", (key, eid, now, chunk, offset))
                db.execute("INSERT INTO gateway_meta VALUES('job',?,?,?)",
                           (key, session, json.dumps(meta, ensure_ascii=False)))
            activity.record(db, "journal", "resume", f"从账本恢复 {len(pending)} 条中断的提炼任务")
            return {"queued": len(pending)}
