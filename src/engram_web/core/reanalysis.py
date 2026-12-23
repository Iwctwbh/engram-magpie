"""Explicitly re-read eligible older turns. No automatic upload on restore or upgrade."""
import json
import time
from uuid import uuid4

from . import activity, journal, reclassification, routing, spaces, topics

SCHEMA = """
CREATE TABLE IF NOT EXISTS reanalysis (
    id TEXT PRIMARY KEY, receipt TEXT NOT NULL, topics_only INTEGER NOT NULL, done INTEGER DEFAULT 0);
"""
STATE_ROW = "journal_reanalysis"


def _read(db):
    row = db.execute("SELECT value FROM settings WHERE id=?", (STATE_ROW,)).fetchone()
    return json.loads(row[0]) if row else {"state": "idle"}


def _save(db, run):
    db.execute("INSERT OR REPLACE INTO settings VALUES(?,?)", (STATE_ROW, json.dumps(run)))


def _target(center, opt):
    from .center import digest

    if not opt.learn or not opt.confirm or not routing.standard():
        return "", ""
    cfg = center.extraction_config(opt)
    stamp = digest(reclassification._target(cfg), topics.owner(center), opt.capture_context, opt.ai_routing,
                   [r.model_dump() for r in opt.routes])
    return stamp, cfg["model"]


def _candidates(center, extended):
    """Scan only committed receipts. Expired, cancelled, failed and unowned turns stay untouched."""
    account = topics.owner(center)
    if not account:
        return []
    with center.state.snapshots.lease() as snap:
        rows = snap.conn.execute("""
            SELECT t.id,r.receipt,r.outcome FROM turn_index t JOIN turn_reviews r ON r.turn=t.id
            JOIN memory_events e ON e.event_id=t.id
            WHERE t.audience=? AND t.completion IN ('success','question')
              AND json_extract(e.payload_json,'$.origin')='gateway'
              AND json_type(e.payload_json,'$.context.gateway_key_id')='text'
              AND r.replay=0 AND NOT EXISTS (SELECT 1 FROM topic_links l WHERE l.source=t.id)
            ORDER BY t.ts,t.seq""", (account,)).fetchall()
    out = []
    for eid, receipt, value in rows:
        result = json.loads(value)
        if result in ("no_facts", "filtered"):
            out.append((eid, receipt, False))
        elif extended and isinstance(result, list):
            out.append((eid, receipt, True))  # never re-submit facts already acted upon
    return out


def _preview(center, run, extended):
    from .center import digest

    opt = center.options()
    try:
        stamp, model = _target(center, opt)
    except (ValueError, OSError):
        stamp, model = "", ""
    if run["state"] in ("running", "paused"):
        extended = run["extended"]
        # Never expand a paused batch with new arrivals. Polling a running
        # batch must not rescan the ledger or change the approved target.
        with center.db() as db:
            items = [] if run["state"] == "running" else [
                tuple(r) for r in db.execute("SELECT id,receipt,topics_only FROM reanalysis WHERE done=0 ORDER BY rowid")
            ]
    else:
        items = _candidates(center, extended)
    return opt, stamp, model, items, extended, digest(stamp, items, extended) if stamp else ""


def status(center, extended=False):
    with center.db() as db:
        run = _read(db)
    opt, _, model, items, extended, preview = _preview(center, run, extended)
    available = run["total"] - run["completed"] if run["state"] == "running" else len(items)
    return {**{k: v for k, v in run.items() if k not in ("token", "target")},
            "available": available, "expected": preview, "model": model,
            "extended": extended, "context": opt.capture_context}


def control(center, action, *, confirmed=False, extended=False, expected=""):
    with center.lock:
        with center.db() as db:
            run = _read(db)
        if action in ("start", "resume"):
            center.state.snapshots.refresh()
            _, stamp, _, items, extended, preview = _preview(center, run, extended)
            if not confirmed or not preview or expected != preview:
                raise ValueError("请开启自动学习和 AI 自主管理，核对事件及提取模型后重新确认")
            if action == "start":
                if run["state"] in ("running", "paused"):
                    raise ValueError("已有历史分析任务，请先完成或结束")
                if not items:
                    raise ValueError("没有符合条件的历史事件")
                run = {"total": len(items), "completed": 0, "skipped": 0, "linked": 0, "extended": extended,
                           "started": int(time.time())}
            elif run["state"] != "paused":
                raise ValueError("当前没有暂停的任务")
            run.update(state="running", error="", token=uuid4().hex, target=stamp)
        elif action in ("pause", "cancel") and run["state"] in ("running", "paused"):
            run.update(state="paused" if action == "pause" else "cancelled", error="", token=uuid4().hex)
        else:
            raise ValueError("历史分析任务状态已变化")
        with center.db() as db:
            if action == "start":
                db.execute("DELETE FROM reanalysis")
                db.executemany("INSERT INTO reanalysis(id,receipt,topics_only) VALUES(?,?,?)", items)
            _save(db, run)
            activity.record(db, "journal", action, {"start": "开始重分析历史事件", "resume": "继续重分析",
                                                    "pause": "已暂停重分析", "cancel": "已结束重分析"}[action])
    return status(center, extended)


def active(center, token):
    with center.db() as db:
        run = _read(db)
    return run["state"] == "running" and run["token"] == token and run["target"] == _target(center, center.options())[0]


def _pause(center, token, reason):
    with center.db() as db:
        run = _read(db)
        if run.get("token") == token and run["state"] == "running":
            run.update(state="paused", error=reason, token=uuid4().hex)
            _save(db, run)
            activity.record(db, "journal", "pause", reason)


def _prepare(center, row, opt):
    center.state.snapshots.refresh()
    with center.state.snapshots.lease() as snap:
        found = snap.conn.execute("""
            SELECT t.id,e.payload_json,l.chunk,l.byte_offset FROM turn_index t
            JOIN turn_reviews r ON r.turn=t.id JOIN memory_events e ON e.event_id=t.id
            JOIN ledger_locations l USING(event_id)
            WHERE t.id=? AND r.receipt=? AND t.audience=? AND r.replay=0
              AND NOT EXISTS (SELECT 1 FROM topic_links l WHERE l.source=t.id)""",
                                  (row["id"], row["receipt"], topics.owner(center))).fetchone()
    if not found:
        return None
    eid, body, chunk, offset = found
    turn = json.loads(body)
    source = turn["context"]
    try:
        spaces.authorize(source["gateway_key_id"])
        routing.queued_scope(center, opt, turn["scope"], dict(source, _turn_scope=turn.get("turn_scope")))
    except (KeyError, ValueError):
        return None
    return {"id": turn["job_key"], "turn_id": eid, "scope": turn["scope"], "source": source,
            "location": {"event_id": eid, "stored": 1, "chunk": chunk, "byte_offset": offset},
            "topics_only": row["topics_only"]}


def tick(center, opt, epoch):
    """One original message per worker slot. Hold no lock during the network round trip."""
    with center.db() as db:
        run = _read(db)
        if run["state"] != "running":
            return
        row = db.execute("SELECT * FROM reanalysis WHERE done=0 ORDER BY rowid LIMIT 1").fetchone()
    token = run["token"]
    try:
        with center.lock:
            if epoch != center._learning_epoch or center.options() != opt or not active(center, token):
                _pause(center, token, "学习状态、模型或路由已改变，请重新确认")
                return
        job = _prepare(center, row, opt) if row else None
        review = {"replay": True}
        if job:
            job["replay"] = token
            with activity.turn(job["turn_id"]):
                result = center.extract(job, opt, epoch=epoch, review=review)
            if result is None:
                _pause(center, token, "设置已变化，未完成的结果已丢弃")
                return
        with center.lock:
            if not active(center, token) or epoch != center._learning_epoch:
                _pause(center, token, "设置已变化，未完成的结果已丢弃")
                return
            with center.db() as db:
                if row:
                    db.execute("UPDATE reanalysis SET done=1 WHERE id=?", (row["id"],))
                    if job:
                        journal.enqueue_receipt(db, job["turn_id"], job["source"], result, review)
                        run["linked"] += len(review.get("topics", []))
                    else:
                        run["skipped"] += 1
                    run["completed"] += 1
                if not row or run["completed"] == run["total"]:
                    run["state"] = "finished"
                    activity.record(db, "journal", "success", f"重分析完成，已处理 {run['completed']} 条原始事件")
                _save(db, run)
        journal.flush(center)
        center.state.snapshots.refresh()
    except Exception as exc:  # never persist provider text, URLs or raw event data
        if center.busy(exc):
            raise
        _pause(center, token, "重分析失败，请检查提取连接、账本与权限后继续")
