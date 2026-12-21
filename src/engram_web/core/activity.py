"""Bounded, ledger-local diagnostics, independent of the immutable memory events."""

import json
import time


def record(db, kind, action, reason, scope="", *, meta=None, score=None):
    source = {k: v for k, v in (meta or {}).items() if k in ("device", "workspace", "project") and v}
    db.execute("INSERT INTO operation_log VALUES(?,?,?,?,?,?,?)",
               (int(time.time()), kind, scope, action, reason, json.dumps(source, ensure_ascii=False), score))
    db.execute("DELETE FROM operation_log WHERE rowid <= (SELECT max(rowid) FROM operation_log)-300")


def timeline(center):
    events = []
    with center.db() as db:
        for row in db.execute("SELECT * FROM gateway_log ORDER BY rowid DESC LIMIT 20"):
            source = json.loads(row["source"] or "{}")
            events.append({
                "kind": "gateway", "ts": row["ts"], "scope": row["scope"],
                "action": row["result"], "operation": row["operation"], "hits": row["hits"],
                "searched": source.pop("searched", []), "matched": source.pop("matched", []),
                "source": source,
            })
        for row in db.execute("SELECT ts,scope,action,reason,score FROM ai_log ORDER BY rowid DESC LIMIT 200"):
            events.append({"kind": "ai", **dict(row)})
        for row in db.execute("""SELECT created,scope FROM inbox i WHERE state='duplicate' AND
                                 NOT EXISTS (SELECT 1 FROM ai_log a WHERE a.id=i.id AND a.action='duplicate')
                                 ORDER BY created DESC LIMIT 100"""):
            events.append({"kind": "ai", "ts": row["created"], "scope": row["scope"],
                           "action": "duplicate", "reason": "已有相同记忆，未重复写入"})
        for row in db.execute("SELECT * FROM operation_log ORDER BY rowid DESC LIMIT 300"):
            events.append({**dict(row), "source": json.loads(row["source"])})
    events.sort(key=lambda x: x["ts"], reverse=True)
    return events
