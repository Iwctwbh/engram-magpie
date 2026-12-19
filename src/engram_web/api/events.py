from __future__ import annotations

from fastapi import APIRouter, Query, Request

from ..core.run_records import event_subject, parse_event_payload, summarize

router = APIRouter(prefix="/api")


@router.get("/events")
def events(request: Request, memory_id: str | None = None,
           kind: str | None = None, limit: int = Query(200, le=1000)):
    """Event lifeline — the history trail for a memory or the whole ledger.

    Filtering rides the v2 memory_event_subjects index (schema v2,
    review §8.1/§9.1): the previous full-table fetchall + Python filter
    could never use idx_events_kind_ts."""
    with request.app.state.snapshots.lease() as snap:
        sql = ("SELECT e.event_id, e.kind, e.ts, e.actor, e.payload_json"
               " FROM memory_events e")
        conditions: list[str] = []
        args: list = []
        if memory_id is not None:
            conditions.append(
                "EXISTS (SELECT 1 FROM memory_event_subjects s"
                " WHERE s.event_id = e.event_id AND s.memory_id = ?)")
            args.append(memory_id)
        if kind is not None:
            conditions.append("e.kind = ?")
            args.append(kind)
        if conditions:
            sql += " WHERE " + " AND ".join(conditions)
        sql += " ORDER BY e.ts DESC, e.event_id DESC LIMIT ?"
        args.append(max(1, min(int(limit), 1000)))
        out = []
        for ev_id, k, ts, actor, payload_json in snap.conn.execute(sql, args):
            payload = parse_event_payload(payload_json)
            out.append({
                "event_id": ev_id, "kind": k, "ts": ts, "actor": actor,
                "memory_id": event_subject(payload),
                "summary": summarize(k, payload),
            })
        return {"events": out, "meta": {"fingerprint": snap.fingerprint}}
