"""Loopback UI and authenticated, scope-bound gateway bridge."""

import hmac
import json
import os
import time
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, Field

from ..core import projects
from ..core.center import Options, digest, sensitive
from ._deps import same_origin

router = APIRouter(prefix="/api/center", dependencies=[Depends(same_origin)])
Scope = r"^[\w.-]+(?:/[\w.-]+)*$"


class Note(BaseModel):
    text: str = Field(min_length=1, max_length=1500)
    scope: str = Field(default="global", pattern=Scope, max_length=160)


class Event(BaseModel):
    key: str = Field(default="", max_length=160)
    gateway: bool = False
    model: str = Field(default="", max_length=240)
    agent: str = Field(default="", max_length=240)
    protocol: str = Field(default="", max_length=240)
    key_name: str = Field(default="", max_length=240)
    reasoning_effort: str = Field(default="", max_length=240)
    cwd: str = Field(default="", max_length=1200)
    remote: str = Field(default="", max_length=1200)
    project: str = Field(default="", max_length=160)
    text: str = Field(min_length=1, max_length=4000)
    session: str = Field(default="", max_length=300)

    def provenance(self):
        if not self.gateway or not self.key:
            return {}
        fields = {
            "gateway_key_id": self.key,
            "gateway_key_name": self.key_name,
            "agent": self.agent,
            "model": self.model,
            "protocol": self.protocol,
        }
        if self.reasoning_effort in {"none", "minimal", "low", "medium", "high", "xhigh", "max"}:
            fields["reasoning_effort"] = self.reasoning_effort
        return {
            k: v.strip()
            for k, v in fields.items()
            if v.strip() and v.isprintable() and not sensitive(v)
        }


@router.get("")
def overview(
    request: Request,
    days: Literal["7", "30", "90"] = "7",
    q: str = Query("", max_length=300),
    status: str = "active",
    scope: str = "",
    sort: Literal["recent", "importance", "confidence", "recall", "alphabetical"] = "recent",
    offset: int = Query(0, ge=0),
):
    state = request.app.state
    c = state.center
    since = int(time.time()) - int(days) * 86400
    inbox_order = {
        "recent": "created DESC,id",
        "importance": "coalesce(json_extract((SELECT body FROM attributes WHERE attributes.id=inbox.id),'$.importance'),0) DESC,created DESC,id",
        "confidence": "coalesce(json_extract((SELECT body FROM attributes WHERE attributes.id=inbox.id),'$.confidence'),0) DESC,created DESC,id",
        "alphabetical": "lower(text),id",
        "recall": "created DESC,id",
    }[sort]
    memory_order = {
        "recent": "sequence DESC,memory_id",
        "importance": "importance DESC,sequence DESC,memory_id",
        "confidence": "confidence DESC,sequence DESC,memory_id",
        "recall": "recall_count DESC,sequence DESC,memory_id",
        "alphabetical": "lower(text),memory_id",
    }[sort]
    with c.db() as db:
        searches, hits = db.execute(
            "SELECT count(*),coalesce(sum(hit),0) FROM activity WHERE ts>=?", (since,)
        ).fetchone()
        waiting = db.execute("SELECT count(*) FROM inbox WHERE state='pending'").fetchone()[0]
        jobs, failed = db.execute(
            "SELECT count(*),coalesce(sum(attempt>=3),0) FROM jobs"
        ).fetchone()
        scopes = {r[0] for r in db.execute("SELECT DISTINCT scope FROM inbox")}
        if status in ("pending", "rejected", "queued", "duplicate", "conflict"):
            rows = db.execute(
                """SELECT id,text,scope,state AS status,quote,origin,
                (SELECT body FROM attributes WHERE attributes.id=inbox.id) AS attributes,
                (SELECT body FROM decisions WHERE decisions.id=inbox.id) AS decision,
                (SELECT count(*) FROM sources WHERE sources.id=inbox.id) AS confirmations
                FROM inbox WHERE state=? AND (?!='conflict' OR EXISTS (SELECT 1 FROM decisions WHERE decisions.id=inbox.id))
                AND instr(lower(text),lower(?)) AND (?='' OR scope=?)
                ORDER BY """ + inbox_order + """ LIMIT 31 OFFSET ?""",
                ("pending" if status == "conflict" else status, status, q, scope, scope, offset),
            ).fetchall()
            rows = [dict(r) for r in rows]
            for row in rows:
                row.update(json.loads(row.pop("attributes") or "{}"))
    with state.snapshots.lease() as snap:
        conn = snap.conn
        scopes.update(
            r[0]
            for r in conn.execute("SELECT DISTINCT scope FROM memory_nodes WHERE scope IS NOT NULL")
        )
        if status not in ("pending", "rejected", "queued", "duplicate", "conflict"):
            cursor = conn.execute(
                """SELECT memory_id AS id,text,scope,status,source AS origin,type,level,
                recorded_at,confidence,importance,semantic_key,valid_from,valid_until,
                json_extract(payload_json,'$.abstract') AS abstract,
                json_extract(payload_json,'$.volatility') AS volatility,
                recall_count,adopted FROM memory_nodes
                WHERE (status=? OR (?='archive' AND status IN ('expired','superseded','retracted')))
                AND instr(lower(text),lower(?)) AND (?='' OR scope=?)
                ORDER BY """ + memory_order + """ LIMIT 31 OFFSET ?""",
                (status, status, q, scope, scope, offset),
            )
            rows = [dict(zip((col[0] for col in cursor.description), r)) for r in cursor]
        created, updates = conn.execute(
            """WITH history AS (
            SELECT unixepoch(ts) AS stamp,row_number() OVER (
            PARTITION BY json_extract(payload_json,'$.memory_id') ORDER BY ts,event_id) AS n
            FROM memory_events WHERE kind='memory_upsert')
            SELECT count(*) FILTER(WHERE n=1),count(*) FILTER(WHERE n>1) FROM history WHERE stamp>=?""",
            (since,),
        ).fetchone()
        archived = conn.execute(
            """SELECT count(*) FROM memory_events WHERE unixepoch(ts)>=?
            AND (kind='supersede' OR (kind='status_change' AND json_extract(payload_json,'$.to')
            IN ('expired','retracted','superseded','forgotten')) OR (kind='memory_upsert' AND json_extract(payload_json,'$.status')
            IN ('expired','retracted','superseded','forgotten')))""",
            (since,),
        ).fetchone()[0]
    return {
        "syncTarget": c.sync_target(),
        "space": getattr(state, "user_name", ""),
        "syncSource": c.sync_source(),
        "syncTime": c.get("sync_time"),
        "syncStatus": c.get("sync_status"),
        "options": c.options(),
        "scopes": sorted(scopes),
        "rows": [dict(r) for r in rows[:30]],
        "more": len(rows) > 30,
        "created": created,
        "updates": updates,
        "archived": archived,
        "searches": searches,
        "hits": hits,
        "waiting": waiting,
        "jobs": jobs,
        "failed": failed,
        "error": c.error,
        "bridgeScope": os.getenv("ENGRAM_BRIDGE_SCOPE", "global").strip(),
        "connected": len(os.getenv("ENGRAM_BRIDGE_TOKEN", "")) >= 24,
        "last": c.get("last"),
        "backend": c.config().get("embed_backend"),
        "dream": c.get("dream"),
        "audit": c.get("audit"),
    }


@router.post("/options")
def configure(request: Request, options: Options):
    try:
        c = request.app.state.center
        with c.lock:
            if options.magpie_model != c.options().magpie_model:
                raise HTTPException(409, "请刷新后在模型设置中切换提取模型")
            c.configure(options)
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    return options

@router.get("/global-options")
@router.get("/global-options/")
def global_options(request: Request):
    path = request.app.state.global_options_path
    if not path.exists():
        return Options(dream=True, audit=True, dream_hours=24, audit_hours=24, inherit_global=False)
    return Options.model_validate_json(path.read_text("utf8"))

@router.api_route("/global-options", methods=["POST", "PUT"])
@router.api_route("/global-options/", methods=["POST", "PUT"])
def save_global_options(request: Request, options: Options):
    path = request.app.state.global_options_path
    path.write_text(options.model_copy(update={"inherit_global": False}).model_dump_json(), "utf8")
    return options

@router.api_route("/global-options/reset", methods=["POST", "PUT"])
@router.api_route("/global-options/reset/", methods=["POST", "PUT"])
def reset_global_options(request: Request):
    options = Options(dream=True, audit=True, dream_hours=24, audit_hours=24, inherit_global=False)
    request.app.state.global_options_path.write_text(options.model_dump_json(), "utf8")
    return options

@router.api_route("/global-options/follow", methods=["POST", "PUT"])
@router.api_route("/global-options/follow/", methods=["POST", "PUT"])
def follow_global_options(request: Request):
    current = request.app.state.center.options().model_copy(update={"inherit_global": True})
    request.app.state.center.put("options", current.model_dump_json())
    return current


@router.post("/add")
def add(request: Request, note: Note):
    try:
        return request.app.state.center.propose(note.scope, note.text, note.text, "", manual=True)
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc


@router.post("/revise/{mid}")
def revise(request: Request, mid: str, note: Note):
    try:
        return request.app.state.center.revise(mid, note.text)
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc


@router.post("/review/{mid}/{action}")
def review(request: Request, mid: str, action: Literal["accept", "reject", "restore", "replace"]):
    try:
        return request.app.state.center.review(mid, action)
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc


@router.post("/search")
def search(request: Request, event: Event, scope: str = ""):
    return request.app.state.center.search(event.text, scope or None)


def bridge_scope(c, event: Event):
    scope = os.getenv("ENGRAM_BRIDGE_SCOPE", "global").strip()
    if not scope:
        raise HTTPException(403, "missing bridge scope")
    try:
        return projects.resolve(
            c.options().routes,
            key=event.key,
            cwd=event.cwd,
            project=event.project,
            remote=event.remote,
            default=scope,
        )
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc


@router.post("/gateway/{operation}")
def gateway(request: Request, event: Event, operation: Literal["recall", "capture"]):
    if not event.key:
        raise HTTPException(403, "缺少网关 Key ID")
    return bridge(request, event.model_copy(update={"gateway": True}), operation)


@router.post("/bridge/{operation}")
def bridge(
    request: Request, event: Event, operation: Literal["recall", "capture", "search", "suggest"]
):
    token = os.getenv("ENGRAM_BRIDGE_TOKEN", "")
    if len(token) < 24 or not hmac.compare_digest(
        request.headers.get("authorization", "").encode(), ("Bearer " + token).encode()
    ):
        raise HTTPException(403, "bridge credentials required")
    state = request.app.state
    if (
        event.gateway
        or event.key
        or getattr(state, "manager_key", "")
        or os.getenv("ENGRAM_MAGPIE_KEYS", "").strip()
    ):
        try:
            state = state.spaces.for_key(event.key, event.key_name, request.app).state
        except (OSError, ValueError) as exc:
            raise HTTPException(403, "网关记忆空间不可用") from exc
    c = state.center
    scope = bridge_scope(c, event)
    c.put("last", str(int(time.time())))
    if operation == "capture":
        capture_state = c.enqueue(
                scope,
                event.text,
                digest(event.session) if event.session else "",
                provenance=event.provenance(),
            )
        state.search_bus.publish({
            "layer": "gateway", "operation": "capture", "mode": "capture",
            "query": event.text, "scope": scope, "state": capture_state,
            "hits": 0,
        })
        return {"state": capture_state}
    if operation == "suggest":
        if len(event.text) > 500:
            raise HTTPException(400, "suggestion too long")
        try:
            return {"state": c.propose(scope, event.text, event.text, "", origin="mcp")}
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from exc
    if operation == "recall" and not c.options().recall:
        return {"items": [], "context": ""}
    result = c.search(event.text, scope, gateway=operation == "recall")
    if operation == "recall":
        state.search_bus.publish({
            "layer": "gateway", "operation": "recall", "mode": "recall",
            "query": event.text, "scope": scope,
            "hits": len(result.get("items", [])),
        })
    return result


class ImportBatch(BaseModel):
    raw: str = Field(min_length=1, max_length=5000000)
    scope: str = Field(default="global", pattern=Scope, max_length=160)
    selected: list[int] | None = Field(default=None, max_length=500)
    fingerprint: str = ""


@router.post("/history")
def import_history(request: Request, batch: ImportBatch):
    c = request.app.state.center
    opt = c.options()
    try:
        parsed = projects.history(batch.raw, opt.routes, batch.scope, sensitive)
    except (ValueError, TypeError, RecursionError) as exc:
        raise HTTPException(400, "请选择有效的 JSON 或 JSONL，每批最多 500 条用户发言") from exc
    fingerprint = digest(parsed)
    if batch.selected is None:
        return {**parsed, "fingerprint": fingerprint}
    if not opt.learn or batch.fingerprint != fingerprint:
        raise HTTPException(409, "请开启学习并重新预览")
    if any(i < 0 or i >= len(parsed["items"]) for i in batch.selected):
        raise HTTPException(400, "选择超出预览范围")
    counts = {}
    for i in sorted(set(batch.selected)):
        item = parsed["items"][i]
        status = c.enqueue(item["scope"], item["text"], item["session"], history=True)
        counts[status] = counts.get(status, 0) + 1
    return counts


@router.post("/sync")
def sync(request: Request):
    try:
        return request.app.state.center.sync_now()
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc
