"""Loopback UI and authenticated, scope-bound gateway bridge."""

import hmac
import json
import os
import re
import time
from typing import Literal
from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from pydantic import BaseModel, Field

from ..core import (
    activity,
    automation,
    feedback,
    gateway_evidence,
    journal,
    journal_view,
    project_overview,
    projects,
    reanalysis,
    recall,
    reclassification,
    routing,
    sync_policy,
    topic_report,
)
from ..core.center import Options, digest, sensitive
from ._deps import same_origin

router = APIRouter(prefix="/api/center", dependencies=[Depends(same_origin)])
Scope = r"^[\w.-]+(?:/[\w.-]+)*$"


class Note(BaseModel):
    text: str = Field(min_length=1, max_length=1500)
    scope: str = Field(default="global", pattern=Scope, max_length=256)


class ToolResult(BaseModel):
    call_id: str = Field(min_length=1, max_length=300)
    text: str = Field(default="", max_length=1600)
    state: Literal["observed", "error", "filtered", "missing"] = "observed"
    truncated: bool = False


class Event(BaseModel):
    key: str = Field(default="", max_length=160)
    gateway: bool = False
    model: str = Field(default="", max_length=240)
    agent: str = Field(default="", max_length=240)
    via_agent: str = Field(default="", max_length=240)
    response_model: str = Field(default="", max_length=240)
    device: str = Field(default="", max_length=240)
    protocol: str = Field(default="", max_length=240)
    key_name: str = Field(default="", max_length=240)
    reasoning_effort: str = Field(default="", max_length=240)
    cwd: str = Field(default="", max_length=1200)
    remote: str = Field(default="", max_length=1200)
    project: str = Field(default="", max_length=160)
    text: str = Field(min_length=1, max_length=4000)
    session: str = Field(default="", max_length=300)
    # Bounded evidence captured by the Magpie hook. These are never treated as
    # user statements. They are attached to the resulting memory as source
    # evidence after the extraction model has judged the combined context.
    reply: str = Field(default="", max_length=10000)
    events: list[str] = Field(default_factory=list, max_length=8)
    call_ids: list[str] = Field(default_factory=list, max_length=32)
    call_names: list[str] = Field(default_factory=list, max_length=32)
    results: list[ToolResult] = Field(default_factory=list, max_length=8)
    completion: Literal["", "success", "incomplete", "interrupted", "error"] = ""
    reply_truncated: bool = False
    reply_filtered: bool = False
    tools_truncated: bool = False
    turn: str = Field(default="", pattern=r"^(?:[a-f0-9]{32})?$")
    evidence_action: str = Field(default="", max_length=16)
    previous_user: str = Field(default="", max_length=500)
    log_ref: str = Field(default="", pattern=r"^(?:[0-9a-f]{32})?$")
    injected: bool = False

    def provenance(self, scope="global"):
        if not self.gateway or not self.key:
            return {}
        fields = {
            "gateway_key_id": self.key,
            "gateway_key_name": self.key_name,
            "agent": self.agent,
            "via_agent": self.via_agent,
            "model": self.model,
            "response_model": self.response_model,
            "device": self.device,
            "protocol": self.protocol,
        }
        # This path belongs to a remote caller. Never stat it or use it as
        # proof of identity. An unregistered folder is just a label.
        workspace = self.cwd.strip()
        if (re.match(r"^(?:[a-zA-Z]:[\\/]|/|\\\\)", workspace)
                and "://" not in workspace and "@" not in workspace
                and workspace.isprintable() and not sensitive(workspace)):
            fields["workspace"] = workspace
            fields["workspace_name"] = workspace.replace("\\", "/").rstrip("/").split("/")[-1][:160]
        if scope.startswith("projects/"):
            fields["project"] = scope.removeprefix("projects/")
        if self.session:
            fields["session_digest"] = digest(self.session)
        if self.reasoning_effort in {"none", "minimal", "low", "medium", "high", "xhigh", "max"}:
            fields["reasoning_effort"] = self.reasoning_effort
        return {
            k: v.strip()
            for k, v in fields.items()
            if v.strip() and v.isprintable() and not sensitive(v) and "://" not in v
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
    include_logs: bool = True,
    group_projects: bool = False,
):
    state = request.app.state
    c = state.center
    options = c.options()
    if group_projects:
        routing.restore(c)
    def selection(available):
        if group_projects and routing.project_part(scope):
            return json.dumps([s for s in available if s and routing.library_group(s, groups) == scope] or [scope])
        return json.dumps([scope])

    since = int(time.time()) - int(days) * 86400
    inbox_order = {
        "recent": "created DESC,id",
        "importance": "coalesce(json_extract((SELECT body FROM attributes WHERE attributes.id=inbox.id),'$.importance'),0) DESC,created DESC,id",
        "confidence": "coalesce(json_extract((SELECT body FROM attributes WHERE attributes.id=inbox.id),'$.confidence'),0) DESC,created DESC,id",
        "alphabetical": "lower(text),id",
        "recall": "created DESC,id",
    }[sort]
    # Sequence is optional and local to a writer. Compare instants across
    # ledgers first. Missing record times sort last, independent of validity.
    recent = "julianday(recorded_at) DESC,sequence DESC,memory_id"
    memory_order = {
        "recent": recent,
        "importance": "importance DESC," + recent,
        "confidence": "confidence DESC," + recent,
        "recall": "recall_count DESC," + recent,
        "alphabetical": "lower(text),memory_id",
    }[sort]
    with c.db() as db:
        groups = routing.grouped_scopes(db, options) if group_projects else {}
        searches, hits = db.execute(
            "SELECT count(*),coalesce(sum(hit),0) FROM activity WHERE ts>=?", (since,)
        ).fetchone()
        waiting = db.execute("SELECT count(*) FROM inbox WHERE state='pending'").fetchone()[0]
        # Existing tasks already encode the wait policy. Derive the public
        # phase without migrating old inboxes or changing their deadlines.
        phases = """WITH candidates AS (
            SELECT i.*,t.reason,t.expires,t.due,t.attempt,
              CASE WHEN i.state='queued' THEN 'processing'
                   WHEN i.state='assessing' THEN 'processing'
                   WHEN i.state!='observing' THEN i.state
                   WHEN t.attempt>0 AND t.due>?1 THEN 'retrying'
                   WHEN t.due=t.expires THEN 'observing'
                   WHEN t.due>?1 THEN 'scheduled'
                   ELSE 'processing' END AS phase
            FROM inbox i LEFT JOIN ai_tasks t ON i.id=t.id
        ) """
        now = int(time.time())
        counts = dict(db.execute(phases + """SELECT phase,count(*) FROM candidates
                      WHERE state IN ('assessing','observing','queued') GROUP BY phase""", (now,)))
        queued = db.execute("SELECT count(*) FROM inbox WHERE state='queued'").fetchone()[0]
        automatic = sum(counts.values()) - queued
        decisions = [dict(r) for r in db.execute(
            "SELECT ts,scope,action,reason,score FROM ai_log ORDER BY rowid DESC LIMIT 20"
        )] if include_logs else []
        gateway_activity = [
            {**dict(r), "source": activity.public_source(json.loads(r["source"]))}
            for r in db.execute(
                "SELECT ts AS time,operation,scope,result,hits,source FROM gateway_log ORDER BY rowid DESC LIMIT 20"
            )
        ] if include_logs else []
        jobs, failed = db.execute(
            "SELECT count(*),coalesce(sum(attempt>=3),0) FROM jobs"
        ).fetchone()
        scopes = {r[0] for r in db.execute("SELECT DISTINCT scope FROM inbox")}
        inbox_view = status in ("pending", "rejected", "queued", "duplicate", "conflict", "automatic",
                                "processing", "observing", "retrying", "scheduled")
        if inbox_view:
            rows = db.execute(
                phases + """SELECT id,text,scope,state AS status,phase,quote,origin,created,
                (SELECT body FROM attributes WHERE attributes.id=inbox.id) AS attributes,
                (SELECT body FROM decisions WHERE decisions.id=inbox.id) AS decision,
                (SELECT body FROM gateway_meta WHERE stage='candidate' AND id=inbox.id ORDER BY rowid LIMIT 1) AS meta,
                reason,expires,due,attempt,
                (SELECT count(*) FROM sources WHERE sources.id=inbox.id) AS confirmations
                FROM candidates AS inbox WHERE (phase=? OR (?='automatic' AND state IN ('assessing','observing'))
                  OR (?='queued' AND state='queued'))
                AND (?!='conflict' OR EXISTS (SELECT 1 FROM decisions WHERE decisions.id=inbox.id))
                AND instr(lower(text),lower(?)) AND (?='' OR scope IN (SELECT value FROM json_each(?)))
                ORDER BY """ + inbox_order + """ LIMIT 31 OFFSET ?""",
                (now, "pending" if status == "conflict" else status, status, status, status, q, scope,
                 selection(scopes), offset),
            ).fetchall()
            rows = [dict(r) for r in rows]
            for row in rows:
                row.update(json.loads(row.pop("attributes") or "{}"))
                row["gatewayContext"] = automation.source(json.loads(row.pop("meta") or "{}"))
    with state.snapshots.lease() as snap:
        conn = snap.conn
        scopes.update(
            r[0]
            for r in conn.execute("SELECT DISTINCT scope FROM memory_nodes WHERE scope IS NOT NULL")
        )
        if not inbox_view:
            cursor = conn.execute(
                """SELECT memory_id AS id,text,scope,status,source AS origin,type,level,
                recorded_at,confidence,importance,semantic_key,valid_from,valid_until,
                json_extract(payload_json,'$.abstract') AS abstract,
                json_extract(payload_json,'$.volatility') AS volatility,
                json_extract(payload_json,'$.gateway_context') AS gatewayContext,
                recall_count,adopted FROM memory_nodes
                WHERE (status=? OR (?='archive' AND status IN ('expired','superseded','retracted')))
                AND instr(lower(text),lower(?)) AND (?='' OR scope IN (SELECT value FROM json_each(?)))
                ORDER BY """ + memory_order + """ LIMIT 31 OFFSET ?""",
                (status, status, q, scope, selection(scopes), offset),
            )
            rows = [dict(zip((col[0] for col in cursor.description), r)) for r in cursor]
            for row in rows:
                row["gatewayContext"] = automation.source(json.loads(row["gatewayContext"] or "{}"))
                if row["id"] in snap.limits:
                    row["applies_to"] = snap.limits[row["id"]]
                if row["id"] in snap.feedback:
                    row["feedback"] = dict(snap.feedback[row["id"]])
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
    for row in rows:
        grouped = routing.library_group(row["scope"] or "", groups) if group_projects else row["scope"]
        if grouped and grouped != row["scope"]:
            row["projectScope"] = grouped
    return {
        "syncTarget": c.sync_target(),
        "space": getattr(state, "user_name", ""),
        "syncSource": c.sync_source(),
        "syncTime": c.get("sync_time"),
        "syncStatus": c.get("sync_status"),
        "options": options,
        "scopes": sorted({routing.library_group(s, groups) if group_projects else s for s in scopes if s}),
        "rows": [dict(r) for r in rows[:30]],
        "more": len(rows) > 30,
        "created": created,
        "updates": updates,
        "archived": archived,
        "searches": searches,
        "hits": hits,
        "waiting": waiting,
        "automatic": automatic,
        "processing": counts.get("processing", 0),
        "observing": counts.get("observing", 0),
        "retrying": counts.get("retrying", 0),
        "scheduled": counts.get("scheduled", 0),
        "queued": queued,
        "decisions": decisions,
        "jobs": jobs,
        "failed": failed,
        "error": c.error,
        "bridgeScope": os.getenv("ENGRAM_BRIDGE_SCOPE", "global").strip(),
        "lastGateway": gateway_activity[0] if gateway_activity else None,
        "gatewayActivity": gateway_activity,
        "connected": len(os.getenv("ENGRAM_BRIDGE_TOKEN", "")) >= 24,
        "last": c.get("last"),
        "backend": c.config().get("embed_backend"),
        "index": c.index.status(snap) if options.semantic else None,
        "dream": c.get("dream"),
        "audit": c.get("audit"),
    }


@router.get("/logs")
def logs(request: Request):
    """Bounded, account-local activity. Keep chat text and raw evidence out of diagnostics."""
    c = request.app.state.center
    return {"events": activity.timeline(c)}


@router.get("/logs/preview")
def log_preview(request: Request, response: Response, ref: str = Query(pattern=r"^[0-9a-f]{64}$")):
    response.headers["Cache-Control"] = "no-store"
    try:
        return activity.preview(request.app.state.center, ref)
    except ValueError as exc:
        raise HTTPException(404, str(exc)) from exc


class ProjectBinding(BaseModel):
    workspace_id: str = Field(pattern=r"^[a-f0-9]{64}$")
    previous: str = Field(min_length=1, max_length=100)
    project: str = Field(max_length=100)


class ProjectSplit(BaseModel):
    alias: str = Field(min_length=1, max_length=100)
    previous: str = Field(min_length=1, max_length=100)


@router.get("/projects")
def project_directory(request: Request):
    return routing.directory(request.app.state.center)


class OverviewRequest(BaseModel):
    project: str = Field(min_length=1, max_length=100)
    expected: str = Field(default="", max_length=64)
    confirmed: bool = Field(default=False, strict=True)


@router.post("/projects/overview")
def summarize_project(request: Request, body: OverviewRequest):
    try:
        return project_overview.generate(request.app.state.center, **body.model_dump())
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc


class ClassificationRequest(BaseModel):
    action: Literal["start", "pause", "resume", "cancel"]
    confirmed: bool = Field(default=False, strict=True)
    extended: bool = Field(default=False, strict=True)
    expected: str = Field(default="", max_length=64)


@router.get("/classification")
def classification_status(request: Request, extended: bool = False):
    return reclassification.status(request.app.state.center, extended)


@router.post("/classification")
def classify_global(request: Request, change: ClassificationRequest):
    try:
        return reclassification.control(request.app.state.center, **change.model_dump())
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc


class RecoveryRequest(BaseModel):
    confirmed: bool = Field(default=False, strict=True)
    expected: str = Field(default="", max_length=64)


class JournalQuery(BaseModel):
    mode: Literal["all", "turns", "topics"] = "turns"
    q: str = Field(default="", max_length=240)
    event: str = Field(default="", max_length=256)
    session: str = Field(default="", pattern="^(?:[0-9a-f]{64})?$")
    topic: str = Field(default="", pattern="^(?:topic-[0-9a-f]{32})?$")
    scope: str = Field(default="", max_length=256)
    state: str = Field(default="", max_length=32)
    offset: int = Field(default=0, ge=0, le=100000000)
    refresh: bool = False


@router.post("/journal/view")
def view_events(request: Request, response: Response, selection: JournalQuery):
    response.headers["Cache-Control"] = "no-store"
    try:
        return journal_view.view(request.app.state.center, **selection.model_dump())
    except ValueError as exc:
        raise HTTPException(404, str(exc)) from exc


@router.get("/journal/reports")
def work_reports(request: Request, response: Response):
    response.headers["Cache-Control"] = "no-store"
    state = request.app.state
    with state.snapshots.lease() as snap:
        return topic_report.latest(snap, state.derived_root)


@router.post("/journal/rebuild")
def rebuild_projection(request: Request):
    state = request.app.state
    if any(job.get()["status"] in job.busy_states for job in (state.dream_job, state.deepdream_job)):
        raise HTTPException(409, "请在整理或审计任务结束后重建")
    state.snapshots.refresh(force=True)
    with state.snapshots.lease() as snap:
        return {"events": snap.conn.execute("SELECT count(*) FROM memory_events").fetchone()[0],
                "topics": len(snap.topics), "active": sum(n["status"] == "active" for n in snap.nodes),
                "fingerprint": snap.fingerprint}


@router.post("/journal/recover")
def recover_turns(request: Request, change: RecoveryRequest):
    try:
        return journal.recover(request.app.state.center, **change.model_dump())
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc


@router.get("/journal/reanalyze")
def history_status(request: Request, response: Response, extended: bool = False, refresh: bool = False):
    response.headers["Cache-Control"] = "no-store"
    if refresh:
        request.app.state.snapshots.refresh()
    return reanalysis.status(request.app.state.center, extended)


@router.post("/journal/reanalyze")
def analyze_events(request: Request, change: ClassificationRequest):
    try:
        return reanalysis.control(request.app.state.center, **change.model_dump())
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc


@router.post("/projects/bind")
def project_binding(request: Request, change: ProjectBinding):
    c = request.app.state.center
    try:
        routing.reassign(c, change.workspace_id, change.project, change.previous)
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc
    return routing.directory(c)


@router.post("/projects/separate")
def separate_project(request: Request, change: ProjectSplit):
    c = request.app.state.center
    try:
        routing.separate(c, change.alias, change.previous)
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc
    return routing.directory(c)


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
    return c.options()

@router.get("/global-options")
@router.get("/global-options/")
def global_options(request: Request):
    path = request.app.state.global_options_path
    if not path.exists():
        return Options(dream=True, audit=True, dream_hours=24, audit_hours=24, inherit_global=False)
    return sync_policy.template(path)[0].model_copy(update={"routes": []})

@router.api_route("/global-options", methods=["POST", "PUT"])
@router.api_route("/global-options/", methods=["POST", "PUT"])
def save_global_options(request: Request, options: Options):
    template = options.model_copy(update={"inherit_global": False, "routes": [], "sync_policy": "auto"})
    try:
        sync_policy.publish(request.app.state.center, template)
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from None
    return template

@router.api_route("/global-options/reset", methods=["POST", "PUT"])
@router.api_route("/global-options/reset/", methods=["POST", "PUT"])
def reset_global_options(request: Request):
    options = Options(dream=True, audit=True, dream_hours=24, audit_hours=24, inherit_global=False)
    sync_policy.publish(request.app.state.center, options)
    return options

@router.api_route("/global-options/follow", methods=["POST", "PUT"])
@router.api_route("/global-options/follow/", methods=["POST", "PUT"])
def follow_global_options(request: Request):
    center = request.app.state.center
    with center.lock:
        current = center.options().model_copy(update={"inherit_global": True, "sync_policy": "auto"})
        center.next_sync = 0
        center.put("options", current.model_dump_json())
        center._learning_epoch += 1
        effective = center.options()
        automation.schedule(center, effective.confirm, learning=effective.learn)
        return effective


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
def search(request: Request, event: Event, scope: str = "", group_projects: bool = False):
    c = request.app.state.center
    selected = None
    if group_projects and routing.project_part(scope):
        routing.restore(c)
        with c.db() as db:
            selected = routing.members(scope, routing.grouped_scopes(db, c.options()))
    return c.search(event.text, scope or None, scopes=selected, prefixes=selected or ())


def bridge_scope(c, event: Event):
    scope = os.getenv("ENGRAM_BRIDGE_SCOPE", "global").strip()
    if not scope:
        raise HTTPException(403, "missing bridge scope")
    try:
        options = c.options()
        selected = projects.resolve(
            options.routes,
            key=event.key,
            cwd=event.cwd,
            project=event.project,
            remote=event.remote,
            default=scope,
        )
        if event.gateway and selected == "global" and scope == "global":
            project = routing.lookup(c, options, event.provenance())
            if project:
                return routing.PROJECT + project
        return selected
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc


@router.post("/gateway/{operation}")
def gateway(request: Request, event: Event, operation: Literal["recall", "capture", "evidence"]):
    if not event.key:
        raise HTTPException(403, "缺少网关 Key ID")
    return bridge(request, event.model_copy(update={"gateway": True}), operation)


@router.post("/bridge/{operation}")
def bridge(
    request: Request, event: Event, operation: Literal["recall", "capture", "evidence", "search", "suggest"],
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
    # An older hook can still send agent maintenance prompts during an update.
    # Do not search, change the session topic, or count it as gateway activity.
    if event.gateway and operation in ("recall", "capture", "evidence") and recall.is_background_prompt(event.text):
        return {"items": [], "context": ""} if operation == "recall" else {"state": "skipped"}
    c.put("last", str(int(time.time())))
    source = event.provenance(scope)

    def track(result, hits=None, **details):
        if event.gateway:
            c.track_gateway(operation, scope, result, source, hits, **details)

    if operation == "evidence":
        return gateway_evidence.stage(c, event, scope)
    if operation == "capture":
        capture_state, source = gateway_evidence.capture(c, event, scope)
        track(capture_state)
        state.search_bus.publish({
            "layer": "gateway", "operation": "capture", "mode": "capture",
            "query": "", "scope": scope, "state": capture_state,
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
    if operation == "recall":
        query = gateway_evidence.masked(event.text, 4000)
        if not query:
            track("skipped")
            return {"items": [], "context": ""}
        event = event.model_copy(update={"text": query})
    options = c.options()
    use_context = event.gateway and gateway_evidence.enabled(options)
    flags = {"capture_context": use_context}
    if use_context and options.archive_context:
        flags["archive_context"] = True
    if operation == "recall" and not options.recall:
        track("disabled")
        return {"items": [], "context": "", **flags}
    plan = None
    if operation == "recall" and event.gateway:
        plan = recall.plan(c, options, scope, source, event.text, event.previous_user)
    scopes = plan.scopes if plan else [scope]
    details = {}
    result = c.search(event.text, scope, gateway=operation == "recall", scopes=scopes,
                      plan=plan, diagnostics=details)
    if operation == "recall":
        result.update(flags)
        if plan:
            result["log_ref"] = uuid4().hex
            details.update(topic=plan.topic, via=plan.via, trace=result["log_ref"])
            details.update(binding=feedback.caller(source, options), query_ref=digest(result["log_ref"], event.text))
        hits = len(details.get("results", ())) + len(details.get("topic_refs", ()))
        track("hit" if hits else "miss", hits, searched=scopes,
              matched=result.pop("matched", []), **details)
        state.search_bus.publish({
            "layer": "gateway", "operation": "recall", "mode": "recall",
            "query": "", "scope": scope,
            "hits": hits,
        })
    return result


class ImportBatch(BaseModel):
    raw: str = Field(min_length=1, max_length=5000000)
    scope: str = Field(default="global", pattern=Scope, max_length=256)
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
