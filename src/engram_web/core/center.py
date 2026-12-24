"""Turn journal, AI processing and the authenticated user's memory view."""

import hashlib
import json
import re
import sqlite3
import threading
import time
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from engram.application.candidates import submit
from engram.domain.times import normalize_ts
from engram.dream import ai_client
from engram.machine_config import ledger_setting, managed
from engram.paths import outbox_root
from engram.provenance import writer_context
from engram.query.analysis import RetrievalConfig
from engram.query.context import ContextPackager
from engram.query.retrieval import RetrievalService

from . import (
    activity,
    adjudication,
    applicability,
    automation,
    feedback,
    interactions,
    journal,
    ledger_sync,
    magpie,
    observations,
    reanalysis,
    recall,
    reclassification,
    routing,
    semantic,
    sync_policy,
    topics,
)


class Route(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    project: str = Field(pattern=r"^[a-zA-Z0-9_一-鿿][\w.-]{0,99}$")
    paths: list[str] = Field(default_factory=list, max_length=32)
    remotes: list[str] = Field(default_factory=list, max_length=32)
    keys: list[str] = Field(default_factory=list, max_length=32)


class Options(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    # An upgrade can bring together 100 private and 100 inherited restrictions.
    routes: list[Route] = Field(default_factory=list, max_length=200)
    reconcile: bool = False
    correct: bool = False
    sync_repo: str = Field(default="", max_length=160)
    sync_minutes: int = Field(default=15, ge=5, le=1440)
    recall: bool = False
    digest: bool = False
    learn: bool = False
    ai_routing: bool = True
    capture_context: bool = False
    # Separate opt-in. Existing users only authorized transient analysis.
    archive_context: bool = False
    buffer: bool = False
    confirm: bool = False
    semantic: bool = False
    dream: bool = False
    audit: bool = False
    dream_hours: Literal[1, 6, 24, 168] | None = None
    audit_hours: Literal[1, 6, 24, 168] | None = None
    hour: int = Field(default=3, ge=0, le=23)
    audit_hour: int | None = Field(default=None, ge=0, le=23)
    audit_weekday: int = Field(default=6, ge=0, le=6)
    budget: int = Field(default=600, ge=100, le=2000)
    magpie_model: str = Field(default="", max_length=240)
    model: str = Field(default="", max_length=120)
    inherit_global: bool = False
    sync_policy: Literal["auto", "follow", "own"] = "auto"


def digest(*parts):
    return hashlib.sha256(json.dumps(parts, ensure_ascii=False).encode()).hexdigest()


def sensitive(text):
    return bool(
        re.search(
            r"(?i)sk-[\w-]{10,}|gh[pousr]_\w{12,}|github_pat_|bearer\s+\S+|-----BEGIN .*KEY|"
            r"(?:https?|ssh|postgres(?:ql)?|mysql|redis|mongodb)://[^\s/]+:[^\s/]+@|"
            r"(?:^|[\s?&])(?:authorization|cookie|set-cookie|access_token|signature|x-amz-signature|"
            r"private_key|client_secret|passwd|pwd|sessionid|refresh_token)[\"']?\s*[:=]\s*\S+|"
            r"\b(?:AKIA[A-Z0-9]{16}|eyJ[\w-]{8,}\.[\w-]{8,}\.[\w-]{6,})\b|"
            r"""(?:password|token|api[_ -]?key|secret|密码|密钥)["']?\s*[:=：]\s*\S+|"""
            r"不要记住|不要保存|不记录|别记住|do not (save|remember)|don't remember",
            text,
        )
    )


class Center:
    def __init__(self, state):
        self.state = state
        self.path = outbox_root(state.ledger_dir) / "center.sqlite3"
        self.settings_path = getattr(state, "config_path", None)
        self.lock = threading.RLock()
        self.journal_lock = threading.Lock()
        self.halt = threading.Event()
        self.thread = threading.Thread(target=self.loop, daemon=True)
        self.error = ""
        self.vector_lock = threading.Lock()
        self.index = semantic.OnlineIndex(self)
        self._local_provider = None
        self.sync_lock = threading.Lock()
        self.sync_thread = threading.Thread(target=self.sync_loop, daemon=True)
        self.next_sync = 0
        self.next_expiry = 0
        self._next_classify = time.monotonic() + 30
        self._ready = False
        self._schema_lock = threading.Lock()
        self._busy_ticks = 0
        self._learning_epoch = 0
        self._routes_loaded = False
        self.topic_lock = threading.Lock()
        self.topics = {}

    @contextmanager
    def db(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path, timeout=5, isolation_level="IMMEDIATE")) as db, db:
            db.row_factory = sqlite3.Row
            if not self._ready:
                self._initialize(db)
            yield db

    def _initialize(self, db):
        # Cold starts can include the first request, sync loop and the worker.
        # Serialize DDL only. Unrelated reads and provider calls never queue here.
        with self._schema_lock:
            if not self._ready:
                db.executescript("""
                BEGIN IMMEDIATE;
                CREATE TABLE IF NOT EXISTS settings(id TEXT PRIMARY KEY,value TEXT);
                CREATE TABLE IF NOT EXISTS inbox(id TEXT PRIMARY KEY,scope TEXT,text TEXT,
                    quote TEXT,state TEXT,created INTEGER,origin TEXT);
                CREATE INDEX IF NOT EXISTS inbox_by_state_created ON inbox(state,created DESC);
                CREATE TABLE IF NOT EXISTS sources(id TEXT,session TEXT,quote TEXT,PRIMARY KEY(id,session));
                CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY,session TEXT,scope TEXT,
                    prompt TEXT,attempt INTEGER DEFAULT 0,due INTEGER);
                CREATE TABLE IF NOT EXISTS attributes(id TEXT PRIMARY KEY, body TEXT NOT NULL);
                CREATE TRIGGER IF NOT EXISTS clear_attributes AFTER UPDATE OF state ON inbox
                WHEN NEW.state IN ('accepted','duplicate') BEGIN
                    DELETE FROM attributes WHERE id=NEW.id;
                END;
                CREATE TABLE IF NOT EXISTS gateway_meta(
                    stage TEXT, id TEXT, session TEXT, body TEXT, PRIMARY KEY(stage,id,session));
                CREATE TRIGGER IF NOT EXISTS clear_job_meta AFTER DELETE ON jobs BEGIN
                    DELETE FROM gateway_meta WHERE stage='job' AND id=OLD.id;
                END;
                CREATE TRIGGER IF NOT EXISTS clear_candidate_meta AFTER UPDATE OF state ON inbox
                WHEN NEW.state IN ('accepted','duplicate') BEGIN
                    DELETE FROM gateway_meta WHERE stage='candidate' AND id=NEW.id;
                END;
                CREATE TABLE IF NOT EXISTS decisions(id TEXT PRIMARY KEY,body TEXT);
                CREATE TABLE IF NOT EXISTS ai_tasks(
                    id TEXT PRIMARY KEY,due INTEGER,expires INTEGER,reason TEXT,attempt INTEGER DEFAULT 0);
                CREATE TABLE IF NOT EXISTS ai_log(
                    ts INTEGER,id TEXT,scope TEXT,action TEXT,reason TEXT,score REAL);
                CREATE INDEX IF NOT EXISTS ai_log_by_id_action ON ai_log(id,action);
                CREATE TABLE IF NOT EXISTS ai_log_links(seq INTEGER PRIMARY KEY,turn_id TEXT);
                CREATE TRIGGER IF NOT EXISTS clear_log_link AFTER DELETE ON ai_log BEGIN
                    DELETE FROM ai_log_links WHERE seq=OLD.rowid;
                END;
                CREATE TABLE IF NOT EXISTS gateway_log(
                    ts INTEGER,operation TEXT,scope TEXT,result TEXT,hits INTEGER,source TEXT);
                CREATE TABLE IF NOT EXISTS operation_log(
                    ts INTEGER,kind TEXT,scope TEXT,action TEXT,reason TEXT,source TEXT,score REAL);
                CREATE TABLE IF NOT EXISTS project_profiles(
                    project TEXT PRIMARY KEY,summary TEXT,anchors TEXT,updated INTEGER);
                CREATE TABLE IF NOT EXISTS project_aliases(
                    alias TEXT PRIMARY KEY,project TEXT NOT NULL,updated INTEGER);
                CREATE TABLE IF NOT EXISTS project_links(
                    id TEXT PRIMARY KEY,workspace TEXT,device TEXT,project TEXT,
                    mode TEXT,score REAL,updated INTEGER);
                CREATE INDEX IF NOT EXISTS links_by_project ON project_links(project);
                CREATE TABLE IF NOT EXISTS recent_turns(
                    id TEXT PRIMARY KEY, ts INTEGER, body TEXT);
                DELETE FROM recent_turns;
                UPDATE gateway_meta SET body=json_remove(body,'$._prior','$._prior_until')
                    WHERE stage='job' AND json_valid(body) AND json_type(body,'$._prior') IS NOT NULL;
                CREATE TABLE IF NOT EXISTS imports(id TEXT PRIMARY KEY);
                CREATE TABLE IF NOT EXISTS seen(id TEXT PRIMARY KEY,ts INTEGER);
                CREATE TABLE IF NOT EXISTS activity(ts INTEGER,hit INTEGER);
                CREATE TABLE IF NOT EXISTS vectors(id TEXT PRIMARY KEY, stamp TEXT, vector BLOB);
                """ + journal.SCHEMA + reclassification.SCHEMA + reanalysis.SCHEMA + "COMMIT;")
                self._ready = True

    def get(self, key):
        scoped = key in ("options", "cloud_repo") and managed(self.settings_path)
        if scoped:
            value = ledger_setting(self.settings_path, self.state.ledger_dir, key)
            if value is not None:
                return value
        if not self.path.exists():
            return None
        with self.db() as db:
            row = db.execute("SELECT value FROM settings WHERE id=?", (key,)).fetchone()
        if scoped and row:
            ledger_setting(self.settings_path, self.state.ledger_dir, key, row[0], initialize=True)
            return ledger_setting(self.settings_path, self.state.ledger_dir, key)
        return row[0] if row else None

    def put(self, key, value):
        if key in ("options", "cloud_repo") and managed(self.settings_path):
            return ledger_setting(self.settings_path, self.state.ledger_dir, key, value)
        with self.db() as db:
            db.execute("INSERT OR REPLACE INTO settings VALUES(?,?)", (key, value))

    def track_gateway(self, operation, scope, result, provenance, hits=None, *, searched=(), matched=(),
                      topic="", via="", results=(), appended=(), references=0, overview=False, trace="",
                      topic_refs=(), semantic=None, binding="", query_ref="", candidates=0):
        """Diagnostics stay in this user's local DB. Never copy a query or key into the log."""
        context = {} if result in ("disabled", "skipped") else automation.source(provenance)
        context.pop("session_digest", None)
        if searched and result not in ("disabled", "skipped"):
            context["searched"] = list(searched)
            context["matched"] = list(matched)
            context.update(topic=topic, via=via, attached=len(appended), references=references, overview=overview,
                           _results=results, _appended=appended, _trace=trace)
            if topic_refs:
                context.update(_topic_refs=topic_refs, topic_hits=len(topic_refs))
            if semantic:
                context["semantic"] = semantic
            if binding and trace:
                context.update(_caller=binding, _query=query_ref, candidates=candidates)
        with self.db() as db:
            db.execute(
                "INSERT INTO gateway_log VALUES(?,?,?,?,?,?)",
                (int(time.time()), operation, scope, result, hits, json.dumps(context, ensure_ascii=False)),
            )
            db.execute("DELETE FROM gateway_log WHERE rowid <= (SELECT max(rowid) FROM gateway_log)-20")

    def options(self):
        saved = self.get("options")
        local = Options(dream=True, audit=True, dream_hours=24, audit_hours=24) if saved is None else Options.model_validate_json(saved)
        shared = sync_policy.follows(self, local)
        if not local.inherit_global and not shared:
            return local
        path = getattr(self.state, "global_options_path", None)
        try:
            if path and path.exists():
                template, _ = sync_policy.template(path)
                effective = template if local.inherit_global else local
                sync = template if shared else local
                return effective.model_copy(update={
                    "inherit_global": local.inherit_global, "routes": local.routes,
                    "sync_policy": "follow" if shared else local.sync_policy,
                    "sync_repo": sync.sync_repo, "sync_minutes": sync.sync_minutes,
                })
        except (OSError, ValueError):
            pass
        if shared:
            return local.model_copy(update={"sync_repo": ""})
        return local

    def preserve_route_limits(self):
        """Keep pre-upgrade access limits for existing followers, never copy ordinary paths."""
        path = self.state.global_options_path
        if not path.is_file():
            return
        saved = self.get("options")
        if not saved or '"ai_routing"' in saved:
            return
        local = Options.model_validate_json(saved)
        if not local.inherit_global:
            return
        try:
            template, _ = sync_policy.template(path)
        except (OSError, ValueError):
            return
        limits = {r.project: r for r in template.routes if r.keys}
        if limits:
            local.routes = [*limits.values(), *(r for r in local.routes if r.project not in limits)]
            self.put("options", local.model_dump_json())

    def config(self):
        from ..api.settings import read_config

        return read_config(self.state.config_path)[0]

    def fixed_repo(self):
        return "" if getattr(self.state, "space_id", "") else ledger_sync.target()

    def sync_target(self):
        return self.fixed_repo() or sync_policy.resolve(self, self.options()).repo

    def sync_source(self):
        return "manual" if self.fixed_repo() else sync_policy.resolve(self, self.options()).source

    def configure(self, opt):
        with self.lock:
            if opt.sync_repo and opt.sync_repo != (self.fixed_repo() or sync_policy.resolve(self, opt).repo):
                raise ValueError("仅允许同步到服务端指定的 GitHub 仓库")
            # "confirm" is the legacy wire name for the single automatic mode.
            # Never enable learning or remote model access during a migration.
            opt = opt.model_copy(update={"correct": opt.confirm, "reconcile": opt.confirm})
            if not opt.capture_context or not opt.learn:
                opt.archive_context = False
            if len({r.project for r in opt.routes}) != len(opt.routes):
                raise ValueError("同一项目的路径请合并到一条规则")
            if opt.learn and opt.buffer:
                raise ValueError("本机暂存和 AI 学习只能选一项")
            if opt.magpie_model and opt.model:
                raise ValueError("请只选择一个提取模型")
            if opt.learn and not opt.magpie_model:
                ai_client.configured(self.config())
            if opt.semantic:
                self.provider()
            before = self.options()
            if before.sync_repo != opt.sync_repo or before.sync_minutes != opt.sync_minutes:
                self.next_sync = 0
            for name in ("dream", "audit"):
                hours = getattr(opt, name + "_hours")
                if (
                    hours
                    and getattr(opt, name)
                    and (not getattr(before, name) or hours != getattr(before, name + "_hours"))
                ):
                    self.put(name + "_since", str(time.time()))
            self.put("options", opt.model_dump_json())
            if not opt.recall or before.routes != opt.routes:
                with self.topic_lock:
                    self.topics.clear()
            if (before.learn, before.confirm, before.capture_context, before.archive_context, before.magpie_model, before.model,
                    before.ai_routing, before.routes) != (
                opt.learn,
                opt.confirm,
                opt.capture_context,
                opt.archive_context,
                opt.magpie_model,
                opt.model,
                opt.ai_routing,
                opt.routes,
            ):
                self._learning_epoch += 1
            if not opt.semantic or before.routes != opt.routes:
                self.index.reset()
            if not opt.semantic:
                with self.db() as db:
                    db.execute("DELETE FROM vectors")
            if not (opt.learn or opt.buffer):
                self.error = ""
                with self.journal_lock, self.db() as db:
                    for key, in db.execute("SELECT id FROM job_events WHERE stored=1").fetchall():
                        journal.finish(db, key, "cancelled")
                    db.execute("DELETE FROM imports WHERE id IN (SELECT id FROM jobs)")
                    db.execute("DELETE FROM jobs")
            effective = self.options()
            automation.schedule(self, effective.confirm, learning=effective.learn)
            if (before.magpie_model, before.model) != (effective.magpie_model, effective.model):
                reclassification.pause_if_changed(self)

    def propose(
        self,
        scope,
        text,
        quote,
        session,
        manual=False,
        origin="gateway",
        decision=None,
        provenance=None,
        fields=None,
        evidence=None,
        related=(),
    ):
        text = text.strip()
        if not text or sensitive(text + " " + quote):
            raise ValueError("内容为空或包含敏感信息")
        fields = fields or {}
        window = (fields.get("valid_from"), fields.get("valid_until"))
        mid = digest(scope, " ".join(text.split()).casefold(), *(window if any(window) else ()))
        with self.lock:
            if manual:
                origin = "manual"
            auto = origin == "gateway" and self.options().confirm
            if fields:
                with self.state.snapshots.lease() as snap:
                    owner = observations.holder(snap.conn, scope, fields)
                if owner and (owner[1] != text or any(window)) and (not auto or not decision):
                    decision = observations.collision(owner, decision)
            with self.db() as db:
                # A suggestion/import must never become eligible for automatic
                # review merely because it has the same text as a gateway turn.
                previous = db.execute("SELECT origin,state FROM inbox WHERE id=?", (mid,)).fetchone()
                if previous and previous["origin"] != origin:
                    if previous["state"] == "rejected":
                        return "rejected"
                    mid = digest(mid, origin)
                if (
                    not auto and decision and decision["relation"] == "equivalent"
                    and decision["kind"] == "pending"
                    and db.execute(
                        "SELECT 1 FROM inbox WHERE id=? AND origin=? AND state='pending' AND scope=? AND text=?",
                        (decision["target"], origin, scope, decision["old"]),
                    ).fetchone()
                ):
                    mid = decision["target"]
                    decision = None
                db.execute(
                    "INSERT OR IGNORE INTO inbox VALUES(?,?,?,?,?,?,?)",
                    (mid, scope, text, quote, "pending", int(time.time()), origin),
                )
                status = db.execute("SELECT state FROM inbox WHERE id=?", (mid,)).fetchone()[0]
                if manual and status == "rejected":
                    raise ValueError("已拒绝过相同内容，请在已拒绝列表恢复")
                if status in ("pending", "assessing", "observing"):
                    if fields:
                        db.execute("INSERT OR IGNORE INTO attributes VALUES(?,?)", (mid, json.dumps(fields)))
                    stored = db.execute("SELECT body FROM attributes WHERE id=?", (mid,)).fetchone()
                    fields = json.loads(stored[0]) if stored else {}
                    if decision:
                        db.execute("INSERT OR REPLACE INTO decisions VALUES(?,?)", (mid, json.dumps(decision)))
                    if provenance and origin in ("gateway", "history"):
                        meta = dict(provenance)
                        if evidence:
                            meta["_evidence"] = evidence[:24]
                        db.execute(
                            "INSERT OR IGNORE INTO gateway_meta VALUES('candidate',?,?,?)",
                            (mid, session, json.dumps(meta, ensure_ascii=False)),
                        )
                    if session:
                        db.execute("INSERT OR IGNORE INTO sources VALUES(?,?,?)", (mid, session, quote))
                elif auto and status in ("accepted", "duplicate"):
                    stored = db.execute("SELECT body FROM decisions WHERE id=?", (mid,)).fetchone()
                    known = json.loads(stored[0]) if stored else {}
                    if status == "accepted":
                        known = {"kind": "active", "target": "mem-" + mid[:32], "old": text}
                else:
                    return status
            if status in ("accepted", "duplicate"):
                # The INSERT OR IGNORE above starts a writer even for a duplicate.
                # Close it before preflight, ledger fsync and snapshot publication.
                added = automation.reinforce(self, known, scope, session, quote, provenance or {})
                with self.db() as db:
                    if added:
                        automation.wake(db, scope, known["target"], fields, related)
                    automation.log(db, mid, scope, "duplicate",
                                   "新增独立会话证据" if added else "已有相同记忆，未重复计入证据")
                return status
            if manual:
                return self.review(mid, "accept")
            if auto:
                return automation.resolve(self, mid, decision, fields, related=related)
            return status

    def revise(self, mid, text):
        """A human revision needs its own identity and explicit review."""
        text = text.strip()
        if not text or sensitive(text):
            raise ValueError("内容为空或包含敏感信息")
        with self.lock, self.db() as db:
            row = db.execute(
                "SELECT * FROM inbox WHERE id=? AND state='pending'", (mid,)
            ).fetchone()
            if not row:
                raise ValueError("候选已处理，请刷新")
            new_id = digest(row["scope"], " ".join(text.split()).casefold())
            if new_id == mid:
                raise ValueError("内容没有实质变化")
            if db.execute("SELECT 1 FROM inbox WHERE id=?", (new_id,)).fetchone():
                raise ValueError("修改后的内容已存在，请检查现有记录")
            db.execute(
                "INSERT INTO inbox VALUES(?,?,?,?,?,?,?)",
                (new_id, row["scope"], text, text, "pending", int(time.time()), "manual"),
            )
            db.execute("UPDATE inbox SET state='rejected' WHERE id=?", (mid,))
        return new_id

    def review(self, mid, action, *, automatic=False, link=None):
        with self.lock:
            with self.db() as db:
                row = db.execute("SELECT * FROM inbox WHERE id=?", (mid,)).fetchone()
                permitted = ("pending", "assessing", "observing") if automatic else ("pending", "rejected")
                if not row or row["state"] not in permitted or (automatic and row["origin"] != "gateway"):
                    raise ValueError("候选已处理或不存在")
                record = db.execute("SELECT body FROM attributes WHERE id=?", (mid,)).fetchone()
                fields = json.loads(record[0]) if record else {}
                previous = db.execute("SELECT body FROM decisions WHERE id=?", (mid,)).fetchone()
                if action not in ("accept", "replace", "auto"):
                    status = "rejected" if action == "reject" else "pending"
                    db.execute("UPDATE inbox SET state=? WHERE id=?", (status, mid))
                    return status
            if not automatic and row["state"] != "pending":
                raise ValueError("请先恢复已拒绝的候选")
            replace = None
            now = normalize_ts(datetime.now(UTC).isoformat())
            if fields.get("valid_until") and fields["valid_until"] < now:
                if action == "auto":
                    return "pending"
                raise ValueError("候选已过有效期，请拒绝或重新编辑")
            if action in ("replace", "auto"):
                if fields.get("valid_from") and fields["valid_from"] > now:
                    if action == "auto":
                        return "pending"
                    raise ValueError("新记忆尚未生效，不能提前替代旧记忆")
                if not previous:
                    raise ValueError("缺少冲突依据")
                replace = json.loads(previous[0])
                if replace.get("kind") != "active":
                    raise ValueError("请先处理关联的待确认记忆")
                with self.state.snapshots.lease() as snap:
                    old = snap.conn.execute(
                        "SELECT source,level,type FROM memory_nodes WHERE memory_id=? AND status='active' AND scope=? AND text=?",
                        (replace["target"], row["scope"], replace["old"]),
                    ).fetchone()
                if (
                    not old
                    or old[1] != "normal"
                    or old[0] != "ai_judgment"
                    or (action == "auto" and old[2] != fields.get("type", "fact"))
                ):
                    if action == "auto":
                        return "pending"
                    raise ValueError("原记忆已变动或受保护，只可替代普通 AI 记忆")
            # Pass attribution through the existing writer/outbox contract. A review
            # can happen after a restart and under an entirely different model.
            provenance = {}
            if row["origin"] == "gateway":
                with self.db() as db:
                    meta = db.execute(
                        "SELECT session,body FROM gateway_meta WHERE stage='candidate' "
                        "AND id=? ORDER BY rowid LIMIT 2",
                        (mid,),
                    ).fetchall()
                if meta:
                    provenance = {k: v for k, v in json.loads(meta[0]["body"]).items() if not k.startswith("_")}
                    if len(meta) > 1:
                        provenance["gateway_sources"] = [
                            {"session_digest": item["session"], **automation.source(json.loads(item["body"]))}
                            for item in meta
                        ]
            token = writer_context.set(provenance or None)
            try:
                status = self.commit(row, replace, fields, link=link)
            finally:
                writer_context.reset(token)
            with self.db() as db:
                db.execute("UPDATE inbox SET state=? WHERE id=?", (status, mid))
                if status in ("accepted", "duplicate"):
                    db.execute("UPDATE inbox SET text='',quote='' WHERE id=?", (mid,))
                    db.execute("DELETE FROM sources WHERE id=?", (mid,))
            return status

    def commit(self, row, replace=None, fields=None, *, link=None):
        fields = fields or {}
        key = row["id"][:32]
        eid = "ev-" + key
        with self.state.snapshots.lease() as snap:
            # Reclassification deliberately preserves the original memory ID.
            # A restored ledger may have no inbox receipts. Re-observing the
            # original text must not move a scoped memory back to global.
            if snap.conn.execute(
                "SELECT 1 FROM memory_nodes WHERE memory_id=? AND scope<>?",
                ("mem-" + key, row["scope"]),
            ).fetchone():
                return "duplicate"
            old = snap.conn.execute(
                "SELECT status FROM memory_nodes WHERE scope=? AND text=? "
                "AND valid_from IS ? AND valid_until IS ?",
                (row["scope"], row["text"], fields.get("valid_from"), fields.get("valid_until")),
            ).fetchall()
            if old:
                return "duplicate" if any(r[0] == "active" for r in old) else "rejected"
            owner = observations.holder(snap.conn, row["scope"], fields)
            if (owner and link and link.get("relation") == "complementary"
                    and link.get("target") == owner[0] and owner[1] == link.get("old")
                    and owner[5] == "active"):
                # A second detail on the same topic may coexist. Preserve the
                # original key and make the linked detail independently addressable.
                fields = {**fields, "semantic_key": fields["semantic_key"] + ".detail." + key[:12]}
                owner = observations.holder(snap.conn, row["scope"], fields)
            if owner and (not replace or owner[0] != replace["target"]):
                # A different pending observation might have won the key since extraction.
                with self.db() as db:
                    db.execute(
                        "INSERT OR REPLACE INTO decisions VALUES(?,?)",
                        (
                            row["id"],
                            json.dumps(observations.collision(owner)),
                        ),
                    )
                return "pending"
        manual = row["origin"] == "manual"
        with self.db() as db:
            sources = db.execute(
                "SELECT session,quote FROM sources WHERE id=? ORDER BY rowid LIMIT 2",
                (row["id"],),
            ).fetchall()
            metadata = {s: json.loads(m) for s, m in db.execute(
                "SELECT session,body FROM gateway_meta WHERE stage='candidate' "
                "AND id=? ORDER BY rowid LIMIT 2", (row["id"],))}
        references = {s: m["_source_event_id"] for s, m in metadata.items() if m.get("_source_event_id")}
        # A tool result and a user statement can corroborate the same memory
        # in different sessions. Preserve their individual kinds and locators.
        evidence = []
        for i, src in enumerate(sources):
            sid = src["session"]
            if metadata.get(sid, {}).get("evidence_kind") == "tool_event":
                continue
            evidence.append({
                "evidence_id": eid + "-" + str(i), "kind": "user_statement",
                "locator": sid if sid.startswith("history:") else "gateway:" + sid,
                "note": src["quote"], **({"source_event_id": references[sid]} if sid in references else {}),
            })
        if not sources and (writer_context.get() or {}).get("evidence_kind") != "tool_event":
            evidence.append({
                "evidence_id": eid, "kind": "note" if row["origin"] == "mcp" else "user_statement",
                "locator": row["origin"] + ":" + key, "note": row["quote"],
                **({"source_event_id": references[""]} if "" in references else {}),
            })
        for index, (sid, meta) in enumerate(metadata.items()):
            for n, item in enumerate(meta.get("_evidence", [])[:24]):
                if not isinstance(item, dict) or not item.get("note"):
                    continue
                suffix = str(n) if not index else f"{index}-{n}"
                evidence.append({
                    "evidence_id": f"{eid}-context-{suffix}",
                    "kind": str(item.get("kind") or "tool_event"),
                    "locator": str(item.get("locator") or ("gateway:" + key)),
                    "note": str(item["note"])[:400],
                    **({"source_event_id": references[sid]} if sid in references else {}),
                })
        if not evidence:
            raise ValueError("缺少可核对的证据")
        fact = {
            "memory_id": "mem-" + key,
            "type": "fact",
            **fields,
            "status": "active",
            "text": row["text"],
            "scope": row["scope"],
            "source": "user_explicit" if manual else "ai_judgment",
            "evidence_ids": [e["evidence_id"] for e in evidence],
            "recorded_at": datetime.fromtimestamp(row["created"], UTC).strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            ),
        }
        fact["capture_origin"] = row["origin"]
        if references:
            fact["source_event_ids"] = list(dict.fromkeys(references.values()))
        context = automation.source(writer_context.get() or {})
        if context:
            fact["gateway_context"] = context
        if fields:
            fact["lifecycle"] = "engram-center"
        retire = []
        links = []
        if replace:
            fact["supersedes"] = [replace["target"]]
            retire = [
                {
                    "kind": "supersede",
                    "payload": {
                        "target": replace["target"],
                        "reason": "Evidence-backed correction",
                        "evidence_ids": fact["evidence_ids"],
                    },
                },
            ]
            links = [
                {
                    "kind": "edge_upsert",
                    "payload": {
                        "src": fact["memory_id"],
                        "dst": replace["target"],
                        "relation": "supersedes",
                    },
                },
            ]
        if link:
            links = [{"kind": "edge_upsert", "payload": {
                "src": fact["memory_id"], "dst": link["target"], "relation": "related_to",
            }}]
        result = submit(
            self.state.ledger_dir,
            [
                *[{"kind": "evidence_upsert", "payload": e} for e in evidence],
                *retire,  # Release any superseded key first.
                {"kind": "memory_upsert", "payload": fact},
                *links,
            ],
            actor="engram-center",
            derived_root=self.state.derived_root,
        )
        if result["pending"]:
            return "queued"
        if len(result["committed"]) + len(result["duplicate"]) != len(evidence) + 1 + len(retire) + len(links):
            raise ValueError("写入未确认")
        self.state.snapshots.refresh()
        return "accepted"

    def enqueue(self, scope, prompt, session, *, history=False, provenance=None, evidence=None, interaction=None):
        from .gateway_evidence import clean

        if len(prompt) > 4000 or not clean(prompt, 4000):
            return "skipped"
        # Network retries are idempotent. Reusing a session ID on another
        # device, or obtaining new tool evidence for the same question, is
        # not a retry of the original observation.
        source = provenance or {}
        caller = [source.get(k) for k in ("gateway_key_id", "device", "workspace", "agent", "model")]
        tool_notes = [item["note"] for item in evidence or [] if item["kind"] == "tool_event"]
        turn_scope = source.get("_turn_scope", scope)
        key = digest(turn_scope, prompt, session)
        if not history and (any(caller) or tool_notes):
            key = digest(key, caller, tool_notes)
        if interaction and not history:
            key = digest(key, interaction)
        with self.lock:
            opt = self.options()
            if not opt.learn and (history or not opt.buffer):
                return "disabled"
            with self.db() as db:
                db.execute("DELETE FROM seen WHERE ts<?", (time.time() - 86400,))
                if db.execute("SELECT 1 FROM jobs WHERE id=?", (key,)).fetchone():
                    return "duplicate"
                if history and db.execute("SELECT 1 FROM imports WHERE id=?", (key,)).fetchone():
                    return "duplicate"
                if db.execute("SELECT 1 FROM seen WHERE id=?", (key,)).fetchone():
                    return "duplicate"
                if db.execute("SELECT count(*) FROM jobs").fetchone()[0] >= 500:
                    return "full"
                if history:
                    db.execute("INSERT OR IGNORE INTO imports VALUES(?)", (key,))
                inserted = db.execute(
                    "INSERT OR IGNORE INTO jobs(id,session,scope,prompt,due) VALUES(?,?,?,?,?)",
                    (key, session, scope, prompt, int(time.time())),
                )
                if inserted.rowcount:
                    journal.register(db, key)
                if inserted.rowcount and provenance and not history:
                    meta = dict(provenance)
                    meta.pop("_trace", None)
                    if interaction and opt.learn and opt.capture_context and opt.archive_context:
                        meta["_interaction"] = interaction
                    elif evidence and opt.learn and opt.capture_context:
                        meta["_evidence"] = evidence[:24]
                    db.execute(
                        "INSERT INTO gateway_meta VALUES('job',?,?,?)",
                        (key, session, json.dumps(meta, ensure_ascii=False)),
                    )
                    if opt.learn and opt.confirm and session:
                        topics.stage(db, key, opt)
        return "queued"

    def extraction_config(self, opt):
        config = (
            magpie.connection(opt.magpie_model)
            if opt.magpie_model
            else ai_client.configured(self.config())
        )
        if opt.model:
            config["model"] = opt.model
        config.setdefault("timeout", 20)
        return config

    def extract(self, job, opt, *, epoch=None, review=None):
        from .gateway_evidence import reusable, support

        # Live jobs are sqlite3.Row (membership tests values, not column names).
        replay = job.get("replay", "") if isinstance(job, dict) else ""

        def active():
            if epoch is not None and epoch != self._learning_epoch:
                return False
            if not opt.learn or self.options() != opt:
                return False
            return reanalysis.active(self, replay) if replay else self.exists(job["id"])

        if replay:
            source_event, meta = job["location"], None
        else:
            with self.db() as db:
                source_event = db.execute("SELECT * FROM job_events WHERE id=?", (job["id"],)).fetchone()
                meta = db.execute(
                    "SELECT body FROM gateway_meta WHERE stage='job' AND id=?", (job["id"],)
                ).fetchone()
                if not source_event:
                    return
                if not source_event["stored"]:
                    try:
                        turn = journal.pending(db, job["id"], opt)
                    except (ValueError, TypeError):
                        automation.log(db, job["id"], job["scope"], "skip", "已跳过不符合采集规则的旧消息")
                        return "filtered"
                    if not turn:
                        return
        legacy = bool(source_event["stored"])
        if legacy:
            turn = journal.read_turn(self, job["id"], source_event)
        if not reusable(turn["message"], 4000):
            # Older captures may predate the current privacy and background filters.
            with self.db() as db:
                automation.log(db, job["id"], turn["scope"], "skip", "已跳过不符合当前采集规则的旧消息")
            return "filtered"
        imported = turn["origin"] == "history"
        staged = json.loads(meta[0]) if meta else {}
        job_meta = dict(turn["context"])
        if legacy:
            job_meta["_source_event_id"] = source_event["event_id"]
        session = job_meta.get("session_digest", "")
        if "turn_scope" in turn:
            job_meta["_turn_scope"] = turn["turn_scope"]
        job_evidence = [item for item in staged.get("_evidence", [])
                        if isinstance(item, dict) and reusable(item.get("note"), interactions.MAX_REPLY)]
        interaction = turn.get("interaction") if turn["schema_version"] == journal.INTERACTION else None
        if interaction:
            job_evidence = interactions.evidence(interaction, session or source_event["event_id"])
            if interaction["completion"] != "success":
                # Never infer completed work from a failed call.
                with self.db() as db:
                    automation.log(db, job["id"], turn["scope"], "skip", "回答未完整收到，跳过提炼")
                return "incomplete"
        if imported or not opt.capture_context:
            job_evidence = []
        message = turn["message"]
        scope = turn["scope"]
        if observations.routine(message) and not any(e["kind"] == "tool_event" for e in job_evidence):
            with self.db() as db:
                automation.log(db, job["id"], scope, "skip", "简短操作或应答，未写入记忆")
            return "filtered"
        config = self.extraction_config(opt)
        if not legacy and job_evidence:
            turn["_support"] = topics.supporting_text(job_evidence)
        plan = None
        if not imported and job_meta.get("gateway_key_id"):
            try:
                scope = routing.queued_scope(self, opt, scope, job_meta)
            except ValueError:
                with self.db() as db:
                    automation.log(db, job["id"], scope, "skip", "项目授权或手动规则已变化，未提交提取")
                return "unauthorized"
            job_meta.pop("project", None)
            if scope.startswith(routing.PROJECT):
                job_meta["project"] = scope.removeprefix(routing.PROJECT)
            plan = routing.prepare(self, opt, scope, job_meta, message, job_evidence)
        hint = adjudication.context(job_meta)
        window = topics.recent(self, turn, source_event["event_id"], opt, scope) if not legacy else []
        prior = [p["message"][:600] for _, p in reversed(window[:2])]
        prepared = topics.prepare(self, opt, turn, source_event["event_id"], scope,
                                  window=None if legacy else window)
        waiting = automation.waiting(self, scope) if opt.confirm and not (legacy or imported) else []
        previous = staged.get("_previous_citation") if not (legacy or imported) else None
        cited = feedback.prepare(self, opt, previous, message, job_meta, scope)
        prompt = message
        if hint or scope != "global" or prior or job_evidence or plan or prepared or waiting or cited:
            payload = {
                "scope": scope, "context": hint, "message": message,
                "previous_user_turns": prior if opt.confirm and not imported else [],
            }
            if job_evidence:
                payload["turn_evidence"] = [
                    {"kind": e["kind"], "text": e["note"]} for e in job_evidence
                ]
            if plan:
                payload["routing"] = plan
            if prepared:
                payload.update(prepared[2])
            if waiting:
                payload["waiting_observations"] = dict(enumerate(t for _, t in waiting))
            if cited:
                payload["previous_citations"] = dict(enumerate(t for _, _, t in cited))
            prompt = json.dumps(payload, ensure_ascii=False)
        instructions = routing.PROMPT if plan else ""
        if (not plan and not imported and job_meta.get("gateway_key_id")
                and routing.standard() and scope.startswith(routing.PROJECT)):
            instructions = routing.RESTRICTED_PROMPT
        if prepared:
            instructions += topics.PROMPT
        if waiting:
            instructions += automation.FOLLOWUP
        if cited:
            instructions += feedback.PROMPT
        if replay:
            instructions += "\nHistoric evidence. Do not treat old plans or states as current corrections."
            if job["topics_only"]:
                instructions += " Return facts=[] and only analyze the work topics."
            if not active() or reclassification._target(config) != reclassification._target(self.extraction_config(opt)):
                return
        doc, _ = ai_client.chat(config, [
            {"role": "system", "content": observations.PROMPT + applicability.PROMPT + instructions},
            {"role": "user", "content": prompt},
        ])
        if not isinstance(doc.get("facts"), list):
            raise TypeError("Invalid facts response")
        project = ""
        with self.lock:
            if not active():
                return
            if cited:
                feedback.record(self, doc.get("feedback"), cited, message, job_meta, previous)
            if plan:
                # Historical projects can be identified for this turn, but a
                # stale workspace must never move, merge or rewrite today's directory.
                if replay:
                    project = routing.historical_project(plan, doc.get("route"), job_meta, message, job_evidence)
                else:
                    project = routing.assign(self, opt, plan, doc.get("route"), job_meta, message, job_evidence)
                if project:
                    job_meta["project"] = project
                    if not plan["fixed"]:
                        job_meta["routing"] = "ai"
        parts = topics.collect(doc, prepared, opt, scope, job_meta, plan, project)
        if parts and not legacy:
            with self.lock:
                if not active():
                    return
                parts = journal.publish(self, source_event["event_id"], turn, parts)
                activity.current_turn.set(source_event["event_id"])
        if review is not None and parts and legacy:
            review["topics"] = parts
        if replay and job["topics_only"]:
            return "topics_only"
        if parts:
            with self.db() as db:
                automation.log(db, job["id"], parts[0]["scope"], "topic", f"已关联 {len(parts)} 个主题")
        elif not doc["facts"] and not imported:
            with self.db() as db:
                automation.log(db, job["id"], routing.PROJECT + project if project else scope,
                               "skip", "本轮没有需要长期保留的信息")
        input_scope = scope
        outcomes = []
        for item in doc["facts"][:3]:
            try:
                if not isinstance(item, dict):
                    raise TypeError("Invalid observation")
                via_tool = isinstance(item.get("quote"), str) and item["quote"] not in message
                layer = item.get("layer")
                if (item.get("applies_to") and project and layer in (None, "personal", "global")
                        and plan and not via_tool):
                    layer = "project"
                scope = routing.destination(opt, input_scope, job_meta, plan, project, layer, tool=via_tool)
                if not scope:
                    with self.db() as db:
                        automation.log(db, job["id"], turn["scope"], "skip", "缺少可信设备或项目来源")
                    continue
                text, quote, fields = observations.parse(
                    item, scope, message, evidence=job_evidence
                )
                if quote in message and (observations.routine(quote) or observations.lookup(message)):
                    raise ValueError("Routine instruction")
                if via_tool and any(applicability.authority(x) for x in (text, quote, fields.get("abstract"))):
                    raise ValueError("A tool result cannot grant permission")
                citations = support(item, quote, message, job_evidence, fields)
                text, context_quote = applicability.bounded(
                    item, quote, fields, text, prior if opt.confirm and not (imported or via_tool) else [])
                if context_quote:
                    citations.append({"kind": "user_statement", "note": context_quote,
                                      "locator": "gateway:" + session})
            except (ValueError, OverflowError, TypeError):
                if not imported:
                    with self.db() as db:
                        automation.log(db, job["id"], turn["scope"], "skip", "提取结果格式或原文引证无效")
                continue
            if not active():
                return
            decision = None
            fact_meta = dict(job_meta)
            if quote not in message:
                fact_meta["evidence_kind"] = "tool_event"
            if topics.supports_fact(parts, scope, source_event["event_id"], quote, via_tool):
                fact_meta["_source_event_id"] = source_event["event_id"]
            if opt.confirm and not imported:
                if item.get("decision") in ("defer", "skip"):
                    decision = {"relation": item["decision"], "auto": False}
                else:
                    decision = adjudication.classify(
                        self, config, opt, scope, text, quote, fields, provenance=job_meta
                    )
                    if decision and decision.get("auto") and (quote not in message or replay):
                        decision["auto"] = False
                    if replay and decision and decision.get("relation") in ("correction", "conflict", "defer"):
                        continue
            with self.lock:
                if not active():
                    return
                state = self.propose(
                    scope,
                    text,
                    quote,
                    ("history:" + session) if imported and session else session,
                    origin="history" if imported else "gateway",
                    decision=decision,
                    fields=fields,
                    provenance=fact_meta or None,
                    evidence=citations if not imported else None,
                    related=automation.related(item, waiting),
                )
                outcomes.append(state)
                if state == "pending" and not opt.confirm and not imported:
                    with self.db() as db:
                        automation.log(db, job["id"], scope, "pending", "已提取，等待手动审核")
        return outcomes or ("no_facts" if not doc["facts"] else "filtered")

    def ledger_imported(self):
        """Invalidate routing hints and model replies prepared against a different ledger view."""
        self.state.snapshots.refresh()
        with self.lock:
            self._routes_loaded = False
            self._learning_epoch += 1
            with self.topic_lock:
                self.topics.clear()

    def sync_now(self, *, automatic=False):
        if not self.sync_lock.acquire(blocking=False):
            raise ValueError("同步正在运行")
        try:
            opt = self.options()
            self.next_sync = time.monotonic() + opt.sync_minutes * 60
            if not opt.sync_repo:
                raise ValueError("同步未开启")
            approval = sync_policy.resolve(self, opt)
            if not self.fixed_repo() and approval.problem:
                raise ledger_sync.SyncError(approval.problem)
            if not self.fixed_repo() and approval.repo == opt.sync_repo:
                from . import cloud

                with (
                    cloud.for_space(self.state),
                    approval.credentials(self) as cfg,
                ):
                    if cfg:
                        self.next_sync = time.monotonic() + (
                            cfg.minutes * 60 if cfg.minutes > 0 else 60
                        )
                        if automatic and cfg.minutes < 0:
                            return
                    result = cloud.exchange(self.state.ledger_dir, opt.sync_repo)
            elif getattr(self.state, "space_id", ""):
                raise ledger_sync.SyncError("当前用户尚未授权此仓库，请在「存储与同步」确认私库")
            else:
                result = ledger_sync.sync(self.state.ledger_dir, opt.sync_repo)
            if result["pulled"]:
                self.ledger_imported()
            self.put("sync_status", f"拉取 {result['pulled']}，推送 {result['pushed']} 条事件")
            self.put("sync_time", str(int(time.time())))
            with self.db() as db:
                activity.synced(db, result, digest(opt.sync_repo))
            return result
        except Exception as exc:
            if type(exc) is ledger_sync.SyncError:
                reason = str(exc)
            elif isinstance(exc, PermissionError):
                reason = "无法读写账本或同步配置，请检查本机文件权限"
            elif isinstance(exc, TimeoutError):
                reason = "同步等待超时，请稍后重试"
            elif self.busy(exc):
                reason = "本机队列暂时繁忙，请稍后重试同步"
            elif isinstance(exc, sqlite3.Error):
                reason = "本机索引读写失败，请检查磁盘可用空间和权限"
            else:
                reason = "同步失败，请检查权限、网络和账本完整性"
            if not self.busy(exc):
                self.put("sync_status", reason)
                with self.db() as db:
                    activity.record(db, "sync", "failed", reason)
            elif automatic:
                self.next_sync = time.monotonic() + 15
            raise ValueError(reason) from exc
        finally:
            self.sync_lock.release()

    def sync_loop(self):
        while not self.halt.wait(8):
            try:
                if time.monotonic() >= self.next_sync and self.options().sync_repo:
                    self.sync_now(automatic=True)
            except (ValueError, OSError, sqlite3.Error):
                continue

    def exists(self, key):
        with self.db() as db:
            return db.execute("SELECT 1 FROM jobs WHERE id=?", (key,)).fetchone()

    def expire_due(self, now):
        """Record retirement without deleting evidence. Retrieval also checks exact validity."""
        stamp = normalize_ts(now.isoformat())
        with self.lock:
            with self.state.snapshots.lease() as snap:
                rows = snap.conn.execute(
                    """SELECT memory_id, payload_json FROM memory_nodes
                       WHERE status='active' AND source='ai_judgment' AND level!='locked'
                       AND valid_until IS NOT NULL AND valid_until < ?
                       AND json_extract(payload_json,'$.lifecycle')='engram-center'
                       ORDER BY valid_until,memory_id LIMIT 20""",
                    (stamp,),
                ).fetchall()
            if not rows:
                return
            events = [
                {
                    "kind": "status_change",
                    "payload": {
                        "memory_id": mid,
                        "from": "active",
                        "to": "expired",
                        "reason": "valid_until elapsed",
                        "evidence_ids": json.loads(body)["evidence_ids"],
                    },
                }
                for mid, body in rows
            ]
            result = submit(
                self.state.ledger_dir,
                events,
                actor="engram-expiry",
                derived_root=self.state.derived_root,
            )
            if result["committed"] or result["duplicate"]:
                self.state.snapshots.refresh()

    def tick(self):
        with self.lock:
            opt = self.options()
            epoch = self._learning_epoch
        journal.flush(self)
        automation.tick(self, opt, epoch)
        if self.options() != opt or self._learning_epoch != epoch:
            return
        now = datetime.now(UTC).astimezone()
        if time.monotonic() >= self.next_expiry:
            self.next_expiry = time.monotonic() + 60
            self.expire_due(now)
        with self.db() as db:
            pending = db.execute("SELECT id,scope FROM inbox WHERE state='queued'").fetchall()
            if pending:
                with self.state.snapshots.lease() as snap:
                    for row in pending:
                        if snap.conn.execute(
                            "SELECT 1 FROM memory_nodes WHERE memory_id=?", ("mem-" + row[0][:32],)
                        ).fetchone():
                            attrs = db.execute("SELECT body FROM attributes WHERE id=?", (row[0],)).fetchone()
                            if attrs:
                                automation.wake(db, row["scope"], "mem-" + row[0][:32], json.loads(attrs[0]))
                            db.execute(
                                "UPDATE inbox SET state='accepted',text='',quote='' WHERE id=?",
                                (row[0],),
                            )
                            db.execute("DELETE FROM sources WHERE id=?", (row[0],))
                            activity.record(db, "ai", "accepted", "排队中的记忆已写入", row["scope"])
        # Keep old calendar schedules until a frequency is explicitly selected.
        audit_hour = opt.hour if opt.audit_hour is None else opt.audit_hour
        for name, enabled, hours, calendar_due in (
            (
                "audit",
                opt.audit,
                opt.audit_hours,
                now.weekday() == opt.audit_weekday and now.hour == audit_hour,
            ),
            ("dream", opt.dream, opt.dream_hours, now.hour == opt.hour),
        ):
            if not enabled:
                continue
            with self.lock:
                if opt != self.options():
                    break
                if hours:
                    since = self.get(name + "_since")
                    if not since:
                        self.put(name + "_since", str(time.time()))
                        continue
                    if time.time() - float(since) < hours * 3600:
                        continue
                elif not calendar_due or self.get(name) == str(now.date()):
                    continue
                if any(
                    j.get()["status"] in j.busy_states
                    for j in (self.state.dream_job, self.state.deepdream_job)
                ):
                    break
                job = self.state.deepdream_job if name == "audit" else self.state.dream_job
                job.start(backend=self.config().get("embed_backend"))
                with self.db() as db:
                    activity.record(db, "task", "start", "定时启动 " + ("DeepDream" if name == "audit" else "Dream"))
                if hours:
                    self.put(name + "_since", str(time.time()))
                self.put(name, now.strftime("%Y-%m-%d %H:%M") if hours else str(now.date()))
                break
        # Prefer live turns on a small gateway. Under sustained load give
        # history one bounded batch every 30s so neither queue starves.
        with self.db() as db:
            live = opt.learn and db.execute(
                "SELECT 1 FROM jobs WHERE attempt<3 AND due<=? LIMIT 1", (time.time(),)
            ).fetchone()
        if not live or time.monotonic() >= self._next_classify:
            reclassification.tick(self, opt, epoch)
            reanalysis.tick(self, opt, epoch)
            self._next_classify = time.monotonic() + 30
        if not (opt.learn or opt.buffer):
            return
        with self.db() as db:
            expired = time.time() - 86400
            db.execute(
                "DELETE FROM imports WHERE id IN (SELECT id FROM jobs WHERE due<?)", (expired,)
            )
            for key, in db.execute("SELECT id FROM jobs WHERE due<?", (expired,)).fetchall():
                journal.finish(db, key, "expired")
            db.execute("DELETE FROM jobs WHERE due<?", (expired,))
            if not opt.learn:
                return
            job = db.execute(
                """SELECT j.*,e.event_id AS turn_id,e.stored FROM jobs j JOIN job_events e ON e.id=j.id
                   WHERE attempt<3 AND due<=? ORDER BY due,j.rowid LIMIT 1""", (time.time(),)
            ).fetchone()
        if job:
            with self.lock:
                if epoch != self._learning_epoch or opt != self.options() or not self.exists(job["id"]):
                    return
            try:
                review = {}
                with activity.turn(job["turn_id"] if job["stored"] else ""):
                    result = self.extract(job, opt, epoch=epoch, review=review)
            except Exception as exc:
                if self.busy(exc):
                    raise  # Storage contention is not a failed extraction attempt.
                with self.lock, self.db() as db:
                    if epoch != self._learning_epoch:
                        return
                    db.execute(
                        "UPDATE jobs SET attempt=attempt+1,due=? WHERE id=?",
                        (int(time.time()) + 30 * (job["attempt"] + 1), job["id"]),
                    )
                    exhausted = job["attempt"] >= 2
                    activity.record(db, "ai", "failed" if exhausted else "retry",
                                   "提取失败，已重试两次" if exhausted else "提取失败，稍后自动重试", job["scope"],
                                   turns=[job["turn_id"]] if job["stored"] else [])
                raise
            # Never acknowledge a response after the user paused learning,
            # even when they already resumed it before the model returned.
            with self.lock, self.db() as db:
                if result is None or epoch != self._learning_epoch or self.options() != opt:
                    return
                journal.finish(db, job["id"], result, review=review)
                db.execute("INSERT OR REPLACE INTO seen VALUES(?,?)", (job["id"], int(time.time())))
                db.execute("DELETE FROM jobs WHERE id=?", (job["id"],))
            journal.flush(self)
            if review.get("topics"):
                self.state.snapshots.refresh()
            self.error = ""

    @staticmethod
    def busy(exc):
        if not isinstance(exc, sqlite3.OperationalError):
            return False
        code = getattr(exc, "sqlite_errorcode", 0) & 255
        return code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED) or (
            not code and str(exc).lower() in ("database is locked", "database table is locked")
        )

    def worker_step(self):
        """Retry on the next worker cycle, never replay a whole tick inside a transaction."""
        try:
            self.tick()
        except Exception as exc:  # noqa: BLE001 - isolate scheduled work
            if self.busy(exc):
                self._busy_ticks += 1
                self.error = (f"本机队列暂时繁忙，正在自动重试（{self._busy_ticks} 次）。"
                              "若持续出现，请检查是否有多个服务同时使用此账本。")
                return
            self._busy_ticks = 0
            detail = " ".join(str(exc).split())[:240]
            self.error = type(exc).__name__ + (": " + detail if detail and not sensitive(detail) else "")
        else:
            # A successful idle cycle is sufficient to clear a transient lock.
            # Other failures keep their own error state and retry counters.
            if self._busy_ticks:
                self._busy_ticks = 0
                self.error = ""

    def loop(self):
        while not self.halt.wait(4):
            if self.path.exists():
                self.worker_step()

    def provider(self):
        from engram.embed.backends import ApiBackend, Qwen3Backend

        config = self.config()
        backend = config.get("embed_backend")
        if backend in ("api", "magpie"):
            if backend == "magpie" and config.get("embedding_connection") != "magpie":
                raise ValueError("请选择 Magpie 向量模型")
            return ApiBackend(config)
        if backend == "qwen3-gguf":
            if self._local_provider is None:
                self._local_provider = Qwen3Backend()
            return self._local_provider
        raise ValueError("请在设置中选择 Magpie、API 或本地 Qwen3 向量模型")

    def vectors(self, snap, query, limit, allowed, *, cards=None, scores=None, diagnostics=None):
        return self.index.lookup(snap, query, limit, allowed, cards or {}, scores, diagnostics)

    def search(self, query, scope=None, *, gateway=False, scopes=None, plan=None,
               prefixes=(), diagnostics=None):
        opt = self.options()
        if sensitive(query) or not query.strip():
            return {"items": [], "context": ""}
        with self.state.snapshots.lease() as snap:
            service = RetrievalService(
                snap.conn, config=RetrievalConfig(strategy="trigram-or", validity_mode="at")
            )
            selected = scopes or ([scope] if scope else None)
            filters = {"statuses": ("active",), "scopes": selected,
                       "scope_prefixes": plan.prefixes if plan else prefixes}
            cards = topics.eligible(self, snap, selected, plan, prefixes)
            excluded = {mid for mid, bounds in snap.limits.items()
                        if not applicability.matches(bounds, query, plan.topic if plan else "")}
            scores = {}
            hook = None
            if opt.semantic:

                def hook(q, k, allowed):
                    return self.vectors(snap, q, k, allowed - excluded, cards=cards, scores=scores,
                                        diagnostics=diagnostics)

            subject = recall.address_subject(query) if plan else ""
            query = recall.search_query(query, plan)
            trace = service.retrieve(query, limit=12, vector_hook=hook, exclude_ids=excluded, **filters)
            allowed = service.allowed_ids(**filters) - excluded
            items = feedback.rerank([r for r in trace["fused"] if r["memory_id"] in allowed], snap.feedback)
            items = recall.focus(items, plan, snap, allowed, subject)
            ranked_ids = {r["memory_id"] for r in items}
            if gateway and opt.digest and selected:
                focused = bool(subject or (plan and plan.topic and (plan.intro or plan.via != "workspace")))
                items = recall.with_digest(items, snap, allowed, query, focused=focused)
            rows = {
                r["memory_id"]
                for r in items
                if r["memory_id"] in allowed and not sensitive(r.get("text", ""))
            }
            preamble = summary = ""
            subject_text, topic_refs = topics.rank(cards, query, scores, plan, opt.budget)
            if plan and plan.intro and plan.topic and plan.prefixes and rows:
                from .project_overview import current

                summary = current(snap.conn, plan.topic, plan.prefixes, allowed)
                if summary:
                    preamble = f"项目概述（AI 根据账本提炼） · {plan.topic}\n{summary}"
                else:
                    # Identify a known project without claiming anything about
                    # its business purpose or generating a new AI summary.
                    preamble = f"当前用户账本中的项目 · {plan.topic}"
            packager = ContextPackager(snap.conn, as_of=service.as_of)
            def pack(header):
                return packager.package(items, query=query, budget_tokens=opt.budget,
                                        detail="compact", max_results=5, allowed_ids=rows,
                                        preamble=header)
            def framed(header):
                return pack("\n".join(filter(None, (header, subject_text))))
            packed = framed(preamble)
            if preamble and not any(r.get("text") and plan.belongs(r.get("scope") or "") for r in packed["items"]):
                preamble = ""
                packed = framed("")
            if subject_text and (subject_text not in packed["markdown"] or packed.get("budget_overflow")):
                topic_refs = []
                packed = pack(preamble)
            ids = [r["memory_id"] for r in packed["items"] if r["memory_id"] in rows]
            rendered = [r["memory_id"] for r in packed["items"] if r.get("text") and r["memory_id"] in rows]
            relevant = [i for i in rendered if i in ranked_ids]
            if diagnostics is not None:
                refs = {mid: [mid, digest(sc, text)] for mid, sc, text in snap.conn.execute(
                    "SELECT memory_id,scope,text FROM memory_nodes WHERE memory_id IN (SELECT value FROM json_each(?))",
                    (json.dumps(ids),)
                )}
                diagnostics.update(candidates=len(ranked_ids), results=[refs[i] for i in relevant],
                                   appended=[refs[i] for i in rendered if i not in ranked_ids],
                                   references=len(ids) - len(rendered),
                                   overview=bool(summary and preamble))
                if topic_refs:
                    diagnostics["topic_refs"] = topic_refs
            matched = []
            if scopes and relevant:
                marks = ",".join("?" for _ in relevant)
                matched = [r[0] for r in snap.conn.execute(
                    f"SELECT DISTINCT scope FROM memory_nodes WHERE memory_id IN ({marks}) ORDER BY scope", relevant
                )]
            matched = list(dict.fromkeys([*matched, *(cards[k]["scope"] for k, _ in topic_refs)]))
        with self.db() as db:
            db.execute("INSERT INTO activity VALUES(?,?)", (int(time.time()), int(bool(relevant or topic_refs))))
            db.execute("DELETE FROM activity WHERE ts<?", (time.time() - 90 * 86400,))
        result = {"items": ids, "context": packed["markdown"] if ids or topic_refs else ""}
        if topic_refs:
            result["topics"] = [k for k, _ in topic_refs]
        if scopes and gateway:
            result["matched"] = matched
        return result
