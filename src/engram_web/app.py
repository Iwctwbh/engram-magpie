"""App assembly: FastAPI + snapshot cache + static frontend."""
from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse

from engram import deepdream as deepdream_engine
from engram import dream_runtime
from engram import paths as engram_paths

from . import __version__
from .api import (
    assets,
    center,
    deepdream,
    dream,
    dream_history,
    drill,
    events,
    ledger,
    magpie,
    memory,
    panel,
    retrieve,
    search,
    search_history,
    settings,
    state,
    storage,
    stream,
)
from .core.center import Center
from .core.deepdream_job import DeepDreamJob
from .core.dream_job import DreamJob
from .core.search_history import SearchBus
from .core.snapshot import Snapshots
from .core.spaces import Spaces
from .core.watcher import LedgerWatcher

STATIC_DIR = Path(__file__).with_name("static")

_FALLBACK_PAGE = """<!doctype html><html><head><meta charset="utf-8">
<title>engram server-web</title>
<style>body{background:#141414;color:#ccc;font:14px/1.6 ui-monospace,monospace;
display:flex;align-items:center;justify-content:center;height:100vh;margin:0}
div{max-width:560px}h1{color:#e8b93e;font-size:18px}code{color:#8fd3ff}</style>
</head><body><div>
<h1>server-web backend is running</h1>
<p>The frontend bundle is not built yet. From the repo root run:</p>
<p><code>cd web && pnpm install && pnpm build</code></p>
<p>Then reload this page. API endpoints live under <code>/api/*</code>
(see <code>/docs</code> for the OpenAPI surface).</p>
</div></body></html>"""


def _recover_stale_dream_runs(app: FastAPI) -> None:
    """Present true status after a restart (PLAN P3): finish or fail
    runs a killed server left in a LIVE manifest state. Skipped when
    another process holds the task lock — its task is alive, not
    stale; the lock IS the lease (P0)."""
    derived = Path(app.state.derived_root)
    try:
        with dream_runtime.task_lock(derived, timeout=0.1):
            deepdream_engine.recover_pending_deepdream(
                app.state.ledger_dir, derived)
            dream_runtime.recover_pending_runs(derived)
    except TimeoutError:
        pass
    except OSError:
        pass    # unreadable/missing derived tree: nothing to recover


def _start(app):
    state = app.state
    state.center.preserve_route_limits()
    state.snapshots.refresh()
    _recover_stale_dream_runs(app)
    state.watcher.start()
    state.center.thread.start()
    state.center.index.thread.start()
    state.center.sync_thread.start()


def _stop(app):
    state = app.state
    state.center.halt.set()
    state.center.index.signal.set()
    state.center.index.thread.join(timeout=3)
    state.center.thread.join(timeout=25)
    state.center.sync_thread.join(timeout=5)
    state.dream_job.close()
    state.deepdream_job.close()
    state.watcher.stop()
    state.snapshots.close()


def create_app(ledger_dir: Path,
               derived_root: str | Path | None = None, *, config_path: Path | None = None, space_id: str = "") -> FastAPI:
    """Only explicit center writes and opt-in confirmations submit ledger events. Other controls
    update rebuildable artifacts under the configured derived root."""
    ledger_dir = Path(ledger_dir)
    config_path = engram_paths.config_path(config_path)
    snapshots = Snapshots(ledger_dir)
    # ONE change detector for the whole process (review §13.1 / P0-0.5):
    # SSE clients subscribe to it instead of each re-scanning the ledger
    # per poll; the watcher also absorbs mid-append scan races silently.
    watcher = LedgerWatcher(snapshots, ledger_dir)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        _start(app)
        try:
            app.state.spaces.load()
            yield
        finally:
            app.state.spaces.close()
            _stop(app)

    app = FastAPI(
        title="engram server-web",
        description="Local animated surface over the engram-lattice ledger."
                    " Peer client — the ledger files stay the only source of"
                    " truth, and every operation also works from the CLI.",
        version=__version__, lifespan=lifespan)
    app.state.snapshots = snapshots
    app.state.watcher = watcher
    # search history persists under <derived>/history/ (per-day JSONL, UI
    # convenience artifact like every derived file; dream archives one
    # timestamped folder per run under the same root). The ledger is never
    # touched by the search-history bus.
    derived = engram_paths.derived_root(ledger_dir, derived_root)
    app.state.search_bus = SearchBus(derived / "history")
    app.state.ledger_dir = ledger_dir
    # derived artifacts (packages/vectors) resolve ONLY through this root;
    # the server never guesses them out of the ledger directory (PLAN §2)
    app.state.derived_root = engram_paths.derived_root(
        ledger_dir, derived_root)
    app.state.dream_job = DreamJob(ledger_dir, app.state.derived_root,
                                   snapshots=snapshots)
    app.state.deepdream_job = DeepDreamJob(ledger_dir,
                                           app.state.derived_root, snapshots=snapshots)
    app.state.server_version = __version__
    app.state.dream_job.config_path = config_path
    app.state.deepdream_job.config_path = config_path
    app.state.config_path = config_path
    app.state.global_options_path = ledger_dir.parent / ".engram-global-options.json"
    app.state.space_id = space_id
    @app.get("/api/bootstrap-status")
    def bootstrap_status():
        status_file = Path.home() / ".config" / "engram" / "bootstrap-status.json"
        log_file = Path.home() / ".config" / "engram" / "bootstrap.log"
        try:
            status = __import__("json").loads(status_file.read_text("utf8"))
        except (OSError, ValueError):
            status = {"stage": "unknown"}
        try:
            lines = log_file.read_text("utf8").splitlines()[-20:]
        except OSError:
            lines = []
        status["log"] = lines
        return status
    app.state.center = Center(app.state)
    if space_id:
        # Only state and workers are needed. Routes are shared by the owner app.
        return app
    app.state.spaces = Spaces(ledger_dir, create_app, _start, _stop)
    app.state.spaces.primary = app.state
    app.state.sync_group = app.state.spaces
    app.state.user_name = app.state.spaces.owner
    app.include_router(panel.admin_router)
    app.include_router(center.router)
    app.include_router(magpie.router)
    app.include_router(storage.router)
    app.add_api_route("/api/panel/export/{kind}/{run_id}", panel.export_archive, methods=["POST"])
    app.add_api_route("/magpie/session", panel.session, methods=["POST"])

    @app.get("/magpie/app/", include_in_schema=False)
    def panel_shell(request: Request):
        return panel.shell(STATIC_DIR, request.headers.get("x-engram-probe", ""))

    app.include_router(settings.router)

    # A loopback-bound local surface must not be reachable under a forwarded
    # Host: DNS-rebinding pages would pass same-origin checks. Pin the Host
    # to loopback names.
    allowed_hosts = {"localhost", "127.0.0.1", "::1"}

    @app.middleware("http")
    async def guard_host(request, call_next):
        host = (request.headers.get("host") or "")
        hostname = host.rsplit(":", 1)[0].strip("[]").lower()
        if hostname not in allowed_hosts:
            return JSONResponse({"detail": "host not allowed"}, status_code=403)
        return await panel.dispatch(request, call_next)

    app.include_router(state.router)
    app.include_router(search.router)
    app.include_router(retrieve.router)
    app.include_router(ledger.router)
    app.include_router(drill.router)
    app.include_router(events.router)
    app.include_router(memory.router)
    app.include_router(assets.router)
    app.include_router(search_history.router)
    app.include_router(stream.router)
    app.include_router(dream.router)
    app.include_router(deepdream.router)
    app.include_router(dream_history.router)

    has_static = (STATIC_DIR / "index.html").is_file()

    @app.get("/", include_in_schema=False)
    def index():
        if has_static:
            # no-cache: the shell must revalidate so new hashed bundles are
            # picked up immediately instead of serving a stale old one
            return FileResponse(STATIC_DIR / "index.html",
                                headers={"Cache-Control": "no-cache"})
        return HTMLResponse(_FALLBACK_PAGE)

    if has_static:
        from fastapi.staticfiles import StaticFiles
        # mounted LAST so explicit /api routes always win
        app.mount("/", StaticFiles(directory=STATIC_DIR), name="web")

    return app
