"""Authenticated API access for the opaque origin of the local Magpie desktop frame."""

import hmac
import os
import re
import secrets
import time
from pathlib import Path
from typing import Literal

from fastapi import APIRouter, Body, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, Response
from starlette.concurrency import run_in_threadpool

from ..core import cloud
from ..core.spaces import PANEL_SPACE, panel_home

CORS = {
    "Access-Control-Allow-Origin": "null",
    "Access-Control-Allow-Methods": "GET, POST, PUT, DELETE",
    "Access-Control-Allow-Headers": "content-type,x-engram-session,x-engram-space",
    "Cache-Control": "no-store",
    "Vary": "Origin",
}


def shell(static: Path, challenge: str = ""):
    index = static / "index.html"
    if not index.is_file():
        return HTMLResponse("请先构建 Engram Web 前端", status_code=503)
    html = index.read_text("utf8").replace("engram · server-web", "Engram · 记忆中心")
    response = HTMLResponse(
        html,
        headers={
            "Cache-Control": "no-store",
            "Referrer-Policy": "no-referrer",
            "Content-Security-Policy": "default-src 'none'; script-src 'self' http://127.0.0.1:*; style-src 'self' 'unsafe-inline' http://127.0.0.1:*; img-src 'self' data: blob:; connect-src 'self' http://127.0.0.1:*; base-uri 'none'; form-action 'none'",
        },
    )
    if re.fullmatch(r"[0-9a-f]{32}", challenge):
        token = os.getenv("ENGRAM_BRIDGE_TOKEN", "")
        if len(token) >= 24:
            response.headers["x-engram-proof"] = sign(token, f"engram-service-v1:{os.getpid()}:{challenge}")
    return response


def denied():
    return JSONResponse(
        {"detail": "请重新打开 Magpie 中的 Engram 页面"}, status_code=403, headers=CORS
    )


def sign(key, value):
    return hmac.digest(key.encode(), value.encode(), "sha256").hex()


async def session(request: Request):
    key = getattr(request.app.state, "manager_key", "")
    if not key or request.headers.get("origin") not in ("null", str(request.base_url).rstrip("/")):
        return denied()
    proof = request.headers.get("x-engram-session", "")
    if not re.fullmatch(r"\d{10}\.[a-f0-9]{32}\.[a-f0-9]{64}", proof, re.ASCII):
        return denied()
    payload, mac = proof.rsplit(".", 1)
    now = int(time.time())
    if abs(now - int(payload[:10])) > 60 or not hmac.compare_digest(sign(key, payload), mac):
        return denied()
    # No await between checking and consuming this one-time proof.
    state = request.app.state
    seen = {k: v for k, v in getattr(state, "panel_seen", {}).items() if v >= now}
    if mac in seen:
        return denied()
    seen[mac] = now + 125
    state.panel_seen = seen
    value = f"{now + 86400}.{secrets.token_hex(16)}"
    requested = request.query_params.get("space")
    if requested and not state.spaces.get(requested):
        return JSONResponse({"detail": "所选账本已不可用，请重新打开 Engram"}, status_code=409, headers=CORS)
    home = await run_in_threadpool(panel_home, state, requested)
    return JSONResponse({"token": value + "." + sign(key, "session:" + value), **home}, headers=CORS)


admin_router = APIRouter()


@admin_router.get("/api/spaces")
def spaces(request: Request):
    if not getattr(request.state, "panel_authenticated", False):
        return denied()
    return request.app.state.spaces.choices()


@admin_router.post("/api/spaces/switch")
def switch_space(request: Request, space: str):
    if not getattr(request.state, "panel_authenticated", False):
        return denied()
    state = request.app.state
    if space and not state.spaces.get(space):
        return denied()
    state.center.put(PANEL_SPACE, space)
    challenge = f"{int(time.time())}.{secrets.token_hex(16)}"
    return {"proof": challenge + "." + sign(state.manager_key, challenge)}


@admin_router.post("/api/spaces/open")
def open_space(request: Request, name: str = "", key_name: str | None = Body(None, embed=True)):
    if not getattr(request.state, "panel_authenticated", False):
        return denied()
    # Older clients sent a query parameter. Keep names out of new request URLs.
    name = (key_name if key_name is not None else name).strip()
    try:
        uid = request.app.state.spaces.open_name(name)
    except (OSError, ValueError):
        return denied()
    return {"id": uid, "label": name}


async def dispatch(request, call_next):
    path = request.url.path
    if path.startswith("/assets/"):
        response = await call_next(request)
        response.headers["Access-Control-Allow-Origin"] = "null"
        return response
    if not (path.startswith("/api/") or path == "/magpie/session"):
        return await call_next(request)
    uid = request.headers.get("x-engram-space", "")
    origin = request.headers.get("origin")
    if origin not in (None, "null", str(request.base_url).rstrip("/")):
        return denied()
    if origin != "null" and "x-engram-session" not in request.headers:
        if uid:
            return denied()
        return await call_next(request)
    if request.method == "OPTIONS":
        return Response(status_code=204, headers=CORS)
    if path == "/magpie/session":
        return await call_next(request)
    key = getattr(request.app.state, "manager_key", "")
    token = request.headers.get("x-engram-session", "")
    if not key or not re.fullmatch(r"\d{10}\.[a-f0-9]{32}\.[a-f0-9]{64}", token, re.ASCII):
        return denied()
    value, mac = token.rsplit(".", 1)
    if int(value[:10]) < time.time() or not hmac.compare_digest(sign(key, "session:" + value), mac):
        return denied()
    request.state.panel_authenticated = True
    if uid:
        if path.startswith(("/api/center/bridge", "/api/center/gateway", "/api/spaces")):
            return denied()
        app = request.app.state.spaces.get(uid)
        if not app:
            return denied()
        # Replace only the current ASGI request's app, never the owner's shared state.
        request.scope["app"] = app
        with cloud.for_space(app.state):
            response = await call_next(request)
    else:
        response = await call_next(request)
    response.headers.update(CORS)
    return response


async def export_archive(request: Request, kind: Literal["backup", "audit"], run_id: str):
    """Keep the destination in the native picker, never accept a path from the frame."""
    from ..core.folder_picker import export_directory
    from .deepdream import download_run
    from .dream_history import download_all

    if not getattr(request.state, "panel_authenticated", False):
        raise HTTPException(403, "需要已配对的 Magpie 页面")
    try:
        folder = await run_in_threadpool(
            export_directory, Path.home(), title="选择私密记忆 ZIP 的保存文件夹"
        )
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    if not folder:
        return {"path": None}
    download = download_all if kind == "backup" else download_run
    target = Path(folder) / f"engram-{kind}-{secrets.token_hex(6)}.zip"
    created = False
    try:
        with target.open("xb") as file:
            created = True
            response = await run_in_threadpool(download, request, run_id)
            async for chunk in response.body_iterator:
                await run_in_threadpool(file.write, chunk)
        return {"path": str(target)}
    except BaseException as exc:
        if created:
            target.unlink(missing_ok=True)
        if isinstance(exc, OSError):
            raise HTTPException(422, "无法写入所选文件夹") from exc
        raise
