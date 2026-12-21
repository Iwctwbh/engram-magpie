"""Small, authenticated management surface for the sandboxed Magpie page."""

import hmac
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, Response
from pydantic import BaseModel, ConfigDict, Field

from ..core import magpie
from ._deps import same_origin

router = APIRouter()


class Change(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    model: str | None = Field(default=None, max_length=240)
    mode: Literal["off", "buffer", "learn"] | None = None
    recall: bool | None = None
    confirm_queue: bool = False
    expected: str | None = None


def manage(request, change):
    c = request.app.state.center
    error = ""
    try:
        choices = magpie.models()
        embedding_choices = magpie.embedding_models()
    except ValueError as exc:
        choices, embedding_choices, error = [], [], str(exc)
    with c.lock:
        opt = c.options()
        if change:
            update = {}
            if change.expected is not None and change.expected != opt.magpie_model:
                raise HTTPException(409, "模型已在别处变更，请刷新")
            if change.model is not None:
                if change.model and change.model not in choices:
                    raise HTTPException(422, "模型已不可用，请刷新列表")
                if change.model != opt.magpie_model and opt.learn:
                    if not change.model:
                        raise HTTPException(409, "改用独立连接前请先切换至仅暂存")
                    if change.expected is None:
                        raise HTTPException(409, "请刷新当前模型")
                    with c.db() as db:
                        count = db.execute("SELECT count(*) FROM jobs").fetchone()[0]
                    if count and not change.confirm_queue:
                        raise HTTPException(409, f"有 {count} 条消息可能提交到新模型，请刷新后确认")
                update.update(magpie_model=change.model, model="")
            if change.mode:
                if (
                    change.mode == "learn"
                    and update.get("magpie_model", opt.magpie_model) not in choices
                ):
                    raise HTTPException(422, "请先选择可用的 Magpie 模型")
                update.update(learn=change.mode == "learn", buffer=change.mode == "buffer")
            if change.recall is not None:
                update["recall"] = change.recall
            # An explicit per-user model change must not silently read the
            # old global model back when the worker reloads its options.
            if any(getattr(opt, name) != value for name, value in update.items()):
                update["inherit_global"] = False
            opt = opt.model_copy(update=update)
            try:
                c.configure(opt)
            except ValueError as exc:
                raise HTTPException(422, str(exc)) from exc
        with c.db() as db:
            jobs = db.execute("SELECT count(*) FROM jobs").fetchone()[0]
            waiting = db.execute("SELECT count(*) FROM inbox WHERE state='pending'").fetchone()[0]
        return {
            "model": opt.magpie_model,
            "models": choices,
            "embedding_models": embedding_choices,
            "error": error,
            "jobs": jobs,
            "waiting": waiting,
            "mode": "learn" if opt.learn else "buffer" if opt.buffer else "off",
            "recall": opt.recall,
            "last": c.get("last"),
        }


@router.post("/api/settings/magpie", dependencies=[Depends(same_origin)])
def settings(request: Request, change: Change):
    return manage(request, change if change.model_fields_set else None)


class Trial(BaseModel):
    model: str = Field(min_length=1, max_length=240)


@router.post("/api/settings/magpie/trial", dependencies=[Depends(same_origin)])
def trial(request: Request, change: Trial):
    from ..app import create_app

    if change.model != request.app.state.center.options().magpie_model:
        raise HTTPException(409, "请刷新并选择当前模型")
    with TemporaryDirectory() as directory:
        root = Path(directory)
        ledger = root / "ledger"
        ledger.mkdir()
        state = create_app(
            ledger, root / "derived", config_path=root / "trial.json", space_id="trial"
        ).state
        try:
            state.snapshots.refresh()
            c = state.center
            c.configure(
                c.options().model_copy(
                    update={
                        "learn": True,
                        "buffer": False,
                        "magpie_model": change.model,
                        "recall": True,
                        "dream": False,
                        "audit": False,
                    }
                )
            )
            c.enqueue("global", "我平时喜欢用青绿色作为编辑器主题。", "trial")
            c.tick()
            with c.db() as db:
                row = db.execute(
                    "SELECT id,text FROM inbox WHERE state='pending' LIMIT 1"
                ).fetchone()
                if not row:
                    if db.execute("SELECT 1 FROM jobs").fetchone():
                        raise HTTPException(502, "提取请求失败，请检查网关用量和模型权限")
                    raise HTTPException(422, "模型未返回通过原文校验的候选记忆")
            c.review(row["id"], "accept")
            result = c.search("编辑器主题", "global", gateway=True)
            if not result["items"] or not result["context"]:
                raise HTTPException(422, "已提取并写入，但未召回示例记忆")
            return {"text": row["text"], "model": change.model}
        finally:
            state.snapshots.close()


@router.get("/magpie/", response_class=HTMLResponse)
def page():
    return HTMLResponse(
        (Path(__file__).parents[1] / "magpie.html").read_text("utf8"),
        headers={
            "Cache-Control": "no-store",
            "Referrer-Policy": "no-referrer",
            "Content-Security-Policy": "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self' http://127.0.0.1:*; base-uri 'none'",
        },
    )


# The legacy panel key is limited to the summary controls. No access to the
# general settings, ledger, message bodies, model credentials or bridge token.
CORS = {
    "Access-Control-Allow-Origin": "null",
    "Access-Control-Allow-Methods": "POST",
    "Access-Control-Allow-Headers": "content-type,x-engram-panel",
    "Cache-Control": "no-store",
}


@router.options("/magpie/control")
def preflight():
    return Response(status_code=204, headers=CORS)


@router.post("/magpie/control")
def control(request: Request, change: Change):
    token = getattr(request.app.state, "magpie_panel_key", "")
    if not token or not hmac.compare_digest(
        token.encode(), request.headers.get("x-engram-panel", "").encode()
    ):
        return JSONResponse({"detail": "请重新配对插件管理页"}, status_code=403, headers=CORS)
    try:
        return JSONResponse(
            manage(request, change if change.model_fields_set else None), headers=CORS
        )
    except HTTPException as exc:
        return JSONResponse({"detail": exc.detail}, status_code=exc.status_code, headers=CORS)
