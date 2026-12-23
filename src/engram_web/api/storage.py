"""Desktop storage selection, backup, private GitHub pairing and recovery."""

import os
import secrets
import time
import zipfile
from pathlib import Path
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field, SecretStr

from engram.ledger import append_lock
from engram.paths import outbox_root

from ..core import cloud, ledger_sync, sync_policy
from ..core.folder_picker import choose_directory, export_directory
from ..core.spaces import PANEL_SPACE, needs_setup
from ._deps import same_origin

router = APIRouter(prefix="/api/storage", dependencies=[Depends(same_origin)])


class Command(BaseModel):
    model_config = ConfigDict(extra="forbid")
    action: Literal[
        "connect",
        "disconnect",
        "list",
        "select",
        "retarget",
        "stop",
        "now",
        "restore",
        "backup",
        "choose",
        "default",
        "finish",
    ]
    source: Literal["manual", "magpie"] = "manual"
    secret: SecretStr | None = None
    repo: str = Field(default="", max_length=160)
    branch: Literal["main", "engram-ledger-v1"] = "engram-ledger-v1"
    interval: int = Field(default=15, ge=5, le=1440)
    folder: str = Field(default="", max_length=4096)
    confirm: str = ""
    previous: str = Field(default="", max_length=160)


def default_ledger():
    return Path.home() / "Documents" / "AI-Memory" / "ledger"


def size(root):
    return (
        sum(p.stat().st_size for p in root.rglob("*") if p.is_file() and not p.is_symlink())
        if root.exists()
        else 0
    )


@router.get("/alerts")
def alerts(request: Request):
    state = request.app.state
    states = [state]
    if getattr(request.state, "panel_authenticated", False) and hasattr(state, "spaces"):
        for choice in state.spaces.choices():
            app = state.spaces.get(choice["id"])
            if app:
                states.append(app.state)
    results = []
    for current in states:
        c = current.center
        repo = c.options().sync_repo
        if not repo or c.sync_source() != "magpie":
            continue
        with cloud.for_space(current):
            status = cloud.magpie_status()
        if status["repo"] != repo or status.get("pullOnly"):
            results.append(
                {
                    "space": current.space_id,
                    "name": current.user_name,
                    "changed": bool(status["repo"] and status["repo"] != repo),
                }
            )
    return results


@router.get("")
def info(request: Request, refresh: bool = False):
    state = request.app.state
    c = state.center
    opt = c.options()
    approval = sync_policy.resolve(c, opt)
    shared = sync_policy.follows(c, opt)
    ledger = Path(state.ledger_dir)
    if refresh:
        state.snapshots.refresh()
    with state.snapshots.lease() as snap:
        count = snap.conn.execute(
            "SELECT count(*) FROM memory_nodes WHERE status='active'"
        ).fetchone()[0]
        # Storage includes batch markers, just like the fingerprint and ZIP.
        # The graph's activity counter intentionally omits those markers.
        event_count = snap.conn.execute("SELECT count(*) FROM memory_events").fetchone()[0]
    sizes = []
    for root in (ledger, outbox_root(ledger), state.derived_root):
        try:
            sizes.append(size(root))
        except OSError:
            sizes.append(None)
    return {
        "ledger": str(ledger),
        "default": str(default_ledger()),
        "sizes": sizes,
        "count": count,
        "eventCount": event_count,
        "ledgerFingerprint": snap.fingerprint,
        "managed": hasattr(state, "switch_ledger"),
        "first": needs_setup(state),
        "authorized": cloud.secret_path().is_file(),
        "source": c.sync_source(),
        "shared": shared,
        "syncProblem": approval.problem,
        "magpie": cloud.magpie_status() if not c.fixed_repo() else {"repo": "", "error": ""},
        "repo": opt.sync_repo,
        "interval": opt.sync_minutes,
        "target": c.sync_target(),
        "fixed": bool(c.fixed_repo()),
        "branch": cloud.sync_branch(),
        "isolated": bool(getattr(state, "space_id", "")),
        "status": c.get("sync_status"),
        "last": c.get("sync_time"),
        "windows": os.name == "nt",
    }


def backup(ledger):
    chosen = export_directory(Path.home(), title="选择私密账本 ZIP 的保存文件夹")
    if not chosen:
        return {"message": "已取消"}
    root = Path(chosen)
    if root.is_relative_to(ledger):
        raise ValueError("备份必须放在账本目录外")
    target = root / f"engram-ledger-{time.strftime('%Y%m%d-%H%M%S')}-{secrets.token_hex(3)}.zip"
    with append_lock(ledger):
        events = ledger_sync.checked(ledger)
    # A point-in-time export uses the same monthly layout as both sync
    # transports. Compression never blocks new appends to the original files.
    shards = ledger_sync.monthly(ledger_sync.encode(events.values()).encode())
    with target.open("xb") as f:
        try:
            with zipfile.ZipFile(f, "w", zipfile.ZIP_DEFLATED) as z:
                if not shards:
                    z.mkdir("ledger/")
                for name, content in shards.items():
                    z.writestr(name, content)
        except Exception:
            f.close()
            target.unlink(missing_ok=True)
            raise
    return {"message": f"已导出 {target}"}


def switch(state, ledger):
    if ".engram-users" in (part.casefold() for part in ledger.resolve().parts):
        raise ValueError("请在记忆中心切换用户，不能将用户目录设为本机账本")
    if not hasattr(state, "switch_ledger"):
        raise ValueError("独立服务请通过启动参数指定账本")
    if any(
        job.get()["status"] in job.busy_states for job in (state.dream_job, state.deepdream_job)
    ):
        raise ValueError("请等待整理任务结束")
    if ledger.is_symlink() or (
        ledger.exists()
        and any(p.suffix != ".jsonl" and not p.name.startswith(".") for p in ledger.iterdir())
    ):
        raise ValueError("请选择仅含账本的 ledger 目录或其父目录")
    ledger.mkdir(parents=True, exist_ok=True)
    ledger_sync.checked(ledger)
    state.switch_ledger(ledger)
    return {"message": "目录已经保存", "switch": str(ledger)}


@router.post("")
def update(request: Request, cmd: Command):
    s = request.app.state
    c = s.center
    a = cmd.action
    try:
        if a == "backup":
            return backup(Path(s.ledger_dir))
        if a == "now":
            c.sync_now()
            return {"message": c.get("sync_status")}
        if a == "list":
            return {"repos": cloud.repos(), "message": "当前账户 " + cloud.account()}
        if a == "finish":
            if hasattr(s, "finish_setup"):
                s.finish_setup()
                if getattr(request.state, "panel_authenticated", False):
                    c.put(PANEL_SPACE, "")
            return {"message": "已使用当前目录"}
        if not c.sync_lock.acquire(blocking=False):
            raise ValueError("正在同步，请稍后重试")
        try:
            if a in ("choose", "default"):
                ledger = default_ledger()
                if a == "choose":
                    if os.name != "nt":
                        chosen = Path(cmd.folder)
                        if (
                            not chosen.is_absolute()
                            or not chosen.is_dir()
                            or chosen.resolve() != chosen
                            or chosen.stat().st_uid != os.getuid()
                        ):
                            raise ValueError("请填写当前用户拥有的目录绝对路径，不支持符号链接")
                    else:
                        chosen = choose_directory(
                            Path(s.ledger_dir).parent,
                            title="选择 ledger 文件夹或其上级目录，不搬动原数据",
                        )
                    if not chosen:
                        return {"message": "已取消"}
                    ledger = Path(chosen)
                    if ledger.name.lower() != "ledger" and not any(ledger.glob("*.jsonl")):
                        ledger = ledger / "ledger"
                return switch(s, ledger)
            if a == "stop":
                with c.lock:
                    c.configure(c.options().model_copy(update={"sync_repo": "", "sync_policy": "own"}))
                    c.put("sync_status", "已停止同步")
                return {"message": "已停止自动同步"}
            if c.fixed_repo():
                raise ValueError("当前服务由 ENGRAM_SYNC_REPO 指定仓库")
            if a in ("connect", "disconnect"):
                if c.options().sync_repo:
                    raise ValueError("请先停止自动同步")
                if a == "disconnect":
                    cloud.secret_path().unlink(missing_ok=True)
                    c.put("cloud_repo", "")
                    return {"message": "已移除本机凭据，请另在 GitHub 撤销令牌"}
                key = cmd.secret.get_secret_value().strip() if cmd.secret else ""
                if (
                    not key.startswith("github_pat_")
                    or not key.isascii()
                    or not key.replace("_", "").isalnum()
                ):
                    raise ValueError("请使用 GitHub 细粒度访问令牌")
                login = cloud.account(key)
                cloud.save_token(key)
                c.put("cloud_repo", "")
                return {"message": "已连接 " + login}
            if not cmd.repo or cmd.repo != cmd.confirm:
                raise ValueError("请完整输入目标私库名称")
            if a == "retarget" and sync_policy.follows(c, c.options()):
                raise ValueError("请在原账本确认 Magpie 新仓库后重新保存全局设置")
            if cmd.source == "magpie" and a == "restore" and cmd.branch != cloud.BRANCH:
                raise ValueError("复用 Magpie 时只恢复 Engram 专用分支")
            if c.options().sync_repo and cmd.source != c.sync_source():
                raise ValueError("切换配置来源前请停止同步")
            with cloud.credentials(cmd.source, cmd.repo, restore=a == "restore"):
                if a == "restore":
                    if c.options().sync_repo:
                        raise ValueError("恢复前请停止自动同步")
                    if getattr(s, "space_id", ""):
                        if cmd.branch != cloud.BRANCH:
                            raise ValueError("仅允许恢复当前用户专用分支")
                        result = cloud.exchange(s.ledger_dir, cmd.repo, restore=cmd.branch)
                        c.ledger_imported()
                        return {"message": f"已恢复 {result['pulled']} 条事件，未开启自动同步"}
                    if not hasattr(s, "switch_ledger"):
                        raise ValueError("请在桌面插件中恢复")
                    ledger = Path(s.ledger_dir)
                    if (
                        any(ledger.glob("*.jsonl"))
                        or (outbox_root(ledger) / "center.sqlite3").exists()
                        and not getattr(s, "local_pending", getattr(s, "first_run", False))
                    ):
                        ledger = (
                            ledger.parent.parent
                            / ("Engram-Restored-" + secrets.token_hex(5))
                            / "ledger"
                        )
                        ledger.mkdir(parents=True)
                    result = cloud.exchange(ledger, cmd.repo, restore=cmd.branch)
                    if ledger != s.ledger_dir:
                        return switch(s, ledger)
                    c.ledger_imported()
                    s.finish_setup()
                    return {"message": f"已恢复 {result['pulled']} 条事件，未开启自动同步"}
                cloud.private(cmd.repo)
                with c.lock:
                    previous = c.get("cloud_repo") or ""
                    if a == "retarget":
                        if (
                            cmd.source != "magpie"
                            or not cmd.previous
                            or cmd.previous == cmd.repo
                            or c.options().sync_repo != cmd.previous
                            or previous != "magpie:" + cmd.previous
                        ):
                            raise ValueError("仓库已变化，请刷新后重新确认")
                    elif c.options().sync_repo and c.options().sync_repo != cmd.repo:
                        raise ValueError("切换仓库前请停止自动同步")
                    c.put("cloud_repo", ("magpie:" if cmd.source == "magpie" else "") + cmd.repo)
                    try:
                        c.configure(
                            c.options().model_copy(
                                update={"sync_repo": cmd.repo, "sync_minutes": cmd.interval, "sync_policy": "own"}
                            )
                        )
                    except Exception:
                        c.put("cloud_repo", previous)
                        raise
                    if a == "retarget":
                        c.put("sync_status", "已确认新仓库，等待同步")
                        c.put("sync_time", "")
                        return {"message": "已切换到确认的 Magpie 私库"}
                return {
                    "message": "已使用 Magpie 配置" if cmd.source == "magpie" else "已开启双向同步"
                }
        finally:
            c.sync_lock.release()
    except (ValueError, ledger_sync.SyncError) as exc:
        raise HTTPException(422, str(exc)) from None
    except (OSError, TimeoutError):
        raise HTTPException(409, "操作未完成，请检查文件权限或稍后重试") from None
