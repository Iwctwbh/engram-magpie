"""GitHub REST transport. Never place credentials in Git URLs or synced files."""

import base64
import ctypes
import hashlib
import json
import os
import re
import shutil
import tempfile
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, build_opener

from engram.ledger import append_lock
from engram.paths import atomic_write_text, byte_lock, outbox_root

from . import ledger_sync as ls
from .magpie import NoRedirect

BRANCH = ls.REF.split("/")[-1]
LIMIT = 95_000_000


_space = ContextVar("engram_cloud_space", default=None)


@contextmanager
def for_space(state):
    mark = _space.set(state if getattr(state, "space_id", "") else None)
    try:
        yield
    finally:
        _space.reset(mark)


def sync_branch():
    state = _space.get()
    return BRANCH if state is None else BRANCH + "-" + state.space_id


@dataclass(frozen=True)
class MagpieSync:
    repo: str
    key: str = field(repr=False)
    minutes: int
    branch: str
    pull_only: bool


@lru_cache(maxsize=1)
def magpie_dir():
    # The CLI also knows about portable installs and XDG_CONFIG_HOME.
    import subprocess

    exe = shutil.which("magpie")
    if exe:
        try:
            result = subprocess.run(
                [exe, "data"],
                capture_output=True,
                encoding="utf8",
                timeout=4,
                check=True,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
            for line in result.stdout.splitlines():
                if line.startswith("files:") and Path(line[6:].strip()).is_absolute():
                    return Path(line[6:].strip())
        except (OSError, subprocess.SubprocessError, UnicodeError):
            pass
    return Path(os.getenv("XDG_CONFIG_HOME") or Path.home() / ".config") / "magpie"


def magpie_sync():
    path = magpie_dir() / "sync.json"
    try:
        if path.is_symlink():
            raise ls.SyncError("不读取链接形式的 Magpie 同步文件")
        with path.open("rb") as f:
            st = os.fstat(f.fileno())
            if os.name != "nt" and (st.st_uid != os.getuid() or st.st_mode & 0o077):
                raise ls.SyncError("Magpie 同步文件须由当前用户持有，权限设为 0600")
            data = json.loads(f.read(1048576))
        if not isinstance(data, dict):
            raise TypeError
        match = re.fullmatch(
            r"github://([a-zA-Z0-9-]+/[a-zA-Z0-9_.-]+)(?:/[^?#]*)?", data.get("url", "")
        )
        if not match or match[1].split("/")[1] in (".", ".."):
            raise ls.SyncError("请在 Magpie 的同步设置中选择 GitHub 私库")
        key = data.get("password", "")
        if (
            not isinstance(key, str)
            or not key
            or not key.isascii()
            or not key.isprintable()
            or " " in key
        ):
            raise ls.SyncError("请在 Magpie 中配置有效的 GitHub 令牌")
        branch = data.get("branch", "").strip()
        if branch.removeprefix("refs/heads/") == sync_branch():
            raise ls.SyncError("Magpie 已占用 Engram 专用分支，请修改 Magpie 分支")
        interval = data.get("autoEvery", 0)
        if type(interval) is not int or interval < -1:
            raise TypeError
        return MagpieSync(match[1], key, interval or 3, branch, bool(data.get("followServer")))
    except ls.SyncError:
        raise
    except FileNotFoundError:
        raise ls.SyncError("未找到 Magpie 同步配置，请先在 Magpie 中配置 GitHub 同步") from None
    except (OSError, ValueError, TypeError, AttributeError):
        raise ls.SyncError("无法读取 Magpie 同步配置，请检查文件和权限") from None


def magpie_status():
    try:
        cfg = magpie_sync()
        return {"repo": cfg.repo, "minutes": cfg.minutes, "pullOnly": cfg.pull_only, "error": ""}
    except ls.SyncError as exc:
        return {"repo": "", "error": str(exc)}


_borrowed = ContextVar("engram_magpie_sync", default=None)
_manual = ContextVar("engram_shared_github_key", default=None)


@contextmanager
def manual_key(key):
    mark = _manual.set(key)
    try:
        yield
    finally:
        _manual.reset(mark)


@contextmanager
def credentials(source, repo, *, restore=False):
    cfg = None
    if source == "magpie":
        cfg = magpie_sync()
        if cfg.repo != repo:
            raise ls.SyncError("同步已暂停，请到「存储与同步」确认 Magpie 新仓库")
        if cfg.pull_only and not restore:
            raise ls.SyncError("Magpie 已设置为仅跟随服务器，无法双向同步")
    mark = _borrowed.set(cfg)
    try:
        yield cfg
    finally:
        _borrowed.reset(mark)


def secret_path():
    if state := _space.get():
        return state.ledger_dir.parent / ("github.dpapi" if os.name == "nt" else "github.token")
    return (
        Path.home() / ".config" / "engram" / ("github.dpapi" if os.name == "nt" else "github.token")
    )


def protect(raw, decode=False):
    if os.name != "nt":
        raise ls.SyncError("此版本的 GitHub 凭据保护需要 Windows")
    from ctypes import wintypes

    class Blob(ctypes.Structure):
        _fields_ = [("length", wintypes.DWORD), ("data", ctypes.c_void_p)]

    buf = ctypes.create_string_buffer(raw)
    arg = Blob(len(raw), ctypes.addressof(buf))
    result = Blob()
    api = ctypes.windll.crypt32
    func = api.CryptUnprotectData if decode else api.CryptProtectData
    if not func(ctypes.byref(arg), None, None, None, None, 1, ctypes.byref(result)):
        raise ls.SyncError("当前 Windows 账户无法访问 GitHub 凭据，请重新授权")
    try:
        return ctypes.string_at(result.data, result.length)
    finally:
        ctypes.windll.kernel32.LocalFree(ctypes.c_void_p(result.data))


def save_token(token):
    path = secret_path()
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    if os.name == "nt":
        token = base64.b64encode(protect(token.encode())).decode()
    atomic_write_text(path, token)


def token():
    if cfg := _borrowed.get():
        return cfg.key
    if key := _manual.get():
        return key
    if not secret_path().is_file():
        raise ls.SyncError("请先连接 GitHub")
    if os.name == "nt":
        return protect(base64.b64decode(secret_path().read_bytes()), True).decode()
    with open(
        secret_path(), encoding="utf8", opener=lambda p, f: os.open(p, f | os.O_NOFOLLOW)
    ) as f:
        info = os.fstat(f.fileno())
        if info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise ls.SyncError("GitHub 令牌文件须由当前用户持有，权限设为 0600")
        return f.read()


def api(route, *, method="GET", body=None, key=None, missing=False):
    if not route.startswith("/") or ".." in route.split("/"):
        raise ls.SyncError("仓库路径不正确")
    req = Request(
        "https://api.github.com" + route,
        method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={
            "Accept": "application/vnd.github+json",
            "Content-Type": "application/json",
            "Authorization": "Bearer " + (key or token()),
            "User-Agent": "Engram-Lattice",
        },
    )
    try:
        with build_opener(NoRedirect).open(req, timeout=60) as response:
            return json.loads(response.read(140_000_000))
    except HTTPError as exc:
        if missing and exc.code == 404:
            return None
        raise ls.SyncError(f"GitHub HTTP {exc.code}，请检查私库权限、速率限制或并发更新") from None
    except (OSError, ValueError):
        raise ls.SyncError("无法连接 GitHub 或响应无效") from None


def account(key=None):
    return api("/user", key=key)["login"]


def repos():
    names = []
    for page in range(1, 11):
        items = api(f"/user/repos?visibility=private&per_page=100&page={page}")
        names.extend(
            i["full_name"] for i in items if i.get("private") is True and not i.get("archived")
        )
        if len(items) < 100:
            break
    return sorted(names, key=str.lower)


def private(repo):
    if not re.fullmatch(r"[\w-]+/[\w.-]+", repo, re.ASCII) or repo.split("/")[1] in (".", ".."):
        raise ls.SyncError("请输入 owner/repo")
    cfg = _borrowed.get()
    if cfg:
        current = magpie_sync()
        if (
            current.repo != cfg.repo
            or current.branch != cfg.branch
            or current.pull_only != cfg.pull_only
        ):
            raise ls.SyncError("Magpie 配置已变化，请刷新同步状态")
    if cfg and repo != cfg.repo:
        raise ls.SyncError("仅允许使用 Magpie 指定的仓库")
    info = api("/repos/" + repo)
    if cfg and not cfg.branch and info.get("default_branch") == sync_branch():
        raise ls.SyncError("Magpie 默认分支与 Engram 专用分支冲突")
    if (
        info.get("private") is not True
        or info.get("archived")
        or info["full_name"].lower() != repo.lower()
    ):
        raise ls.SyncError("仅允许指定的未归档 GitHub 私库")
    return "/repos/" + repo + "/git"


def _head(root, branch, *, required):
    ref = api(root + "/ref/heads/" + branch, missing=True)
    if not ref:
        if required:
            raise ls.SyncError("未找到所选分支，请核对仓库")
        return None
    return ref["object"]["sha"]


def remote_events(root, branch, head, reusable):
    if not head:
        return {}
    tree = api(root + "/trees/" + head + "?recursive=1")
    if tree.get("truncated"):
        raise ls.SyncError("远端文件列表不完整，已停止")
    files = [f for f in tree["tree"] if f["type"] != "tree"]
    if branch == sync_branch() and any(
        not re.fullmatch(r"ledger/[^/]+\.jsonl", f["path"])
        for f in files
    ):
        raise ls.SyncError("专用分支内容不符合预期")
    files = [f for f in files if re.fullmatch(r"ledger/[^/]+\.jsonl", f["path"])]
    if not files or sum(f["size"] for f in files) > LIMIT:
        raise ls.SyncError("未找到 ledger/*.jsonl 或超过单次 95 MB 上限")
    with tempfile.TemporaryDirectory() as tmp:
        for i, f in enumerate(files):
            if f["type"] != "blob" or f["mode"] not in ("100644", "100755"):
                raise ls.SyncError("不支持远端链接")
            blob = api(root + "/blobs/" + f["sha"])
            raw = base64.b64decode(blob["content"])
            if len(raw) != f["size"]:
                raise ls.SyncError("远端文件长度不匹配")
            (Path(tmp) / f"{i:08d}.jsonl").write_bytes(raw)
            reusable[f["path"], hashlib.sha256(raw).digest()] = f["sha"]
        return ls.checked(Path(tmp))


def write_branch(root, head, raw, *, reusable=None):
    entries = []
    for path, content in ls.monthly(raw).items():
        # Reference unchanged months from this very branch. Never copy
        # arbitrary entries from its tree or reuse blobs from other users.
        sha = (reusable or {}).get((path, hashlib.sha256(content).digest()))
        if not sha:
            sha = api(
                root + "/blobs",
                method="POST",
                body={"content": base64.b64encode(content).decode(), "encoding": "base64"},
            )["sha"]
        entries.append({"path": path, "mode": "100644", "type": "blob", "sha": sha})
    tree = api(
        root + "/trees",
        method="POST",
        body={"tree": entries},
    )
    commit = api(
        root + "/commits",
        method="POST",
        body={
            "message": "Sync verified Engram events",
            "parents": [head] if head else [],
            "tree": tree["sha"],
        },
    )
    if head:
        api(
            root + "/refs/heads/" + sync_branch(),
            method="PATCH",
            body={"sha": commit["sha"], "force": False},
        )
    else:
        api(
            root + "/refs",
            method="POST",
            body={"ref": "refs/heads/" + sync_branch(), "sha": commit["sha"]},
        )
    return commit["sha"]


def _verified_stamp(branch, head, baseline, local_stamp):
    """A no-change hint only. Any changed input takes the full verification path."""
    return hashlib.sha256(json.dumps([branch, head, baseline, local_stamp]).encode()).hexdigest()


def exchange(ledger, repo, *, restore=None):
    if _space.get() and (ledger != _space.get().ledger_dir or restore not in (None, BRANCH)):
        raise ls.SyncError("只能同步当前用户的专用分支")
    folder = outbox_root(ledger)
    folder.mkdir(parents=True, exist_ok=True)
    base = folder / (
        "base-"
        + hashlib.sha256(f"https://github.com/{repo}.git".encode()).hexdigest()[:24]
        + ".json"
    )
    with byte_lock(folder / "sync.lock", 1, busy="sync"):
        root = private(repo)
        branch = "main" if restore == "main" else sync_branch()
        head = _head(root, branch, required=bool(restore))
        cache = base.with_suffix(".rest-stamp")
        baseline = base.read_text("utf8") if not restore and base.exists() else None
        if head and baseline is not None and cache.is_file():
            with append_lock(ledger):
                stamp = _verified_stamp(branch, head, baseline, ls._content_stamp(ledger))
            if cache.read_bytes() == stamp.encode("ascii"):
                return {"pulled": 0, "pushed": 0}
        reusable = {}
        remote = remote_events(root, branch, head, reusable)
        with append_lock(ledger):
            local = ls.checked(ledger)
            local_stamp = ls._content_stamp(ledger)
        if restore and (local or not remote):
            raise ls.SyncError("恢复仅允许空账本且远端须有有效事件")
        if baseline is not None:
            for eid, stamp in json.loads(baseline).items():
                if any(side.get(eid, {}).get("hash") != stamp for side in (local, remote)):
                    raise ls.SyncError("历史记录缺失或被改写，已停止同步")
        if any(remote[k] != local[k] for k in remote.keys() & local.keys()):
            raise ls.SyncError("同一事件内容冲突，已停止同步")
        merged = {**remote, **local}
        raw = ls.encode(merged.values()).encode()
        if len(raw) > LIMIT:
            raise ls.SyncError("账本超过 95 MB，未上传")
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / "events.jsonl").write_bytes(raw)
            ls.checked(Path(tmp))
        added = [e for k, e in remote.items() if k not in local]
        pushed = len(merged) - len(remote)
        if added:
            patch = ls.encode(added)
            path = ledger / ("sync-" + hashlib.sha256(patch.encode()).hexdigest() + ".jsonl")
            with append_lock(ledger):
                if ls.checked(ledger) != local or path.exists():
                    raise ls.SyncError("账本有新写入，请重试")
                atomic_write_text(path, patch)
                local_stamp = ls._content_stamp(ledger)
        if pushed and not restore:
            private(repo)
            head = write_branch(root, head, raw, reusable=reusable)
        if not restore or restore == BRANCH:
            baseline = json.dumps({k: e["hash"] for k, e in merged.items()})
            atomic_write_text(base, baseline)
            if head:
                atomic_write_text(cache, _verified_stamp(branch, head, baseline, local_stamp))
        return {"pulled": len(added), "pushed": pushed}
