"""Opt-in append-only ledger exchange. No checkout, staging or push of the user's tree."""

import hashlib
import json
import os
import re
import subprocess
import tempfile
from pathlib import Path

from engram.domain.ordering import topo_sort
from engram.domain.times import normalize_ts
from engram.ledger import append_lock
from engram.paths import atomic_write_text, byte_lock, outbox_root
from engram.verify import verify_deterministic, verify_ledger

REF = "refs/heads/engram-ledger-v1"
SHARD = re.compile(r"ledger/(?:events|[0-9]{4}-(?:0[1-9]|1[0-2])(?:-[0-9]{3,})?)\.jsonl")


class SyncError(ValueError):
    """A diagnostic safe to display in the management UI."""


def target():
    name = os.environ.get("ENGRAM_SYNC_REPO", "").strip()
    if not re.fullmatch(r"[a-zA-Z0-9][\w-]*/[a-zA-Z0-9_][\w.-]*", name, re.ASCII):
        return ""
    return name


def checked(path):
    if any(f.is_symlink() for f in path.glob("*.jsonl")):
        raise SyncError("不能同步符号链接")
    report = verify_ledger(path)
    if not report["ok"] or report.get("uncommitted") or not verify_deterministic(path):
        raise SyncError("账本校验失败或存在未完成批次")
    result = {}
    for chunk in sorted(path.glob("*.jsonl")):
        for line in chunk.read_bytes().splitlines():
            if line.strip():
                event = json.loads(line)
                if event["id"] in result and result[event["id"]] != event:
                    raise SyncError("重复事件内容不同")
                result[event["id"]] = event
    return result


def encode(events):
    # Different local append orders, rollover and sync chunks must produce
    # identical monthly files for the same validated set of events.
    return "".join(
        json.dumps(e, sort_keys=True, ensure_ascii=False, separators=(",", ":")) + "\n"
        for e in topo_sort(list(events))
    )


def monthly(raw):
    """Both Git transports publish exactly the same committed event bytes by UTC month."""
    chunks = {}
    for line in raw.splitlines(keepends=True):
        try:
            month = normalize_ts(json.loads(line)["ts"])[:7]
            if not re.fullmatch(r"[0-9]{4}-(?:0[1-9]|1[0-2])", month):
                raise ValueError
        except (KeyError, TypeError, ValueError):
            raise SyncError("事件时间无效，无法按月分片") from None
        chunks.setdefault(month, bytearray()).extend(line)
    return {f"ledger/{month}.jsonl": bytes(chunks[month]) for month in sorted(chunks)}


def sync(ledger, repo):
    if not repo or target() != repo:
        raise SyncError("请先在服务端指定 ENGRAM_SYNC_REPO 并重新授权")
    try:
        info = json.loads(
            subprocess.run(
                [
                    "gh",
                    "api",
                    "--hostname",
                    "github.com",
                    f"repos/{repo}",
                    "--jq",
                    "{private,full_name,archived}",
                ],
                check=True,
                capture_output=True,
                timeout=20,
            ).stdout
        )
    except (OSError, subprocess.SubprocessError, ValueError):
        raise SyncError("无法用 GitHub CLI 确认仓库权限") from None
    if (
        info.get("private") is not True
        or info.get("archived")
        or info.get("full_name", "").lower() != repo.lower()
    ):
        raise SyncError("目标必须是指定的未归档 GitHub 私库")
    return exchange(ledger, f"https://github.com/{repo}.git")


def exchange(ledger, remote):
    root = outbox_root(ledger)
    root.mkdir(parents=True, exist_ok=True)
    with byte_lock(root / "sync.lock", 1, busy="sync"), tempfile.TemporaryDirectory() as tmp:
        return _exchange(ledger, str(remote), root, Path(tmp))


def _content_stamp(ledger):
    # Skip repeated network downloads and full replays when both sides are identical.
    stamp = hashlib.sha256()
    for path in sorted(ledger.glob("*.jsonl")):
        if path.is_symlink():
            raise SyncError("不能同步符号链接")
        with path.open("rb") as stream:
            stamp.update(hashlib.file_digest(stream, "sha256").digest())
    return stamp.hexdigest()


def _exchange(ledger, remote, root, tmp):
    env = {
        k: v
        for k, v in os.environ.items()
        if k
        not in (
            "GIT_DIR",
            "GIT_WORK_TREE",
            "GIT_INDEX_FILE",
            "GIT_OBJECT_DIRECTORY",
            "GIT_COMMON_DIR",
        )
    }
    env.update(GIT_TERMINAL_PROMPT="0", GCM_INTERACTIVE="never")

    def git(*args, data=None):
        try:
            return subprocess.run(
                [
                    "git",
                    "-c",
                    "core.hooksPath=" + str(tmp / "no-hooks"),
                    "-c",
                    "user.name=Engram sync",
                    "-c",
                    "user.email=engram@localhost",
                    "-c",
                    "http.followRedirects=false",
                    *args,
                ],
                cwd=tmp,
                env=env,
                capture_output=True,
                input=data,
                check=True,
                timeout=45,
            ).stdout
        except (OSError, subprocess.SubprocessError):
            raise SyncError("Git 同步失败，请检查凭据、网络或远端并发更新") from None

    git("init", "--bare", "--quiet")
    base = root / ("base-" + hashlib.sha256(remote.encode()).hexdigest()[:24] + ".json")
    known = json.loads(base.read_text(encoding="utf8")) if base.exists() else {}
    previous = None
    received = {}
    if (
        remote.startswith("https://")
        and git("ls-remote", "--get-url", remote).decode().strip() != remote
    ):
        raise SyncError("检测到 Git 地址重写，请先核对目标地址")
    cache = base.with_suffix(".stamp")
    remote_head = git("ls-remote", "--refs", remote, REF).split()
    if remote_head:
        if known and cache.exists():
            with append_lock(ledger):
                if cache.read_text(encoding="ascii") == remote_head[
                    0
                ].decode() + ":" + _content_stamp(ledger):
                    return {"pulled": 0, "pushed": 0}
        git("fetch", "--no-tags", "--depth=1", remote, REF)
        previous = git("rev-parse", "FETCH_HEAD").decode().strip()
        lines = git("ls-tree", "-r", previous).decode().splitlines()
        if not lines:
            raise SyncError("专用分支内容为空，停止同步")
        incoming = tmp / "incoming"
        incoming.mkdir()
        for line in lines:
            info, _, path = line.partition("\t")
            if not SHARD.fullmatch(path) or not info.startswith("100644 blob "):
                raise SyncError("专用分支包含其他文件，停止同步")
            (incoming / Path(path).name).write_bytes(git("show", previous + ":" + path))
        received = checked(incoming)
    with append_lock(ledger):
        local = checked(ledger)
        local_stamp = _content_stamp(ledger)
    for key, stamp in known.items():
        if any(side.get(key, {}).get("hash") != stamp for side in (received, local)):
            raise SyncError("发现历史删除或改写，已暂停同步，需人工核对")
    if any(received[k] != local[k] for k in received.keys() & local.keys()):
        raise SyncError("相同事件 ID 内容冲突，已保留双方原件")
    merged = {**received, **local}
    if not merged:
        return {"pulled": 0, "pushed": 0}
    candidate = tmp / "candidate"
    candidate.mkdir()
    raw = encode(merged.values())
    (candidate / "events.jsonl").write_bytes(raw.encode())
    checked(candidate)
    added = [event for key, event in received.items() if key not in local]
    pushed = len(merged) - len(received)
    if added:
        patch = encode(added)
        path = ledger / ("sync-" + hashlib.sha256(patch.encode()).hexdigest() + ".jsonl")
        with append_lock(ledger):
            if checked(ledger) != local or path.exists():
                raise SyncError("同步时本机有新写入，请重试")
            atomic_write_text(path, patch)
            local_stamp = _content_stamp(ledger)
    if pushed:
        entries = []
        for path, content in monthly(raw.encode()).items():
            blob = git("hash-object", "-w", "--stdin", data=content).strip()
            entries.append(b"100644 blob " + blob + b"\t" + Path(path).name.encode() + b"\n")
        tree = git("mktree", data=b"".join(entries)).strip()
        top = git("mktree", data=b"040000 tree " + tree + b"\tledger\n").decode().strip()
        parents = ["-p", previous] if previous else []
        commit = (
            git("commit-tree", top, *parents, "-m", "Sync verified Engram events").decode().strip()
        )
        git("push", remote, commit + ":" + REF)
        previous = commit
    atomic_write_text(base, json.dumps({k: v["hash"] for k, v in merged.items()}))
    if previous:
        atomic_write_text(cache, previous + ":" + local_stamp)
    return {"pulled": len(added), "pushed": pushed}
