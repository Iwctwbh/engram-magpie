"""Resolve a shared *approval* without ever switching the destination ledger/branch.

Global automation and GitHub credentials have different lifetimes. Persist only
a provider reference alongside the approved repo. Never put a token, a branch,
an absolute path or a model configuration in that reference.
"""

import json
from contextlib import contextmanager
from dataclasses import dataclass

from engram.paths import atomic_write_text

from . import cloud, ledger_sync


def follows(center, local):
    return bool(getattr(center.state, "space_id", "") and (
        local.sync_policy == "follow" or local.sync_policy == "auto" and local.inherit_global
    ))


def template(path):
    from .center import Options

    raw = json.loads(path.read_text("utf8"))
    if not isinstance(raw, dict):
        raise ValueError("全局配置无效")  # noqa: TRY004 - invalid persisted JSON value
    origin = raw.pop("_sync", None)
    return Options.model_validate(raw), origin


def _states(center):
    group = getattr(center.state, "sync_group", None)
    if group:
        # Never open another ledger or wait on its worker to resolve credentials.
        return {"local": group.primary, **{uid: a.state for uid, a in group.apps.copy().items()}}
    return {getattr(center.state, "space_id", "") or "local": center.state}


@dataclass(frozen=True)
class Approval:
    repo: str
    source: str = "manual"
    owner: str = ""
    problem: str = ""

    @contextmanager
    def credentials(self, center):
        if self.problem:
            raise ledger_sync.SyncError(self.problem)
        if self.source == "manual" and self.owner:
            state = _states(center).get(self.owner)
            if not state or state.center.get("cloud_repo") != self.repo:
                raise ledger_sync.SyncError("全局手动授权不可用，请在原账本重新确认私库并保存全局设置")
            # Borrow only the credential. The branch, locks, baselines and storage
            # must always use the requesting user's state, including during retries.
            with cloud.for_space(state):
                key = cloud.token()
            with cloud.manual_key(key):
                yield None
            return
        with cloud.credentials(self.source, self.repo) as cfg:
            yield cfg


def resolve(center, opt):
    repo = opt.sync_repo
    local = center.get("cloud_repo") or ""
    if not follows(center, opt) or not repo:
        return Approval(local.removeprefix("magpie:"), "magpie" if local.startswith("magpie:") else "manual")
    try:
        default, origin = template(center.state.global_options_path)
    except (OSError, ValueError):
        return Approval("", problem="全局同步配置不可用，请重新保存全局设置")
    if not default.sync_repo or default.sync_repo != repo:
        return Approval("", problem="全局同步仓库已变化，请刷新后重试")
    if isinstance(origin, dict) and origin.get("repo") == repo:
        if origin.get("source") == "magpie":
            return Approval(repo, "magpie")
        if origin.get("source") == "manual" and isinstance(origin.get("owner"), str) and origin["owner"]:
            return Approval(repo, "manual", origin["owner"])
    elif origin is None:
        # 0.9.x saved only sync_repo in the template. Recover only a proven
        # Magpie binding with that exact target in this gateway. No token guessing.
        if local == repo:
            return Approval(repo)
        for state in _states(center).values():
            if state and state.center.get("cloud_repo") == "magpie:" + repo:
                return Approval(repo, "magpie")
    return Approval("", problem="全局设置缺少此私库的同步授权，请从已连接的账本重新保存全局设置")


def publish(center, options):
    """Only a server-verified target may become a shared destination."""
    data = options.model_dump()
    data.update(inherit_global=False, routes=[], sync_policy="auto")
    if options.sync_repo:
        current = center.options()
        approval = resolve(center, current)
        if (center.fixed_repo() or approval.problem or approval.repo != options.sync_repo
                or current.sync_repo != options.sync_repo):
            raise ValueError("请先在「存储与同步」确认当前私库，不能从表单指定全局同步仓库")
        data["_sync"] = {
            "repo": approval.repo, "source": approval.source,
            "owner": approval.owner or getattr(center.state, "space_id", "") or "local",
        }
    atomic_write_text(center.state.global_options_path, json.dumps(data, ensure_ascii=False, indent=2))
    for state in _states(center).values():
        if state:
            state.center.next_sync = 0
