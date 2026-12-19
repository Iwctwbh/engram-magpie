"""Project identity hints never grant access to an unregistered scope."""

import hashlib
import json
import re
from pathlib import Path
from urllib.parse import urlsplit


def normalize(value):
    value = value.strip().replace("\\", "/").rstrip("/")
    if re.match(r"^[A-Za-z]:/", value):
        return value.casefold()
    if value.startswith("/"):
        return value
    value = re.sub(r"^[^/@:]+@([^/:]+):", r"https://\1/", value)
    if "://" in value:
        url = urlsplit(value)
        value = (url.hostname or "") + url.path
    return value.removesuffix(".git").casefold()


def resolve(routes, *, key="", cwd="", project="", remote="", default="global"):
    matches = []
    for route in routes:
        allowed = not route.keys or key in route.keys
        if (
            not project
            and not remote
            and not cwd
            and route.keys
            and allowed
            and not route.paths
            and not route.remotes
        ):
            matches.append((0, 0, "projects/" + route.project))
        scope = "projects/" + route.project
        if not allowed:
            scope = ""
        if project and project == route.project:
            matches.append((3, 0, scope))
        if remote and normalize(remote) in {normalize(x) for x in route.remotes}:
            matches.append((2, 0, scope))
        path = normalize(cwd)
        for root in route.paths:
            prefix = normalize(root)
            if prefix and (path == prefix or path.startswith(prefix + "/")):
                matches.append((1, len(prefix), scope))
    if matches:
        best = max(matches)[:2]
        winners = {m[2] for m in matches if m[:2] == best}
        if "" in winners:
            raise ValueError("当前 Key 未获该项目授权")
        if len(winners) != 1:
            raise ValueError("项目规则冲突，请检查目录和远端别名")
        return winners.pop()
    return default


def local_project(cwd: Path):
    """Read only local metadata, never inspect remote paths supplied to the server."""
    import subprocess

    cwd = cwd.resolve()
    for root in (cwd, *cwd.parents):
        marker = root / ".memory-project.json"
        if marker.is_file() and not marker.is_symlink() and marker.stat().st_size < 16384:
            data = json.loads(marker.read_text(encoding="utf-8-sig"))
            return {"project": str(data["project_id"]), "cwd": str(cwd)}
        if (root / ".git").exists():
            try:
                out = subprocess.run(
                    ["git", "config", "--get", "remote.origin.url"],
                    cwd=root,
                    capture_output=True,
                    text=True,
                    timeout=2,
                    check=False,
                )
                if out.returncode == 0:
                    return {"remote": normalize(out.stdout), "cwd": str(cwd)}
            except (OSError, subprocess.TimeoutExpired):
                pass
            break
    return {"cwd": str(cwd)}


def history(raw, routes, fallback, sensitive):
    """Parse explicit user messages only. No arbitrary file paths or assistant transcripts."""
    raw = raw.lstrip("\ufeff")
    try:
        doc = json.loads(raw)
        records = doc if isinstance(doc, list) else [doc]
    except json.JSONDecodeError:
        records = [json.loads(line) for line in raw.splitlines() if line.strip()]
    items = []
    skipped = 0
    seen = set()

    def visit(row, meta):
        nonlocal skipped
        if not isinstance(row, dict):
            skipped += 1
            return
        context = dict(meta)
        for field in ("session", "session_id", "sessionId", "cwd", "project", "remote"):
            if isinstance(row.get(field), str):
                context[field] = row[field]
        if isinstance(row.get("messages"), list) or isinstance(row.get("mapping"), dict):
            context["session"] = str(row.get("id") or context.get("session", ""))
            for sub in row.get("messages", []) or list(row.get("mapping", {}).values()):
                visit(sub, context)
            return
        msg = row.get("message") or row.get("payload") or row
        if not isinstance(msg, dict):
            skipped += 1
            return
        if row.get("type") == "session_meta":
            meta.update(session=str(msg.get("id", "")), cwd=str(msg.get("cwd", "")))
            return
        author = msg.get("author", {})
        role = msg.get("role") or (author.get("role") if isinstance(author, dict) else None)
        if msg.get("type") == "user_message":
            role = "user"
        if role != "user" or row.get("isMeta") or row.get("isSidechain") or msg.get("is_meta"):
            skipped += 1
            return
        body = msg.get("content", msg.get("message"))
        if isinstance(body, dict):
            body = body.get("parts")
        if isinstance(body, list):
            body = "\n".join(
                x if isinstance(x, str) else x.get("text", "")
                for x in body
                if isinstance(x, str)
                or (
                    isinstance(x, dict)
                    and x.get("type") in ("input_text", "text")
                    and isinstance(x.get("text"), str)
                )
            )
        text = body.strip() if isinstance(body, str) else ""
        session = (
            context.get("sessionId") or context.get("session_id") or context.get("session", "")
        )
        scope = resolve(
            routes,
            default=fallback,
            **{k: context.get(k, "") for k in ("cwd", "remote", "project")},
        )
        if (
            not text
            or len(text) > 4000
            or sensitive(text)
            or text.startswith(
                (
                    "# AGENTS.md",
                    "<environment_context>",
                    "<permissions instructions>",
                    "[engram-context]",
                    "<system-reminder>",
                )
            )
            or (scope, session, text) in seen
        ):
            skipped += 1
            return
        seen.add((scope, session, text))
        if len(items) >= 500:
            raise ValueError("每批最多 500 条用户发言，请拆分文件")
        items.append(
            {
                "text": text,
                "scope": scope,
                "session": hashlib.sha256(session.encode()).hexdigest() if session else "",
            }
        )

    meta = {}
    for row in records:
        visit(row, meta)
    return {"items": items, "skipped": skipped}
