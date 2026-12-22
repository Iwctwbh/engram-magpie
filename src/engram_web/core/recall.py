"""Resolve a question's read scope without changing the caller's write scope."""

import json
import re
import time
import unicodedata
from dataclasses import dataclass

from . import routing

# Conversational continuity is deliberately narrow. A new unrelated question
# must not inherit whichever project another tab on the device last used.
_FOLLOW = re.compile(
    r"^(?:那[么个]?|所以|然后|还有|它|这个|上述|刚才|之前提到的|继续|具体|详细|用的什么|"
    r"都用了|技术栈呢|怎么部署|不要去找|你知道还是不知道|"
    r"(?:and|what about|how about|tell me more|does it|is it|what (?:does it|is its)|"
    r"how (?:does it|do I|is it)|its|it|this project)\b)", re.IGNORECASE
)
_INTRO = re.compile(
    r"是什么|什么是|什么项目|是干什么|是做什么|介绍|概述|做什么的|什么用途|知道.*吗|你知道还是不知道|"
    r"\b(?:what(?:'s| is)|describe|overview|tell me about|what does)\b", re.IGNORECASE
)
_CURRENT = re.compile(r"(?:这个|该|本|当前|此)(?:项目|仓库)|\b(?:this|current) (?:project|repo)\b", re.IGNORECASE)
_WORD = re.compile(r"[a-z0-9]+(?:[._-][a-z0-9]+)*")
_GENERIC = {"crm", "erp", "api", "sql", "http", "ssh", "web", "app", "sdk", "ui", "ide"}


@dataclass
class Plan:
    scopes: list[str]
    prefixes: tuple[str, ...] = ()
    topic: str = ""
    via: str = ""
    intro: bool = False

    def belongs(self, scope):
        return any(scope == root or scope.startswith(root + "/") for root in self.prefixes)


def _tokens(text):
    # Match whole identifiers, not arbitrary substrings. Accept the spelling
    # variants "ExampleDesk", "example-desk" and "Example Desk".
    text = unicodedata.normalize("NFKC", text).casefold()
    words = list(_WORD.finditer(text))
    for i, word in enumerate(words):
        value = word.group()
        yield routing._tag(value)
        for next_word in words[i + 1:i + 3]:
            if not text[word.end():next_word.start()].isspace():
                break
            value += next_word.group()
            word = next_word
            yield routing._tag(value)


def _matches(text, names, aliases, blocked):
    # A pasted source file, path or tool transcript is not an explicit
    # question about every project identifier appearing in it.
    if (len(text) > 500 or "```" in text or text.lstrip().startswith(("<", "# AGENTS.md", "[engram-"))
            or re.search(r"(?:[a-zA-Z]:[\\/]|://|(?:^|\s)/[^ ]+/)", text)):
        return {""}
    tags = set(_tokens(text))
    lower = unicodedata.normalize("NFKC", text).casefold()
    matches = set()
    for name in names:
        if name.casefold().startswith("ws-") or not routing._ID.fullmatch(name):
            continue
        tag = routing._tag(name)
        if not tag or tag in _GENERIC:
            continue
        if tag not in tags and not (not name.isascii() and routing._mentioned(name.casefold(), [lower])):
            continue
        if not routing._valid_tag(name):
            continue
        owner = aliases.get(name, name)
        # A collision or a restricted spelling cannot become a looser match.
        if tag in blocked or routing._tag(owner) in blocked:
            return {""}
        matches.add(owner)
    return matches


def _directory(center, opt):
    with center.db() as db:
        aliases = routing._aliases(db, opt)
        names = {r[0] for r in db.execute("SELECT project FROM project_profiles")}
    names.update(routing._ledger_projects(center, active=True))
    names.update(r.project for r in opt.routes)
    names.update(aliases)
    names.update(aliases.values())
    blocked = {routing._tag(p) for p in routing.restricted(opt)}
    return names, aliases, blocked


def is_topic_question(center, opt, text, current):
    if not (_INTRO.search(text) or "?" in text or "？" in text):
        return False
    return bool(_matches(text, *_directory(center, opt)) - {current, ""})


def _topic(center, opt, scope, source, text, previous):
    from .center import digest, sensitive

    names, aliases, blocked = _directory(center, opt)
    matches = _matches(text, names, aliases, blocked)
    follow = len(text) <= 180 and _FOLLOW.search(text.lstrip())
    via = "named"
    sid = source.get("session_digest")
    if not sid and not matches and follow and previous and not sensitive(previous):
        matches = _matches(previous, names, aliases, blocked)
        via = "previous"
    if sid:
        sid = digest(sid, scope, *(source.get(k) for k in
                                 ("gateway_key_id", "device", "workspace", "agent")))
    now = time.monotonic()
    with center.topic_lock:
        topics = center.topics
        if sid:
            last = topics.pop(sid, None)
            if (not matches and follow and last and last[0] > now
                    and last[1] in names and routing._tag(last[1]) not in blocked
                    and routing._tag(aliases.get(last[1], last[1])) not in blocked):
                matches = {aliases.get(last[1], last[1])}
                via = "session"
        if len(matches) != 1 or "" in matches:
            return "", ""
        topic = matches.pop()
        if sid:
            while len(topics) >= 256 or (topics and next(iter(topics.values()))[0] <= now):
                topics.pop(next(iter(topics)))
            topics[sid] = (now + 1800, topic)
    return topic, via


def plan(center, opt, scope, source, text, previous=""):
    if not routing.standard() or (scope != routing.PERSONAL and not scope.startswith(routing.PROJECT)):
        return Plan([scope])
    current = scope.removeprefix(routing.PROJECT) if scope.startswith(routing.PROJECT) else ""
    restricted = current in routing.restricted(opt)
    topic, via = "", ""
    if not restricted:
        routing.restore(center)
        topic, via = _topic(center, opt, scope, source, text, previous)
    # A temporary cross-project lookup must not join the original workspace's
    # provisional records or carry any of its project-specific settings over.
    if topic and topic != current:
        scope = routing.PROJECT + topic
        source = {**source, "workspace": ""}
    scopes = routing.layers(center, opt, scope, source)
    roots = tuple(s for s in scopes if routing.project_part(s) and
                  not routing.project_part(s).startswith("projects/ws-"))
    intro = bool(_INTRO.search(text) and (topic or _CURRENT.search(text)))
    return Plan(scopes, roots, topic or current, via or ("workspace" if current else ""), intro)


def project_roots(project, aliases):
    return (routing.PROJECT + project, *sorted(routing.PROJECT + a for a, p in aliases.items() if p == project))


def focus(items, plan, conn, allowed):
    """For named projects, rank their evidence before loosely related global hits."""
    if not plan or not plan.topic:
        return items
    if not plan.intro and plan.via == "workspace":
        return items
    ranked = [r for r in items if plan.belongs(r.get("scope") or "")]
    # Older project facts often omit the project name entirely. For an
    # introduction only, include a few valid project facts as a fallback.
    if plan.intro and len(ranked) < 5:
        from .center import sensitive

        seen = {r["memory_id"] for r in items}
        for mid, scope, text, payload in conn.execute(
            """SELECT memory_id,scope,text,payload_json FROM memory_nodes
               WHERE status='active' AND scope GLOB 'projects/*'
               AND EXISTS (SELECT 1 FROM json_each(?) WHERE scope=value OR instr(scope,value||'/')=1)
               ORDER BY scope=? DESC,level IN ('core','locked') DESC, importance DESC,confidence DESC,sequence DESC""",
            (json.dumps(plan.prefixes), routing.PROJECT + plan.topic)
        ):
            if mid in allowed and mid not in seen and plan.belongs(scope) and not sensitive(text):
                ranked.append(json.loads(payload))
                if len(ranked) >= 5:
                    break
    return ranked + [r for r in items if not plan.belongs(r.get("scope") or "")]
