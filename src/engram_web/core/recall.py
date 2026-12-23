"""Resolve a question's read scope without changing the caller's write scope."""

import re
import time
import unicodedata
from dataclasses import dataclass
from ipaddress import ip_address

from . import routing

# Some agent maintenance prompts arrive as ordinary user messages. Match the
# actual framing, including excerpts left in older queues, not generic keywords.
# Keep in sync with backgroundPrompt() in the Magpie hook.
_BACKGROUND = re.compile(
    r'^(?:Generate the session title from this JSON array of human messages:\s*\[\s*\{\s*"(?:seq|text)"\s*:'
    r'|Update the session title from this JSON object:\s*\{\s*"(?:currentTitle|messages)"\s*:'
    r'|You are performing a CONTEXT CHECKPOINT COMPACTION\.\s+'
    r'Create a handoff summary for another LLM that will resume the task\.)', re.IGNORECASE
)


def is_background_prompt(text):
    return isinstance(text, str) and bool(_BACKGROUND.match(text.lstrip()))


# Conversational continuity is deliberately narrow. A new unrelated question
# must not inherit whichever project another tab on the device last used.
_FOLLOW = re.compile(
    r"^(?:那[么个]?|所以|然后|还有|它|这个|上述|刚才|之前提到的|继续|具体|详细|用的什么|"
    r"都用了|技术栈呢|怎么部署|你知道还是不知道|"
    r"(?:and|what about|how about|tell me more|does it|is it|what (?:does it|is its)|"
    r"how (?:does it|do I|is it)|its|it|this project)\b)", re.IGNORECASE
)
# A delivery correction asks for the same answer, not a semantic search for
# local files. Match the complete utterance to avoid inheriting a project on
# "不要查本地，今天天气怎么样？". Include common IME variants of 回答.
_NO_TOOLS = (
    r"(?:先)?(?:不用|不要|不必|无需|别)(?:再)?(?:去)?"
    r"(?:查找|查询|查看|搜索|读取|访问|调用|运行|执行|查|搜|找|读|看|用|联网)"
    r"(?:我(?:的)?)?(?:本地|本机|电脑|工作区)?(?:上)?(?:的)?"
    r"(?:文件夹?|资料|代码|目录|工具|命令|浏览器|网络|网页)?(?:了)?"
)
_ANSWER = r"直接(?:回答|回到|回复|告诉|回|说|给)(?:我)?(?:上个问题|刚才的问题|答案|结果)?(?:就行|就好|吧)?"
_REPEAT = re.compile(
    rf"(?:请|麻烦)?你?(?:{_NO_TOOLS}(?:{_ANSWER}|你知道还是不知道)?|{_ANSWER}(?:{_NO_TOOLS})?)"
    r"|(?:please )?(?:(?:just )?answer(?: me)?(?: directly)?|(?:don't|do not|no need to) "
    r"(?:search|look it up|use tools|check local files)(?: just answer(?: me)?)?)", re.IGNORECASE
)


def _answer_only(text):
    clean = re.sub(r"[\s，。！？、,.!?]+", " ", text).strip()
    return bool(_REPEAT.fullmatch(clean if clean.isascii() else clean.replace(" ", "")))


_INTRO = re.compile(
    r"是什么|什么是|什么项目|是干什么|是做什么|介绍|概述|做什么的|什么用途|知道.*吗|你知道还是不知道|"
    r"\b(?:what(?:'s| is)|describe|overview|tell me about|what does)\b", re.IGNORECASE
)
_COMPARE = re.compile(r"(?:那(?:么)?|还有|(?:what about|how about|and)\s+)\s*(.+?)\s*(?:呢)?[?？。!！]*", re.IGNORECASE)
_DETAIL = re.compile(
    r"地址|域名|端口|网址|部署|路径|版本|技术栈|分支|工单|"
    r"(?<![a-z0-9_])(?:ip(?:v[46])?|url|hostname|port|version|branch|deployment)(?![a-z0-9_])", re.IGNORECASE
)


def _introduction(text):
    return bool(_INTRO.search(text) and not _DETAIL.search(text))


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


def _bare_comparison(comparison, matches, names, aliases):
    """Only inherit intent if the whole subject names one known project."""
    if not comparison or len(matches) != 1 or "" in matches:
        return False
    tag = routing._tag(comparison[1])
    return any(routing._tag(name) == tag and aliases.get(name, name) in matches for name in names)


def is_topic_question(center, opt, text, current):
    question = _INTRO.search(text) or "?" in text or "？" in text or address_subject(text)
    comparison = _COMPARE.fullmatch(text.strip()) if len(text) <= 180 else None
    if not (question or comparison):
        return False
    names, aliases, blocked = _directory(center, opt)
    matches = _matches(text, names, aliases, blocked)
    return bool(matches - {current, ""} and (question or _bare_comparison(comparison, matches, names, aliases)))


def _topic(center, opt, scope, source, text, previous):
    from .center import digest, sensitive

    names, aliases, blocked = _directory(center, opt)
    matches = _matches(text, names, aliases, blocked)
    repeat = len(text) <= 180 and _answer_only(text)
    follow = repeat or (len(text) <= 180 and _FOLLOW.search(text.lstrip()))
    intro = _introduction(text)
    # A bare comparison can inherit the question type, never the old scope.
    comparison = _COMPARE.fullmatch(text.strip()) if follow else None
    compared = comparison[1].strip().casefold() if comparison else ""
    if (compared and not matches and _WORD.fullmatch(compared) and routing._valid_tag(compared)
            and compared not in {"this", "that", "deployment", "version", "branch"}):
        follow = False  # A different unknown identifier is not the previous project.
    switch = _bare_comparison(comparison, matches, names, aliases)
    via = "named"
    if not matches and scope == routing.PERSONAL and not source.get("workspace"):
        from .topics import discover

        identified = discover(center, opt, text, aliases, blocked)
        if identified:
            matches, via = {identified}, "evidence"
    sid = source.get("session_digest")
    if (not sid and (not matches or switch) and follow and previous
            and not sensitive(previous) and not is_background_prompt(previous)):
        prior = _matches(previous, names, aliases, blocked)
        if not matches:
            matches, via = prior, "previous"
        if (repeat or switch) and len(prior) == 1 and "" not in prior:
            intro = _introduction(previous)
    if sid:
        sid = digest(sid, scope, *(source.get(k) for k in
                                 ("gateway_key_id", "device", "workspace", "agent")))
    now = time.monotonic()
    with center.topic_lock:
        topics = center.topics
        if sid:
            last = topics.pop(sid, None)
            if ((not matches or switch) and follow and last and last[0] > now
                    and last[1] in names and routing._tag(last[1]) not in blocked
                    and routing._tag(aliases.get(last[1], last[1])) not in blocked):
                if not matches:
                    matches = {aliases.get(last[1], last[1])}
                    via = "session"
                if repeat or switch:
                    intro = last[2]
        if len(matches) != 1 or "" in matches:
            return "", "", False
        topic = matches.pop()
        if sid:
            while len(topics) >= 256 or (topics and next(iter(topics.values()))[0] <= now):
                topics.pop(next(iter(topics)))
            topics[sid] = (now + 1800, topic, intro)
    return topic, via, intro


def plan(center, opt, scope, source, text, previous=""):
    if not routing.standard() or (scope != routing.PERSONAL and not scope.startswith(routing.PROJECT)):
        return Plan([scope])
    current = scope.removeprefix(routing.PROJECT) if scope.startswith(routing.PROJECT) else ""
    restricted = current in routing.restricted(opt)
    topic, via, intro = "", "", False
    if not restricted:
        routing.restore(center)
        topic, via, intro = _topic(center, opt, scope, source, text, previous)
    # A temporary cross-project lookup must not join the original workspace's
    # provisional records or carry any of its project-specific settings over.
    if topic and topic != current:
        scope = routing.PROJECT + topic
        source = {**source, "workspace": ""}
    scopes = routing.layers(center, opt, scope, source)
    if not topic and not current and not source.get("workspace"):
        from .topics import session_scope

        local = session_scope(source, opt)
        if local:
            with center.state.snapshots.lease() as snap:
                if any(c["scope"] == local for c in snap.topics.values()):
                    scopes.append(local)
    roots = tuple(s for s in scopes if routing.project_part(s) and
                  not routing.project_part(s).startswith("projects/ws-"))
    intro = intro or bool(_introduction(text) and _CURRENT.search(text))
    return Plan(scopes, roots, topic or current, via or ("workspace" if current else ""), intro)


def search_query(query, plan):
    if not plan or not plan.topic:
        return query
    if plan.intro and ((plan.via in ("previous", "session") and _answer_only(query))
                       or (plan.via == "named" and not _introduction(query))):
        # Only a validated project name and the intent bit cross turns. The
        # previous raw user message must never go to the embeddings service.
        return f"{plan.topic} 是什么项目？"
    if (plan.via in ("previous", "session") or
            (plan.intro and plan.topic.casefold() not in query.casefold())):
        return (plan.topic + " " + query)[:4000]
    return query


def project_roots(project, aliases):
    return (routing.PROJECT + project, *sorted(routing.PROJECT + a for a, p in aliases.items() if p == project))


def _card(node):
    return {"memory_id": node["id"], **{k: node[k] for k in ("scope", "text", "type", "level", "status")}}


# Only narrow unambiguous questions about one host. A general discussion
# about networking, a pasted address or a comparison keeps normal retrieval.
_ADDRESS = (r"(?:(?<![a-z0-9_])(?:ip(?:v[46])?(?:\s*(?:地址|address))?|url|hostname|address)(?![a-z0-9_])"
            r"|访问地址|管理地址|内网地址|地址|网址|域名|主机名)")
_HOST = r"([a-z][a-z0-9_.-]{1,62}|[一-鿿]{2,12}?)"
_ASK_HOST = re.compile(
    rf"(?:(?:请问|查询|告诉我|查一下)?\s*{_HOST}\s*(?:的)?\s*{_ADDRESS}"
    rf"(?:\s*(?:是|为)?\s*(?:多少|什么|哪个|啥))?|"
    rf"(?:what(?:'s| is)\s+)?(?:the\s+)?{_ADDRESS}\s+(?:of|for)\s+{_HOST})[?？。!！\s]*", re.IGNORECASE
)
_ENDPOINT = re.compile(
    r"(?<![a-z0-9_.-])(?:(?:https?://)?(?:(?P<ip>\d{1,3}(?:\.\d{1,3}){3}|"
    r"\[?(?:[0-9a-f]{0,4}:){2,7}[0-9a-f]{0,4}\]?)|(?:[a-z0-9-]+\.)+[a-z]{2,}))(?![a-z0-9_-]|\.\w)",
    re.IGNORECASE,
)
_LINK = re.compile(
    rf"{_ADDRESS}|内网|外网|公网|局域网|管理|访问|登录|后台|面板|本机|服务器|主机|使用|设置|可以|通过|配置|固定|的|是|为|在|"
    r"""\b(?:the|is|at|uses|address|of|for|on|local|internal|external|host|server|web|ui)\b|[\s:：=><()\[\]'"-]""",
    re.IGNORECASE,
)
_CLUE = re.compile(rf"{_ADDRESS}|\.\d{{1,3}}\b", re.IGNORECASE)


def address_subject(text):
    m = _ASK_HOST.fullmatch(text.strip()) if len(text) <= 140 else None
    subject = (m[1] or m[2]).casefold() if m else ""
    if subject in {"ip", "ipv4", "ipv6", "url", "the", "my", "我的", "这个", "设备", "本机", "机器"}:
        return ""
    return subject


def _linked(name, value, text):
    if value["ip"]:
        try:
            ip_address(value["ip"].strip("[]"))
        except ValueError:
            return False
    start, end = (name.end(), value.start()) if name.start() < value.start() else (value.end(), name.start())
    return 0 <= end - start <= 40 and not _LINK.sub("", text[start:end])


def _addresses(snap, allowed, subject, hits):
    """Prefer directly attributed address literals; never construct an address."""
    from .center import sensitive

    tag = re.compile(r"(?<![a-z0-9_])" + re.escape(subject) + r"(?![a-z0-9_])", re.IGNORECASE)
    ranked = {r["memory_id"]: r for r in hits}
    direct, clues = [], []
    for node in snap.nodes:
        mid = node["id"]
        if mid not in allowed or subject not in node["text"].casefold():
            continue
        text = node["text"]
        names = list(tag.finditer(text))
        if not names or sensitive(text):
            continue
        card = ranked.get(mid) or _card(node)
        # A host may be mentioned alongside a different router or service.
        # Do not promote that neighbour's address to an answer for this host.
        literals = list(_ENDPOINT.finditer(text))
        if any(_linked(name, value, text) for name in names[:12] for value in literals[:12]):
            direct.append(card)
        elif not literals and _CLUE.search(text):
            clues.append(card)
        if len(direct) >= 12:
            break
    return (direct or clues)[:12]


def focus(items, plan, snap, allowed, subject=""):
    """Promote supporting facts only inside the current retrieval allowance."""
    if subject:
        return _addresses(snap, allowed, subject, items)
    if not plan or not plan.topic or (not plan.intro and plan.via == "workspace"):
        return items
    ranked = [r for r in items if plan.belongs(r.get("scope") or "")]
    others = [r for r in items if not plan.belongs(r.get("scope") or "")]
    if plan.intro:
        from .project_overview import evidence

        roots = [root for root in plan.prefixes if root.startswith(routing.PROJECT)]
        rows = evidence(snap, roots, allowed, limit=5, hits=ranked)
        by_id = {r["memory_id"]: r for r in ranked}
        first = [by_id.pop(n["id"], None) or _card(n) for n in rows]
        ranked = first + list(by_id.values())
        # A match on a generic phrase like "是什么" is not evidence for
        # this specific project. Keep older personal facts naming it.
        tags = {routing._tag(root.removeprefix(routing.PROJECT)) for root in roots}
        others = [r for r in others if r.get("level") == "locked" or
                  not tags.isdisjoint(_tokens(r["text"])) or
                  (not plan.topic.isascii() and plan.topic in r["text"])]
    return ranked + others


_FILLER = re.compile(
    r"请问|帮我|告诉我|一下|是什么|什么|多少|怎么|如何|能否|可以|需要|用户|是否|这个|那个|哪个|"
    r"一个|现在|直接|回答|项目|目前|有没有|知道|我们|还是|已经"
)
_STOP = {"and", "the", "which", "what", "how", "about", "where", "your", "can", "you", "this",
         "that", "does", "with", "tell", "please", "for", "project", "have", "from", "are"}


def _anchors(text):
    """Require a shared content word or CJK bigram for optional core cards."""
    words = {word for word in _WORD.findall(text.casefold()) if len(word) >= 3 and word not in _STOP}
    for run in re.findall(r"[一-鿿]+", _FILLER.sub(" ", text)):
        words.update(run[i:i + 2] for i in range(len(run) - 1))
    return words


def with_digest(items, snap, allowed, query, *, focused):
    from .center import sensitive

    # Don't undo targeted ranking with loosely related preferences.
    terms = set() if focused else _anchors(query[:500])
    pins = []
    for mid, level in snap.conn.execute(
        "SELECT memory_id,level FROM memory_nodes WHERE status='active' AND level IN ('core','locked') "
        "ORDER BY level='locked' DESC,sequence DESC"
    ):
        if level == "core" and not terms:
            break
        node = snap.nodes_by_id.get(mid) if mid in allowed else None
        if not node or sensitive(node["text"]):
            continue
        if level == "locked" or not terms.isdisjoint(_anchors(node["text"][:500])):
            pins.append(node)
            if len(pins) == 3:
                break
    by_id = {r["memory_id"]: r for r in items}
    # Give the strongest direct result first use of the token budget.
    first = [by_id.pop(items[0]["memory_id"])] if items else []
    extras = [by_id.pop(n["id"], None) or _card(n) for n in pins
              if not first or n["id"] != first[0]["memory_id"]]
    return first + extras + list(by_id.values())
