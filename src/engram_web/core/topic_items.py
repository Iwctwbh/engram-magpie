"""Replay independent, evidence-backed questions inside a single work topic."""

import re

STATES = ("open", "reopen", "resolution")
_GENERIC = re.compile(
    r"还需|待确认|未确认|已确认|已验证|未验证|待验证|已解决|待解决|已通过|通过|完成|重新打开|"
    r"未完成|待处理|仍需|是否|那个|这个|上限$|验收|结果|测试|"
    r"\b(?:pending|open|reopened|resolved|verified|passed|fixed|done|completed|testing|test|"
    r"is|has|have|was|not|been|can|now|issue|needs|still|check|to|in|it|of)\b", re.IGNORECASE)
_UNCERTAIN = re.compile(
    r"[?？]|(?:尚未|未能|没有|没能|仍未|还没|未|不)(?:完成|解决|修复|通过|验证|确认|验收)|"
    r"计划|预计|可能|有待|待验证|待确认|部分完成|还需|尚需|失败|没过|未过|仍存在|"
    r"\b(?:not|never|pending|unverified|maybe|might|could|should|partially|incomplete|"
    r"unresolved|planned|will|isn't|hasn't|failed)\b", re.IGNORECASE)


def key(point):
    from .center import digest

    return "item-" + digest(point["event"], point["source"], point["quote"], point["text"])[:24]


def _terms(text):
    from . import interactions, topics

    return topics.tokens(_GENERIC.sub(" ", interactions.TICKET.sub(" ", text)))[1]


def target(point, items):
    """A ticket identifies the card only. Never fan a change out to sibling items."""
    resolving = point["type"] == "resolution"
    eligible = [item for item in items if (item["type"] != "resolution") == resolving]
    if not eligible:
        return None
    if ref := point.get("item_id"):
        eligible = [x for x in eligible if x["item_id"] == ref]
        if not eligible or point.get("item_rev") != key(eligible[0]):
            return None
    if len(items) == 1:
        return eligible[0]
    # Require discriminating language from the actual citation for multi-item
    # changes. An AI-generated paraphrase cannot provide this evidence.
    words = _terms(point["quote"])
    scores = {x["item_id"]: len(words & _terms(x["subject"])) for x in items}
    high = max(scores.values(), default=0)
    if not high or list(scores.values()).count(high) != 1:
        return None
    return next((x for x in eligible if scores[x["item_id"]] == high), None)


def attach(point, index, existing, visible):
    """Resolve an optional model index into a server-generated, revision-bound link."""
    if point["type"] not in ("resolution", "reopen"):
        return True
    if point["type"] == "resolution" and _UNCERTAIN.search(point["quote"]):
        return False
    if index is not None:
        if type(index) is not int or not 0 <= index < len(visible):
            return False
        item = visible[index]
        point.update(item_id=item["item_id"], item_rev=key(item))
    if existing:
        item = target(point, existing)
        if item:
            point.update(item_id=item["item_id"], item_rev=key(item))
        elif index is not None or point["type"] == "reopen":
            return False
        elif point["type"] == "resolution" and any(x["type"] != "resolution" for x in existing):
            # A vague "done" is not an independent finding.
            return False
    return True


def apply(items, point):
    """Read both legacy unlinked points and explicitly linked updates from JSONL."""
    kind = point["type"]
    if kind == "resolution" and _UNCERTAIN.search(point["quote"]):
        return
    # Later ticket associations may cite an old question again. A repeated
    # citation alone does not reopen an item that has already been resolved.
    if kind == "open" and any(x["subject"] == point["text"] or any(
            h["type"] == "open" and h["quote"] == point["quote"] for h in x["history"]
    ) for x in items.values()):
        return
    old = target(point, list(items.values())) if kind != "open" else None
    if old:
        history = old["history"] + [{k: old[k] for k in ("event", "type", "text", "quote", "source")}]
        items[old["item_id"]] = {**point, "subject": old["subject"], "item_id": old["item_id"],
                                 "history": history}
        return
    if point.get("item_id") or (kind == "resolution" and any(
            x["type"] != "resolution" for x in items.values())):
        return
    if any(x["text"] == point["text"] and x["type"] == kind for x in items.values()):
        return
    uid = key(point)
    items[uid] = {**point, "subject": point["text"], "item_id": uid, "history": []}


def visible(card):
    return [p for p in card["points"] if p["type"] in STATES][:8]


def offer(card):
    return [{"index": i, "subject": x["subject"][:100], "state": x["type"]}
            for i, x in enumerate(visible(card))]
