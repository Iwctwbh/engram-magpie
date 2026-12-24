"""Evidence boundaries for contextual preferences and instructions."""

import re
import unicodedata

PROMPT = """
For a preference, procedure, rule or decision specific to a feature or action,
include "applies_to":{"target":"exact object","action":"exact action","condition":"exact condition"}.
Use short, exact phrases from the user's quote. Omit an absent condition. For a pronoun
only, "context_quote" may give the shortest exact clause identifying that target/action
from previous_user_turns. Do not borrow a decision or authorization from a past turn.
Use the narrowest applicable project/device layer. Name the target, action and any
qualifications in text. Never turn an exception into standing permission. Do not keep
a blanket claim about skipping review, taking actions or delegating choices to AI.
Omit applies_to for genuine general facts or preferences, e.g. a reply language.
"""

_AUTH = re.compile(
    r"(?:不(?:再)?(?:需要|用|必)|无需|免去|跳过|省略|不用再|不要|自动)(?:逐条|每次|再次|等待|任何|用户|人工|手动|我|再|的|\s){0,6}"
    r"(?:待确认|确认|审批|审核|干预|批准|授权|询问|请示|过问)|"
    r"(?:交给|让|由|希望)?\s*ai\s*(?:自己|直接|自动|分析|判断|自主|来|后|并|做|出|自行|\s){0,9}(?:决定|决策|处理一切)|"
    r"\b(?:without|skip|no|bypass|does not need|don't need)\s+(?:(?:any|manual|human|user|further|explicit)\s+)*"
    r"(?:approval|confirmation|review|intervention|asking)|\b(?:let|have)\s+(?:the )?ai\s+(?:decide|choose)|"
    r"\bai (?:may |can |should |will |to )?(?:decid(?:e|es)|choos(?:e|es))\b|"
    r"\b(?:approval|confirmation|review) (?:is )?(?:not needed|unnecessary|not required)\b",
    re.IGNORECASE,
)
_VAGUE = re.compile(r"(?:用户|我|你|它|这个|那个|事情|所有|任何|一切|操作|任务|决定|判断|处理|确认|审批|审核|"
                    r"人工|自动|功能|系统|问题|流程|ai|user|all|any|everything|task|this|that|review|action|decision)+", re.IGNORECASE)
_UNBOUNDED = re.compile(r"任何(?:事|情况|操作|场景)|一切(?:事|操作)|所有(?:事|操作|场景)|无论什么|"
                        r"\b(?:anything|everything|all actions|all cases)\b", re.IGNORECASE)


def authority(text):
    return bool(_AUTH.search(unicodedata.normalize("NFKC", text or "")))


def _part(value):
    from .center import sensitive
    from .gateway_evidence import MASK

    return (isinstance(value, str) and 2 <= len(value) <= 64 and not sensitive(value)
            and value.strip() == value and MASK not in value
            and not re.search(r"[\r\n【】<>\\]|://|(?:^|\s)/|[\w.-]+@[\w.-]+\.", value))


def bounded(item, quote, fields, text, previous):
    """Do not allow the model to supply paths, identities or inferred permissions."""
    from .gateway_evidence import MASK, reusable

    boundary = item.get("applies_to")
    elevated = authority(text) or authority(fields.get("abstract")) or authority(quote)
    if not boundary:
        if elevated:
            raise ValueError("Missing explicit applicability")
        return text, None
    if not isinstance(boundary, dict):
        raise TypeError("Invalid applicability")
    prior = item.get("context_quote")
    if prior is not None and (not isinstance(prior, str) or not 4 <= len(prior) <= 120
                              or MASK in prior or not reusable(prior, 120) or not any(prior in s for s in previous)):
        raise ValueError("Unsupported earlier context")
    parts = {k: boundary.get(k) for k in ("target", "action")}
    if boundary.get("condition"):
        parts["condition"] = boundary["condition"]
    if any(not _part(t) or (t not in quote and t not in (prior or "")) for t in parts.values()):
        raise ValueError("Unsubstantiated applicability")
    if "condition" in parts and parts["condition"] not in quote:
        raise ValueError("Condition must be current")
    if _VAGUE.fullmatch(parts["target"]) or (elevated and (
            not authority(quote) or _UNBOUNDED.search(text) or _UNBOUNDED.search(quote))):
        raise ValueError("Unbounded delegation")
    header = "【仅限" + " · ".join(parts.values()) + "】"
    if len(header + text) > 500:
        raise ValueError("Bounded observation too long")
    fields["applies_to"] = parts
    fields["abstract"] = (header + fields["abstract"])[:160]
    # Keep a separate collision domain for two features with the same model key.
    from .center import digest

    fields["semantic_key"] += "." + digest(*parts.values())[:12]
    return header + text, prior if any(x not in quote for x in parts.values()) else None


def policy(payload):
    """Derive a non-destructive recall guard for old overbroad machine claims."""
    bounds = payload.get("applies_to")
    if (isinstance(bounds, dict) and all(_part(bounds.get(k)) for k in ("target", "action"))
            and (not bounds.get("condition") or _part(bounds["condition"]))):
        return {k: bounds[k] for k in ("target", "action", "condition") if bounds.get(k)}
    if (payload.get("source") == "ai_judgment" and payload.get("capture_origin") not in ("manual", "mcp")
            and payload.get("level") != "locked" and authority(payload.get("text"))):
        return {}  # Missing context. Retain history, suppress automatic injection.
    return None


def matches(bounds, query, project=""):
    """An embedding match on a generic approval verb alone is insufficient."""
    if not bounds:
        return False
    text = unicodedata.normalize("NFKC", query).casefold()

    def present(phrase, haystack):
        phrase = unicodedata.normalize("NFKC", phrase).casefold()
        if phrase.isascii():
            return bool(re.search(r"(?<![a-z0-9])" + re.escape(phrase) + r"(?![a-z0-9])", haystack))
        return phrase in haystack

    if not present(bounds["target"], text + " " + project.casefold()):
        return False
    if bounds.get("condition") and not present(bounds["condition"], text):
        return False
    # A shared object ("stock") cannot make "check stock" apply to "delete stock".
    return present(bounds["action"], text)
