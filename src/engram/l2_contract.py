"""Request-local exact aliases and conservative content review protocol."""

import re

from .domain.codec import content_sha256, sha256_joined

VERSION = 2


def digest(value):
    return content_sha256(value)


def item_id(members) -> str:
    """The L2 item identity: ``l2-`` + first 12 hex of the sorted-member
    digest. Builder (dream candidate) and validator (adjudication) MUST
    share this one function — a drift means silent rejection."""
    return "l2-" + sha256_joined(sorted(members))[:12]


def aliases(items):
    ordered = sorted(items, key=lambda item: item["item_id"])
    members = sorted({mid for item in ordered for mid in item["members"]})
    return {
        "items": {f"I{i}": item["item_id"] for i, item in enumerate(ordered, 1)},
        "members": {f"M{i}": mid for i, mid in enumerate(members, 1)},
    }


def anchors(text):
    # Diagnostics only: coverage does not establish entailment or ownership.
    return sorted(
        set(
            re.findall(
                r"\d+(?:[./:-]\d+)*(?:\s*(?:ms|kg|MB|GB|%|天|小时|元))?"
                r"|\b(?:not|never|unless|except|if)\b|不|无|除外|除非|如果|仅|除了",
                text,
                flags=re.IGNORECASE,
            )
        )
    )


def content_review(texts, synthesis):
    members = {}
    for mid, source in sorted(texts.items()):
        members[mid] = {
            "anchors": anchors(source),
            "missing": [a for a in anchors(source) if a.casefold() not in synthesis.casefold()],
            "verbatim_preserved": source in synthesis,
        }
    # Every non-verbatim rewrite needs attributable review, including numeric
    # preservation with reversed polarity, exchanged names and translations.
    return {
        "version": "content-review/1",
        "members": members,
        "review_required": not all(x["verbatim_preserved"] for x in members.values()),
        "review_digest": digest({"texts": texts, "synthesis": synthesis}),
    }


def upgrade_request(request):
    request["request_version"] = VERSION
    request["aliases"] = aliases(request["items"])
    request["policy_checklist"] += [
        "Trace explicit user statements, confirmed decisions and independent evidence separately.",
        "Repeated AI syntheses or copied statements are not independent corroboration.",
        "Check each member: numbers, units, dates, attribution, negation, conditions and exceptions.",
        "Equivalent translations and units require explained review; lexical overlap is not entailment.",
        "On unresolved content loss keep-disputed with no writes; do not supersede source members.",
    ]
    for item in request["items"]:
        item["content_anchors"] = {mid: anchors(text) for mid, text in item["texts"].items()}
    request["request_digest"] = digest(
        {k: v for k, v in request.items() if k not in ("request_digest", "response_schema")}
    )
    schema = request["response_schema"]
    schema["required"].append("request_digest")
    schema["properties"]["request_digest"] = {"const": request["request_digest"]}
    schema["properties"]["decisions"]["items"]["properties"]["content_review"] = {
        "type": "object",
        "required": ["review_digest", "explanation"],
        "properties": {
            "review_digest": {"type": "string"},
            "explanation": {"type": "string", "minLength": 1},
        },
        "additionalProperties": False,
    }
    request["how_to_respond"] = (
        "First run l2-check. Echo request_digest for v2. Exact IDs or request-local aliases are accepted. "
        "Non-verbatim syntheses require content_review with review_digest and an explanation of member attribution, "
        "negation, exceptions and equivalent units/dates. Unresolved issues: keep-disputed and no writes. "
        + request["how_to_respond"]
    )
    # Include the final instructions in the binding.
    request["request_digest"] = digest(
        {k: v for k, v in request.items() if k not in ("request_digest", "response_schema")}
    )
    schema["properties"]["request_digest"]["const"] = request["request_digest"]
    return request
