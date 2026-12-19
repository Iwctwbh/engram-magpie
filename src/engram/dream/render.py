"""Memory.md rendering from a Dream package."""
from __future__ import annotations

from .thresholds import ALGORITHM_VERSION

# ------------------------------------------------------------ rendering

def render_memory_md(pkg: dict, hot: list[dict]) -> str:
    """Render Memory.md for a package (pure text assembly)."""
    # Legacy package readers retain the old display field; schema 3 keeps
    # full event counts in manifest/pointer provenance instead.
    semantic_events = pkg.get("semantic_event_count",
                              pkg.get("event_count", "?"))
    out = ["# Memory", "",
           (f"> package {pkg['id']} · {ALGORITHM_VERSION}"
            f"+{pkg['embedding']['model_digest']} · watermark"
            f" {semantic_events} semantic events"), "", "## Baseline"]
    for r in pkg["rows"]:
        flag = " ⚠disputed" if r["disputed"] else ""
        out.append(f"- [`{pkg['id']}`]{flag} {r['level']} — {r['text']}")
        out.append(f"  - members: {', '.join(r['membership'])}")
    if pkg["watchlist"]:
        out += ["", "## ⚠ Watchlist (advisory — band, no resolution)"]
        for w in pkg["watchlist"]:
            out.append(f"- {' + '.join(w['members'])} · min_cos "
                       f"{w['min_cos']} · {w['reason']}")
    if pkg.get('ai_adjudication'):
        out += ['', '## AI semantic review (source memories preserved)']
        for decision in pkg['ai_adjudication']['decisions']:
            outcome = decision.get('outcome', 'adjudicated')
            source = decision.get('source')
            suffix = f" · {outcome}" + (f" · {source}" if source else "")
            out.append(f"- {decision['action']} · {decision['reason']}{suffix}")
            if decision.get('synthesized_text'):
                out.append('  - AI synthesis: ' + decision['synthesized_text'])
            out.append('  - sources: ' + ', '.join(decision['evidence_member_ids']))
            if decision.get('artifact_id'):
                out.append('  - artifact: ' + decision['artifact_id'])
    out += ["", "## Hot view (unabsorbed)"]
    out += ([f"- [`{h['id']}`] — {h['text']}" for h in hot] or ["- (empty)"])
    out += [""]
    return "\n".join(out)


