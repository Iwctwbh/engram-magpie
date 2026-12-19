"""Bounded RSI v1: receipt evidence -> reproducible consolidation priority.

Unobserved use is unknown, never a negative label. No fact or query parameter
is changed by this report. Explicit as_of also slices the event set itself.
"""
import json
import sqlite3
from datetime import UTC, datetime

from .domain.times import parse_ts
from .ledger import iter_ledger_entries
from .projection.projector import materialize_events
from .query.scoring import effective_half_life, receipt_touches


def report(ledger, as_of=None):
    cutoff = parse_ts(as_of) if isinstance(as_of, str) else as_of
    cutoff = cutoff or datetime.now(UTC)
    if cutoff.tzinfo is None:
        raise ValueError('RSI as_of requires a timezone')
    entries = [e for e, *_ in iter_ledger_entries(ledger) if parse_ts(e['ts']) <= cutoff]
    conn = sqlite3.connect(':memory:')
    materialize_events(entries, conn)
    try:
        touches = receipt_touches(conn)
        # volatility is not a column — it lives in the upsert payload JSON,
        # read the same way query.scoring._row_volatility does.
        rows = conn.execute('SELECT memory_id, recorded_at, payload_json'
                            ' FROM memory_nodes'
                            " WHERE status IN ('active','disputed')"
                            ' ORDER BY memory_id').fetchall()
        details = []
        for mid, recorded, payload_json in rows:
            try:
                volatility = (json.loads(payload_json) or {}).get('volatility', '')
            except (ValueError, TypeError):
                volatility = ''
            history = sorted(touches.get(mid, []))
            recalled = sum(not verified for _, verified in history)
            used = sum(verified for _, verified in history)
            half = effective_half_life(recorded, history, volatility, cutoff)
            last = history[-1][0] if history else recorded
            age = max(0, (cutoff - parse_ts(last)).total_seconds() / 86400) if last else 0
            due = bool(used and age >= half['days'])
            # Exposure without verification deserves review, not a penalty.
            priority = (2 if recalled and not used else 0) + (1 if due else 0)
            details.append({'memory_id': mid, 'recalls': recalled, 'verified_uses': used,
                            'unverified_exposure': bool(recalled and not used),
                            'due_review': due, 'priority': priority,
                            'half_life_days': round(half['days'], 4),
                            'confidence': half['confidence']})
        exposed = [r for r in details if r['recalls']]
        return {'version': 'rsi/1', 'as_of': cutoff.isoformat(),
                'status': 'measured' if exposed else 'insufficient-evidence',
                'memories': len(details), 'exposed_memories': len(exposed),
                'verified_exposed_memories': sum(bool(r['verified_uses']) for r in exposed),
                'verified_exposure_rate': (sum(bool(r['verified_uses']) for r in exposed) / len(exposed)) if exposed else None,
                'unverified_exposures': sum(r['unverified_exposure'] for r in details),
                'due_reviews': sum(r['due_review'] for r in details),
                'parameter_proposal': {'status': 'insufficient-evidence',
                    'reason': 'No query-linked explicit negative labels; retrieval defaults unchanged.'},
                'policy': 'Prioritize unverified exposures, then due reviews; never infer bypass from silence.',
                'details': details}
    finally:
        conn.close()
