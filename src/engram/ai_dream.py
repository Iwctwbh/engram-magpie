"""Compatibility facade (P3a): canonical home is engram.dream.ai_client /
ai_enhance. Re-exports the legacy engram.ai_dream surface; new code should
import the dream package directly.
"""
from engram.dream.ai_client import (
    MAX_ATTEMPTS,
    MAX_RETRY_WAIT_SECONDS,
    MAX_TOTAL_RETRY_WAIT_SECONDS,
    AIError,
    AIProtocolError,
    AITransportError,
    StopRequested,
    bounded_retry,
    chat,
    configured,
    from_file,
)
from engram.dream.ai_enhance import (
    ADJUDICATION_VERSION,
    FAIL_FALLBACK_PREFIX,
    MAX_CONSECUTIVE_FAILURES,
    MAX_GROUP_BYTES,
    OVERSIZE_FALLBACK_REASON,
    PROMPT,
    REVIEW_PROMPT,
    STOP_FALLBACK_REASON,
    VALIDATOR_VERSION,
    _strategy,
    enhance,
    strategy_of,
)

__all__ = [
    "ADJUDICATION_VERSION",
    "FAIL_FALLBACK_PREFIX",
    "MAX_ATTEMPTS",
    "MAX_CONSECUTIVE_FAILURES",
    "MAX_GROUP_BYTES",
    "MAX_RETRY_WAIT_SECONDS",
    "MAX_TOTAL_RETRY_WAIT_SECONDS",
    "OVERSIZE_FALLBACK_REASON",
    "PROMPT",
    "REVIEW_PROMPT",
    "STOP_FALLBACK_REASON",
    "VALIDATOR_VERSION",
    "AIError",
    "AIProtocolError",
    "AITransportError",
    "StopRequested",
    "_strategy",
    "bounded_retry",
    "chat",
    "configured",
    "enhance",
    "from_file",
    "strategy_of",
]
