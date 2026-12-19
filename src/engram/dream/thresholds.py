"""Dream v1 consolidation thresholds — the shared tuning constants deepdream
audits against (single source; deepdream used to read them via dream_mod)."""

ALGORITHM_VERSION = "dream-v1-cosine"
K = 4               # top-k neighbourhood size
FULL_SCAN_MAX = 256  # exact pair coverage is cheap at personal-memory scale
FLOOR = 0.60        # candidate floor (below this: not even related)
TH_MERGE = 0.86     # merge equivalence threshold
BAND_LO = 0.75      # uncertainty band lower edge
_LEVEL_ORDER = {"locked": 0, "core": 1, "normal": 2}
_RULE_LIKE = {"rule", "preference", "procedure"}
