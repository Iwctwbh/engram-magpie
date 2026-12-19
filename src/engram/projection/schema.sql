-- v3 DDL v2 (review §9): materializes the hot query dimensions that
-- previously lived only inside payload_json — event subjects, evidence
-- links, and physical ledger locations. v2 also EXCLUDES memory_fts from
-- the logical state hash (a derived index must not flip state identity
-- on a SQLite upgrade) and versions the projection via replay_meta.
-- v1: adds receipt-derived usage counters (usage_count/adopted,
-- ADR 0013 layer semantics: usage -> observation, adoption -> reinforcement).
-- v0: memory-model.md field list verbatim (generated-column promotion
-- is on demand; JSON payload is the fallback home for un-promoted keys).

CREATE TABLE IF NOT EXISTS memory_nodes (
  memory_id       TEXT PRIMARY KEY,
  type            TEXT NOT NULL CHECK (type IN ('fact','preference','rule','decision','state','task','experience','reflection','code_change','procedure')),
  scope           TEXT,
  source          TEXT,
  text            TEXT NOT NULL,
  level           TEXT NOT NULL DEFAULT 'normal' CHECK (level IN ('locked','core','normal')),
  status          TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active','disputed','superseded','expired','retracted','forgotten')),
  confidence      REAL CHECK (confidence BETWEEN 0.0 AND 1.0),
  importance      REAL CHECK (importance BETWEEN 0.0 AND 1.0),
  affect          REAL CHECK (affect BETWEEN -1.0 AND 1.0),
  valid_from      TEXT,
  valid_until     TEXT,
  recorded_at     TEXT,
  sequence        INTEGER,
  semantic_key    TEXT,
  last_recalled_at TEXT,
  recall_count    INTEGER NOT NULL DEFAULT 0 CHECK (recall_count >= 0),
  usage_count     INTEGER NOT NULL DEFAULT 0 CHECK (usage_count >= 0),
  adopted         INTEGER NOT NULL DEFAULT 0 CHECK (adopted IN (0, 1)),
  payload_json    TEXT NOT NULL,
  CHECK (type NOT IN ('rule','preference','procedure') OR
         (semantic_key IS NOT NULL AND length(trim(semantic_key)) > 0))
);

-- rule-like types require a stable semantic key (ADR 0009). Uniqueness
-- applies to the ACTIVE holder only: disputed claimants coexist while the
-- conflict is unresolved, and retired memories release the key.
CREATE UNIQUE INDEX IF NOT EXISTS idx_rule_semantic_key
  ON memory_nodes(semantic_key)
  WHERE semantic_key IS NOT NULL
    AND type IN ('rule','preference','procedure')
    AND status = 'active';

-- hot-view covering index (memory-model.md physical layout)
CREATE INDEX IF NOT EXISTS idx_nodes_covering ON memory_nodes(status, scope, sequence);

CREATE TABLE IF NOT EXISTS memory_edges (
  src         TEXT NOT NULL,
  dst         TEXT NOT NULL,
  relation    TEXT NOT NULL,
  weight      REAL CHECK (weight BETWEEN 0.0 AND 1.0),
  confidence  REAL CHECK (confidence BETWEEN 0.0 AND 1.0),
  valid_from  TEXT,
  valid_until TEXT,
  payload_json TEXT NOT NULL,
  PRIMARY KEY (src, dst, relation)
);

CREATE TABLE IF NOT EXISTS memory_events (
  event_id     TEXT PRIMARY KEY,
  parents_json TEXT NOT NULL,
  kind         TEXT NOT NULL,
  ts           TEXT NOT NULL,
  actor        TEXT,
  payload_hash TEXT NOT NULL,
  payload_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_events_kind_ts
  ON memory_events(kind, ts, event_id);

CREATE INDEX IF NOT EXISTS idx_edges_relation_src_dst
  ON memory_edges(relation, src, dst);

CREATE TABLE IF NOT EXISTS memory_evidence (
  evidence_id TEXT PRIMARY KEY,
  kind        TEXT,
  locator     TEXT,
  note        TEXT,
  digest      TEXT,
  created_at  TEXT,
  payload_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS memory_assets (
  digest      TEXT PRIMARY KEY,
  ref         TEXT,
  media_type  TEXT,
  caption     TEXT,
  meaning     TEXT,
  created_at  TEXT,
  payload_json TEXT NOT NULL
);

-- r3 §6.2 (PLAN-file-image-memory): explicit memory->asset links. The
-- generic `attached_to` relation cannot carry this: edges require both
-- endpoints to be memory ids (invariants). v2 asset fields stay in
-- payload_json — no new memory_assets columns, so old ledgers replay to
-- byte-identical rows (asset/2 lives in the payload alone).
CREATE TABLE IF NOT EXISTS memory_asset_links (
  memory_id   TEXT NOT NULL,
  digest      TEXT NOT NULL,
  role        TEXT NOT NULL DEFAULT 'evidence'
              CHECK (role IN ('evidence','illustration','source','output')),
  ordinal     INTEGER NOT NULL DEFAULT 0,
  caption     TEXT,
  payload_json TEXT NOT NULL,
  PRIMARY KEY (memory_id, digest, role)
);

CREATE INDEX IF NOT EXISTS idx_asset_link_reverse
  ON memory_asset_links(digest, memory_id);

CREATE TABLE IF NOT EXISTS replay_meta (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

-- v2 (§9.1): which memories an event touches, derived deterministically
-- from payloads at replay time. Replaces the receipt/scoring/drill/events
-- full-table payload_json scans with indexed lookups. Roles: 'subject'
-- (memory_id of an upsert/receipt/change), 'target' (supersede), 'src'/
-- 'dst' (edge endpoints).
CREATE TABLE IF NOT EXISTS memory_event_subjects (
  event_id   TEXT NOT NULL,
  memory_id  TEXT NOT NULL,
  role       TEXT NOT NULL CHECK (role IN ('subject','target','src','dst')),
  PRIMARY KEY (event_id, memory_id, role)
);

CREATE INDEX IF NOT EXISTS idx_event_subject_memory
  ON memory_event_subjects(memory_id, event_id);

-- v2 (§9.2): memory -> evidence links with payload ordinal preserved, so
-- evidence closure, authority scoring, and reverse lookup ("which
-- memories does this evidence support") are one indexed query.
CREATE TABLE IF NOT EXISTS memory_evidence_links (
  memory_id   TEXT NOT NULL,
  evidence_id TEXT NOT NULL,
  ordinal     INTEGER NOT NULL,
  PRIMARY KEY (memory_id, evidence_id)
);

CREATE INDEX IF NOT EXISTS idx_evidence_link_reverse
  ON memory_evidence_links(evidence_id, memory_id);

-- v2 (§13.3): physical provenance of every event — chunk, 1-based line,
-- and byte offset of the line start. Machine-local derived data: rebuilt
-- by replay, never part of the logical state hash, and the honest anchor
-- for drill-down raw-line reads and per-chunk counts.
CREATE TABLE IF NOT EXISTS ledger_locations (
  event_id    TEXT PRIMARY KEY,
  chunk       TEXT NOT NULL,
  line        INTEGER NOT NULL,
  byte_offset INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_locations_chunk
  ON ledger_locations(chunk, line);

-- trigram tokenizer: substring recall for CJK and multi-word queries
-- (requires SQLite >= 3.34)
CREATE VIRTUAL TABLE IF NOT EXISTS memory_fts USING fts5(text, memory_id UNINDEXED, tokenize='trigram');

-- P1 deterministic projection views (zero stored rows; layer-contract.md).
-- v_dedup: exact-normalized-text collapse with counts — the "3 rows" over
-- N duplicate facts; semantic paraphrase grouping is dream-stage work.
CREATE VIEW IF NOT EXISTS v_dedup AS
SELECT lower(trim(text)) AS norm_text,
       count(*)          AS cnt,
       min(memory_id)    AS first_id,
       group_concat(memory_id) AS member_ids,
       max(text)         AS sample_text,
       max(recorded_at)  AS last_seen
FROM memory_nodes
WHERE status IN ('active', 'disputed')
GROUP BY lower(trim(text));

-- v_recent_resolutions: canonical state-change events (dream feedback path
-- and human corrections), newest first.
CREATE VIEW IF NOT EXISTS v_recent_resolutions AS
SELECT ts, kind,
       coalesce(json_extract(payload_json, '$.target'),
                json_extract(payload_json, '$.memory_id')) AS target,
       json_extract(payload_json, '$.reason') AS reason
FROM memory_events
WHERE kind IN ('supersede', 'status_change', 'level_change')
ORDER BY ts DESC;
