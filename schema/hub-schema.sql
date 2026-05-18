-- Hub schema: shared by Agent Board CLI and optional dashboards.
-- DB file: configured with AGENT_BOARD_HUB_DB.

PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;

-- 1. Projects: left sidebar navigation
CREATE TABLE IF NOT EXISTS projects (
  slug         TEXT PRIMARY KEY,
  name         TEXT NOT NULL,
  description  TEXT,
  memo         TEXT,
  color        TEXT,
  created_at   TEXT NOT NULL DEFAULT (datetime('now','localtime')),
  updated_at   TEXT NOT NULL DEFAULT (datetime('now','localtime'))
);

-- 2. Cards: upgraded pending.json
CREATE TABLE IF NOT EXISTS cards (
  id                    INTEGER PRIMARY KEY AUTOINCREMENT,
  project_slug          TEXT NOT NULL DEFAULT 'misc' REFERENCES projects(slug),
  -- Non-blocking epic link: children run regardless of parent status; deleting
  -- a parent simply clears the link rather than blocking the delete.
  parent_id             INTEGER REFERENCES cards(id) ON DELETE SET NULL,
  type                  TEXT NOT NULL,
  title                 TEXT NOT NULL,
  status                TEXT NOT NULL DEFAULT 'ready',
  priority              TEXT NOT NULL DEFAULT 'normal',

  suggested_model       TEXT,
  assigned_model        TEXT,
  dispatch_mode         TEXT,

  context               TEXT,
  acceptance            TEXT,
  refs                  TEXT,
  provenance            TEXT,

  spec                  TEXT,
  trigger_context       TEXT,
  result_log            TEXT,
  result_log_full_path  TEXT,
  attempted_by          TEXT,
  source_channel        TEXT,
  discord_message_id    TEXT,

  created_at            TEXT NOT NULL DEFAULT (datetime('now','localtime')),
  updated_at            TEXT NOT NULL DEFAULT (datetime('now','localtime'))
);

CREATE INDEX IF NOT EXISTS idx_cards_project  ON cards(project_slug);
CREATE INDEX IF NOT EXISTS idx_cards_status   ON cards(status);
CREATE INDEX IF NOT EXISTS idx_cards_assigned ON cards(assigned_model, status);
-- idx_cards_parent created in lib/hub-db.ts after parent_id migration runs,
-- so existing DBs that pre-date parent_id don't fail this CREATE INDEX.

-- 3. Discussion thread (multi-agent collaboration record)
CREATE TABLE IF NOT EXISTS card_discussion (
  id        INTEGER PRIMARY KEY AUTOINCREMENT,
  card_id   INTEGER NOT NULL REFERENCES cards(id) ON DELETE CASCADE,
  ts        TEXT NOT NULL DEFAULT (datetime('now','localtime')),
  author    TEXT NOT NULL,
  session   TEXT,
  type      TEXT NOT NULL,
  content   TEXT NOT NULL,
  refs      TEXT
);

CREATE INDEX IF NOT EXISTS idx_discussion_card ON card_discussion(card_id, ts);

-- 4. Card dependency edges (preserve existing depends_on graph)
CREATE TABLE IF NOT EXISTS card_dependencies (
  card_id     INTEGER NOT NULL REFERENCES cards(id) ON DELETE CASCADE,
  depends_on  INTEGER NOT NULL REFERENCES cards(id) ON DELETE CASCADE,
  PRIMARY KEY (card_id, depends_on)
);

-- 5. Durable task worker runs
CREATE TABLE IF NOT EXISTS worker_runs (
  id             INTEGER PRIMARY KEY AUTOINCREMENT,
  card_id        INTEGER NOT NULL REFERENCES cards(id) ON DELETE CASCADE,
  lease_id       TEXT NOT NULL UNIQUE,
  dispatch_mode  TEXT NOT NULL,
  role           TEXT,
  mode_name      TEXT,
  project_slug   TEXT,
  chain_id       TEXT,
  parent_id      INTEGER REFERENCES cards(id) ON DELETE SET NULL,
  session_key    TEXT,
  provider       TEXT,
  model          TEXT,
  status         TEXT NOT NULL,
  pid            INTEGER,
  started_at     TEXT NOT NULL,
  heartbeat_at   TEXT,
  timeout_at     TEXT NOT NULL,
  finished_at    TEXT,
  log_path       TEXT,
  transcript_path TEXT,
  stdout_path    TEXT,
  stderr_path    TEXT,
  jsonl_path     TEXT,
  final_assistant_message_path TEXT,
  handoff_block_path TEXT,
  provider_thread_id TEXT,
  transcript_baseline_offset INTEGER,
  handoff_status TEXT,
  handoff_role   TEXT,
  handoff_verdict TEXT,
  handoff_json   TEXT,
  handoff_error  TEXT,
  result_summary TEXT,
  error_summary  TEXT,
  created_at     TEXT NOT NULL DEFAULT (datetime('now','localtime')),
  updated_at     TEXT NOT NULL DEFAULT (datetime('now','localtime'))
);

CREATE INDEX IF NOT EXISTS idx_worker_runs_card ON worker_runs(card_id);
CREATE INDEX IF NOT EXISTS idx_worker_runs_status ON worker_runs(status, heartbeat_at);
CREATE INDEX IF NOT EXISTS idx_worker_runs_lease ON worker_runs(lease_id);
CREATE INDEX IF NOT EXISTS idx_worker_runs_mode ON worker_runs(mode_name, status);
CREATE INDEX IF NOT EXISTS idx_worker_runs_session_key ON worker_runs(session_key);
CREATE INDEX IF NOT EXISTS idx_worker_runs_project ON worker_runs(project_slug);
CREATE INDEX IF NOT EXISTS idx_worker_runs_chain ON worker_runs(chain_id);

-- 6. Roadmap runner v1: schema and dry-run/status data.
CREATE TABLE IF NOT EXISTS roadmaps (
  id                    INTEGER PRIMARY KEY AUTOINCREMENT,
  slug                  TEXT NOT NULL UNIQUE,
  title                 TEXT NOT NULL,
  parent_card_id        INTEGER NOT NULL REFERENCES cards(id) ON DELETE CASCADE,
  status                TEXT NOT NULL DEFAULT 'draft'
                          CHECK(status IN ('draft','active','paused','needs_human','completed','cancelled')),
  current_slice_id      INTEGER,
  max_auto_advances_per_run INTEGER NOT NULL DEFAULT 1
                          CHECK(max_auto_advances_per_run BETWEEN 0 AND 20),
  auto_advances_used_in_run INTEGER NOT NULL DEFAULT 0,
  run_token             TEXT,
  requires_human_approval_after_each_slice INTEGER NOT NULL DEFAULT 0
                          CHECK(requires_human_approval_after_each_slice IN (0,1)),
  advance_lock_version  INTEGER NOT NULL DEFAULT 0,
  created_by            TEXT,
  created_at            TEXT NOT NULL DEFAULT (datetime('now','localtime')),
  updated_at            TEXT NOT NULL DEFAULT (datetime('now','localtime')),
  started_at            TEXT,
  completed_at          TEXT,
  paused_at             TEXT,
  result_summary        TEXT
);

CREATE INDEX IF NOT EXISTS idx_roadmaps_parent_card ON roadmaps(parent_card_id);
CREATE INDEX IF NOT EXISTS idx_roadmaps_status ON roadmaps(status);

CREATE TABLE IF NOT EXISTS roadmap_slices (
  id                    INTEGER PRIMARY KEY AUTOINCREMENT,
  roadmap_id            INTEGER NOT NULL REFERENCES roadmaps(id) ON DELETE CASCADE,
  slice_order           INTEGER NOT NULL,
  slug                  TEXT NOT NULL,
  title                 TEXT NOT NULL,
  spec                  TEXT NOT NULL,
  acceptance            TEXT,
  status                TEXT NOT NULL DEFAULT 'pending'
                          CHECK(status IN ('pending','ready','running','needs_human','passed','failed','skipped','cancelled')),
  chain_id              TEXT NOT NULL UNIQUE,
  parent_card_id        INTEGER NOT NULL REFERENCES cards(id) ON DELETE CASCADE,
  first_card_id         INTEGER REFERENCES cards(id) ON DELETE SET NULL,
  last_card_id          INTEGER REFERENCES cards(id) ON DELETE SET NULL,
  dispatch_mode_override TEXT
                          CHECK(dispatch_mode_override IS NULL OR dispatch_mode_override IN (
                            'codex_direct','subagent_sonnet','subagent_opus','subagent_haiku',
                            'agent_opus','agent_sonnet','agent_gpt_5_5','agent_gpt_5_3_codex',
                            'gemini','inline'
                          )),
  depends_on_slice_ids_json TEXT NOT NULL DEFAULT '[]',
  blocked_reason       TEXT,
  requires_human_approval_before_start INTEGER NOT NULL DEFAULT 0
                          CHECK(requires_human_approval_before_start IN (0,1)),
  human_approved_at    TEXT,
  human_approved_by    TEXT,
  started_at           TEXT,
  completed_at         TEXT,
  created_at           TEXT NOT NULL DEFAULT (datetime('now','localtime')),
  updated_at           TEXT NOT NULL DEFAULT (datetime('now','localtime')),
  UNIQUE(roadmap_id, slice_order),
  UNIQUE(roadmap_id, slug)
);

CREATE INDEX IF NOT EXISTS idx_roadmap_slices_roadmap_order ON roadmap_slices(roadmap_id, slice_order);
CREATE INDEX IF NOT EXISTS idx_roadmap_slices_status ON roadmap_slices(status);
CREATE INDEX IF NOT EXISTS idx_roadmap_slices_chain ON roadmap_slices(chain_id);

CREATE TABLE IF NOT EXISTS roadmap_events (
  id                    INTEGER PRIMARY KEY AUTOINCREMENT,
  roadmap_id            INTEGER NOT NULL REFERENCES roadmaps(id) ON DELETE CASCADE,
  slice_id              INTEGER REFERENCES roadmap_slices(id) ON DELETE SET NULL,
  event_type            TEXT NOT NULL,
  source_card_id        INTEGER REFERENCES cards(id) ON DELETE SET NULL,
  source_chain_id       TEXT,
  details_json          TEXT NOT NULL DEFAULT '{}',
  created_at            TEXT NOT NULL DEFAULT (datetime('now','localtime'))
);

CREATE INDEX IF NOT EXISTS idx_roadmap_events_roadmap ON roadmap_events(roadmap_id, created_at);
CREATE INDEX IF NOT EXISTS idx_roadmap_events_slice ON roadmap_events(slice_id, created_at);
CREATE INDEX IF NOT EXISTS idx_roadmap_events_chain ON roadmap_events(source_chain_id);

-- 7. Agent role -> mode registry.
-- Role controls bootstrap/routing. Mode controls provider/model/session identity.
CREATE TABLE IF NOT EXISTS agent_role_modes (
  role                  TEXT PRIMARY KEY,
  mode_name             TEXT NOT NULL,
  provider              TEXT NOT NULL CHECK(provider IN ('claude','codex')),
  model                 TEXT NOT NULL,
  bootstrap_template_id TEXT NOT NULL,
  allowed_verdicts_json TEXT NOT NULL,
  routing_rules_json    TEXT NOT NULL,
  enabled               INTEGER NOT NULL DEFAULT 1,
  created_at            TEXT NOT NULL DEFAULT (datetime('now','localtime')),
  updated_at            TEXT NOT NULL DEFAULT (datetime('now','localtime'))
);

CREATE INDEX IF NOT EXISTS idx_agent_role_modes_mode ON agent_role_modes(mode_name);
CREATE INDEX IF NOT EXISTS idx_agent_role_modes_enabled ON agent_role_modes(enabled);

-- 8. Agent mode session registry.
-- Session identity is task-day:<Asia/Taipei date>:<mode_name>.
CREATE TABLE IF NOT EXISTS agent_mode_sessions (
  session_key        TEXT PRIMARY KEY,
  session_scope      TEXT NOT NULL DEFAULT 'daily-tpe',
  session_window     TEXT NOT NULL,
  mode_name          TEXT NOT NULL,
  provider           TEXT NOT NULL CHECK(provider IN ('claude','codex')),
  model              TEXT NOT NULL,
  session_id         TEXT,
  session_status     TEXT NOT NULL DEFAULT 'new',
  created_at         TEXT NOT NULL DEFAULT (datetime('now','localtime')),
  updated_at         TEXT NOT NULL DEFAULT (datetime('now','localtime')),
  last_seen_at       TEXT,
  lock_owner_run_id  TEXT,
  lock_owner_card_id INTEGER REFERENCES cards(id) ON DELETE SET NULL,
  lock_acquired_at   TEXT,
  lock_heartbeat_at  TEXT,
  lock_expires_at    TEXT,
  active_card_id     INTEGER REFERENCES cards(id) ON DELETE SET NULL,
  active_run_id      TEXT
);

CREATE INDEX IF NOT EXISTS idx_agent_mode_sessions_mode_window ON agent_mode_sessions(mode_name, session_window);
CREATE INDEX IF NOT EXISTS idx_agent_mode_sessions_lock_owner ON agent_mode_sessions(lock_owner_run_id);
CREATE INDEX IF NOT EXISTS idx_agent_mode_sessions_status ON agent_mode_sessions(session_status);

-- 9. Agent mode session rollover/reset event history.
CREATE TABLE IF NOT EXISTS agent_mode_session_events (
  id                  INTEGER PRIMARY KEY AUTOINCREMENT,
  session_key         TEXT NOT NULL,
  mode_name           TEXT NOT NULL,
  run_id              TEXT,
  card_id             INTEGER REFERENCES cards(id) ON DELETE SET NULL,
  event_type          TEXT NOT NULL,
  previous_session_id TEXT,
  new_session_id      TEXT,
  details_json        TEXT NOT NULL DEFAULT '{}',
  created_at          TEXT NOT NULL DEFAULT (datetime('now','localtime'))
);

CREATE INDEX IF NOT EXISTS idx_agent_mode_session_events_session ON agent_mode_session_events(session_key, created_at);
CREATE INDEX IF NOT EXISTS idx_agent_mode_session_events_mode ON agent_mode_session_events(mode_name, created_at);
CREATE INDEX IF NOT EXISTS idx_agent_mode_session_events_run ON agent_mode_session_events(run_id);

-- Seed projects (idempotent — only inserts if slug missing)
INSERT OR IGNORE INTO projects (slug, name, description, color) VALUES
  ('agent-board',     'Agent Board',     'Core task board and worker coordination', '#dc2626'),
  ('ops',             'Operations',      'Automation, maintenance, and runbooks',   '#2563eb'),
  ('integrations',    'Integrations',    'Optional adapters and external systems',  '#7c3aed'),
  ('research',        'Research',        'Research and analysis workflows',         '#16a34a'),
  ('maintenance',     'Maintenance',     'Dependency updates and security fixes',   '#ea580c'),
  ('apps',            'Apps',            'Application development work',            '#06c755'),
  ('misc',            'Misc',            'Unclassified cards',                      '#6b7280');

-- Seed built-in role -> mode mappings. Existing local edits win.
INSERT OR IGNORE INTO agent_role_modes (
  role, mode_name, provider, model, bootstrap_template_id,
  allowed_verdicts_json, routing_rules_json
) VALUES
  ('A',     'agent_gpt_5_5',       'codex',  'gpt-5.5',       'agent_board_default', '["ready_for_review","needs_human","blocked","failed"]', '{}'),
  ('A_FIX', 'agent_gpt_5_5',       'codex',  'gpt-5.5',       'agent_board_default', '["ready_for_review","needs_human","blocked","failed"]', '{}'),
  ('B',     'agent_opus',          'claude', 'opus',          'agent_board_default', '["ready_for_review","needs_human","blocked","failed"]', '{}'),
  ('C',     'agent_gpt_5_3_codex', 'codex',  'gpt-5.3-codex', 'agent_board_default', '["ready_for_review","needs_human","blocked","failed"]', '{}');
