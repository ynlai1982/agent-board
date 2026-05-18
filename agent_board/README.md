# Agent Board Package

`agent_board` contains the core Python modules for the local coordination
board: card storage, worker leases, task-chain progression, roadmap state,
search, and supervisor repair policies.

The package is intentionally transport-neutral. Chat systems, dashboards, and
cron schedulers should call the CLI or package APIs instead of reaching into the
SQLite schema directly.

Key modules:

- `card_store`: card lifecycle, dependency checks, atomic claim/finish, worker
  heartbeat, discussion rows, and sync metadata.
- `cache_mirror`: optional legacy cache import/export helpers.
- `dispatch`: dispatch modes, role defaults, provider mappings, and display
  labels.
- `hub_db`: idempotent schema setup and migration helpers.
- `search`: SQLite FTS search across cards, discussions, and worker logs.
- `supervisor`: deterministic scanner and conservative auto-repair actions.
- `task_chain`: A/B/C chain state parsing, handoff parsing, review dispatch
  policy, and advance decisions.
- `worker_sessions`: JSON session registry helpers and hub-backed provider
  session locks.
- `discord_adapter` and `discord_sync`: optional notification integration
  helpers. The core board works without them.

Default local state lives under `~/.local/share/agent-board/` unless overridden
with environment variables such as `AGENT_BOARD_HUB_DB` and
`AGENT_BOARD_HUB_SCHEMA`.
