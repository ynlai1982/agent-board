# Architecture

Agent Board separates durable work state from the tools that execute or display
that work.

Core state lives in SQLite:

- `cards`: task cards, status, priority, project, dispatch mode, and metadata.
- `card_dependencies`: dependency edges between cards.
- `worker_runs`: worker leases, heartbeats, artifacts, and handoff summaries.
- `card_discussion`: append-only discussion and state blocks.
- `agent_mode_sessions`: provider session ownership and locks.
- `roadmaps` and `roadmap_slices`: multi-slice rollout state.

The CLI scripts are thin operational entrypoints over package modules in
`agent_board/`. External systems should prefer these entrypoints or stable
package functions instead of direct SQL writes.

Adapters are optional. A chat adapter can post notifications, a dashboard can
read status, and a cron scheduler can dispatch work, but the board remains
usable without any of them.
