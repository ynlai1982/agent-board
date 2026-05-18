# Agent Board

Agent Board is a local, SQLite-backed coordination board for agentic work. It
tracks task cards, dependencies, worker leases, A/B/C implementation-review-
validation chains, roadmap slices, and supervisor repair decisions.

This first public version is a GitHub repo only. It is not packaged for PyPI
yet; run the scripts directly from a clone.

## Quick Start

```bash
git clone <repo-url> agent-board
cd agent-board
python3 scripts/agent-board.py --help
python3 scripts/agent-board.py task-card list
```

By default, runtime state is stored at:

```text
~/.local/share/agent-board/hub.db
~/.config/task-dispatch/pending.json
~/.config/task-dispatch/task-sessions.json
```

Override the database or schema path when needed:

```bash
export AGENT_BOARD_HUB_DB="$PWD/.local/hub.db"
export AGENT_BOARD_HUB_SCHEMA="$PWD/schema/hub-schema.sql"
```

## Repository Layout

- `agent_board/`: core Python modules.
- `scripts/agent-board.py`: CLI facade.
- `scripts/task-card.py`: task-card lifecycle commands.
- `scripts/task-chain.py`: A/B/C chain coordinator.
- `scripts/task-worker.py`: worker runner and artifact capture.
- `scripts/roadmap-runner.py`: roadmap slice sequencer.
- `scripts/task-card-supervisor.py`: supervisor report/apply/auto loop.
- `schema/hub-schema.sql`: SQLite schema.
- `docs/`: architecture and operator documentation.
- `tests/`: public-release and smoke guards.

## Public Scope

Included:

- Local task-card lifecycle and dependency tracking.
- Worker leases, heartbeats, and stale-worker reconciliation.
- Provider session locks for shared agent modes.
- A/B/C chain handoff parsing and deterministic advancement.
- Roadmap slice state and supervisor repair policy.
- Optional HTTP notification adapter hooks.

Not included:

- Private bridge/router deployments.
- Local tokens, logs, transcripts, or runtime databases.
- Hosted service assumptions.
- PyPI packaging.

## Verification

```bash
python3 -m unittest discover -s tests
python3 -m py_compile agent_board/*.py scripts/*.py
```

Run `gitleaks` before publishing if it is installed:

```bash
gitleaks detect --source . --no-git
```

## License

MIT. See `LICENSE`.
