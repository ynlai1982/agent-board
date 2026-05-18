# Operator Notes

Common commands:

```bash
python3 scripts/agent-board.py task-card list ready
python3 scripts/agent-board.py task-card ready-next
python3 scripts/agent-board.py ready-dispatcher --receipt
python3 scripts/agent-board.py task-card worker-status 10
python3 scripts/agent-board.py task-card sync-report --json
python3 scripts/agent-board.py task-card-supervisor report --json
```

Recommended environment variables:

```bash
export AGENT_BOARD_HUB_DB="$HOME/.local/share/agent-board/hub.db"
export AGENT_BOARD_HUB_SCHEMA="$PWD/schema/hub-schema.sql"
export TASK_CHAIN_REVIEW_MODE="always-opus"
```

Keep runtime databases, logs, transcripts, and environment files out of git.
The included `.gitignore` excludes the usual local state paths.
