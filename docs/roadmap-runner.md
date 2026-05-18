# Roadmap Runner

The roadmap runner sequences a larger project as ordered slices. Each slice can
start a task-chain, wait for validation, and then advance to the next slice.

Important properties:

- Slice transitions are recorded in SQLite with event history.
- Advance operations use lock/version checks to avoid double-starting a slice.
- Failed next-slice starts are compensated so retries do not create duplicate
  first cards.
- The supervisor loop uses per-invocation budget tracking so one tick cannot
  advance too many slices.

Use:

```bash
python3 scripts/agent-board.py roadmap-runner --help
```
