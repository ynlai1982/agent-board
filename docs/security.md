# Security

Agent Board stores local operational state. Treat runtime databases, worker
logs, transcripts, and environment files as private.

Before publishing or sharing a branch:

```bash
python3 -m unittest discover -s tests
python3 -m py_compile agent_board/*.py scripts/*.py
gitleaks detect --source . --no-git
```

Do not commit:

- Adapter tokens or bot tokens.
- Runtime SQLite databases.
- Worker logs or transcripts.
- Machine-specific absolute paths.
- Private channel, user, or message IDs.

Dependency age checks for update cards are optional in this public version. If
you want that gate, set `AGENT_BOARD_AGE_CHECK_SCRIPT` to an executable checker
that accepts `ecosystem:name@version` and prints JSON with an `eligible` field.
