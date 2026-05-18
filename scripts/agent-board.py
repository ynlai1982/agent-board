#!/usr/bin/env python3
from __future__ import annotations

import subprocess
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
SCRIPT_DIR = Path(__file__).resolve().parent
LEGACY_SCRIPTS = {
    "task-card": SCRIPT_DIR / "task-card.py",
    "task-chain": SCRIPT_DIR / "task-chain.py",
    "ready-dispatcher": SCRIPT_DIR / "ready-dispatcher.py",
    "task-worker": SCRIPT_DIR / "task-worker.py",
    "roadmap-runner": SCRIPT_DIR / "roadmap-runner.py",
}


def _has_project_arg(args: list[str]) -> bool:
    return any(arg == "--project" or arg.startswith("--project=") for arg in args)


def _with_agent_board_default_project(command: str, args: list[str]) -> list[str]:
    if command == "task-card" and len(args) >= 2 and args[0] == "create" and not _has_project_arg(args):
        return [*args, "--project=agent-board"]
    return args


def build_legacy_command(argv: list[str]) -> list[str]:
    if not argv or argv[0] in {"-h", "--help"}:
        commands = ", ".join(sorted(LEGACY_SCRIPTS))
        raise ValueError(f"usage: agent-board <{commands}> [args...]")
    command = argv[0]
    script = LEGACY_SCRIPTS.get(command)
    if script is None:
        commands = ", ".join(sorted(LEGACY_SCRIPTS))
        raise ValueError(f"unknown agent-board command {command!r}; expected one of: {commands}")
    args = _with_agent_board_default_project(command, argv[1:])
    return [sys.executable, str(script), *args]


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    try:
        cmd = build_legacy_command(argv)
    except ValueError as exc:
        print(exc, file=sys.stderr)
        return 2
    return subprocess.run(cmd).returncode


if __name__ == "__main__":
    raise SystemExit(main())
