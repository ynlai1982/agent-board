#!/usr/bin/env python3
"""Compatibility wrapper for the package-owned Agent Board task-chain logic."""

from __future__ import annotations

import sys
from pathlib import Path

AGENT_BOARD_ROOT = Path(__file__).resolve().parent.parent
if str(AGENT_BOARD_ROOT) not in sys.path:
    sys.path.insert(0, str(AGENT_BOARD_ROOT))

from agent_board import task_chain as _impl  # noqa: E402
from agent_board.task_chain import *  # noqa: F401,F403,E402

_review_spec = _impl._review_spec
_validation_spec = _impl._validation_spec


def _sync_test_overrides() -> None:
    _impl.TaskCardClient = globals()["TaskCardClient"]


def run_advance(*args, **kwargs):
    _sync_test_overrides()
    return _impl.run_advance(*args, **kwargs)


def main(argv=None) -> int:
    _sync_test_overrides()
    return _impl.main(argv)


if __name__ == "__main__":
    raise SystemExit(main())
