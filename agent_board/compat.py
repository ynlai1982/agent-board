"""Compatibility manifest for Agent Board script entrypoints."""

from __future__ import annotations

from pathlib import Path
from typing import Dict

LEGACY_ENTRYPOINTS: Dict[str, str] = {
    "task-card": "scripts/task-card.py",
    "task-worker": "scripts/task-worker.py",
    "task-chain": "scripts/task-chain.py",
    "ready-dispatcher": "scripts/ready-dispatcher.py",
    "roadmap-runner": "scripts/roadmap-runner.py",
}


def legacy_entrypoint_path(root: Path, name: str) -> Path:
    if name not in LEGACY_ENTRYPOINTS:
        raise KeyError(f"unknown legacy entrypoint: {name}")
    return Path(root) / LEGACY_ENTRYPOINTS[name]


def describe_boundary() -> Dict[str, str]:
    return {
        "package": "agent_board",
        "source_of_truth": "hub.db owned by Agent Board core",
        "legacy_cache": "pending.json remains a legacy cache/export only",
        "adapter_role": "Optional adapters post or edit external notifications",
        "legacy_entrypoints": ", ".join(sorted(LEGACY_ENTRYPOINTS)),
    }
