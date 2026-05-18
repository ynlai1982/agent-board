from __future__ import annotations

import subprocess
import sys
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]

PRIVATE_MARKERS = (
    "/" + "Users" + "/" + "mac_mini",
    "discord" + "-" + "router",
    "Open" + "Claw",
    "open" + "claw",
    "mission" + "-" + "control",
    "shrimp" + "-" + "mission" + "-" + "control",
    "." + "claude",
    "." + "codex",
    "149419533847756801" + "0",
    "127.0.0.1:98" + "7",
    "localhost:98" + "7",
)


def tracked_public_files() -> list[Path]:
    ignored = {".git", "__pycache__", ".pytest_cache", ".mypy_cache", ".ruff_cache"}
    return [
        path
        for path in ROOT.rglob("*")
        if path.is_file()
        and not any(part in ignored for part in path.relative_to(ROOT).parts)
        and path.suffix not in {".pyc", ".pyo"}
    ]


class PublicReleaseTests(unittest.TestCase):
    def test_public_tree_has_no_private_markers(self) -> None:
        offenders: list[str] = []
        for path in tracked_public_files():
            text = path.read_text(encoding="utf-8", errors="ignore")
            for marker in PRIVATE_MARKERS:
                if marker in text:
                    offenders.append(f"{path.relative_to(ROOT)} contains {marker}")
        self.assertEqual(offenders, [])

    def test_required_public_docs_exist(self) -> None:
        for relative in (
            "README.md",
            "docs/architecture.md",
            "docs/task-lifecycle.md",
            "docs/roadmap-runner.md",
            "docs/operators.md",
            "docs/security.md",
            "docs/adapters.md",
        ):
            self.assertTrue((ROOT / relative).is_file(), relative)

    def test_agent_board_cli_help_runs(self) -> None:
        result = subprocess.run(
            [sys.executable, str(ROOT / "scripts" / "agent-board.py"), "--help"],
            cwd=ROOT,
            text=True,
            capture_output=True,
            timeout=10,
        )
        self.assertEqual(result.returncode, 2)
        self.assertIn("usage: agent-board", result.stderr)


if __name__ == "__main__":
    unittest.main()
