from __future__ import annotations

import os
import sqlite3
import subprocess
import sys
import tempfile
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

    def test_task_card_create_without_adapter_env_commits_locally(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            hub_db = tmp_path / "hub.db"
            env = os.environ.copy()
            env.pop("AGENT_BOARD_ADAPTER_TOKEN", None)
            env.pop("AGENT_BOARD_ADAPTER_ENV", None)
            env.update({
                "HOME": str(tmp_path),
                "AGENT_BOARD_HUB_DB": str(hub_db),
            })

            result = subprocess.run(
                [
                    sys.executable,
                    str(ROOT / "scripts" / "task-card.py"),
                    "create",
                    "custom",
                    "fresh install smoke",
                    "normal",
                    "sonnet",
                ],
                cwd=ROOT,
                env=env,
                text=True,
                capture_output=True,
                timeout=10,
            )

            self.assertEqual(result.returncode, 0, result.stderr)
            with sqlite3.connect(hub_db) as conn:
                row = conn.execute(
                    """
                    SELECT COUNT(*) AS cards,
                           MIN(discord_sync_status) AS sync_status,
                           MIN(last_sync_error) AS sync_error
                    FROM cards
                    """
                ).fetchone()
                attempts = conn.execute(
                    "SELECT operation, status, error FROM discord_sync_attempts"
                ).fetchall()
            self.assertEqual(row[0], 1)
            self.assertEqual(row[1], "sync_error")
            self.assertIsNotNone(row[2])
            self.assertIn("AGENT_BOARD_ADAPTER_TOKEN", result.stderr)
            self.assertEqual(len(attempts), 1)
            self.assertEqual(attempts[0][0], "create")
            self.assertEqual(attempts[0][1], "sync_error")

    def test_task_card_create_without_adapter_token_in_env_file_commits_locally(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            adapter_env = tmp_path / "adapter.env"
            adapter_env.write_text("AGENT_BOARD_ADAPTER_URL=http://localhost:9\n", encoding="utf-8")
            hub_db = tmp_path / "hub.db"
            env = os.environ.copy()
            env.pop("AGENT_BOARD_ADAPTER_TOKEN", None)
            env.update({
                "HOME": str(tmp_path),
                "AGENT_BOARD_HUB_DB": str(hub_db),
                "AGENT_BOARD_ADAPTER_ENV": str(adapter_env),
            })

            result = subprocess.run(
                [
                    sys.executable,
                    str(ROOT / "scripts" / "task-card.py"),
                    "create",
                    "custom",
                    "adapter env has no token",
                    "normal",
                    "sonnet",
                ],
                cwd=ROOT,
                env=env,
                text=True,
                capture_output=True,
                timeout=10,
            )

            self.assertEqual(result.returncode, 0, result.stderr)
            with sqlite3.connect(hub_db) as conn:
                row = conn.execute(
                    "SELECT COUNT(*), MIN(discord_sync_status), MIN(last_sync_error) FROM cards"
                ).fetchone()
            self.assertEqual(row[0], 1)
            self.assertEqual(row[1], "sync_error")
            self.assertIsNotNone(row[2])
            self.assertIn("AGENT_BOARD_ADAPTER_TOKEN", result.stderr)

    def test_task_card_list_reads_hub_db_when_pending_cache_is_stale(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            hub_db = tmp_path / "hub.db"
            pending_dir = tmp_path / ".config" / "task-dispatch"
            pending_dir.mkdir(parents=True)
            (pending_dir / "pending.json").write_text(
                '{"next_id": 100, "cards": [{"id": 99, "type": "custom", "spec": "stale cache card", "status": "ready", "priority": "urgent"}]}',
                encoding="utf-8",
            )
            with sqlite3.connect(hub_db) as conn:
                conn.executescript((ROOT / "schema" / "hub-schema.sql").read_text(encoding="utf-8"))
                conn.execute(
                    """
                    INSERT INTO cards (id, project_slug, type, title, status, priority, spec)
                    VALUES (7, 'misc', 'custom', 'Hub only card', 'ready', 'normal', 'hub-only list card')
                    """
                )
                conn.execute(
                    """
                    INSERT INTO cards (id, project_slug, type, title, status, priority, spec)
                    VALUES (8, 'misc', 'custom', 'Done hub card', 'done', 'normal', 'done hub card')
                    """
                )

            env = os.environ.copy()
            env.update({
                "HOME": str(tmp_path),
                "AGENT_BOARD_HUB_DB": str(hub_db),
            })

            result = subprocess.run(
                [sys.executable, str(ROOT / "scripts" / "task-card.py"), "list", "ready"],
                cwd=ROOT,
                env=env,
                text=True,
                capture_output=True,
                timeout=10,
            )

            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("#  7", result.stdout)
            self.assertIn("hub-only list card", result.stdout)
            self.assertNotIn("stale cache card", result.stdout)
            self.assertNotIn("done hub card", result.stdout)


if __name__ == "__main__":
    unittest.main()
