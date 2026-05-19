from __future__ import annotations

import importlib.util
import io
import subprocess
import sys
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]


def load_ready_dispatcher():
    path = ROOT / "scripts" / "ready-dispatcher.py"
    spec = importlib.util.spec_from_file_location("ready_dispatcher", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


class ReadyDispatcherTests(unittest.TestCase):
    def test_parse_claim_output_classifies_claim_kind(self) -> None:
        dispatcher = load_ready_dispatcher()

        self.assertEqual(dispatcher.parse_claim_output("0\n"), {"kind": "none"})
        self.assertEqual(
            dispatcher.parse_claim_output("inline card_id=11 moved_to=needs_human\n"),
            {"kind": "inline", "card_id": "11", "moved_to": "needs_human"},
        )
        self.assertEqual(
            dispatcher.parse_claim_output("card_id=12 lease_id=abc dispatch_mode=worker\n"),
            {
                "kind": "worker",
                "card_id": "12",
                "lease_id": "abc",
                "dispatch_mode": "worker",
            },
        )

    def test_mixed_inline_then_worker_claim_spawns_worker(self) -> None:
        dispatcher = load_ready_dispatcher()
        run_results = iter(
            (
                subprocess.CompletedProcess([], 0, stdout="", stderr=""),
                subprocess.CompletedProcess(
                    [],
                    0,
                    stdout="inline card_id=11 moved_to=needs_human\n",
                    stderr="",
                ),
                subprocess.CompletedProcess(
                    [],
                    0,
                    stdout="card_id=12 lease_id=abc dispatch_mode=worker\n",
                    stderr="",
                ),
                subprocess.CompletedProcess([], 0, stdout="0\n", stderr=""),
            )
        )
        popen_calls: list[list[str]] = []

        def fake_popen(command, **kwargs):
            popen_calls.append(command)
            return object()

        with (
            patch.object(dispatcher, "MAX_CLAIMS_PER_RUN", 3),
            patch.object(dispatcher.subprocess, "run", side_effect=lambda *args, **kwargs: next(run_results)),
            patch.object(dispatcher.subprocess, "Popen", side_effect=fake_popen),
            redirect_stdout(io.StringIO()) as stdout,
        ):
            code = dispatcher.main([])

        self.assertEqual(code, 0)
        self.assertEqual(len(popen_calls), 1)
        self.assertEqual(popen_calls[0][-2:], ["12", "abc"])
        output = stdout.getvalue()
        self.assertIn("inline card_id=11 moved_to=needs_human", output)
        self.assertIn("spawned card_id=12 lease_id=abc mode=worker", output)


if __name__ == "__main__":
    unittest.main()
