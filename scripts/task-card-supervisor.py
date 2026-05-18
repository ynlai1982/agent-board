#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parent.parent
AGENT_BOARD_ROOT = REPO_ROOT
if str(AGENT_BOARD_ROOT) not in sys.path:
    sys.path.insert(0, str(AGENT_BOARD_ROOT))

from agent_board import supervisor  # noqa: E402


DEFAULT_HUB_DB = Path(os.environ.get("AGENT_BOARD_HUB_DB", Path.home() / ".local" / "share" / "agent-board" / "hub.db"))


def _open_db(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    return conn


def _print_report(report: dict, as_json: bool) -> None:
    if as_json:
        print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
        return
    print(f"task_supervisor issues={report['issue_count']} applied={report.get('applied', 0)} proposals={report.get('proposals', 0)}")
    for issue in report["issues"]:
        print(
            f"- card=#{issue.get('card_id') or '-'} worker=#{issue.get('worker_run_id') or '-'} "
            f"kind={issue['kind']} class={issue['classification']} action={issue['policy_action']}"
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Detect and safely supervise Agent Board task-card failures.")
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("report", "apply", "auto"):
        cmd = sub.add_parser(name)
        cmd.add_argument("--hub-db", type=Path, default=DEFAULT_HUB_DB)
        cmd.add_argument("--stale-after-seconds", type=int, default=300)
        cmd.add_argument("--now")
        cmd.add_argument("--json", action="store_true")
    sub.choices["auto"].add_argument("--safe-apply", action="store_true")
    sub.choices["auto"].add_argument("--create-proposals", action="store_true")
    args = parser.parse_args(argv)

    with _open_db(args.hub_db) as conn:
        if args.command == "report":
            report = supervisor.scan(conn, now=args.now, stale_after_seconds=args.stale_after_seconds)
        elif args.command == "apply":
            report = supervisor.apply_safe(conn, now=args.now, stale_after_seconds=args.stale_after_seconds)
        else:
            report = supervisor.run_auto(
                conn,
                now=args.now,
                stale_after_seconds=args.stale_after_seconds,
                safe_apply=args.safe_apply,
                create_proposals=args.create_proposals,
            )
    _print_report(report, args.json)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
