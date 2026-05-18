#!/usr/bin/env python3
from __future__ import annotations

import argparse
import contextlib
import io
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_HUB_DB = Path(os.environ.get("AGENT_BOARD_HUB_DB", Path.home() / ".local" / "share" / "agent-board" / "hub.db"))
DEFAULT_HUB_SCHEMA = Path(os.environ.get("AGENT_BOARD_HUB_SCHEMA", REPO_ROOT / "schema" / "hub-schema.sql"))
AGENT_BOARD_CLI = REPO_ROOT / "scripts" / "agent-board.py"
TASK_CHAIN_COMMAND = [sys.executable, str(AGENT_BOARD_CLI), "task-chain"]
READY_DISPATCHER_COMMAND = [sys.executable, str(AGENT_BOARD_CLI), "ready-dispatcher"]
AGENT_BOARD_ROOT = REPO_ROOT
if str(AGENT_BOARD_ROOT) not in sys.path:
    sys.path.insert(0, str(AGENT_BOARD_ROOT))
from agent_board.dispatch import VALID_DISPATCH_MODES  # noqa: E402

ROADMAP_SPEC_RE = re.compile(
    r"\[ROADMAP_RUNNER_SPEC_V1\]\s*(.*?)\s*\[/ROADMAP_RUNNER_SPEC_V1\]",
    re.DOTALL,
)
STATUS_ALIASES = {
    "active": "running",
    "blocked": "needs_human",
}


class AdvanceLockConflict(RuntimeError):
    pass


class SupervisorLock:
    def __init__(self, path: Path, stale_after_seconds: int):
        self.path = Path(path)
        self.stale_after_seconds = stale_after_seconds
        self.fd: int | None = None
        self.acquired = False

    def __enter__(self) -> "SupervisorLock":
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._try_acquire()
        if self.acquired:
            return self
        if self._is_stale():
            try:
                self.path.unlink()
            except FileNotFoundError:
                pass
            self._try_acquire()
        return self

    def _try_acquire(self) -> None:
        try:
            self.fd = os.open(str(self.path), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except FileExistsError:
            return
        payload = {
            "pid": os.getpid(),
            "started_at": datetime.now(timezone.utc).isoformat(),
        }
        os.write(self.fd, json.dumps(payload, sort_keys=True).encode("ascii"))
        self.acquired = True

    def _is_stale(self) -> bool:
        try:
            stat = self.path.stat()
            raw = self.path.read_text(encoding="ascii", errors="ignore").strip()
        except FileNotFoundError:
            return False
        pid = _pid_from_lock_text(raw)
        if pid is not None:
            if not _pid_is_running(pid):
                return True
            lock_started_at = _started_at_from_lock_text(raw)
            if lock_started_at is None:
                return False
            pid_started_at = _pid_start_time(pid)
            if pid_started_at is not None:
                return pid_started_at > lock_started_at + 1
            return False
        if self.stale_after_seconds <= 0:
            return False
        return (time.time() - stat.st_mtime) > self.stale_after_seconds

    def __exit__(self, _exc_type, _exc, _tb) -> None:
        if self.fd is not None:
            os.close(self.fd)
        if self.acquired:
            try:
                self.path.unlink()
            except FileNotFoundError:
                pass


def _pid_from_lock_text(raw: str) -> int | None:
    if not raw:
        return None
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError:
        payload = raw
    if isinstance(payload, dict):
        payload = payload.get("pid")
    try:
        pid = int(payload)
    except (TypeError, ValueError):
        return None
    return pid if pid > 0 else None


def _started_at_from_lock_text(raw: str) -> float | None:
    if not raw:
        return None
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError:
        return None
    if not isinstance(payload, dict):
        return None
    value = payload.get("started_at")
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


def _pid_is_running(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _pid_start_time(pid: int) -> float | None:
    try:
        proc = subprocess.run(
            ["ps", "-p", str(pid), "-o", "lstart="],
            text=True,
            capture_output=True,
            timeout=2,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if proc.returncode != 0:
        return None
    value = proc.stdout.strip()
    if not value:
        return None
    try:
        return time.mktime(time.strptime(value, "%a %b %d %H:%M:%S %Y"))
    except ValueError:
        return None
VALID_TRANSITIONS = {
    "pending": {"ready", "needs_human"},
    "ready": {"running", "needs_human", "skipped"},
    "running": {"passed", "failed", "needs_human", "skipped"},
}


def slugify(value: str) -> str:
    words = re.findall(r"[A-Za-z0-9]+", str(value).lower())
    return "-".join(words) or "item"


def generate_chain_id(roadmap_slug: str, slice_order: int, slice_slug: str) -> str:
    return f"roadmap-{slugify(roadmap_slug)}-slice-{slice_order:03d}-{slugify(slice_slug)}"


def _add_missing_columns(conn: sqlite3.Connection, table: str, columns: tuple[tuple[str, str], ...]) -> None:
    exists = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
        (table,),
    ).fetchone()
    if not exists:
        return
    current = {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
    for name, ddl in columns:
        if name not in current:
            conn.execute(ddl)


def ensure_roadmap_schema(conn: sqlite3.Connection) -> None:
    _add_missing_columns(
        conn,
        "roadmaps",
        (
            ("max_auto_advances_per_run", "ALTER TABLE roadmaps ADD COLUMN max_auto_advances_per_run INTEGER NOT NULL DEFAULT 1"),
            ("auto_advances_used_in_run", "ALTER TABLE roadmaps ADD COLUMN auto_advances_used_in_run INTEGER NOT NULL DEFAULT 0"),
            ("run_token", "ALTER TABLE roadmaps ADD COLUMN run_token TEXT"),
            ("requires_human_approval_after_each_slice", "ALTER TABLE roadmaps ADD COLUMN requires_human_approval_after_each_slice INTEGER NOT NULL DEFAULT 0"),
            ("advance_lock_version", "ALTER TABLE roadmaps ADD COLUMN advance_lock_version INTEGER NOT NULL DEFAULT 0"),
        ),
    )
    _add_missing_columns(
        conn,
        "roadmap_slices",
        (
            ("dispatch_mode_override", "ALTER TABLE roadmap_slices ADD COLUMN dispatch_mode_override TEXT"),
            ("workdir", "ALTER TABLE roadmap_slices ADD COLUMN workdir TEXT"),
            ("depends_on_slice_ids_json", "ALTER TABLE roadmap_slices ADD COLUMN depends_on_slice_ids_json TEXT NOT NULL DEFAULT '[]'"),
            ("blocked_reason", "ALTER TABLE roadmap_slices ADD COLUMN blocked_reason TEXT"),
            ("requires_human_approval_before_start", "ALTER TABLE roadmap_slices ADD COLUMN requires_human_approval_before_start INTEGER NOT NULL DEFAULT 0"),
            ("human_approved_at", "ALTER TABLE roadmap_slices ADD COLUMN human_approved_at TEXT"),
            ("human_approved_by", "ALTER TABLE roadmap_slices ADD COLUMN human_approved_by TEXT"),
        ),
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_roadmap_slices_chain ON roadmap_slices(chain_id)")
    conn.commit()


def open_hub_db(db_path: Path = DEFAULT_HUB_DB, schema_path: Path = DEFAULT_HUB_SCHEMA) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA foreign_keys = ON")
    if schema_path.exists():
        conn.executescript(schema_path.read_text(encoding="utf-8"))
    ensure_roadmap_schema(conn)
    return conn


def load_slices(path: Path) -> list[dict[str, Any]]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, list):
        raise ValueError("slices file must contain a JSON array")
    return [dict(item) for item in payload]


def _bool_int(value: Any) -> int:
    return 1 if bool(value) else 0


def _roadmap_by_slug_or_id(conn: sqlite3.Connection, roadmap: str) -> sqlite3.Row | None:
    if str(roadmap).isdigit():
        row = conn.execute("SELECT * FROM roadmaps WHERE id = ?", (int(roadmap),)).fetchone()
        if row:
            return row
    return conn.execute("SELECT * FROM roadmaps WHERE slug = ?", (roadmap,)).fetchone()


def insert_event(
    conn: sqlite3.Connection,
    roadmap_id: int,
    event_type: str,
    details: dict[str, Any] | None = None,
    slice_id: int | None = None,
    source_card_id: int | None = None,
    source_chain_id: str | None = None,
) -> None:
    conn.execute(
        """
        INSERT INTO roadmap_events (
          roadmap_id, slice_id, event_type, source_card_id, source_chain_id, details_json
        ) VALUES (?, ?, ?, ?, ?, ?)
        """,
        (
            roadmap_id,
            slice_id,
            event_type,
            source_card_id,
            source_chain_id,
            json.dumps(details or {}, sort_keys=True),
        ),
    )


def resolve_roadmap_row(conn: sqlite3.Connection, args: argparse.Namespace) -> tuple[sqlite3.Row | None, str, Any]:
    if getattr(args, "id", None) is not None:
        return conn.execute("SELECT * FROM roadmaps WHERE id = ?", (args.id,)).fetchone(), "id", args.id
    if getattr(args, "slug", None):
        return conn.execute("SELECT * FROM roadmaps WHERE slug = ?", (args.slug,)).fetchone(), "slug", args.slug
    if getattr(args, "parent_card", None) is not None:
        return (
            conn.execute(
                "SELECT * FROM roadmaps WHERE parent_card_id = ? ORDER BY id DESC LIMIT 1",
                (args.parent_card,),
            ).fetchone(),
            "parent_card_id",
            args.parent_card,
        )
    if getattr(args, "chain_id", None):
        return (
            conn.execute(
                """
                SELECT r.*
                FROM roadmaps r
                JOIN roadmap_slices s ON s.roadmap_id = r.id
                WHERE s.chain_id = ?
                ORDER BY r.id DESC LIMIT 1
                """,
                (args.chain_id,),
            ).fetchone(),
            "chain_id",
            args.chain_id,
        )
    return None, "none", None


def resolve_slice_row(conn: sqlite3.Connection, args: argparse.Namespace) -> tuple[sqlite3.Row | None, str, Any]:
    if getattr(args, "id", None) is not None:
        return conn.execute("SELECT * FROM roadmap_slices WHERE id = ?", (args.id,)).fetchone(), "id", args.id
    if getattr(args, "chain_id", None):
        return conn.execute("SELECT * FROM roadmap_slices WHERE chain_id = ?", (args.chain_id,)).fetchone(), "chain_id", args.chain_id
    roadmap = getattr(args, "roadmap", None)
    if roadmap and getattr(args, "slice_slug", None):
        roadmap_row = _roadmap_by_slug_or_id(conn, roadmap)
        if not roadmap_row:
            return None, "roadmap_slice_slug", {"roadmap": roadmap, "slice_slug": args.slice_slug}
        return (
            conn.execute(
                "SELECT * FROM roadmap_slices WHERE roadmap_id = ? AND slug = ?",
                (roadmap_row["id"], slugify(args.slice_slug)),
            ).fetchone(),
            "roadmap_slice_slug",
            {"roadmap": roadmap, "slice_slug": args.slice_slug},
        )
    if roadmap and getattr(args, "slice_order", None) is not None:
        roadmap_row = _roadmap_by_slug_or_id(conn, roadmap)
        if not roadmap_row:
            return None, "roadmap_slice_order", {"roadmap": roadmap, "slice_order": args.slice_order}
        return (
            conn.execute(
                "SELECT * FROM roadmap_slices WHERE roadmap_id = ? AND slice_order = ?",
                (roadmap_row["id"], args.slice_order),
            ).fetchone(),
            "roadmap_slice_order",
            {"roadmap": roadmap, "slice_order": args.slice_order},
        )
    return None, "none", None


def _existing_slice_roadmap(conn: sqlite3.Connection, slice_id: int) -> int | None:
    row = conn.execute("SELECT roadmap_id FROM roadmap_slices WHERE id = ?", (slice_id,)).fetchone()
    return int(row["roadmap_id"]) if row else None


def validate_slice_specs(
    conn: sqlite3.Connection,
    slices: list[dict[str, Any]],
    roadmap_id: int | None = None,
) -> list[dict[str, Any]]:
    errors: list[dict[str, Any]] = []
    seen: set[str] = set()
    slugs = {slugify(item.get("slug") or item.get("title") or f"slice-{idx}") for idx, item in enumerate(slices, 1)}
    for idx, item in enumerate(slices, 1):
        slug = slugify(item.get("slug") or item.get("title") or f"slice-{idx}")
        if slug in seen:
            errors.append({"code": "duplicate_slice_slug", "slice": slug})
        seen.add(slug)
        if not str(item.get("spec") or "").strip():
            errors.append({"code": "missing_spec", "slice": slug})
        dispatch = item.get("dispatch_mode_override")
        if dispatch is not None and dispatch not in VALID_DISPATCH_MODES:
            errors.append({
                "code": "invalid_dispatch_mode_override",
                "slice": slug,
                "dispatch_mode_override": dispatch,
            })
        workdir = item.get("workdir")
        if workdir is not None and not Path(str(workdir)).expanduser().is_absolute():
            errors.append({"code": "invalid_workdir", "slice": slug, "workdir": workdir})
        for dep_slug in item.get("depends_on") or []:
            normalized_dep = slugify(str(dep_slug))
            if normalized_dep not in slugs:
                errors.append({"code": "unknown_slice_dependency", "slice": slug, "depends_on": dep_slug})
        for dep_id in item.get("depends_on_slice_ids") or []:
            try:
                dep_id_int = int(dep_id)
            except (TypeError, ValueError):
                errors.append({"code": "invalid_dependency_id", "slice": slug, "depends_on_slice_id": dep_id})
                continue
            dep_roadmap_id = _existing_slice_roadmap(conn, dep_id_int)
            if roadmap_id is None or dep_roadmap_id != roadmap_id:
                errors.append({"code": "dependency_not_in_roadmap", "slice": slug, "depends_on_slice_id": dep_id_int})
    return errors


def build_slice_plan(
    roadmap_slug: str,
    parent_card_id: int,
    slices: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    plan = []
    for order, item in enumerate(slices, 1):
        slug = slugify(item.get("slug") or item.get("title") or f"slice-{order}")
        plan.append({
            "slice_order": order,
            "slug": slug,
            "title": str(item.get("title") or slug),
            "spec": str(item.get("spec") or ""),
            "acceptance": item.get("acceptance"),
            "status": "pending",
            "chain_id": generate_chain_id(roadmap_slug, order, slug),
            "parent_card_id": parent_card_id,
            "dispatch_mode_override": item.get("dispatch_mode_override"),
            "workdir": item.get("workdir"),
            "depends_on": [slugify(str(dep)) for dep in (item.get("depends_on") or [])],
            "depends_on_slice_ids": [int(dep) for dep in (item.get("depends_on_slice_ids") or [])],
            "blocked_reason": item.get("blocked_reason"),
            "requires_human_approval_before_start": _bool_int(item.get("requires_human_approval_before_start")),
            "human_approved_at": item.get("human_approved_at"),
            "human_approved_by": item.get("human_approved_by"),
        })
    return plan


def create_result_payload(
    dry_run: bool,
    created: bool,
    roadmap: dict[str, Any],
    slices: list[dict[str, Any]],
    reason: str | None = None,
    errors: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {
        "schema": "roadmap_runner_create_result_v1",
        "dry_run": dry_run,
        "created": created,
        "reason": reason,
        "roadmap": roadmap if created else None,
        "slices": slices if created else [],
        "would_create": {"roadmap": roadmap, "slices": slices} if dry_run else None,
        "errors": errors or [],
    }


def insert_roadmap(
    conn: sqlite3.Connection,
    slug: str,
    title: str,
    parent_card_id: int,
    slices: list[dict[str, Any]],
    seeded_from_card_id: int | None = None,
    seeded_from_card_source: str | None = None,
) -> dict[str, Any]:
    existing = conn.execute("SELECT * FROM roadmaps WHERE slug = ?", (slug,)).fetchone()
    if existing:
        existing_slices = read_slices(conn, int(existing["id"]))
        return create_result_payload(
            False,
            False,
            roadmap_summary(conn, existing),
            existing_slices,
            reason="already_exists",
        )

    errors = validate_slice_specs(conn, slices, roadmap_id=None)
    if errors:
        return create_result_payload(False, False, {"slug": slug, "title": title, "parent_card_id": parent_card_id}, [], errors=errors)

    plan = build_slice_plan(slug, parent_card_id, slices)
    conn.execute("BEGIN IMMEDIATE")
    try:
        cur = conn.execute(
            """
            INSERT INTO roadmaps (
              slug, title, parent_card_id, status,
              max_auto_advances_per_run, auto_advances_used_in_run,
              requires_human_approval_after_each_slice
            ) VALUES (?, ?, ?, 'draft', 1, 0, 0)
            """,
            (slug, title, parent_card_id),
        )
        roadmap_id = int(cur.lastrowid)
        slug_to_id: dict[str, int] = {}
        for item in plan:
            cur = conn.execute(
                """
                INSERT INTO roadmap_slices (
                  roadmap_id, slice_order, slug, title, spec, acceptance,
                  status, chain_id, parent_card_id, dispatch_mode_override, workdir,
                  depends_on_slice_ids_json, blocked_reason,
                  requires_human_approval_before_start, human_approved_at, human_approved_by
                ) VALUES (?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?, ?, '[]', ?, ?, ?, ?)
                """,
                (
                    roadmap_id,
                    item["slice_order"],
                    item["slug"],
                    item["title"],
                    item["spec"],
                    item.get("acceptance"),
                    item["chain_id"],
                    parent_card_id,
                    item.get("dispatch_mode_override"),
                    item.get("workdir"),
                    item.get("blocked_reason"),
                    item.get("requires_human_approval_before_start", 0),
                    item.get("human_approved_at"),
                    item.get("human_approved_by"),
                ),
            )
            item["id"] = int(cur.lastrowid)
            slug_to_id[item["slug"]] = item["id"]
        for item in plan:
            dep_ids = list(item.get("depends_on_slice_ids") or [])
            dep_ids.extend(slug_to_id[dep] for dep in item.get("depends_on") or [])
            item["depends_on_slice_ids"] = sorted(set(dep_ids))
            conn.execute(
                "UPDATE roadmap_slices SET depends_on_slice_ids_json = ? WHERE id = ?",
                (json.dumps(item["depends_on_slice_ids"], sort_keys=True), item["id"]),
            )
        conn.execute(
            """
            INSERT INTO roadmap_events (roadmap_id, event_type, details_json)
            VALUES (?, 'created', ?)
            """,
            (roadmap_id, json.dumps({"slice_count": len(plan)}, sort_keys=True)),
        )
        if seeded_from_card_id is not None:
            insert_event(
                conn,
                roadmap_id,
                "seeded_from_card",
                source_card_id=seeded_from_card_id,
                details={"source": seeded_from_card_source},
            )
        conn.commit()
    except Exception:
        conn.rollback()
        raise

    row = conn.execute("SELECT * FROM roadmaps WHERE id = ?", (roadmap_id,)).fetchone()
    return create_result_payload(False, True, roadmap_summary(conn, row), read_slices(conn, roadmap_id))


def seed_existing_roadmap(
    conn: sqlite3.Connection,
    roadmap_row: sqlite3.Row,
    slices: list[dict[str, Any]],
) -> dict[str, Any]:
    roadmap_id = int(roadmap_row["id"])
    if conn.execute("SELECT COUNT(*) FROM roadmap_slices WHERE roadmap_id = ?", (roadmap_id,)).fetchone()[0] > 0:
        return {
            "schema": "roadmap_runner_seed_result_v1",
            "dry_run": False,
            "created": False,
            "reason": "already_seeded",
            "roadmap": roadmap_summary(conn, roadmap_row),
            "slices": read_slices(conn, roadmap_id),
            "errors": [],
        }

    parent_card_id = int(roadmap_row["parent_card_id"])
    plan = build_slice_plan(roadmap_row["slug"], parent_card_id, slices)
    conn.execute("BEGIN IMMEDIATE")
    try:
        slug_to_id: dict[str, int] = {}
        for item in plan:
            cur = conn.execute(
                """
                INSERT INTO roadmap_slices (
                  roadmap_id, slice_order, slug, title, spec, acceptance,
                  status, chain_id, parent_card_id, dispatch_mode_override, workdir,
                  depends_on_slice_ids_json, blocked_reason,
                  requires_human_approval_before_start, human_approved_at, human_approved_by
                ) VALUES (?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?, ?, '[]', ?, ?, ?, ?)
                """,
                (
                    roadmap_id,
                    item["slice_order"],
                    item["slug"],
                    item["title"],
                    item["spec"],
                    item.get("acceptance"),
                    item["chain_id"],
                    parent_card_id,
                    item.get("dispatch_mode_override"),
                    item.get("workdir"),
                    item.get("blocked_reason"),
                    item.get("requires_human_approval_before_start", 0),
                    item.get("human_approved_at"),
                    item.get("human_approved_by"),
                ),
            )
            item["id"] = int(cur.lastrowid)
            slug_to_id[item["slug"]] = item["id"]
        for item in plan:
            dep_ids = list(item.get("depends_on_slice_ids") or [])
            dep_ids.extend(slug_to_id[dep] for dep in item.get("depends_on") or [])
            item["depends_on_slice_ids"] = sorted(set(dep_ids))
            conn.execute(
                "UPDATE roadmap_slices SET depends_on_slice_ids_json = ? WHERE id = ?",
                (json.dumps(item["depends_on_slice_ids"], sort_keys=True), item["id"]),
            )
        conn.execute(
            """
            INSERT INTO roadmap_events (roadmap_id, event_type, details_json)
            VALUES (?, 'seeded', ?)
            """,
            (roadmap_id, json.dumps({"slice_count": len(plan)}, sort_keys=True)),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise

    refreshed = conn.execute("SELECT * FROM roadmaps WHERE id = ?", (roadmap_id,)).fetchone()
    return {
        "schema": "roadmap_runner_seed_result_v1",
        "dry_run": False,
        "created": True,
        "reason": None,
        "roadmap": roadmap_summary(conn, refreshed),
        "slices": read_slices(conn, roadmap_id),
        "errors": [],
    }


def roadmap_summary(conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
    slice_count = conn.execute("SELECT COUNT(*) FROM roadmap_slices WHERE roadmap_id = ?", (row["id"],)).fetchone()[0]
    return {
        "id": row["id"],
        "slug": row["slug"],
        "title": row["title"],
        "parent_card_id": row["parent_card_id"],
        "status": row["status"],
        "current_slice_id": row["current_slice_id"],
        "slice_count": slice_count,
        "max_auto_advances_per_run": row["max_auto_advances_per_run"],
        "auto_advances_used_in_run": row["auto_advances_used_in_run"],
        "run_token": row["run_token"],
        "requires_human_approval_after_each_slice": row["requires_human_approval_after_each_slice"],
        "advance_lock_version": row["advance_lock_version"],
    }


def read_slices(conn: sqlite3.Connection, roadmap_id: int) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT * FROM roadmap_slices WHERE roadmap_id = ? ORDER BY slice_order",
        (roadmap_id,),
    ).fetchall()
    result = []
    for row in rows:
        try:
            dep_ids = json.loads(row["depends_on_slice_ids_json"] or "[]")
        except json.JSONDecodeError:
            dep_ids = []
        result.append({
            "id": row["id"],
            "roadmap_id": row["roadmap_id"],
            "slice_order": row["slice_order"],
            "slug": row["slug"],
            "title": row["title"],
            "spec": row["spec"],
            "acceptance": row["acceptance"],
            "status": row["status"],
            "chain_id": row["chain_id"],
            "parent_card_id": row["parent_card_id"],
            "dispatch_mode_override": row["dispatch_mode_override"],
            "workdir": row["workdir"],
            "depends_on_slice_ids": dep_ids,
            "blocked_reason": row["blocked_reason"],
            "requires_human_approval_before_start": row["requires_human_approval_before_start"],
            "human_approved_at": row["human_approved_at"],
            "human_approved_by": row["human_approved_by"],
        })
    return result


def slice_summary(row: sqlite3.Row) -> dict[str, Any]:
    try:
        dep_ids = json.loads(row["depends_on_slice_ids_json"] or "[]")
    except json.JSONDecodeError:
        dep_ids = []
    return {
        "id": row["id"],
        "roadmap_id": row["roadmap_id"],
        "slice_order": row["slice_order"],
        "slug": row["slug"],
        "title": row["title"],
        "spec": row["spec"],
        "acceptance": row["acceptance"],
        "status": row["status"],
        "chain_id": row["chain_id"],
        "parent_card_id": row["parent_card_id"],
        "dispatch_mode_override": row["dispatch_mode_override"],
        "workdir": row["workdir"],
        "depends_on_slice_ids": dep_ids,
        "blocked_reason": row["blocked_reason"],
        "requires_human_approval_before_start": row["requires_human_approval_before_start"],
        "human_approved_at": row["human_approved_at"],
        "human_approved_by": row["human_approved_by"],
    }


def extract_roadmap_spec_block(text: str | None) -> dict[str, Any] | None:
    if not text:
        return None
    matches = ROADMAP_SPEC_RE.findall(text)
    if not matches:
        return None
    payload = json.loads(matches[-1].strip())
    if not isinstance(payload, dict):
        raise ValueError("ROADMAP_RUNNER_SPEC_V1 must contain a JSON object")
    return payload


def find_roadmap_spec_for_card(conn: sqlite3.Connection, parent_card_id: int) -> tuple[dict[str, Any] | None, str | None]:
    card = conn.execute("SELECT spec FROM cards WHERE id = ?", (parent_card_id,)).fetchone()
    if not card:
        return None, None
    spec = extract_roadmap_spec_block(card["spec"])
    if spec:
        return spec, "card.spec"
    rows = conn.execute(
        "SELECT content FROM card_discussion WHERE card_id = ? ORDER BY id",
        (parent_card_id,),
    ).fetchall()
    for row in rows:
        spec = extract_roadmap_spec_block(row["content"])
        if spec:
            return spec, "card_discussion"
    return None, None


def output(payload: dict[str, Any], as_json: bool) -> None:
    if as_json:
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        print(payload.get("reason") or payload.get("schema") or "ok")


def cmd_validate(args: argparse.Namespace) -> int:
    with open_hub_db(args.hub_db, args.schema) as conn:
        slices = load_slices(args.slices_file)
        roadmap_id = None
        if args.roadmap:
            row = _roadmap_by_slug_or_id(conn, args.roadmap)
            roadmap_id = int(row["id"]) if row else None
        errors = validate_slice_specs(conn, slices, roadmap_id)
    payload = {
        "schema": "roadmap_runner_validate_result_v1",
        "valid": not errors,
        "errors": errors,
    }
    output(payload, args.json)
    return 0 if not errors else 2


def cmd_create(args: argparse.Namespace) -> int:
    with open_hub_db(args.hub_db, args.schema) as conn:
        slices = load_slices(args.slices_file)
        slug = slugify(args.slug)
        errors = validate_slice_specs(conn, slices, roadmap_id=None)
        plan = build_slice_plan(slug, args.parent_card, slices)
        roadmap = {"slug": slug, "title": args.title, "parent_card_id": args.parent_card}
        if args.dry_run:
            payload = create_result_payload(True, True, roadmap, plan, errors=errors)
            output(payload, args.json)
            return 0 if not errors else 2
        if errors:
            payload = create_result_payload(False, False, roadmap, [], errors=errors)
            output(payload, args.json)
            return 2
        payload = insert_roadmap(conn, slug, args.title, args.parent_card, slices)
    output(payload, args.json)
    return 0 if not payload.get("errors") else 2


def cmd_seed(args: argparse.Namespace) -> int:
    with open_hub_db(args.hub_db, args.schema) as conn:
        row = _roadmap_by_slug_or_id(conn, args.roadmap)
        if row is None:
            payload = {
                "schema": "roadmap_runner_seed_result_v1",
                "created": False,
                "errors": [{"code": "roadmap_not_found", "roadmap": args.roadmap}],
            }
            output(payload, args.json)
            return 2
        slices = load_slices(args.slices_file)
        errors = validate_slice_specs(conn, slices, int(row["id"]))
        if args.dry_run:
            payload = {
                "schema": "roadmap_runner_seed_result_v1",
                "dry_run": True,
                "created": not errors,
                "roadmap": roadmap_summary(conn, row),
                "would_seed": build_slice_plan(row["slug"], row["parent_card_id"], slices),
                "errors": errors,
            }
            output(payload, args.json)
            return 0 if not errors else 2
        if errors:
            payload = {
                "schema": "roadmap_runner_seed_result_v1",
                "dry_run": False,
                "created": False,
                "roadmap": roadmap_summary(conn, row),
                "errors": errors,
            }
            output(payload, args.json)
            return 2
        payload = seed_existing_roadmap(conn, row, slices)
    output(payload, args.json)
    return 0 if not payload.get("errors") else 2


def cmd_seed_from_card(args: argparse.Namespace) -> int:
    with open_hub_db(args.hub_db, args.schema) as conn:
        try:
            spec, source = find_roadmap_spec_for_card(conn, args.parent_card)
        except (ValueError, json.JSONDecodeError) as exc:
            payload = {
                "schema": "roadmap_runner_seed_from_card_result_v1",
                "created": False,
                "errors": [{"code": "invalid_structured_roadmap_spec", "detail": str(exc)}],
            }
            output(payload, args.json)
            return 2
        if spec is None:
            payload = {
                "schema": "roadmap_runner_seed_from_card_result_v1",
                "created": False,
                "errors": [{"code": "missing_structured_roadmap_spec", "parent_card_id": args.parent_card}],
            }
            output(payload, args.json)
            return 2
        slices = spec.get("slices")
        if not isinstance(slices, list):
            payload = {
                "schema": "roadmap_runner_seed_from_card_result_v1",
                "created": False,
                "errors": [{"code": "invalid_structured_roadmap_spec", "detail": "slices must be a JSON array"}],
            }
            output(payload, args.json)
            return 2
        slug = slugify(spec.get("slug") or spec.get("title") or f"card-{args.parent_card}")
        title = str(spec.get("title") or slug)
        errors = validate_slice_specs(conn, [dict(item) for item in slices], roadmap_id=None)
        plan = build_slice_plan(slug, args.parent_card, [dict(item) for item in slices])
        if args.dry_run:
            payload = {
                "schema": "roadmap_runner_seed_from_card_result_v1",
                "dry_run": True,
                "created": not errors,
                "source": source,
                "would_create": {
                    "roadmap": {"slug": slug, "title": title, "parent_card_id": args.parent_card},
                    "slices": plan,
                },
                "errors": errors,
            }
            output(payload, args.json)
            return 0 if not errors else 2
        if errors:
            payload = {
                "schema": "roadmap_runner_seed_from_card_result_v1",
                "dry_run": False,
                "created": False,
                "source": source,
                "errors": errors,
            }
            output(payload, args.json)
            return 2
        try:
            payload = insert_roadmap(
                conn,
                slug,
                title,
                args.parent_card,
                [dict(item) for item in slices],
                seeded_from_card_id=args.parent_card,
                seeded_from_card_source=source,
            )
        except Exception as exc:
            payload = {
                "schema": "roadmap_runner_seed_from_card_result_v1",
                "dry_run": False,
                "created": False,
                "source": source,
                "errors": [{"code": "seeded_from_card_event_failed", "detail": str(exc)}],
            }
            output(payload, args.json)
            return 1
        payload["schema"] = "roadmap_runner_seed_from_card_result_v1"
        payload["source"] = source
    output(payload, args.json)
    return 0 if not payload.get("errors") else 2


def cmd_resolve_roadmap(args: argparse.Namespace) -> int:
    with open_hub_db(args.hub_db, args.schema) as conn:
        row, by, value = resolve_roadmap_row(conn, args)
        if row is None:
            payload = {
                "schema": "roadmap_runner_resolve_roadmap_v1",
                "found": False,
                "resolver": {"by": by, "value": value},
                "errors": [{"code": "roadmap_not_found"}],
            }
            output(payload, args.json)
            return 2
        insert_event(conn, int(row["id"]), "roadmap_resolved", details={"by": by, "value": value})
        conn.commit()
        payload = {
            "schema": "roadmap_runner_resolve_roadmap_v1",
            "found": True,
            "resolver": {"by": by, "value": value},
            "roadmap": roadmap_summary(conn, row),
            "errors": [],
        }
    output(payload, args.json)
    return 0


def cmd_resolve_slice(args: argparse.Namespace) -> int:
    with open_hub_db(args.hub_db, args.schema) as conn:
        row, by, value = resolve_slice_row(conn, args)
        if row is None:
            payload = {
                "schema": "roadmap_runner_resolve_slice_v1",
                "found": False,
                "resolver": {"by": by, "value": value},
                "errors": [{"code": "slice_not_found"}],
            }
            output(payload, args.json)
            return 2
        insert_event(
            conn,
            int(row["roadmap_id"]),
            "slice_resolved",
            slice_id=int(row["id"]),
            source_chain_id=row["chain_id"],
            details={"by": by, "value": value},
        )
        conn.commit()
        payload = {
            "schema": "roadmap_runner_resolve_slice_v1",
            "found": True,
            "resolver": {"by": by, "value": value},
            "slice": slice_summary(row),
            "errors": [],
        }
    output(payload, args.json)
    return 0


def normalize_transition_status(status: str) -> str:
    return STATUS_ALIASES.get(status, status)


def transition_slice(
    conn: sqlite3.Connection,
    row: sqlite3.Row,
    target: str,
    blocked_reason: str | None = None,
    dry_run: bool = False,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    to_status = normalize_transition_status(target)
    from_status = row["status"]
    if to_status not in VALID_TRANSITIONS.get(from_status, set()):
        return {}, [{
            "code": "invalid_transition",
            "from_status": from_status,
            "to_status": to_status,
        }]
    projected = dict(slice_summary(row))
    projected["status"] = to_status
    projected["blocked_reason"] = blocked_reason if to_status == "needs_human" else None
    transition = {
        "from_status": from_status,
        "to_status": to_status,
        "requested": target,
    }
    if dry_run:
        return {"transition": transition, "slice": projected}, []

    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(
            """
            UPDATE roadmap_slices
            SET status = ?,
                blocked_reason = ?,
                completed_at = CASE WHEN ? IN ('passed','failed','skipped') THEN datetime('now','localtime') ELSE completed_at END,
                updated_at = datetime('now','localtime')
            WHERE id = ?
            """,
            (to_status, projected["blocked_reason"], to_status, row["id"]),
        )
        if to_status == "running":
            conn.execute(
                "UPDATE roadmaps SET current_slice_id = ?, advance_lock_version = advance_lock_version + 1, updated_at = datetime('now','localtime') WHERE id = ?",
                (row["id"], row["roadmap_id"]),
            )
        else:
            conn.execute(
                "UPDATE roadmaps SET advance_lock_version = advance_lock_version + 1, updated_at = datetime('now','localtime') WHERE id = ?",
                (row["roadmap_id"],),
            )
        insert_event(
            conn,
            int(row["roadmap_id"]),
            "slice_transitioned",
            slice_id=int(row["id"]),
            source_chain_id=row["chain_id"],
            details={
                "from_status": from_status,
                "to_status": to_status,
                "requested": target,
                "blocked_reason": projected["blocked_reason"],
            },
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    refreshed = conn.execute("SELECT * FROM roadmap_slices WHERE id = ?", (row["id"],)).fetchone()
    return {"transition": transition, "slice": slice_summary(refreshed)}, []


def cmd_transition(args: argparse.Namespace) -> int:
    with open_hub_db(args.hub_db, args.schema) as conn:
        if str(args.slice).isdigit():
            row = conn.execute("SELECT * FROM roadmap_slices WHERE id = ?", (int(args.slice),)).fetchone()
        else:
            row = conn.execute("SELECT * FROM roadmap_slices WHERE chain_id = ?", (args.slice,)).fetchone()
        if row is None:
            payload = {
                "schema": "roadmap_runner_transition_result_v1",
                "dry_run": args.dry_run,
                "transition": None,
                "slice": None,
                "errors": [{"code": "slice_not_found", "slice": args.slice}],
            }
            output(payload, args.json)
            return 2
        result, errors = transition_slice(conn, row, args.to, args.blocked_reason, args.dry_run)
        payload = {
            "schema": "roadmap_runner_transition_result_v1",
            "dry_run": args.dry_run,
            "transition": result.get("transition"),
            "slice": result.get("slice"),
            "errors": errors,
        }
    output(payload, args.json)
    return 0 if not errors else 2


def _advance_result(
    outcome: str,
    roadmap: dict[str, Any] | None = None,
    completed_slice: dict[str, Any] | None = None,
    next_slice: dict[str, Any] | None = None,
    created_card_id: int | None = None,
    idempotent: bool = False,
    source_card_id: int | None = None,
    source_chain_id: str | None = None,
    advance_lock_version_before: int | None = None,
    advance_lock_version_after: int | None = None,
    errors: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {
        "schema": "roadmap_runner_advance_result_v1",
        "outcome": outcome,
        "idempotent": idempotent,
        "roadmap": roadmap,
        "completed_slice": completed_slice,
        "next_slice": next_slice,
        "created_card_id": created_card_id,
        "source_card_id": source_card_id,
        "source_chain_id": source_chain_id,
        "advance_lock_version_before": advance_lock_version_before,
        "advance_lock_version_after": advance_lock_version_after,
        "errors": errors or [],
    }


def _dependencies_passed(conn: sqlite3.Connection, slice_row: sqlite3.Row) -> tuple[bool, list[int]]:
    try:
        dep_ids = [int(item) for item in json.loads(slice_row["depends_on_slice_ids_json"] or "[]")]
    except (TypeError, ValueError, json.JSONDecodeError):
        return False, []
    if not dep_ids:
        return True, []
    placeholders = ",".join("?" for _ in dep_ids)
    rows = conn.execute(
        f"SELECT id, status FROM roadmap_slices WHERE id IN ({placeholders})",
        dep_ids,
    ).fetchall()
    passed = {int(row["id"]) for row in rows if row["status"] in {"passed", "skipped"}}
    missing = [dep_id for dep_id in dep_ids if dep_id not in passed]
    return not missing, missing


def _last_json_object(text: str) -> dict[str, Any]:
    decoder = json.JSONDecoder()
    payload: dict[str, Any] | None = None
    preferred: dict[str, Any] | None = None
    for idx, char in enumerate(text):
        if char != "{":
            continue
        try:
            value, _end = decoder.raw_decode(text[idx:])
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict):
            payload = value
            if value.get("created_card_id"):
                preferred = value
    result = preferred or payload
    if result is None:
        raise json.JSONDecodeError("no JSON object found", text, 0)
    return result


def _start_next_slice_card(args: argparse.Namespace, next_slice: dict[str, Any]) -> int:
    cmd = [
        *TASK_CHAIN_COMMAND,
        "start",
        str(next_slice["parent_card_id"]),
        str(next_slice["title"]),
        "--chain",
        str(next_slice["chain_id"]),
        "--a-spec",
        str(next_slice["spec"]),
        "--json",
        "--hub-db",
        str(args.hub_db),
    ]
    if next_slice.get("dispatch_mode_override"):
        cmd.extend(["--dispatch", str(next_slice["dispatch_mode_override"])])
    if next_slice.get("workdir"):
        cmd.extend(["--workdir", str(next_slice["workdir"])])
    proc = subprocess.run(cmd, text=True, capture_output=True, timeout=120)
    if proc.returncode != 0:
        raise RuntimeError(proc.stderr.strip() or proc.stdout.strip() or f"task-chain start exited {proc.returncode}")
    payload = _last_json_object(proc.stdout or "{}")
    created_card_id = payload.get("created_card_id")
    if not created_card_id:
        raise RuntimeError("task-chain start did not return created_card_id")
    return int(created_card_id)


def _update_roadmap_cas(
    conn: sqlite3.Connection,
    sql: str,
    params: tuple[Any, ...],
) -> None:
    cur = conn.execute(sql, params)
    if cur.rowcount != 1:
        raise AdvanceLockConflict("advance_lock_version changed during roadmap advance")


def _compensate_failed_start(
    conn: sqlite3.Connection,
    roadmap_id: int,
    completed_slice_id: int,
    completed_previous_status: str,
    next_slice_id: int,
    roadmap_previous_status: str,
    roadmap_previous_current_slice_id: int | None,
    roadmap_previous_auto_advances_used: int,
    before_version: int,
    source_card_id: int | None,
    source_chain_id: str,
) -> None:
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(
            """
            UPDATE roadmap_slices
            SET status = ?,
                last_card_id = NULL,
                completed_at = NULL,
                updated_at = datetime('now','localtime')
            WHERE id = ?
            """,
            (completed_previous_status, completed_slice_id),
        )
        conn.execute(
            """
            UPDATE roadmap_slices
            SET status = 'pending',
                started_at = NULL,
                first_card_id = NULL,
                last_card_id = NULL,
                updated_at = datetime('now','localtime')
            WHERE id = ? AND first_card_id IS NULL
            """,
            (next_slice_id,),
        )
        conn.execute(
            """
            UPDATE roadmaps
            SET status = ?,
                current_slice_id = ?,
                auto_advances_used_in_run = ?,
                advance_lock_version = ?,
                updated_at = datetime('now','localtime')
            WHERE id = ?
            """,
            (
                roadmap_previous_status,
                roadmap_previous_current_slice_id,
                max(int(roadmap_previous_auto_advances_used), 0),
                before_version,
                roadmap_id,
            ),
        )
        conn.execute(
            """
            DELETE FROM roadmap_events
            WHERE roadmap_id = ?
              AND source_card_id IS ?
              AND source_chain_id = ?
              AND event_type IN ('slice_passed', 'next_slice_started')
            """,
            (roadmap_id, source_card_id, source_chain_id),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise


def cmd_advance(args: argparse.Namespace) -> int:
    source_chain_id = args.chain_id
    with open_hub_db(args.hub_db, args.schema) as conn:
        row = conn.execute("SELECT * FROM roadmap_slices WHERE chain_id = ?", (source_chain_id,)).fetchone()
        if row is None:
            payload = _advance_result(
                "noop_not_roadmap_chain",
                source_card_id=args.source_card,
                source_chain_id=source_chain_id,
            )
            output(payload, args.json)
            return 0

        roadmap = conn.execute("SELECT * FROM roadmaps WHERE id = ?", (row["roadmap_id"],)).fetchone()
        if roadmap is None:
            payload = _advance_result(
                "error",
                completed_slice=slice_summary(row),
                source_card_id=args.source_card,
                source_chain_id=source_chain_id,
                errors=[{"code": "roadmap_not_found"}],
            )
            output(payload, args.json)
            return 1
        if int(roadmap["auto_advances_used_in_run"]) >= int(roadmap["max_auto_advances_per_run"]):
            conn.execute(
                """
                UPDATE roadmaps
                SET auto_advances_used_in_run = 0,
                    updated_at = datetime('now','localtime')
                WHERE id = ?
                """,
                (roadmap["id"],),
            )
            conn.commit()
            roadmap = conn.execute("SELECT * FROM roadmaps WHERE id = ?", (row["roadmap_id"],)).fetchone()

        if row["status"] == "passed":
            next_existing = conn.execute(
                """
                SELECT * FROM roadmap_slices
                WHERE roadmap_id = ? AND slice_order > ? AND first_card_id IS NOT NULL
                ORDER BY slice_order LIMIT 1
                """,
                (row["roadmap_id"], row["slice_order"]),
            ).fetchone()
            if next_existing:
                payload = _advance_result(
                    "started_next_slice",
                    roadmap=roadmap_summary(conn, roadmap),
                    completed_slice=slice_summary(row),
                    next_slice=slice_summary(next_existing),
                    created_card_id=next_existing["first_card_id"],
                    idempotent=True,
                    source_card_id=args.source_card,
                    source_chain_id=source_chain_id,
                    advance_lock_version_before=roadmap["advance_lock_version"],
                    advance_lock_version_after=roadmap["advance_lock_version"],
                )
                output(payload, args.json)
                return 0
            if roadmap["status"] == "completed":
                payload = _advance_result(
                    "completed_roadmap",
                    roadmap=roadmap_summary(conn, roadmap),
                    completed_slice=slice_summary(row),
                    idempotent=True,
                    source_card_id=args.source_card,
                    source_chain_id=source_chain_id,
                    advance_lock_version_before=roadmap["advance_lock_version"],
                    advance_lock_version_after=roadmap["advance_lock_version"],
                )
                output(payload, args.json)
                return 0
        elif row["status"] not in {"ready", "running"}:
            payload = _advance_result(
                "error",
                roadmap=roadmap_summary(conn, roadmap),
                completed_slice=slice_summary(row),
                source_card_id=args.source_card,
                source_chain_id=source_chain_id,
                advance_lock_version_before=roadmap["advance_lock_version"],
                advance_lock_version_after=roadmap["advance_lock_version"],
                errors=[{"code": "invalid_completed_slice_state", "status": row["status"]}],
            )
            output(payload, args.json)
            return 1

        if roadmap["status"] == "paused":
            payload = _advance_result(
                "noop_paused",
                roadmap=roadmap_summary(conn, roadmap),
                completed_slice=slice_summary(row),
                source_card_id=args.source_card,
                source_chain_id=source_chain_id,
                advance_lock_version_before=roadmap["advance_lock_version"],
                advance_lock_version_after=roadmap["advance_lock_version"],
            )
            output(payload, args.json)
            return 0

        created_card_id = None
        next_slice_for_start: dict[str, Any] | None = None
        rollback_start_state: dict[str, Any] | None = None
        outcome = "error"
        rc = 1
        before_version = int(roadmap["advance_lock_version"])
        conn.execute("BEGIN IMMEDIATE")
        try:
            current = conn.execute("SELECT * FROM roadmap_slices WHERE id = ?", (row["id"],)).fetchone()
            locked_roadmap = conn.execute("SELECT * FROM roadmaps WHERE id = ?", (row["roadmap_id"],)).fetchone()
            before_version = int(locked_roadmap["advance_lock_version"])
            if current["status"] != "passed":
                conn.execute(
                    """
                    UPDATE roadmap_slices
                    SET status = 'passed', last_card_id = ?, completed_at = datetime('now','localtime'), updated_at = datetime('now','localtime')
                    WHERE id = ?
                    """,
                    (args.source_card, current["id"]),
                )
                insert_event(
                    conn,
                    int(current["roadmap_id"]),
                    "slice_passed",
                    slice_id=int(current["id"]),
                    source_card_id=args.source_card,
                    source_chain_id=source_chain_id,
                )
            next_row = conn.execute(
                """
                SELECT * FROM roadmap_slices
                WHERE roadmap_id = ? AND slice_order > ?
                ORDER BY slice_order LIMIT 1
                """,
                (current["roadmap_id"], current["slice_order"]),
            ).fetchone()
            if next_row is None:
                _update_roadmap_cas(
                    conn,
                    """
                    UPDATE roadmaps
                    SET status = 'completed',
                        current_slice_id = NULL,
                        completed_at = datetime('now','localtime'),
                        advance_lock_version = advance_lock_version + 1,
                        updated_at = datetime('now','localtime')
                    WHERE id = ? AND advance_lock_version = ?
                    """,
                    (current["roadmap_id"], before_version),
                )
                insert_event(conn, int(current["roadmap_id"]), "roadmap_completed", slice_id=int(current["id"]), source_card_id=args.source_card, source_chain_id=source_chain_id)
                outcome = "completed_roadmap"
                rc = 0
            elif next_row["first_card_id"]:
                outcome = "started_next_slice"
                created_card_id = int(next_row["first_card_id"])
                rc = 0
            else:
                deps_ok, missing_deps = _dependencies_passed(conn, next_row)
                needs_human_reason = None
                if not deps_ok:
                    needs_human_reason = {"code": "dependencies_not_passed", "missing_dependency_slice_ids": missing_deps}
                elif next_row["blocked_reason"]:
                    needs_human_reason = {"code": "slice_blocked", "blocked_reason": next_row["blocked_reason"]}
                elif next_row["requires_human_approval_before_start"] and not next_row["human_approved_at"]:
                    needs_human_reason = {"code": "requires_human_approval_before_start"}
                elif locked_roadmap["requires_human_approval_after_each_slice"]:
                    needs_human_reason = {"code": "requires_human_approval_after_each_slice"}
                if needs_human_reason:
                    insert_event(conn, int(current["roadmap_id"]), "advance_needs_human", slice_id=int(next_row["id"]), source_card_id=args.source_card, source_chain_id=source_chain_id, details=needs_human_reason)
                    _update_roadmap_cas(
                        conn,
                        "UPDATE roadmaps SET advance_lock_version = advance_lock_version + 1, updated_at = datetime('now','localtime') WHERE id = ? AND advance_lock_version = ?",
                        (current["roadmap_id"], before_version),
                    )
                    outcome = "needs_human"
                    rc = 2
                elif int(locked_roadmap["auto_advances_used_in_run"]) >= int(locked_roadmap["max_auto_advances_per_run"]):
                    insert_event(conn, int(current["roadmap_id"]), "advance_max_guard", slice_id=int(next_row["id"]), source_card_id=args.source_card, source_chain_id=source_chain_id)
                    _update_roadmap_cas(
                        conn,
                        "UPDATE roadmaps SET advance_lock_version = advance_lock_version + 1, updated_at = datetime('now','localtime') WHERE id = ? AND advance_lock_version = ?",
                        (current["roadmap_id"], before_version),
                    )
                    outcome = "noop_max_advance_guard"
                    rc = 0
                else:
                    conn.execute(
                        """
                        UPDATE roadmap_slices
                        SET status = 'running', started_at = COALESCE(started_at, datetime('now','localtime')), updated_at = datetime('now','localtime')
                        WHERE id = ?
                        """,
                        (next_row["id"],),
                    )
                    _update_roadmap_cas(
                        conn,
                        """
                        UPDATE roadmaps
                        SET status = CASE WHEN status = 'draft' THEN 'active' ELSE status END,
                            current_slice_id = ?,
                            auto_advances_used_in_run = auto_advances_used_in_run + 1,
                            advance_lock_version = advance_lock_version + 1,
                            updated_at = datetime('now','localtime')
                        WHERE id = ? AND advance_lock_version = ?
                        """,
                        (next_row["id"], current["roadmap_id"], before_version),
                    )
                    insert_event(conn, int(current["roadmap_id"]), "next_slice_started", slice_id=int(next_row["id"]), source_card_id=args.source_card, source_chain_id=source_chain_id)
                    next_slice_for_start = slice_summary(next_row)
                    rollback_start_state = {
                        "roadmap_id": int(current["roadmap_id"]),
                        "completed_slice_id": int(current["id"]),
                        "completed_previous_status": current["status"],
                        "next_slice_id": int(next_row["id"]),
                        "roadmap_previous_status": locked_roadmap["status"],
                        "roadmap_previous_current_slice_id": locked_roadmap["current_slice_id"],
                        "roadmap_previous_auto_advances_used": int(locked_roadmap["auto_advances_used_in_run"]),
                        "before_version": before_version,
                    }
                    outcome = "started_next_slice"
                    rc = 0
            conn.commit()
        except AdvanceLockConflict as exc:
            conn.rollback()
            payload = _advance_result(
                "error",
                source_card_id=args.source_card,
                source_chain_id=source_chain_id,
                advance_lock_version_before=before_version,
                errors=[{"code": "advance_lock_version_conflict", "detail": str(exc)}],
            )
            output(payload, args.json)
            return 1
        except Exception:
            conn.rollback()
            raise

        if next_slice_for_start is not None:
            try:
                created_card_id = _start_next_slice_card(args, next_slice_for_start)
                conn.execute(
                    "UPDATE roadmap_slices SET first_card_id = ?, last_card_id = ?, updated_at = datetime('now','localtime') WHERE id = ?",
                    (created_card_id, created_card_id, next_slice_for_start["id"]),
                )
                conn.commit()
            except Exception as exc:
                if rollback_start_state is not None:
                    _compensate_failed_start(
                        conn,
                        source_card_id=args.source_card,
                        source_chain_id=source_chain_id,
                        **rollback_start_state,
                    )
                payload = _advance_result(
                    "error",
                    source_card_id=args.source_card,
                    source_chain_id=source_chain_id,
                    errors=[{"code": "task_chain_start_failed", "detail": str(exc)}],
                )
                output(payload, args.json)
                return 1

        refreshed_roadmap = conn.execute("SELECT * FROM roadmaps WHERE id = ?", (row["roadmap_id"],)).fetchone()
        completed = conn.execute("SELECT * FROM roadmap_slices WHERE id = ?", (row["id"],)).fetchone()
        next_refreshed = None
        if next_slice_for_start is not None:
            next_refreshed = conn.execute("SELECT * FROM roadmap_slices WHERE id = ?", (next_slice_for_start["id"],)).fetchone()
        else:
            next_refreshed = conn.execute(
                "SELECT * FROM roadmap_slices WHERE roadmap_id = ? AND slice_order > ? ORDER BY slice_order LIMIT 1",
                (row["roadmap_id"], row["slice_order"]),
            ).fetchone()
        payload = _advance_result(
            outcome,
            roadmap=roadmap_summary(conn, refreshed_roadmap),
            completed_slice=slice_summary(completed),
            next_slice=slice_summary(next_refreshed) if next_refreshed else None,
            created_card_id=created_card_id,
            source_card_id=args.source_card,
            source_chain_id=source_chain_id,
            advance_lock_version_before=before_version,
            advance_lock_version_after=refreshed_roadmap["advance_lock_version"],
        )
    output(payload, args.json)
    return rc


def _supervisor_result(
    *,
    dry_run: bool,
    locked: bool = False,
    results: list[dict[str, Any]] | None = None,
    skipped: list[dict[str, Any]] | None = None,
    errors: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    result_items = results or []
    skipped_items = skipped or []
    error_items = errors or []
    return {
        "schema": "roadmap_runner_supervise_result_v1",
        "dry_run": dry_run,
        "locked": locked,
        "advanced_count": sum(1 for item in result_items if item.get("advanced")),
        "dispatched_count": sum(1 for item in result_items if item.get("dispatched")),
        "skipped_count": len(skipped_items),
        "error_count": len(error_items),
        "results": result_items,
        "skipped": skipped_items,
        "errors": error_items,
    }


def _supervisor_lock_path(hub_db: Path) -> Path:
    return Path(str(hub_db) + ".roadmap-supervisor.lock")


def _running_supervisor_candidates(conn: sqlite3.Connection, limit: int) -> list[dict[str, Any]]:
    rows = conn.execute(
        """
        SELECT
          r.id AS roadmap_id,
          r.slug AS roadmap_slug,
          r.status AS roadmap_status,
          r.parent_card_id AS roadmap_parent_card_id,
          r.max_auto_advances_per_run AS max_auto_advances_per_run,
          r.auto_advances_used_in_run AS auto_advances_used_in_run,
          s.id AS slice_id,
          s.slice_order AS slice_order,
          s.slug AS slice_slug,
          s.status AS slice_status,
          s.chain_id AS chain_id,
          s.parent_card_id AS parent_card_id,
          s.first_card_id AS first_card_id,
          s.last_card_id AS last_card_id
        FROM roadmaps r
        JOIN roadmap_slices s ON s.roadmap_id = r.id
        WHERE s.status = 'running'
          AND s.chain_id IS NOT NULL
        ORDER BY r.id, s.slice_order
        LIMIT ?
        """,
        (limit,),
    ).fetchall()
    return [dict(row) for row in rows]


def _task_chain_probe(args: argparse.Namespace, candidate: dict[str, Any]) -> tuple[int, dict[str, Any] | None, str]:
    cmd = [
        *TASK_CHAIN_COMMAND,
        "advance",
        str(candidate["parent_card_id"] or candidate["roadmap_parent_card_id"]),
        "--chain",
        str(candidate["chain_id"]),
        "--dry-run",
        "--json",
        "--hub-db",
        str(args.hub_db),
    ]
    proc = subprocess.run(cmd, text=True, capture_output=True, timeout=args.task_chain_timeout_seconds)
    try:
        payload = json.loads(proc.stdout or "{}")
    except json.JSONDecodeError:
        payload = None
    return proc.returncode, payload if isinstance(payload, dict) else None, proc.stderr.strip()


def _run_advance_for_supervisor(args: argparse.Namespace, candidate: dict[str, Any], source_card_id: int | None) -> tuple[int, dict[str, Any]]:
    advance_args = argparse.Namespace(
        hub_db=args.hub_db,
        schema=args.schema,
        chain_id=candidate["chain_id"],
        source_card=source_card_id,
        json=True,
    )
    stdout = io.StringIO()
    with contextlib.redirect_stdout(stdout):
        rc = cmd_advance(advance_args)
    text = stdout.getvalue() or "{}"
    try:
        payload = json.loads(text)
    except json.JSONDecodeError:
        payload = _last_json_object(text)
    return rc, payload


def _dispatch_ready(args: argparse.Namespace) -> tuple[int, str, str]:
    cmd = [*READY_DISPATCHER_COMMAND]
    if args.dispatch_receipt:
        cmd.append("--receipt")
    proc = subprocess.run(cmd, text=True, capture_output=True, timeout=args.ready_dispatch_timeout_seconds)
    return proc.returncode, proc.stdout.strip(), proc.stderr.strip()


def _supervisor_skip(candidate: dict[str, Any], reason: str) -> dict[str, Any]:
    return {
        "roadmap_id": candidate["roadmap_id"],
        "roadmap_slug": candidate["roadmap_slug"],
        "slice_id": candidate["slice_id"],
        "chain_id": candidate["chain_id"],
        "reason": reason,
    }


def cmd_supervise(args: argparse.Namespace) -> int:
    lock_path = args.lock_path or _supervisor_lock_path(args.hub_db)
    with SupervisorLock(lock_path, args.lock_stale_after_seconds) as lock:
        if not lock.acquired:
            payload = _supervisor_result(dry_run=args.dry_run, locked=True, skipped=[{"reason": "lock_held", "lock_path": str(lock_path)}])
            output(payload, args.json)
            return 0

        results: list[dict[str, Any]] = []
        skipped: list[dict[str, Any]] = []
        errors: list[dict[str, Any]] = []
        # The roadmap DB column records recent advance history, but supervisor
        # budget enforcement is per invocation/tick.
        roadmap_advances_used: dict[int, int] = {}
        with open_hub_db(args.hub_db, args.schema) as conn:
            candidates = _running_supervisor_candidates(conn, args.scan_limit)
            for candidate in candidates:
                if len(results) >= args.max_advances:
                    skipped.append(_supervisor_skip(candidate, "max_advances"))
                    continue
                if candidate["roadmap_status"] in {"paused", "needs_human", "completed"}:
                    skipped.append(_supervisor_skip(candidate, f"roadmap_status:{candidate['roadmap_status']}"))
                    continue
                if int(candidate["max_auto_advances_per_run"]) <= 0:
                    skipped.append(_supervisor_skip(candidate, "max_auto_advances_per_run"))
                    continue
                roadmap_id = int(candidate["roadmap_id"])
                max_auto_advances = int(candidate["max_auto_advances_per_run"])
                if roadmap_advances_used.get(roadmap_id, 0) >= max_auto_advances:
                    skipped.append(_supervisor_skip(candidate, "max_auto_advances_per_run"))
                    continue

                probe_rc, probe_payload, probe_stderr = _task_chain_probe(args, candidate)
                if probe_rc not in {0, 2} or not probe_payload:
                    errors.append({
                        **_supervisor_skip(candidate, "task_chain_probe_failed"),
                        "returncode": probe_rc,
                        "stderr": probe_stderr,
                    })
                    continue
                if probe_payload.get("kind") != "complete":
                    skipped.append(_supervisor_skip(candidate, f"task_chain:{probe_payload.get('kind') or 'unknown'}"))
                    continue

                source_card_id = probe_payload.get("source_card_id") or candidate.get("last_card_id") or candidate.get("first_card_id")
                source_card_id = int(source_card_id) if source_card_id is not None else None
                if args.dry_run:
                    results.append({
                        "roadmap_id": candidate["roadmap_id"],
                        "slice_id": candidate["slice_id"],
                        "chain_id": candidate["chain_id"],
                        "source_card_id": source_card_id,
                        "would_advance": True,
                        "advanced": False,
                        "dispatched": False,
                    })
                    roadmap_advances_used[roadmap_id] = roadmap_advances_used.get(roadmap_id, 0) + 1
                    continue

                advance_rc, advance_payload = _run_advance_for_supervisor(args, candidate, source_card_id)
                dispatched = False
                dispatch_result = None
                if advance_rc == 0 and advance_payload.get("outcome") == "started_next_slice":
                    dispatch_rc, dispatch_stdout, dispatch_stderr = _dispatch_ready(args)
                    dispatched = dispatch_rc == 0
                    dispatch_result = {
                        "returncode": dispatch_rc,
                        "stdout": dispatch_stdout,
                        "stderr": dispatch_stderr,
                    }
                if advance_rc == 0 and advance_payload.get("outcome") in {"started_next_slice", "completed_roadmap"}:
                    insert_event(
                        conn,
                        int(candidate["roadmap_id"]),
                        "auto_supervisor_chain_complete",
                        slice_id=int(candidate["slice_id"]),
                        source_card_id=source_card_id,
                        source_chain_id=str(candidate["chain_id"]),
                        details={"source": "roadmap-runner supervise"},
                    )
                    insert_event(
                        conn,
                        int(candidate["roadmap_id"]),
                        f"auto_supervisor_{advance_payload['outcome']}",
                        slice_id=int(candidate["slice_id"]),
                        source_card_id=source_card_id,
                        source_chain_id=str(candidate["chain_id"]),
                        details={"dispatch": dispatch_result},
                    )
                    conn.commit()
                elif advance_rc == 2:
                    insert_event(
                        conn,
                        int(candidate["roadmap_id"]),
                        "auto_supervisor_needs_human",
                        slice_id=int(candidate["slice_id"]),
                        source_card_id=source_card_id,
                        source_chain_id=str(candidate["chain_id"]),
                        details={"advance": advance_payload},
                    )
                    conn.commit()
                elif advance_rc not in {0, 2}:
                    insert_event(
                        conn,
                        int(candidate["roadmap_id"]),
                        "auto_supervisor_advance_failed",
                        slice_id=int(candidate["slice_id"]),
                        source_card_id=source_card_id,
                        source_chain_id=str(candidate["chain_id"]),
                        details={"returncode": advance_rc, "advance": advance_payload},
                    )
                    conn.commit()
                    errors.append({
                        **_supervisor_skip(candidate, "advance_failed"),
                        "returncode": advance_rc,
                        "advance": advance_payload,
                    })
                results.append({
                    "roadmap_id": candidate["roadmap_id"],
                    "slice_id": candidate["slice_id"],
                    "chain_id": candidate["chain_id"],
                    "source_card_id": source_card_id,
                    "advanced": advance_rc == 0 and advance_payload.get("outcome") in {"started_next_slice", "completed_roadmap"},
                    "dispatched": dispatched,
                    "advance": advance_payload,
                    "dispatch": dispatch_result,
                })
                if advance_rc == 0 and advance_payload.get("outcome") in {"started_next_slice", "completed_roadmap"}:
                    roadmap_advances_used[roadmap_id] = roadmap_advances_used.get(roadmap_id, 0) + 1

        payload = _supervisor_result(dry_run=args.dry_run, results=results, skipped=skipped, errors=errors)
        output(payload, args.json)
        return 0 if not errors else 1


def _card_summary(row: sqlite3.Row | None) -> dict[str, Any] | None:
    if row is None:
        return None
    return {
        "id": row["id"],
        "title": row["title"],
        "status": row["status"],
        "type": row["type"],
        "dispatch_mode": row["dispatch_mode"],
        "parent_id": row["parent_id"],
    }


def _worker_runs_summary(conn: sqlite3.Connection, card_ids: list[int]) -> dict[str, Any]:
    if not card_ids:
        return {"count": 0, "latest": None}
    placeholders = ",".join("?" for _ in card_ids)
    count = conn.execute(
        f"SELECT COUNT(*) FROM worker_runs WHERE card_id IN ({placeholders})",
        card_ids,
    ).fetchone()[0]
    latest = conn.execute(
        f"""
        SELECT lease_id, card_id, status, dispatch_mode, mode_name, provider, model,
               session_key, result_summary, started_at, finished_at, updated_at
        FROM worker_runs
        WHERE card_id IN ({placeholders})
        ORDER BY id DESC LIMIT 1
        """,
        card_ids,
    ).fetchone()
    return {"count": count, "latest": dict(latest) if latest else None}


def mission_status_payload(conn: sqlite3.Connection, roadmap_row: sqlite3.Row) -> dict[str, Any]:
    slices = []
    for row in conn.execute(
        "SELECT * FROM roadmap_slices WHERE roadmap_id = ? ORDER BY slice_order",
        (roadmap_row["id"],),
    ).fetchall():
        summary = slice_summary(row)
        card_ids = [int(card_id) for card_id in (row["first_card_id"], row["last_card_id"]) if card_id]
        unique_card_ids = sorted(set(card_ids))
        cards = []
        if unique_card_ids:
            placeholders = ",".join("?" for _ in unique_card_ids)
            cards = [
                _card_summary(card)
                for card in conn.execute(
                    f"SELECT * FROM cards WHERE id IN ({placeholders}) ORDER BY id",
                    unique_card_ids,
                ).fetchall()
            ]
        summary["task_cards"] = [card for card in cards if card is not None]
        summary["worker_runs_summary"] = _worker_runs_summary(conn, unique_card_ids)
        summary["dependencies"] = summary.get("depends_on_slice_ids") or []
        summary["blockers"] = [row["blocked_reason"]] if row["blocked_reason"] else []
        slices.append(summary)
    recent_events = [
        dict(event)
        for event in conn.execute(
            """
            SELECT id, roadmap_id, slice_id, event_type, source_card_id,
                   source_chain_id, details_json, created_at
            FROM roadmap_events
            WHERE roadmap_id = ?
            ORDER BY id DESC LIMIT 20
            """,
            (roadmap_row["id"],),
        ).fetchall()
    ]
    return {
        "schema": "roadmap_runner_mission_status_v1",
        "roadmap": roadmap_summary(conn, roadmap_row),
        "slices": slices,
        "recent_events": recent_events,
    }


def cmd_mission_status(args: argparse.Namespace) -> int:
    with open_hub_db(args.hub_db, args.schema) as conn:
        row = _roadmap_by_slug_or_id(conn, args.roadmap)
        if row is None:
            payload = {
                "schema": "roadmap_runner_mission_status_v1",
                "roadmap": None,
                "slices": [],
                "recent_events": [],
                "errors": [{"code": "roadmap_not_found", "roadmap": args.roadmap}],
            }
            output(payload, args.json)
            return 2
        payload = mission_status_payload(conn, row)
        payload["errors"] = []
    output(payload, args.json)
    return 0


def _show_or_status(args: argparse.Namespace, full: bool) -> int:
    with open_hub_db(args.hub_db, args.schema) as conn:
        row = _roadmap_by_slug_or_id(conn, args.roadmap)
        if row is None:
            payload = {
                "schema": "roadmap_runner_show_result_v1" if full else "roadmap_runner_status_v1",
                "found": False,
                "errors": [{"code": "roadmap_not_found", "roadmap": args.roadmap}],
            }
            output(payload, args.json)
            return 2
        payload = {
            "schema": "roadmap_runner_show_result_v1" if full else "roadmap_runner_status_v1",
            "found": True,
            "roadmap": roadmap_summary(conn, row),
        }
        if full:
            payload["slices"] = read_slices(conn, int(row["id"]))
    output(payload, args.json)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Roadmap Runner v1 schema and dry-run CLI.")
    parser.add_argument("--hub-db", type=Path, default=DEFAULT_HUB_DB)
    parser.add_argument("--schema", type=Path, default=DEFAULT_HUB_SCHEMA)
    sub = parser.add_subparsers(dest="command", required=True)

    def add_common(cmd: argparse.ArgumentParser) -> None:
        cmd.add_argument("--hub-db", type=Path, default=DEFAULT_HUB_DB)
        cmd.add_argument("--schema", type=Path, default=DEFAULT_HUB_SCHEMA)

    create = sub.add_parser("create")
    add_common(create)
    create.add_argument("--slug", required=True)
    create.add_argument("--title", required=True)
    create.add_argument("--parent-card", required=True, type=int)
    create.add_argument("--slices-file", required=True, type=Path)
    create.add_argument("--dry-run", action="store_true")
    create.add_argument("--json", action="store_true")

    seed = sub.add_parser("seed")
    add_common(seed)
    seed.add_argument("--roadmap", required=True)
    seed.add_argument("--slices-file", required=True, type=Path)
    seed.add_argument("--dry-run", action="store_true")
    seed.add_argument("--json", action="store_true")

    seed_card = sub.add_parser("seed-from-card")
    add_common(seed_card)
    seed_card.add_argument("--parent-card", required=True, type=int)
    seed_card.add_argument("--dry-run", action="store_true")
    seed_card.add_argument("--json", action="store_true")

    resolve_roadmap = sub.add_parser("resolve-roadmap")
    add_common(resolve_roadmap)
    resolve_roadmap.add_argument("--id", type=int)
    resolve_roadmap.add_argument("--slug")
    resolve_roadmap.add_argument("--parent-card", type=int)
    resolve_roadmap.add_argument("--chain-id")
    resolve_roadmap.add_argument("--json", action="store_true")

    resolve_slice = sub.add_parser("resolve-slice")
    add_common(resolve_slice)
    resolve_slice.add_argument("--id", type=int)
    resolve_slice.add_argument("--chain-id")
    resolve_slice.add_argument("--roadmap")
    resolve_slice.add_argument("--slice-slug")
    resolve_slice.add_argument("--slice-order", type=int)
    resolve_slice.add_argument("--json", action="store_true")

    transition = sub.add_parser(
        "transition",
        help="transition a slice; --to accepts ready, running, needs_human, passed, failed, skipped; aliases active->running, blocked->needs_human",
        description=(
            "Transition a roadmap slice. Public transitions: pending->ready/needs_human, "
            "ready->running/needs_human/skipped, running->passed/failed/needs_human/skipped. "
            "Aliases: active->running, blocked->needs_human. Roadmap advance may set running internally."
        ),
    )
    add_common(transition)
    transition.add_argument("--slice", required=True)
    transition.add_argument("--to", required=True)
    transition.add_argument("--blocked-reason")
    transition.add_argument("--dry-run", action="store_true")
    transition.add_argument("--json", action="store_true")

    advance = sub.add_parser("advance")
    add_common(advance)
    advance.add_argument("--chain-id", required=True)
    advance.add_argument("--source-card", type=int)
    advance.add_argument("--json", action="store_true")

    supervise = sub.add_parser(
        "supervise",
        help="scan running roadmap slices and auto-advance completed ABC chains",
    )
    add_common(supervise)
    supervise.add_argument("--dry-run", action="store_true")
    supervise.add_argument("--json", action="store_true")
    supervise.add_argument("--max-advances", type=int, default=1)
    supervise.add_argument("--scan-limit", type=int, default=20)
    supervise.add_argument("--lock-path", type=Path)
    supervise.add_argument("--lock-stale-after-seconds", type=int, default=3600)
    supervise.add_argument("--task-chain-timeout-seconds", type=int, default=120)
    supervise.add_argument("--ready-dispatch-timeout-seconds", type=int, default=120)
    supervise.add_argument("--dispatch-receipt", dest="dispatch_receipt", action="store_true", default=True)
    supervise.add_argument("--no-dispatch-receipt", dest="dispatch_receipt", action="store_false")

    validate = sub.add_parser("validate")
    add_common(validate)
    validate.add_argument("--slug")
    validate.add_argument("--roadmap")
    validate.add_argument("--slices-file", required=True, type=Path)
    validate.add_argument("--json", action="store_true")

    for name in ("status", "show"):
        cmd = sub.add_parser(name)
        add_common(cmd)
        cmd.add_argument("--roadmap", required=True)
        cmd.add_argument("--json", action="store_true")

    mission = sub.add_parser("mission-status")
    add_common(mission)
    mission.add_argument("--roadmap", required=True)
    mission.add_argument("--json", action="store_true")

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args((argv or sys.argv)[1:])
    if args.command == "create":
        return cmd_create(args)
    if args.command == "seed":
        return cmd_seed(args)
    if args.command == "seed-from-card":
        return cmd_seed_from_card(args)
    if args.command == "resolve-roadmap":
        return cmd_resolve_roadmap(args)
    if args.command == "resolve-slice":
        return cmd_resolve_slice(args)
    if args.command == "transition":
        return cmd_transition(args)
    if args.command == "advance":
        return cmd_advance(args)
    if args.command == "supervise":
        return cmd_supervise(args)
    if args.command == "validate":
        return cmd_validate(args)
    if args.command == "status":
        return _show_or_status(args, full=False)
    if args.command == "show":
        return _show_or_status(args, full=True)
    if args.command == "mission-status":
        return cmd_mission_status(args)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
