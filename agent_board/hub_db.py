"""Shared hub.db schema and migration helpers for Agent Board."""

from __future__ import annotations

import sqlite3
from typing import Sequence


ColumnSpec = tuple[str, str]

PROJECT_LEGACY_COLUMNS: tuple[ColumnSpec, ...] = (
    ("description", "ALTER TABLE projects ADD COLUMN description TEXT"),
    ("memo", "ALTER TABLE projects ADD COLUMN memo TEXT"),
    ("color", "ALTER TABLE projects ADD COLUMN color TEXT"),
    ("created_at", "ALTER TABLE projects ADD COLUMN created_at TEXT"),
    ("updated_at", "ALTER TABLE projects ADD COLUMN updated_at TEXT"),
)

CARD_LEGACY_COLUMNS: tuple[ColumnSpec, ...] = (
    ("parent_id", "ALTER TABLE cards ADD COLUMN parent_id INTEGER REFERENCES cards(id) ON DELETE SET NULL"),
    ("suggested_model", "ALTER TABLE cards ADD COLUMN suggested_model TEXT"),
    ("assigned_model", "ALTER TABLE cards ADD COLUMN assigned_model TEXT"),
    ("dispatch_mode", "ALTER TABLE cards ADD COLUMN dispatch_mode TEXT"),
    ("context", "ALTER TABLE cards ADD COLUMN context TEXT"),
    ("acceptance", "ALTER TABLE cards ADD COLUMN acceptance TEXT"),
    ("refs", "ALTER TABLE cards ADD COLUMN refs TEXT"),
    ("provenance", "ALTER TABLE cards ADD COLUMN provenance TEXT"),
    ("spec", "ALTER TABLE cards ADD COLUMN spec TEXT"),
    ("trigger_context", "ALTER TABLE cards ADD COLUMN trigger_context TEXT"),
    ("result_log", "ALTER TABLE cards ADD COLUMN result_log TEXT"),
    ("result_log_full_path", "ALTER TABLE cards ADD COLUMN result_log_full_path TEXT"),
    ("attempted_by", "ALTER TABLE cards ADD COLUMN attempted_by TEXT"),
    ("source_channel", "ALTER TABLE cards ADD COLUMN source_channel TEXT"),
    ("discord_message_id", "ALTER TABLE cards ADD COLUMN discord_message_id TEXT"),
    ("discord_sync_status", "ALTER TABLE cards ADD COLUMN discord_sync_status TEXT NOT NULL DEFAULT 'sync_pending'"),
    ("last_sync_error", "ALTER TABLE cards ADD COLUMN last_sync_error TEXT"),
    ("sync_attempted_at", "ALTER TABLE cards ADD COLUMN sync_attempted_at TEXT"),
    ("sync_version", "ALTER TABLE cards ADD COLUMN sync_version INTEGER NOT NULL DEFAULT 0"),
    ("created_at", "ALTER TABLE cards ADD COLUMN created_at TEXT"),
    ("updated_at", "ALTER TABLE cards ADD COLUMN updated_at TEXT"),
)

WORKER_RUNS_LEGACY_COLUMNS: tuple[ColumnSpec, ...] = (
    ("pid", "ALTER TABLE worker_runs ADD COLUMN pid INTEGER"),
    ("heartbeat_at", "ALTER TABLE worker_runs ADD COLUMN heartbeat_at TEXT"),
    ("finished_at", "ALTER TABLE worker_runs ADD COLUMN finished_at TEXT"),
    ("log_path", "ALTER TABLE worker_runs ADD COLUMN log_path TEXT"),
    ("role", "ALTER TABLE worker_runs ADD COLUMN role TEXT"),
    ("mode_name", "ALTER TABLE worker_runs ADD COLUMN mode_name TEXT"),
    ("project_slug", "ALTER TABLE worker_runs ADD COLUMN project_slug TEXT"),
    ("chain_id", "ALTER TABLE worker_runs ADD COLUMN chain_id TEXT"),
    ("parent_id", "ALTER TABLE worker_runs ADD COLUMN parent_id INTEGER REFERENCES cards(id) ON DELETE SET NULL"),
    ("session_key", "ALTER TABLE worker_runs ADD COLUMN session_key TEXT"),
    ("provider", "ALTER TABLE worker_runs ADD COLUMN provider TEXT"),
    ("model", "ALTER TABLE worker_runs ADD COLUMN model TEXT"),
    ("transcript_path", "ALTER TABLE worker_runs ADD COLUMN transcript_path TEXT"),
    ("stdout_path", "ALTER TABLE worker_runs ADD COLUMN stdout_path TEXT"),
    ("stderr_path", "ALTER TABLE worker_runs ADD COLUMN stderr_path TEXT"),
    ("jsonl_path", "ALTER TABLE worker_runs ADD COLUMN jsonl_path TEXT"),
    ("final_assistant_message_path", "ALTER TABLE worker_runs ADD COLUMN final_assistant_message_path TEXT"),
    ("handoff_block_path", "ALTER TABLE worker_runs ADD COLUMN handoff_block_path TEXT"),
    ("provider_thread_id", "ALTER TABLE worker_runs ADD COLUMN provider_thread_id TEXT"),
    ("transcript_baseline_offset", "ALTER TABLE worker_runs ADD COLUMN transcript_baseline_offset INTEGER"),
    ("handoff_status", "ALTER TABLE worker_runs ADD COLUMN handoff_status TEXT"),
    ("handoff_role", "ALTER TABLE worker_runs ADD COLUMN handoff_role TEXT"),
    ("handoff_verdict", "ALTER TABLE worker_runs ADD COLUMN handoff_verdict TEXT"),
    ("handoff_json", "ALTER TABLE worker_runs ADD COLUMN handoff_json TEXT"),
    ("handoff_error", "ALTER TABLE worker_runs ADD COLUMN handoff_error TEXT"),
    ("created_at", "ALTER TABLE worker_runs ADD COLUMN created_at TEXT"),
    ("updated_at", "ALTER TABLE worker_runs ADD COLUMN updated_at TEXT"),
)

CARD_POST_SCHEMA_COLUMNS: tuple[ColumnSpec, ...] = (
    ("parent_id", "ALTER TABLE cards ADD COLUMN parent_id INTEGER REFERENCES cards(id) ON DELETE SET NULL"),
    ("context", "ALTER TABLE cards ADD COLUMN context TEXT"),
    ("acceptance", "ALTER TABLE cards ADD COLUMN acceptance TEXT"),
    ("refs", "ALTER TABLE cards ADD COLUMN refs TEXT"),
    ("provenance", "ALTER TABLE cards ADD COLUMN provenance TEXT"),
    ("discord_sync_status", "ALTER TABLE cards ADD COLUMN discord_sync_status TEXT NOT NULL DEFAULT 'sync_pending'"),
    ("last_sync_error", "ALTER TABLE cards ADD COLUMN last_sync_error TEXT"),
    ("sync_attempted_at", "ALTER TABLE cards ADD COLUMN sync_attempted_at TEXT"),
    ("sync_version", "ALTER TABLE cards ADD COLUMN sync_version INTEGER NOT NULL DEFAULT 0"),
)

CARD_DISCUSSION_POST_SCHEMA_COLUMNS: tuple[ColumnSpec, ...] = (
    ("session", "ALTER TABLE card_discussion ADD COLUMN session TEXT"),
    ("refs", "ALTER TABLE card_discussion ADD COLUMN refs TEXT"),
)

WORKER_RUNS_POST_SCHEMA_COLUMNS: tuple[ColumnSpec, ...] = (
    ("role", "ALTER TABLE worker_runs ADD COLUMN role TEXT"),
    ("mode_name", "ALTER TABLE worker_runs ADD COLUMN mode_name TEXT"),
    ("project_slug", "ALTER TABLE worker_runs ADD COLUMN project_slug TEXT"),
    ("chain_id", "ALTER TABLE worker_runs ADD COLUMN chain_id TEXT"),
    ("parent_id", "ALTER TABLE worker_runs ADD COLUMN parent_id INTEGER REFERENCES cards(id) ON DELETE SET NULL"),
    ("session_key", "ALTER TABLE worker_runs ADD COLUMN session_key TEXT"),
    ("provider", "ALTER TABLE worker_runs ADD COLUMN provider TEXT"),
    ("model", "ALTER TABLE worker_runs ADD COLUMN model TEXT"),
    ("transcript_path", "ALTER TABLE worker_runs ADD COLUMN transcript_path TEXT"),
    ("stdout_path", "ALTER TABLE worker_runs ADD COLUMN stdout_path TEXT"),
    ("stderr_path", "ALTER TABLE worker_runs ADD COLUMN stderr_path TEXT"),
    ("jsonl_path", "ALTER TABLE worker_runs ADD COLUMN jsonl_path TEXT"),
    ("final_assistant_message_path", "ALTER TABLE worker_runs ADD COLUMN final_assistant_message_path TEXT"),
    ("handoff_block_path", "ALTER TABLE worker_runs ADD COLUMN handoff_block_path TEXT"),
    ("provider_thread_id", "ALTER TABLE worker_runs ADD COLUMN provider_thread_id TEXT"),
    ("transcript_baseline_offset", "ALTER TABLE worker_runs ADD COLUMN transcript_baseline_offset INTEGER"),
    ("handoff_status", "ALTER TABLE worker_runs ADD COLUMN handoff_status TEXT"),
    ("handoff_role", "ALTER TABLE worker_runs ADD COLUMN handoff_role TEXT"),
    ("handoff_verdict", "ALTER TABLE worker_runs ADD COLUMN handoff_verdict TEXT"),
    ("handoff_json", "ALTER TABLE worker_runs ADD COLUMN handoff_json TEXT"),
    ("handoff_error", "ALTER TABLE worker_runs ADD COLUMN handoff_error TEXT"),
    ("result_summary", "ALTER TABLE worker_runs ADD COLUMN result_summary TEXT"),
    ("error_summary", "ALTER TABLE worker_runs ADD COLUMN error_summary TEXT"),
)


def table_names(conn: sqlite3.Connection) -> set[str]:
    return {
        row[0]
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table'"
        ).fetchall()
    }


def add_missing_columns(
    conn: sqlite3.Connection,
    table: str,
    columns: Sequence[ColumnSpec],
) -> None:
    if table not in table_names(conn):
        return
    existing = {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
    for column, ddl in columns:
        if column not in existing:
            conn.execute(ddl)


def preflight_legacy_schema(conn: sqlite3.Connection) -> None:
    """Add columns needed before replaying hub-schema.sql indexes/seeds."""
    add_missing_columns(conn, "projects", PROJECT_LEGACY_COLUMNS)
    add_missing_columns(conn, "cards", CARD_LEGACY_COLUMNS)
    add_missing_columns(conn, "worker_runs", WORKER_RUNS_LEGACY_COLUMNS)


def apply_task_card_hub_migrations(conn: sqlite3.Connection) -> None:
    """Apply task-card hub.db compatibility migrations after schema load."""
    card_cols = {row[1] for row in conn.execute("PRAGMA table_info(cards)")}
    if card_cols:
        for column, ddl in CARD_POST_SCHEMA_COLUMNS:
            if column not in card_cols:
                conn.execute(ddl)
        conn.execute(
            """
            UPDATE cards
            SET discord_sync_status = 'synced',
                last_sync_error = NULL
            WHERE discord_message_id IS NOT NULL
              AND discord_message_id != ''
              AND COALESCE(discord_sync_status, 'sync_pending') = 'sync_pending'
            """
        )
        conn.execute("CREATE INDEX IF NOT EXISTS idx_cards_parent ON cards(parent_id)")

    discussion_cols = {row[1] for row in conn.execute("PRAGMA table_info(card_discussion)")}
    if discussion_cols:
        for column, ddl in CARD_DISCUSSION_POST_SCHEMA_COLUMNS:
            if column not in discussion_cols:
                conn.execute(ddl)

    worker_cols = {row[1] for row in conn.execute("PRAGMA table_info(worker_runs)")}
    if worker_cols:
        for column, ddl in WORKER_RUNS_POST_SCHEMA_COLUMNS:
            if column not in worker_cols:
                conn.execute(ddl)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_worker_runs_card ON worker_runs(card_id)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_worker_runs_status ON worker_runs(status, heartbeat_at)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_worker_runs_lease ON worker_runs(lease_id)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_worker_runs_mode ON worker_runs(mode_name, status)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_worker_runs_session_key ON worker_runs(session_key)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_worker_runs_project ON worker_runs(project_slug)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_worker_runs_chain ON worker_runs(chain_id)")


def ensure_discord_sync_schema(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS discord_sync_attempts (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          card_id INTEGER REFERENCES cards(id) ON DELETE SET NULL,
          operation TEXT NOT NULL,
          status TEXT NOT NULL CHECK (status IN ('sync_pending', 'synced', 'sync_error')),
          error TEXT,
          discord_message_id TEXT,
          attempted_at TEXT NOT NULL,
          actor TEXT,
          details_json TEXT,
          created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
        """
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_discord_sync_attempts_card ON discord_sync_attempts(card_id, id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_discord_sync_attempts_status ON discord_sync_attempts(status, attempted_at)")
    if "cards" in table_names(conn):
        conn.execute(
            """
            CREATE TRIGGER IF NOT EXISTS validate_cards_discord_sync_status_insert
            BEFORE INSERT ON cards
            FOR EACH ROW
            WHEN NEW.discord_sync_status IS NOT NULL
             AND NEW.discord_sync_status NOT IN ('sync_pending', 'synced', 'sync_error')
            BEGIN
              SELECT RAISE(ABORT, 'invalid discord_sync_status');
            END
            """
        )
        conn.execute(
            """
            CREATE TRIGGER IF NOT EXISTS validate_cards_discord_sync_status_update
            BEFORE UPDATE OF discord_sync_status ON cards
            FOR EACH ROW
            WHEN NEW.discord_sync_status IS NOT NULL
             AND NEW.discord_sync_status NOT IN ('sync_pending', 'synced', 'sync_error')
            BEGIN
              SELECT RAISE(ABORT, 'invalid discord_sync_status');
            END
            """
        )
