"""Core Agent Board card storage boundary used by legacy task-card code.

This module is transitional: it wraps the storage primitives that still live in
the legacy script behind a stable object so adapter services do not depend on an
ad hoc bundle of task-card-local callbacks.
"""

from __future__ import annotations

import json
import re
import sqlite3
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional, Tuple

from agent_board.sync import DISCORD_SYNC_ERROR, DISCORD_SYNC_PENDING, VALID_DISCORD_SYNC_STATUSES
from agent_board.timestamps import tpe_timestamp

PRIORITY_SQL = "CASE priority WHEN 'urgent' THEN 0 WHEN 'normal' THEN 1 WHEN 'low' THEN 2 ELSE 1 END"


class CardStoreError(RuntimeError):
    pass


class CardStoreConflict(CardStoreError):
    pass


class CardStoreNotFound(CardStoreError):
    pass


class CardStoreUnavailable(CardStoreError):
    pass


def discord_sync_version(card: Dict[str, Any]) -> int:
    try:
        return int(card.get("sync_version") or 0)
    except (TypeError, ValueError):
        return 0


def mark_cache_discord_sync_attempt(card: Dict[str, Any], status: str, error: Optional[str] = None) -> None:
    if status not in VALID_DISCORD_SYNC_STATUSES:
        raise ValueError(f"invalid Discord sync status: {status}")
    card["discord_sync_status"] = status
    card["last_sync_error"] = error if status == DISCORD_SYNC_ERROR else None
    card["sync_attempted_at"] = tpe_timestamp()
    card["sync_version"] = discord_sync_version(card) + 1


def pick_project_slug(card: Dict[str, Any], conn: Optional[sqlite3.Connection] = None) -> str:
    explicit = card.get("project_slug")
    if explicit and conn is not None:
        try:
            row = conn.execute("SELECT 1 FROM projects WHERE slug = ?", (str(explicit),)).fetchone()
            if row:
                return str(explicit)
        except sqlite3.Error:
            pass
    elif explicit and conn is None:
        return str(explicit)
    card_type = card.get("type", "")
    if card_type in ("pip-update", "brew-update", "npm-fix"):
        return "daily-maintain"
    parent_id = card.get("parent_id")
    if parent_id is not None and conn is not None:
        row = conn.execute("SELECT project_slug FROM cards WHERE id = ?", (parent_id,)).fetchone()
        if row and row[0]:
            return row[0]
    channel = card.get("source_channel")
    if channel and conn is not None and re.match(r"^[a-z0-9][a-z0-9-]{0,63}$", str(channel)):
        row = conn.execute("SELECT slug FROM projects WHERE slug = ?", (str(channel),)).fetchone()
        if row and row[0]:
            return row[0]
    return "misc"


def extract_title(card: Dict[str, Any]) -> str:
    spec = card.get("spec") or ""
    first = spec.split("\n", 1)[0].strip()
    if not first:
        return f"[{card.get('type','untitled')}] #{card.get('id','?')}"
    return first if len(first) <= 120 else first[:117] + "..."


@dataclass(frozen=True)
class TaskCardStoreDeps:
    open_db: Callable[[], Optional[sqlite3.Connection]]
    row_to_cache_card: Callable[[sqlite3.Connection, sqlite3.Row], Dict[str, Any]]
    pending_cache_update: Callable[[int, Dict[str, Any], Optional[Dict[str, Any]]], None]
    fetch_cache_card: Callable[[int], Optional[Dict[str, Any]]]
    mark_pending_sync: Callable[[int, str, Optional[str]], Dict[str, Any]]
    now_iso: Callable[[], str]


class TaskCardStore:
    def __init__(self, deps: TaskCardStoreDeps):
        self._deps = deps

    def update_pending_cache(
        self,
        card_id: int,
        updates: Dict[str, Any],
        snapshot: Optional[Dict[str, Any]] = None,
    ) -> None:
        self._deps.pending_cache_update(card_id, updates, snapshot)

    def fetch_cache_card(self, card_id: int) -> Optional[Dict[str, Any]]:
        return self._deps.fetch_cache_card(card_id)

    def list_cards(self, status: Optional[str] = None) -> List[Dict[str, Any]]:
        conn = self._deps.open_db()
        if conn is None:
            raise CardStoreUnavailable("hub.db 無法開啟")
        conn.row_factory = sqlite3.Row
        try:
            if status is None:
                rows = conn.execute("SELECT * FROM cards ORDER BY id ASC").fetchall()
            else:
                rows = conn.execute("SELECT * FROM cards WHERE status = ? ORDER BY id ASC", (status,)).fetchall()
            return [self._deps.row_to_cache_card(conn, row) for row in rows]
        except sqlite3.Error as e:
            raise CardStoreError(f"hub.db list failed: {e}") from e
        finally:
            conn.close()

    def mark_pending_sync(self, card_id: int, status: str, error: Optional[str] = None) -> Dict[str, Any]:
        return self._deps.mark_pending_sync(card_id, status, error)

    def pick_project_slug(self, card: Dict[str, Any], conn: Optional[sqlite3.Connection] = None) -> str:
        return pick_project_slug(card, conn)

    @staticmethod
    def extract_title(card: Dict[str, Any]) -> str:
        return extract_title(card)

    def _missing_card_ids(self, conn: sqlite3.Connection, ids: List[int]) -> List[int]:
        if not ids:
            return []
        placeholders = ",".join("?" for _ in ids)
        rows = conn.execute(f"SELECT id FROM cards WHERE id IN ({placeholders})", tuple(ids)).fetchall()
        found = {int(row[0]) for row in rows}
        return [card_id for card_id in ids if card_id not in found]

    def create_card(self, card: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        conn = self._deps.open_db()
        if conn is None:
            raise CardStoreUnavailable("hub.db 無法開啟")
        conn.row_factory = sqlite3.Row
        try:
            deps = [int(dep) for dep in (card.get("depends_on") or [])]
            invalid = self._missing_card_ids(conn, deps)
            if invalid:
                raise CardStoreError(f"--depends 指向不存在的卡 id: {invalid}")
            parent_id = card.get("parent_id")
            if parent_id is not None and self._missing_card_ids(conn, [int(parent_id)]):
                raise CardStoreError(f"--parent 指向不存在的卡 id: {parent_id}")

            now = self._deps.now_iso()
            created_at = card.get("created_at") or tpe_timestamp()
            cur = conn.execute(
                """
                INSERT INTO cards (
                    project_slug, parent_id, type, title, status, priority,
                    suggested_model, dispatch_mode,
                    context, acceptance, refs, provenance,
                    spec, trigger_context, result_log, result_log_full_path,
                    attempted_by, source_channel, discord_message_id,
                    discord_sync_status, last_sync_error, sync_attempted_at, sync_version,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    self.pick_project_slug(card, conn),
                    parent_id,
                    card.get("type", "custom"),
                    self.extract_title(card),
                    card.get("status", "ready"),
                    card.get("priority", "normal"),
                    card.get("suggested_model"),
                    card.get("dispatch_mode"),
                    card.get("context"),
                    card.get("acceptance"),
                    card.get("refs"),
                    card.get("provenance"),
                    card.get("spec"),
                    card.get("trigger_context"),
                    card.get("result_log"),
                    card.get("result_log_full_path"),
                    card.get("attempted_by"),
                    card.get("source_channel"),
                    card.get("discord_message_id"),
                    card.get("discord_sync_status", DISCORD_SYNC_PENDING),
                    card.get("last_sync_error"),
                    card.get("sync_attempted_at"),
                    discord_sync_version(card),
                    created_at,
                    now,
                ),
            )
            card_id = int(cur.lastrowid)
            for dep in deps:
                conn.execute(
                    "INSERT OR IGNORE INTO card_dependencies (card_id, depends_on) VALUES (?, ?)",
                    (card_id, dep),
                )
            row = conn.execute("SELECT * FROM cards WHERE id = ?", (card_id,)).fetchone()
            assert row is not None
            snapshot = self._deps.row_to_cache_card(conn, row)
            conn.commit()
            return snapshot
        except sqlite3.Error as e:
            conn.rollback()
            raise CardStoreError(f"hub.db create failed: {e}") from e
        finally:
            conn.close()

    def update_card_core(
        self,
        card_id: int,
        status: str,
        result_log: Optional[str],
        result_log_full_path: Optional[str],
    ) -> Optional[Dict[str, Any]]:
        conn = self._deps.open_db()
        if conn is None:
            raise CardStoreUnavailable("hub.db 無法開啟")
        conn.row_factory = sqlite3.Row
        try:
            row = conn.execute("SELECT * FROM cards WHERE id = ?", (card_id,)).fetchone()
            if row is None:
                raise CardStoreNotFound(f"Task #{card_id} 不存在")
            if result_log is None:
                conn.execute(
                    "UPDATE cards SET status = ?, updated_at = ? WHERE id = ?",
                    (status, self._deps.now_iso(), card_id),
                )
            else:
                conn.execute(
                    """
                    UPDATE cards
                    SET status = ?,
                        result_log = ?,
                        result_log_full_path = ?,
                        updated_at = ?
                    WHERE id = ?
                    """,
                    (status, result_log, result_log_full_path, self._deps.now_iso(), card_id),
                )
            updated = conn.execute("SELECT * FROM cards WHERE id = ?", (card_id,)).fetchone()
            assert updated is not None
            snapshot = self._deps.row_to_cache_card(conn, updated)
            conn.commit()
            return snapshot
        except sqlite3.Error as e:
            conn.rollback()
            raise CardStoreError(f"hub.db update failed: {e}") from e
        finally:
            conn.close()

    def ready_candidate(self) -> Optional[sqlite3.Row]:
        conn = self._deps.open_db()
        if conn is None:
            raise CardStoreUnavailable("hub.db 無法開啟")
        conn.row_factory = sqlite3.Row
        try:
            return self._ready_candidate_in_conn(conn)
        finally:
            conn.close()

    def _ready_candidate_in_conn(self, conn: sqlite3.Connection) -> Optional[sqlite3.Row]:
        return conn.execute(
            f"""
            SELECT c.*
            FROM cards c
            WHERE c.status = 'ready'
              AND NOT EXISTS (
                SELECT 1
                FROM card_dependencies d
                LEFT JOIN cards dep ON dep.id = d.depends_on
                WHERE d.card_id = c.id
                  AND COALESCE(dep.status, '') != 'done'
              )
            ORDER BY {PRIORITY_SQL}, c.id ASC
            LIMIT 1
            """
        ).fetchone()

    def claim_next(
        self,
        worker_timeout_seconds: int,
        lease_id: str,
        now: str,
        timeout_at: str,
    ) -> Dict[str, Any]:
        conn = self._deps.open_db()
        if conn is None:
            raise CardStoreUnavailable("hub.db 無法開啟")
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("BEGIN IMMEDIATE")
            card = self._ready_candidate_in_conn(conn)
            if card is None:
                conn.commit()
                return {"kind": "none"}
            card_id = int(card["id"])
            if (card["dispatch_mode"] or "") == "inline":
                result_log = "inline dispatch is manual; durable dispatcher did not execute it"
                cur = conn.execute(
                    """
                    UPDATE cards
                    SET status = 'needs_human',
                        result_log = ?,
                        updated_at = ?
                    WHERE id = ? AND status = 'ready'
                    """,
                    (result_log, now, card_id),
                )
                if cur.rowcount != 1:
                    conn.rollback()
                    raise CardStoreConflict("ready card claim conflict")
                updated = conn.execute("SELECT * FROM cards WHERE id = ?", (card_id,)).fetchone()
                assert updated is not None
                snapshot = self._deps.row_to_cache_card(conn, updated)
                conn.commit()
                return {
                    "kind": "inline",
                    "card_id": card_id,
                    "snapshot": snapshot,
                    "updates": {"status": "needs_human", "result_log": result_log},
                }

            result_log = f"Worker claimed lease_id={lease_id}"
            cur = conn.execute(
                """
                UPDATE cards
                SET status = 'running',
                    result_log = ?,
                    updated_at = ?
                WHERE id = ? AND status = 'ready'
                """,
                (result_log, now, card_id),
            )
            if cur.rowcount != 1:
                conn.rollback()
                raise CardStoreConflict("ready card claim conflict")
            conn.execute(
                """
                INSERT INTO worker_runs (
                  card_id, lease_id, dispatch_mode, status, started_at,
                  heartbeat_at, timeout_at, created_at, updated_at
                ) VALUES (?, ?, ?, 'starting', ?, ?, ?, ?, ?)
                """,
                (card_id, lease_id, card["dispatch_mode"] or "inline", now, now, timeout_at, now, now),
            )
            updated = conn.execute("SELECT * FROM cards WHERE id = ?", (card_id,)).fetchone()
            assert updated is not None
            snapshot = self._deps.row_to_cache_card(conn, updated)
            conn.commit()
            return {
                "kind": "claimed",
                "card_id": card_id,
                "lease_id": lease_id,
                "dispatch_mode": snapshot.get("dispatch_mode"),
                "snapshot": snapshot,
                "updates": {"status": "running", "result_log": result_log},
            }
        except sqlite3.Error as e:
            conn.rollback()
            raise CardStoreError(f"hub.db claim failed: {e}") from e
        finally:
            conn.close()

    def worker_heartbeat(self, card_id: int, lease_id: str, pid: Optional[int], now: str) -> None:
        conn = self._deps.open_db()
        if conn is None:
            raise CardStoreUnavailable("hub.db 無法開啟")
        try:
            cur = conn.execute(
                """
                UPDATE worker_runs
                SET status = 'running',
                    pid = COALESCE(?, pid),
                    heartbeat_at = ?,
                    updated_at = ?
                WHERE card_id = ? AND lease_id = ? AND status IN ('starting', 'running')
                """,
                (pid, now, now, card_id, lease_id),
            )
            conn.commit()
            if cur.rowcount != 1:
                raise CardStoreNotFound("worker lease 不存在或已終止")
        finally:
            conn.close()

    def reconcile_stale_workers(
        self,
        cutoff: Any,
        now: str,
        pid_alive: Callable[[Optional[int]], bool],
        notify_warning: Optional[Callable[[str], None]] = None,
    ) -> List[Dict[str, Any]]:
        cutoff_dt = datetime.fromisoformat(cutoff) if isinstance(cutoff, str) else cutoff
        conn = self._deps.open_db()
        if conn is None:
            raise CardStoreUnavailable("hub.db 無法開啟")
        conn.row_factory = sqlite3.Row
        try:
            rows = conn.execute(
                """
                SELECT id, card_id, lease_id, pid, started_at, heartbeat_at, log_path
                FROM worker_runs
                WHERE status IN ('starting', 'running')
                """
            ).fetchall()
            reconciled: List[Dict[str, Any]] = []
            for row in rows:
                last_seen = row["heartbeat_at"] or row["started_at"]
                try:
                    last_seen_dt = datetime.fromisoformat(last_seen)
                except (TypeError, ValueError):
                    if notify_warning is not None:
                        notify_warning(
                            f"unparseable worker timestamp; worker_run_id={row['id']} "
                            f"card_id={row['card_id']} lease_id={row['lease_id']} last_seen={last_seen!r}"
                        )
                    last_seen_dt = datetime.min
                if last_seen_dt >= cutoff_dt:
                    continue
                if pid_alive(row["pid"]):
                    card_status = "needs_human"
                    summary = (
                        f"worker heartbeat stale but pid {row['pid']} is alive; "
                        f"lease_id={row['lease_id']} log={row['log_path'] or '-'}"
                    )
                else:
                    card_status = "failed_retry"
                    summary = (
                        f"worker stale/dead; lease_id={row['lease_id']} "
                        f"log={row['log_path'] or '-'}"
                    )
                conn.execute(
                    """
                    UPDATE worker_runs
                    SET status = 'stale', error_summary = ?, updated_at = ?
                    WHERE id = ?
                    """,
                    (summary, now, row["id"]),
                )
                conn.execute(
                    """
                    UPDATE cards
                    SET status = ?,
                        result_log = ?,
                        result_log_full_path = NULL,
                        updated_at = ?
                    WHERE id = ?
                    """,
                    (card_status, summary, now, row["card_id"]),
                )
                card_row = conn.execute("SELECT * FROM cards WHERE id = ?", (row["card_id"],)).fetchone()
                snapshot = self._deps.row_to_cache_card(conn, card_row) if card_row is not None else None
                reconciled.append(
                    {
                        "card_id": int(row["card_id"]),
                        "card_status": card_status,
                        "summary": summary,
                        "snapshot": snapshot,
                    }
                )
            conn.commit()
            return reconciled
        finally:
            conn.close()

    def add_discussion(
        self,
        card_id: int,
        author: str,
        discussion_type: str,
        content: str,
        session: Optional[str],
        refs: Optional[str],
    ) -> Dict[str, int]:
        conn = self._deps.open_db()
        if conn is None:
            raise CardStoreUnavailable("hub.db 無法開啟")
        try:
            exists = conn.execute("SELECT 1 FROM cards WHERE id = ?", (card_id,)).fetchone()
            if not exists:
                raise CardStoreNotFound(f"Task #{card_id} 不存在 (hub.db)")
            conn.execute(
                "INSERT INTO card_discussion (card_id, author, type, content, session, refs) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (card_id, author, discussion_type, content, session, refs),
            )
            conn.commit()
            new_id = conn.execute("SELECT last_insert_rowid() AS id").fetchone()[0]
            per_card_seq = conn.execute(
                "SELECT COUNT(*) FROM card_discussion WHERE card_id = ? AND id <= ?",
                (card_id, new_id),
            ).fetchone()[0]
            return {"global_id": int(new_id), "per_card_seq": int(per_card_seq)}
        finally:
            conn.close()

    def finish_worker(
        self,
        card_id: int,
        lease_id: str,
        card_status: str,
        summary: str,
        worker_status: str,
        now: str,
    ) -> Dict[str, Any]:
        conn = self._deps.open_db()
        if conn is None:
            raise CardStoreUnavailable("hub.db 無法開啟")
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                """
                UPDATE worker_runs
                SET status = ?, finished_at = ?, result_summary = ?, updated_at = ?
                WHERE card_id = ? AND lease_id = ? AND status IN ('starting', 'running')
                """,
                (worker_status, now, summary, now, card_id, lease_id),
            )
            if cur.rowcount != 1:
                conn.rollback()
                raise CardStoreNotFound("worker lease 不存在或已終止")
            card_cur = conn.execute(
                """
                UPDATE cards
                SET status = ?,
                    result_log = ?,
                    result_log_full_path = NULL,
                    updated_at = ?
                WHERE id = ?
                """,
                (card_status, summary, now, card_id),
            )
            if card_cur.rowcount != 1:
                conn.rollback()
                raise CardStoreNotFound(f"Task #{card_id} 不存在")
            card_row = conn.execute("SELECT * FROM cards WHERE id = ?", (card_id,)).fetchone()
            assert card_row is not None
            snapshot = self._deps.row_to_cache_card(conn, card_row)
            conn.commit()
            return snapshot
        finally:
            conn.close()

    def mark_discord_sync(
        self,
        card_id: int,
        status: str,
        error: Optional[str] = None,
        discord_message_id: Optional[str] = None,
    ) -> Optional[sqlite3.Row]:
        if status not in VALID_DISCORD_SYNC_STATUSES:
            raise ValueError(f"invalid Discord sync status: {status}")
        conn = self._deps.open_db()
        if conn is None:
            return None
        conn.row_factory = sqlite3.Row
        try:
            now = tpe_timestamp()
            conn.execute(
                """
                UPDATE cards
                SET discord_sync_status = ?,
                    last_sync_error = ?,
                    sync_attempted_at = ?,
                    sync_version = COALESCE(sync_version, 0) + 1,
                    discord_message_id = COALESCE(?, discord_message_id),
                    updated_at = ?
                WHERE id = ?
                """,
                (
                    status,
                    error if status == DISCORD_SYNC_ERROR else None,
                    now,
                    discord_message_id,
                    self._deps.now_iso(),
                    card_id,
                ),
            )
            conn.commit()
            return conn.execute("SELECT * FROM cards WHERE id = ?", (card_id,)).fetchone()
        finally:
            conn.close()

    def record_discord_sync_attempt(
        self,
        card_id: Optional[int],
        operation: str,
        status: str,
        error: Optional[str] = None,
        discord_message_id: Optional[str] = None,
        details: Optional[Dict[str, Any]] = None,
    ) -> None:
        if status not in VALID_DISCORD_SYNC_STATUSES:
            raise ValueError(f"invalid Discord sync status: {status}")
        conn = self._deps.open_db()
        if conn is None:
            return
        try:
            conn.execute(
                """
                INSERT INTO discord_sync_attempts (
                  card_id, operation, status, error, discord_message_id,
                  attempted_at, actor, details_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    card_id,
                    operation,
                    status,
                    error if status == DISCORD_SYNC_ERROR else None,
                    discord_message_id,
                    tpe_timestamp(),
                    "task-card",
                    json.dumps(details or {}, ensure_ascii=False, sort_keys=True),
                ),
            )
            conn.commit()
        finally:
            conn.close()

    def discord_sync_report_cards(self, statuses: List[str], limit: int) -> List[Dict[str, Any]]:
        conn = self._deps.open_db()
        if conn is None:
            raise CardStoreUnavailable("hub.db 無法開啟")
        conn.row_factory = sqlite3.Row
        try:
            placeholders = ",".join("?" for _ in statuses)
            rows = conn.execute(
                f"""
                SELECT c.id AS card_id, c.title, c.status AS card_status,
                       c.discord_message_id, c.discord_sync_status, c.last_sync_error,
                       c.sync_attempted_at, c.sync_version,
                       a.id AS attempt_id, a.operation AS attempt_operation,
                       a.status AS attempt_status, a.error AS attempt_error,
                       a.discord_message_id AS attempt_discord_message_id,
                       a.attempted_at AS attempt_attempted_at
                FROM cards c
                LEFT JOIN discord_sync_attempts a
                  ON a.id = (
                    SELECT MAX(id) FROM discord_sync_attempts WHERE card_id = c.id
                  )
                WHERE c.discord_sync_status IN ({placeholders})
                ORDER BY COALESCE(c.sync_attempted_at, c.updated_at, c.created_at, '') DESC,
                         c.id DESC
                LIMIT ?
                """,
                (*statuses, limit),
            ).fetchall()
        finally:
            conn.close()
        cards = []
        for row in rows:
            cards.append(
                {
                    "card_id": row["card_id"],
                    "title": row["title"],
                    "card_status": row["card_status"],
                    "discord_message_id": row["discord_message_id"],
                    "discord_sync_status": row["discord_sync_status"],
                    "last_sync_error": row["last_sync_error"],
                    "sync_attempted_at": row["sync_attempted_at"],
                    "sync_version": row["sync_version"],
                    "last_attempt": None
                    if row["attempt_id"] is None
                    else {
                        "id": row["attempt_id"],
                        "operation": row["attempt_operation"],
                        "status": row["attempt_status"],
                        "error": row["attempt_error"],
                        "discord_message_id": row["attempt_discord_message_id"],
                        "attempted_at": row["attempt_attempted_at"],
                    },
                }
            )
        return cards

    def discord_sync_retry_candidates(
        self,
        statuses: List[str],
        operation_filter: Optional[str],
        limit: int,
    ) -> List[Dict[str, Any]]:
        conn = self._deps.open_db()
        if conn is None:
            raise CardStoreUnavailable("hub.db 無法開啟")
        conn.row_factory = sqlite3.Row
        try:
            placeholders = ",".join("?" for _ in statuses)
            effective_operation_sql = "COALESCE(a.operation, CASE WHEN c.discord_message_id IS NULL THEN 'create' ELSE 'update' END)"
            operation_where = ""
            params: List[Any] = [*statuses]
            if operation_filter:
                operation_where = f"AND {effective_operation_sql} = ?"
                params.append(operation_filter)
            params.append(limit)
            rows = conn.execute(
                f"""
                SELECT c.*,
                       a.id AS attempt_id, a.operation AS attempt_operation,
                       a.status AS attempt_status, a.error AS attempt_error,
                       a.discord_message_id AS attempt_discord_message_id,
                       a.attempted_at AS attempt_attempted_at,
                       {effective_operation_sql} AS effective_operation,
                       (
                         SELECT COUNT(*)
                         FROM discord_sync_attempts failed
                         WHERE failed.card_id = c.id
                           AND failed.status = 'sync_error'
                           AND failed.operation = {effective_operation_sql}
                           AND failed.id > COALESCE((
                             SELECT MAX(succeeded.id)
                             FROM discord_sync_attempts succeeded
                             WHERE succeeded.card_id = c.id
                               AND succeeded.operation = {effective_operation_sql}
                               AND succeeded.status = 'synced'
                           ), 0)
                       ) AS failed_attempts
                FROM cards c
                LEFT JOIN discord_sync_attempts a
                  ON a.id = (
                    SELECT MAX(id) FROM discord_sync_attempts WHERE card_id = c.id
                  )
                WHERE c.discord_sync_status IN ({placeholders})
                  {operation_where}
                ORDER BY COALESCE(c.sync_attempted_at, c.updated_at, c.created_at, '') DESC,
                         c.id DESC
                LIMIT ?
                """,
                tuple(params),
            ).fetchall()
            candidates = []
            for row in rows:
                card = self._deps.row_to_cache_card(conn, row)
                operation = row["effective_operation"]
                action = "edit" if row["discord_message_id"] else "post"
                candidates.append(
                    {
                        "card_id": row["id"],
                        "title": row["title"],
                        "card_status": row["status"],
                        "discord_sync_status": row["discord_sync_status"],
                        "discord_message_id": row["discord_message_id"],
                        "operation": operation,
                        "action": action,
                        "failed_attempts": int(row["failed_attempts"] or 0),
                        "last_error": row["last_sync_error"],
                        "last_attempt": None
                        if row["attempt_id"] is None
                        else {
                            "id": row["attempt_id"],
                            "operation": row["attempt_operation"],
                            "status": row["attempt_status"],
                            "error": row["attempt_error"],
                            "discord_message_id": row["attempt_discord_message_id"],
                            "attempted_at": row["attempt_attempted_at"],
                        },
                        "_card": card,
                    }
                )
            return candidates
        finally:
            conn.close()
