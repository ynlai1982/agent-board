"""Legacy pending.json cache and hub mirror helpers for Agent Board."""

from __future__ import annotations

import fcntl
import json
import os
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, Optional

from agent_board import card_store
from agent_board.dispatch import default_dispatch_for_model
from agent_board.sync import DISCORD_SYNC_PENDING
from agent_board.timestamps import local_timestamp


OpenDb = Callable[[], Optional[sqlite3.Connection]]
NowIso = Callable[[], str]


def _default_snapshot() -> Dict[str, Any]:
    return {"next_id": 1, "cards": []}


def _write_pending_cache(path: Path, data: Dict[str, Any]) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, path)


@contextmanager
def locked_rmw(pending_path: Path, lock_path: Path) -> Iterator[Dict[str, Any]]:
    """Locked read-modify-write for the legacy pending.json cache/export."""
    pending_path.parent.mkdir(parents=True, exist_ok=True)
    lock_path.touch()
    lock_f = lock_path.open("r+", encoding="utf-8")
    try:
        fcntl.flock(lock_f.fileno(), fcntl.LOCK_EX)
        if not pending_path.exists():
            data = _default_snapshot()
        else:
            data = json.loads(pending_path.read_text(encoding="utf-8"))
        yield data
        _write_pending_cache(pending_path, data)
    finally:
        fcntl.flock(lock_f.fileno(), fcntl.LOCK_UN)
        lock_f.close()


def load_snapshot(pending_path: Path, lock_path: Path) -> Dict[str, Any]:
    if not pending_path.exists():
        return _default_snapshot()
    lock_path.touch()
    lock_f = lock_path.open("r+", encoding="utf-8")
    try:
        fcntl.flock(lock_f.fileno(), fcntl.LOCK_SH)
        return json.loads(pending_path.read_text(encoding="utf-8"))
    finally:
        fcntl.flock(lock_f.fileno(), fcntl.LOCK_UN)
        lock_f.close()


def sync_to_hub_db(data: Dict[str, Any], open_db: OpenDb, now_iso: NowIso = local_timestamp) -> bool:
    """Mirror pending.json contents into hub.db using idempotent upserts.

    pending.json is a legacy cache/export. On updates, hub-owned project_slug
    is preserved so manual SQL categorization is not clobbered by stale cache
    values.
    """
    conn = open_db()
    if conn is None:
        return False
    try:
        now = now_iso()
        for card in data.get("cards", []):
            cid = card.get("id")
            if cid is None:
                continue
            final_slug = card_store.pick_project_slug(card, conn)
            conn.execute(
                """
                INSERT INTO cards (
                    id, project_slug, parent_id, type, title, status, priority,
                    suggested_model, dispatch_mode,
                    context, acceptance, refs, provenance,
                    spec, trigger_context, result_log, result_log_full_path,
                    attempted_by, source_channel, discord_message_id,
                    discord_sync_status, last_sync_error, sync_attempted_at, sync_version,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    project_slug = COALESCE(?, cards.project_slug),
                    parent_id = COALESCE(excluded.parent_id, cards.parent_id),
                    type = excluded.type,
                    status = excluded.status,
                    priority = excluded.priority,
                    suggested_model = excluded.suggested_model,
                    dispatch_mode = excluded.dispatch_mode,
                    context = COALESCE(excluded.context, cards.context),
                    acceptance = COALESCE(excluded.acceptance, cards.acceptance),
                    refs = COALESCE(excluded.refs, cards.refs),
                    provenance = COALESCE(excluded.provenance, cards.provenance),
                    spec = excluded.spec,
                    trigger_context = excluded.trigger_context,
                    result_log = excluded.result_log,
                    result_log_full_path = excluded.result_log_full_path,
                    attempted_by = excluded.attempted_by,
                    source_channel = excluded.source_channel,
                    discord_message_id = excluded.discord_message_id,
                    discord_sync_status = excluded.discord_sync_status,
                    last_sync_error = excluded.last_sync_error,
                    sync_attempted_at = excluded.sync_attempted_at,
                    sync_version = excluded.sync_version,
                    updated_at = excluded.updated_at
                """,
                (
                    cid,
                    final_slug,
                    card.get("parent_id"),
                    card.get("type", "custom"),
                    card_store.extract_title(card),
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
                    card_store.discord_sync_version(card),
                    card.get("created_at", now),
                    now,
                    None,
                ),
            )
            conn.execute("DELETE FROM card_dependencies WHERE card_id = ?", (cid,))
            for dep in card.get("depends_on") or []:
                conn.execute(
                    "INSERT OR IGNORE INTO card_dependencies (card_id, depends_on) VALUES (?, ?)",
                    (cid, dep),
                )
        conn.commit()
        return True
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def hub_row_to_cache_card(
    conn: sqlite3.Connection,
    row: sqlite3.Row,
    now_iso: NowIso = local_timestamp,
) -> Dict[str, Any]:
    card = dict(row)
    deps = [
        r[0]
        for r in conn.execute(
            "SELECT depends_on FROM card_dependencies WHERE card_id = ? ORDER BY depends_on",
            (card["id"],),
        ).fetchall()
    ]
    spec = card.get("spec") or card.get("title") or f"Task #{card['id']}"
    return {
        "id": card["id"],
        "type": card.get("type") or "custom",
        "spec": spec,
        "priority": card.get("priority") or "normal",
        "suggested_model": card.get("suggested_model") or "codex",
        "status": card.get("status") or "ready",
        "created_at": card.get("created_at") or now_iso(),
        "session": card.get("attempted_by"),
        "dispatch_mode": card.get("dispatch_mode") or default_dispatch_for_model(card.get("suggested_model") or "codex"),
        "depends_on": deps,
        "parent_id": card.get("parent_id"),
        "project_slug": card.get("project_slug"),
        "context": card.get("context"),
        "acceptance": card.get("acceptance"),
        "refs": card.get("refs"),
        "provenance": card.get("provenance"),
        "trigger_context": card.get("trigger_context"),
        "source_channel": card.get("source_channel"),
        "discord_message_id": card.get("discord_message_id"),
        "discord_sync_status": card.get("discord_sync_status") or DISCORD_SYNC_PENDING,
        "last_sync_error": card.get("last_sync_error"),
        "sync_attempted_at": card.get("sync_attempted_at"),
        "sync_version": card.get("sync_version") or 0,
        "result_log": card.get("result_log"),
        "result_log_full_path": card.get("result_log_full_path"),
    }


def hub_fetch_cache_card(card_id: int, open_db: OpenDb, now_iso: NowIso = local_timestamp) -> Optional[Dict[str, Any]]:
    conn = open_db()
    if conn is None:
        return None
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute("SELECT * FROM cards WHERE id = ?", (card_id,)).fetchone()
        if row is None:
            return None
        return hub_row_to_cache_card(conn, row, now_iso)
    finally:
        conn.close()


def update_pending_cache_card(
    pending_path: Path,
    lock_path: Path,
    card_id: int,
    updates: Dict[str, Any],
    snapshot: Optional[Dict[str, Any]] = None,
) -> bool:
    pending_path.parent.mkdir(parents=True, exist_ok=True)
    lock_path.touch()
    lock_f = lock_path.open("r+", encoding="utf-8")
    try:
        fcntl.flock(lock_f.fileno(), fcntl.LOCK_EX)
        if pending_path.exists():
            data = json.loads(pending_path.read_text(encoding="utf-8"))
        else:
            data = _default_snapshot()
        cards = data.setdefault("cards", [])
        card = next((c for c in cards if c.get("id") == card_id), None)
        if card is None and snapshot is not None:
            card = dict(snapshot)
            cards.append(card)
            data["next_id"] = max(int(data.get("next_id") or 1), card_id + 1)
        if card is None:
            return False
        for key, value in updates.items():
            if value is None and key == "result_log_full_path":
                card.pop(key, None)
            else:
                card[key] = value
        _write_pending_cache(pending_path, data)
        return True
    finally:
        fcntl.flock(lock_f.fileno(), fcntl.LOCK_UN)
        lock_f.close()


def mark_pending_discord_sync(
    pending_path: Path,
    lock_path: Path,
    card_id: int,
    status: str,
    error: Optional[str] = None,
) -> Dict[str, Any]:
    updates: Dict[str, Any] = {}
    with locked_rmw(pending_path, lock_path) as data:
        card = next((c for c in data["cards"] if c["id"] == card_id), None)
        if card is not None:
            card_store.mark_cache_discord_sync_attempt(card, status, error)
            updates["sync_version"] = card.get("sync_version")
            updates["sync_attempted_at"] = card.get("sync_attempted_at")
    return updates
