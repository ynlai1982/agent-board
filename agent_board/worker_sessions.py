"""Worker task-session and hub mode lock helpers."""

from __future__ import annotations

import fcntl
import json
import os
import sqlite3
import threading
import time
import uuid
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path
from typing import Callable, TextIO

from agent_board.dispatch import TASK_SESSION_MODES
from agent_board.timestamps import TPE, as_tpe, now_tpe


HEARTBEAT_INTERVAL_SECONDS = 60
WORKER_TIMEOUT_SECONDS = 5400
HUB_MODE_LOCK_TTL_SECONDS = WORKER_TIMEOUT_SECONDS
HUB_MODE_LOCK_HEARTBEAT_SECONDS = HEARTBEAT_INTERVAL_SECONDS
HUB_MODE_LOCK_WAIT_TIMEOUT_SECONDS = WORKER_TIMEOUT_SECONDS
HUB_MODE_LOCK_WAIT_POLL_SECONDS = 5
TASK_SESSION_PATH = Path.home() / ".config/task-dispatch/task-sessions.json"
REPO_ROOT = Path(__file__).resolve().parent.parent
HUB_DB_PATH = Path(os.environ.get("AGENT_BOARD_HUB_DB", Path.home() / ".local" / "share" / "agent-board" / "hub.db"))
HUB_SCHEMA_PATH = Path(os.environ.get("AGENT_BOARD_HUB_SCHEMA", REPO_ROOT / "schema" / "hub-schema.sql"))


class HubModeLockTimeout(TimeoutError):
    pass


def _empty_registry(today: str) -> dict:
    return {"date": today, "timezone": "Asia/Taipei", "sessions": {}}


def _normalize_now(now: datetime | None = None) -> datetime:
    current = now_tpe() if now is None else now
    if current.tzinfo is None:
        current = current.replace(tzinfo=TPE)
    return current.astimezone(TPE)


def _write_registry(path: Path, registry: dict) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(registry, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    tmp.replace(path)


def _load_locked_registry(path: Path, today: str, *, tolerate_invalid_json: bool) -> dict:
    if not path.exists():
        return _empty_registry(today)
    try:
        registry = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        if not tolerate_invalid_json:
            raise
        registry = _empty_registry(today)
    if registry.get("date") != today:
        registry = _empty_registry(today)
    return registry


def ensure_task_session(path: Path, mode: str, now: datetime | None = None, session_key: str | None = None) -> dict:
    if mode not in TASK_SESSION_MODES:
        raise ValueError(f"unsupported dispatch_mode: {mode}")
    current = _normalize_now(now)
    today = current.date().isoformat()
    path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = path.with_suffix(path.suffix + ".lock")
    with lock_path.open("w", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        registry = _load_locked_registry(path, today, tolerate_invalid_json=True)
        sessions = registry.setdefault("sessions", {})
        key = session_key or mode
        session = sessions.get(key)
        is_new_session = False
        timestamp = current.isoformat(timespec="seconds")
        if not session:
            base = TASK_SESSION_MODES[mode]
            session = {
                "provider": base["provider"],
                "model": base["model"],
                "dispatch_mode": mode,
                "session_key": key,
                "session_id": str(uuid.uuid4()) if base["provider"] == "claude" else None,
                "created_at": timestamp,
                "last_used_at": timestamp,
            }
            sessions[key] = session
            is_new_session = True
        else:
            session["last_used_at"] = timestamp
        _write_registry(path, registry)
        returned = dict(session)
        returned["_new_session"] = is_new_session
        return returned


def reset_task_session(path: Path, mode: str, now: datetime | None = None, session_key: str | None = None) -> dict:
    if mode not in TASK_SESSION_MODES:
        raise ValueError(f"unsupported dispatch_mode: {mode}")
    current = _normalize_now(now)
    today = current.date().isoformat()
    base = TASK_SESSION_MODES[mode]
    timestamp = current.isoformat(timespec="seconds")
    session = {
        "provider": base["provider"],
        "model": base["model"],
        "dispatch_mode": mode,
        "session_key": session_key or mode,
        "session_id": str(uuid.uuid4()) if base["provider"] == "claude" else None,
        "created_at": timestamp,
        "last_used_at": timestamp,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = path.with_suffix(path.suffix + ".lock")
    with lock_path.open("w", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        registry = _load_locked_registry(path, today, tolerate_invalid_json=True)
        registry.setdefault("sessions", {})[session["session_key"]] = session
        _write_registry(path, registry)
    returned = dict(session)
    returned["_new_session"] = True
    return returned


def update_task_session_id(path: Path, mode: str, session_id: str, now: datetime | None = None, session_key: str | None = None) -> None:
    current = _normalize_now(now)
    today = current.date().isoformat()
    path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = path.with_suffix(path.suffix + ".lock")
    with lock_path.open("w", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        registry = _load_locked_registry(path, today, tolerate_invalid_json=False)
        sessions = registry.setdefault("sessions", {})
        key = session_key or mode
        session = sessions.setdefault(key, dict(TASK_SESSION_MODES[mode]))
        timestamp = current.isoformat(timespec="seconds")
        session.setdefault("created_at", timestamp)
        session["dispatch_mode"] = mode
        session["session_key"] = key
        session["session_id"] = session_id
        session["last_used_at"] = timestamp
        _write_registry(path, registry)


def parse_card_refs(card: dict) -> dict:
    raw = card.get("refs")
    if not raw:
        return {}
    if isinstance(raw, dict):
        return raw
    try:
        payload = json.loads(raw)
    except (TypeError, json.JSONDecodeError):
        return {}
    return payload if isinstance(payload, dict) else {}


def task_session_key(card: dict, now: datetime | None = None) -> str:
    mode = card.get("dispatch_mode") or "inline"
    refs = parse_card_refs(card)
    role = refs.get("chain_role")
    if role:
        normalized_role = "A" if str(role).startswith("A") else str(role)[0]
        if normalized_role in {"A", "B", "C"}:
            session_date = _normalize_now(now).date().isoformat()
            return f"task-day:{session_date}:{normalized_role}"
    return mode


def hub_mode_session_key(mode_name: str, now: datetime | None = None) -> str:
    day = as_tpe(now_tpe() if now is None else now).date().isoformat()
    return f"task-day:{day}:{mode_name}"


def _begin_immediate(conn: sqlite3.Connection) -> bool:
    if conn.in_transaction:
        return False
    conn.execute("BEGIN IMMEDIATE")
    return True


def _finish_transaction(conn: sqlite3.Connection, owns_transaction: bool, ok: bool) -> None:
    if not owns_transaction:
        return
    if ok:
        conn.commit()
    else:
        conn.rollback()


def insert_hub_session_event(
    conn: sqlite3.Connection,
    session_key: str,
    mode_name: str,
    event_type: str,
    now: datetime,
    run_id: str | None = None,
    card_id: int | None = None,
    previous_session_id: str | None = None,
    new_session_id: str | None = None,
    details: dict | None = None,
) -> None:
    conn.execute(
        """
        INSERT INTO agent_mode_session_events (
          session_key, mode_name, run_id, card_id, event_type,
          previous_session_id, new_session_id, details_json, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            session_key,
            mode_name,
            run_id,
            card_id,
            event_type,
            previous_session_id,
            new_session_id,
            json.dumps(details or {}, sort_keys=True),
            as_tpe(now).isoformat(timespec="seconds"),
        ),
    )


def ensure_worker_artifact_columns(conn: sqlite3.Connection) -> None:
    row = conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'worker_runs'").fetchone()
    if row is None:
        return
    existing = {r[1] for r in conn.execute("PRAGMA table_info(worker_runs)")}
    for column, ddl in (
        ("provider_thread_id", "ALTER TABLE worker_runs ADD COLUMN provider_thread_id TEXT"),
        ("transcript_baseline_offset", "ALTER TABLE worker_runs ADD COLUMN transcript_baseline_offset INTEGER"),
        ("handoff_status", "ALTER TABLE worker_runs ADD COLUMN handoff_status TEXT"),
        ("handoff_role", "ALTER TABLE worker_runs ADD COLUMN handoff_role TEXT"),
        ("handoff_verdict", "ALTER TABLE worker_runs ADD COLUMN handoff_verdict TEXT"),
        ("handoff_json", "ALTER TABLE worker_runs ADD COLUMN handoff_json TEXT"),
        ("handoff_error", "ALTER TABLE worker_runs ADD COLUMN handoff_error TEXT"),
    ):
        if column not in existing:
            conn.execute(ddl)


def open_hub_db(db_path: Path = HUB_DB_PATH, schema_path: Path = HUB_SCHEMA_PATH) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=30)
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA foreign_keys = ON")
    if schema_path.exists():
        conn.executescript(schema_path.read_text(encoding="utf-8"))
    ensure_worker_artifact_columns(conn)
    return conn


def resolve_hub_role_mode(conn: sqlite3.Connection, role: str) -> dict:
    row = conn.execute(
        """
        SELECT role, mode_name, provider, model
        FROM agent_role_modes
        WHERE role = ? AND enabled = 1
        """,
        (role,),
    ).fetchone()
    if row is None:
        raise ValueError(f"unsupported agent role: {role}")
    return {
        "role": row[0],
        "mode_name": row[1],
        "provider": row[2],
        "model": row[3],
    }


def ensure_hub_mode_session(conn: sqlite3.Connection, role_mode: dict, now: datetime | None = None) -> dict:
    current = as_tpe(now_tpe() if now is None else now)
    timestamp = current.isoformat(timespec="seconds")
    session_window = current.date().isoformat()
    mode_name = role_mode["mode_name"]
    session_key = hub_mode_session_key(mode_name, current)
    provider = role_mode["provider"]
    model = role_mode["model"]
    if provider not in {"claude", "codex"}:
        raise ValueError(f"unsupported session provider: {provider}")

    owns_transaction = _begin_immediate(conn)
    ok = False
    try:
        cur = conn.execute(
            """
            INSERT OR IGNORE INTO agent_mode_sessions (
              session_key, session_scope, session_window, mode_name,
              provider, model, session_status, created_at, updated_at, last_seen_at
            ) VALUES (?, 'daily-tpe', ?, ?, ?, ?, 'idle', ?, ?, ?)
            """,
            (session_key, session_window, mode_name, provider, model, timestamp, timestamp, timestamp),
        )
        is_new = cur.rowcount == 1
        if is_new:
            insert_hub_session_event(
                conn,
                session_key,
                mode_name,
                "daily_tpe_rollover",
                current,
                details={"session_window": session_window},
            )
        else:
            conn.execute(
                """
                UPDATE agent_mode_sessions
                SET updated_at = ?, last_seen_at = ?
                WHERE session_key = ?
                """,
                (timestamp, timestamp, session_key),
            )
        row = conn.execute(
            """
            SELECT session_key, session_scope, session_window, mode_name,
                   provider, model, session_id, session_status
            FROM agent_mode_sessions
            WHERE session_key = ?
            """,
            (session_key,),
        ).fetchone()
        ok = True
    finally:
        _finish_transaction(conn, owns_transaction, ok)

    return {
        "session_key": row[0],
        "session_scope": row[1],
        "session_window": row[2],
        "mode_name": row[3],
        "provider": row[4],
        "model": row[5],
        "session_id": row[6],
        "session_status": row[7],
        "_new_session": is_new,
    }


def update_hub_provider_session_id(
    conn: sqlite3.Connection,
    session_key: str,
    session_id: str | None,
    now: datetime | None = None,
) -> None:
    timestamp = as_tpe(now_tpe() if now is None else now).isoformat(timespec="seconds")
    conn.execute(
        """
        UPDATE agent_mode_sessions
        SET session_id = ?,
            updated_at = ?,
            last_seen_at = ?
        WHERE session_key = ?
        """,
        (session_id, timestamp, timestamp, session_key),
    )
    conn.commit()


def hub_lock_role_for_card(card: dict) -> str | None:
    mode = card.get("dispatch_mode") or "inline"
    if mode not in TASK_SESSION_MODES or not str(mode).startswith("agent_"):
        return None
    role = parse_card_refs(card).get("chain_role")
    if not role:
        return None
    role = str(role)
    return role if role in {"A", "A_FIX", "B", "C"} else None


def ensure_hub_provider_session(conn: sqlite3.Connection, card: dict, now: datetime | None = None) -> dict:
    role = hub_lock_role_for_card(card)
    if role is None:
        raise ValueError("card is not eligible for hub provider session")
    role_mode = resolve_hub_role_mode(conn, role)
    session = ensure_hub_mode_session(conn, role_mode, now)
    session["dispatch_mode"] = card.get("dispatch_mode") or role_mode["mode_name"]
    if session["provider"] == "claude" and not session.get("session_id"):
        session["session_id"] = str(uuid.uuid4())
        session["_new_session"] = True
        update_hub_provider_session_id(conn, session["session_key"], session["session_id"], now)
    elif session.get("session_id"):
        session["_new_session"] = False
    return session


def reset_hub_provider_session(
    conn: sqlite3.Connection,
    session_key: str,
    run_id: str,
    card_id: int,
    now: datetime | None = None,
) -> dict:
    current = as_tpe(now_tpe() if now is None else now)
    timestamp = current.isoformat(timespec="seconds")
    owns_transaction = _begin_immediate(conn)
    ok = False
    try:
        row = conn.execute(
            """
            SELECT mode_name, provider, model, session_id
            FROM agent_mode_sessions
            WHERE session_key = ?
            """,
            (session_key,),
        ).fetchone()
        if row is None:
            raise ValueError(f"unknown hub mode session: {session_key}")
        mode_name, provider, model, previous_session_id = row
        new_session_id = str(uuid.uuid4()) if provider == "claude" else None
        conn.execute(
            """
            UPDATE agent_mode_sessions
            SET session_id = ?,
                updated_at = ?,
                last_seen_at = ?
            WHERE session_key = ?
            """,
            (new_session_id, timestamp, timestamp, session_key),
        )
        insert_hub_session_event(
            conn,
            session_key,
            mode_name,
            "provider_session_reset",
            current,
            run_id=run_id,
            card_id=card_id,
            previous_session_id=previous_session_id,
            new_session_id=new_session_id,
            details={"provider": provider},
        )
        ok = True
    finally:
        _finish_transaction(conn, owns_transaction, ok)
    return {
        "session_key": session_key,
        "provider": provider,
        "model": model,
        "session_id": new_session_id,
        "dispatch_mode": mode_name,
        "_new_session": True,
    }


def acquire_hub_mode_lock(
    conn: sqlite3.Connection,
    session_key: str,
    run_id: str,
    card_id: int,
    now: datetime | None = None,
    ttl_seconds: int = HUB_MODE_LOCK_TTL_SECONDS,
) -> dict:
    current = as_tpe(now_tpe() if now is None else now)
    timestamp = current.isoformat(timespec="seconds")
    expires_at = (current + timedelta(seconds=ttl_seconds)).isoformat(timespec="seconds")
    owns_transaction = _begin_immediate(conn)
    ok = False
    try:
        existing = conn.execute(
            """
            SELECT mode_name, lock_owner_run_id, lock_expires_at
            FROM agent_mode_sessions
            WHERE session_key = ?
            """,
            (session_key,),
        ).fetchone()
        if existing is None:
            raise ValueError(f"unknown hub mode session: {session_key}")
        mode_name, previous_owner, previous_expires_at = existing
        stale_takeover = bool(previous_owner and previous_expires_at and previous_expires_at < timestamp)
        cur = conn.execute(
            """
            UPDATE agent_mode_sessions
            SET lock_owner_run_id = ?,
                lock_owner_card_id = ?,
                lock_acquired_at = ?,
                lock_heartbeat_at = ?,
                lock_expires_at = ?,
                active_card_id = ?,
                active_run_id = ?,
                session_status = 'running',
                updated_at = ?,
                last_seen_at = ?
            WHERE session_key = ?
              AND (
                lock_owner_run_id IS NULL
                OR (lock_expires_at IS NOT NULL AND lock_expires_at < ?)
              )
            """,
            (
                run_id,
                card_id,
                timestamp,
                timestamp,
                expires_at,
                card_id,
                run_id,
                timestamp,
                timestamp,
                session_key,
                timestamp,
            ),
        )
        acquired = cur.rowcount == 1
        if acquired:
            if stale_takeover:
                insert_hub_session_event(
                    conn,
                    session_key,
                    mode_name,
                    "stale_lock_reset",
                    current,
                    run_id=run_id,
                    card_id=card_id,
                    details={"previous_lock_owner_run_id": previous_owner},
                )
            insert_hub_session_event(
                conn,
                session_key,
                mode_name,
                "lock_acquired",
                current,
                run_id=run_id,
                card_id=card_id,
                details={"lock_expires_at": expires_at},
            )
        ok = True
    finally:
        _finish_transaction(conn, owns_transaction, ok)

    return {"acquired": acquired, "stale_takeover": acquired and stale_takeover}


def heartbeat_hub_mode_lock(
    conn: sqlite3.Connection,
    session_key: str,
    run_id: str,
    now: datetime | None = None,
    ttl_seconds: int = HUB_MODE_LOCK_TTL_SECONDS,
) -> bool:
    current = as_tpe(now_tpe() if now is None else now)
    timestamp = current.isoformat(timespec="seconds")
    expires_at = (current + timedelta(seconds=ttl_seconds)).isoformat(timespec="seconds")
    owns_transaction = _begin_immediate(conn)
    ok = False
    try:
        cur = conn.execute(
            """
            UPDATE agent_mode_sessions
            SET lock_heartbeat_at = ?,
                lock_expires_at = ?,
                updated_at = ?,
                last_seen_at = ?
            WHERE session_key = ? AND lock_owner_run_id = ?
            """,
            (timestamp, expires_at, timestamp, timestamp, session_key, run_id),
        )
        updated = cur.rowcount == 1
        ok = True
    finally:
        _finish_transaction(conn, owns_transaction, ok)
    return updated


def release_hub_mode_lock(
    conn: sqlite3.Connection,
    session_key: str,
    run_id: str,
    now: datetime | None = None,
) -> bool:
    current = as_tpe(now_tpe() if now is None else now)
    timestamp = current.isoformat(timespec="seconds")
    owns_transaction = _begin_immediate(conn)
    ok = False
    try:
        row = conn.execute(
            "SELECT mode_name, lock_owner_card_id FROM agent_mode_sessions WHERE session_key = ?",
            (session_key,),
        ).fetchone()
        mode_name = row[0] if row else None
        card_id = row[1] if row else None
        cur = conn.execute(
            """
            UPDATE agent_mode_sessions
            SET lock_owner_run_id = NULL,
                lock_owner_card_id = NULL,
                lock_acquired_at = NULL,
                lock_heartbeat_at = NULL,
                lock_expires_at = NULL,
                active_card_id = NULL,
                active_run_id = NULL,
                session_status = 'idle',
                updated_at = ?,
                last_seen_at = ?
            WHERE session_key = ? AND lock_owner_run_id = ?
            """,
            (timestamp, timestamp, session_key, run_id),
        )
        released = cur.rowcount == 1
        if released:
            insert_hub_session_event(
                conn,
                session_key,
                mode_name,
                "lock_released",
                current,
                run_id=run_id,
                card_id=card_id,
            )
        ok = True
    finally:
        _finish_transaction(conn, owns_transaction, ok)
    return released


OpenHubDb = Callable[[], sqlite3.Connection]


class WorkerHubModeLock:
    def __init__(
        self,
        session_key: str,
        run_id: str,
        *,
        open_db: OpenHubDb | None = None,
        heartbeat_seconds: int = HUB_MODE_LOCK_HEARTBEAT_SECONDS,
    ):
        self.session_key = session_key
        self.run_id = run_id
        self._open_db = open_db or open_hub_db
        self._heartbeat_seconds = heartbeat_seconds
        self.stop_event = threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.started = False
        self.released = False

    def start(self) -> None:
        self.beat()
        self.started = True
        self.thread.start()

    def stop(self) -> None:
        if not self.started:
            return
        self.stop_event.set()
        self.thread.join(timeout=5)

    def beat(self) -> bool:
        with closing(self._open_db()) as conn:
            return heartbeat_hub_mode_lock(conn, self.session_key, self.run_id)

    def release(self) -> bool:
        self.stop()
        if self.released:
            return False
        with closing(self._open_db()) as conn:
            released = release_hub_mode_lock(conn, self.session_key, self.run_id)
        self.released = True
        return released

    def _run(self) -> None:
        while not self.stop_event.wait(self._heartbeat_seconds):
            self.beat()


def acquire_worker_hub_mode_lock(
    card_id: int,
    lease_id: str,
    card: dict,
    log: TextIO,
    now: datetime | None = None,
    wait_timeout_seconds: float | None = None,
    wait_poll_seconds: float | None = None,
    *,
    open_db: OpenHubDb | None = None,
    heartbeat_seconds: int = HUB_MODE_LOCK_HEARTBEAT_SECONDS,
) -> WorkerHubModeLock | None:
    role = hub_lock_role_for_card(card)
    if role is None:
        return None
    if wait_timeout_seconds is None:
        wait_timeout_seconds = HUB_MODE_LOCK_WAIT_TIMEOUT_SECONDS
    if wait_poll_seconds is None:
        wait_poll_seconds = HUB_MODE_LOCK_WAIT_POLL_SECONDS
    open_db = open_db or open_hub_db
    started = time.monotonic()
    current = as_tpe(now_tpe() if now is None else now)
    last_log_at = 0.0
    with closing(open_db()) as conn:
        while True:
            role_mode = resolve_hub_role_mode(conn, role)
            session = ensure_hub_mode_session(conn, role_mode, current)
            lock = acquire_hub_mode_lock(conn, session["session_key"], lease_id, card_id, current)
            if lock["acquired"]:
                log.write(
                    f"[task-worker] acquired hub mode lock session_key={session['session_key']} "
                    f"mode={role_mode['mode_name']} role={role}\n\n"
                )
                return WorkerHubModeLock(
                    session["session_key"],
                    lease_id,
                    open_db=open_db,
                    heartbeat_seconds=heartbeat_seconds,
                )
            elapsed = time.monotonic() - started
            if elapsed >= wait_timeout_seconds:
                raise HubModeLockTimeout(
                    f"hub mode lock wait timed out session_key={session['session_key']} "
                    f"after {wait_timeout_seconds}s"
                )
            if elapsed - last_log_at >= min(30.0, max(wait_poll_seconds, 0.0)):
                log.write(
                    f"[task-worker] waiting for hub mode lock session_key={session['session_key']} "
                    f"mode={role_mode['mode_name']} role={role}\n\n"
                )
                last_log_at = elapsed
            time.sleep(wait_poll_seconds)
