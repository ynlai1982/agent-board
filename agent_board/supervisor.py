"""Deterministic Agent Board task-card supervisor.

The supervisor follows a conservative Detect -> Classify -> Policy Action ->
Proposal Only -> Human Approval -> Audit Trail model. It never mutates
completed card history and only applies known low-risk actions.
"""

from __future__ import annotations

import json
import os
import sqlite3
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any


TRANSIENT_PROVIDER_MARKERS = (
    "529",
    "rate limit",
    "ratelimit",
    "overloaded",
    "temporarily unavailable",
    "transient",
    "loading",
)

VERDICT_ALIAS_CANONICAL = {
    "pass": "pass",
    "passed": "pass",
    "passing": "pass",
    "approved": "pass",
    "blocker": "blocker",
    "blocked": "blocker",
    "blocking": "blocker",
    "fail": "fail",
    "failed": "fail",
    "needs_human": "needs_human",
    "needs-human": "needs_human",
    "needs human": "needs_human",
}


def table_exists(conn: sqlite3.Connection, table: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
        (table,),
    ).fetchone()
    return row is not None


def ensure_supervisor_schema(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS task_supervisor_audit (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          detected_at TEXT NOT NULL,
          card_id INTEGER,
          worker_run_id INTEGER,
          issue_kind TEXT NOT NULL,
          classification TEXT NOT NULL,
          policy_action TEXT NOT NULL,
          applied INTEGER NOT NULL DEFAULT 0,
          details_json TEXT NOT NULL,
          created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS task_supervisor_proposals (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          created_at TEXT NOT NULL,
          card_id INTEGER,
          worker_run_id INTEGER,
          issue_kind TEXT NOT NULL,
          policy_action TEXT NOT NULL,
          status TEXT NOT NULL DEFAULT 'needs_human',
          proposal_text TEXT NOT NULL,
          details_json TEXT NOT NULL
        )
        """
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_task_supervisor_audit_card ON task_supervisor_audit(card_id, id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_task_supervisor_proposals_status ON task_supervisor_proposals(status, id)")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_task_supervisor_proposals_worker_kind "
        "ON task_supervisor_proposals(worker_run_id, issue_kind)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_task_supervisor_proposals_card_kind "
        "ON task_supervisor_proposals(card_id, issue_kind)"
    )


def _row_dict(row: sqlite3.Row | None) -> dict[str, Any]:
    return {} if row is None else dict(row)


def _parse_time(value: Any) -> datetime:
    if not value:
        return datetime.min
    try:
        return datetime.fromisoformat(str(value))
    except ValueError:
        return datetime.min


def _json_dict(value: Any) -> dict[str, Any]:
    if not value:
        return {}
    try:
        parsed = json.loads(str(value))
    except json.JSONDecodeError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def canonical_verdict_alias(role: Any, verdict: Any) -> str | None:
    normalized = str(verdict or "").strip().lower().replace("_", " ")
    normalized = normalized.replace("-", " ")
    key = normalized.replace(" ", "_")
    role_name = str(role or "").strip().lower().replace("-", "_").replace(" ", "_")
    if role_name in {"review", "reviewer", "code_reviewer", "validation", "validator", "qa", "qa_validator"}:
        return VERDICT_ALIAS_CANONICAL.get(key) or VERDICT_ALIAS_CANONICAL.get(normalized)
    if role_name in {"implementation", "implementer", "developer", "coder", "coding"}:
        if key.startswith("implemented"):
            return "implemented"
        return {
            "ready_for_review": "implemented",
            "ready": "implemented",
            "complete": "implemented",
            "completed": "implemented",
            "pass": "implemented",
            "passed": "implemented",
        }.get(key)
    return None


def _text_blob(*values: Any) -> str:
    return "\n".join(str(value or "") for value in values).lower()


def _issue(
    *,
    kind: str,
    classification: str,
    policy_action: str,
    card: dict[str, Any],
    worker: dict[str, Any] | None = None,
    details: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "kind": kind,
        "classification": classification,
        "policy_action": policy_action,
        "card_id": card.get("id"),
        "worker_run_id": (worker or {}).get("id"),
        "card_status": card.get("status"),
        "worker_status": (worker or {}).get("status"),
        "details": details or {},
    }


def _scan_stale_workers(
    conn: sqlite3.Connection,
    *,
    now: datetime,
    stale_after_seconds: int,
) -> list[dict[str, Any]]:
    cutoff = now - timedelta(seconds=stale_after_seconds)
    rows = conn.execute(
        """
        SELECT
          c.*,
          wr.id AS wr_id,
          wr.card_id AS wr_card_id,
          wr.lease_id AS wr_lease_id,
          wr.status AS wr_status,
          wr.pid AS wr_pid,
          wr.started_at AS wr_started_at,
          wr.heartbeat_at AS wr_heartbeat_at,
          wr.log_path AS wr_log_path,
          wr.error_summary AS wr_error_summary,
          wr.result_summary AS wr_result_summary,
          wr.handoff_status AS wr_handoff_status,
          wr.handoff_json AS wr_handoff_json,
          wr.handoff_error AS wr_handoff_error
        FROM worker_runs wr
        JOIN cards c ON c.id = wr.card_id
        WHERE wr.status IN ('starting', 'running')
        """
    ).fetchall()
    issues: list[dict[str, Any]] = []
    for row in rows:
        last_seen = _parse_time(row["wr_heartbeat_at"] or row["wr_started_at"])
        if last_seen >= cutoff:
            continue
        card = _row_dict(row)
        worker = {
            "id": row["wr_id"],
            "card_id": row["wr_card_id"],
            "lease_id": row["wr_lease_id"],
            "status": row["wr_status"],
            "pid": row["wr_pid"],
            "started_at": row["wr_started_at"],
            "heartbeat_at": row["wr_heartbeat_at"],
            "log_path": row["wr_log_path"],
            "error_summary": row["wr_error_summary"],
            "result_summary": row["wr_result_summary"],
            "handoff_status": row["wr_handoff_status"],
            "handoff_json": row["wr_handoff_json"],
            "handoff_error": row["wr_handoff_error"],
        }
        issues.append(
            _issue(
                kind="stale_worker_lease",
                classification="known_low_risk",
                policy_action="reconcile_stale_lease",
                card=card,
                worker=worker,
                details={
                    "lease_id": worker["lease_id"],
                    "last_seen_at": last_seen.isoformat() if last_seen != datetime.min else None,
                    "stale_after_seconds": stale_after_seconds,
                    "log_path": worker["log_path"],
                },
            )
        )
    return issues


def _scan_worker_errors(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = conn.execute(
        """
        SELECT
          c.*,
          wr.id AS wr_id,
          wr.status AS wr_status,
          wr.error_summary AS wr_error_summary,
          wr.result_summary AS wr_result_summary,
          wr.handoff_status AS wr_handoff_status,
          wr.handoff_json AS wr_handoff_json,
          wr.handoff_error AS wr_handoff_error
        FROM worker_runs wr
        JOIN cards c ON c.id = wr.card_id
        WHERE wr.status IN ('failed', 'completed', 'stale')
           OR wr.handoff_status IS NOT NULL
           OR wr.error_summary IS NOT NULL
        """
    ).fetchall()
    issues: list[dict[str, Any]] = []
    seen: set[tuple[str, int | None, int | None]] = set()
    for row in rows:
        card = _row_dict(row)
        worker = {
            "id": row["wr_id"],
            "status": row["wr_status"],
            "error_summary": row["wr_error_summary"],
            "result_summary": row["wr_result_summary"],
            "handoff_status": row["wr_handoff_status"],
            "handoff_json": row["wr_handoff_json"],
            "handoff_error": row["wr_handoff_error"],
        }
        blob = _text_blob(card.get("result_log"), worker["error_summary"], worker["result_summary"], worker["handoff_error"])
        handoff_payload = _json_dict(worker.get("handoff_json"))
        canonical_verdict = canonical_verdict_alias(handoff_payload.get("role"), handoff_payload.get("verdict"))
        raw_verdict = str(handoff_payload.get("verdict") or "").strip()
        if handoff_payload and canonical_verdict and raw_verdict and canonical_verdict != raw_verdict.lower().replace("-", "_").replace(" ", "_"):
            issue = _issue(
                kind="verdict_alias_drift",
                classification="known_low_risk",
                policy_action="normalize_verdict_alias",
                card=card,
                worker=worker,
                details={
                    "role": handoff_payload.get("role"),
                    "verdict": handoff_payload.get("verdict"),
                    "canonical_verdict": canonical_verdict,
                },
            )
        elif worker["handoff_status"] in {"invalid", "missing"} and handoff_payload.get("schema") == "task_handoff_v1" and handoff_payload.get("role") and handoff_payload.get("verdict"):
            issue = _issue(
                kind="recoverable_handoff_format_error",
                classification="known_low_risk",
                policy_action="mark_handoff_recovered",
                card=card,
                worker=worker,
                details={"handoff_status": worker["handoff_status"], "handoff_error": worker["handoff_error"]},
            )
        elif any(marker in blob for marker in TRANSIENT_PROVIDER_MARKERS):
            issue = _issue(
                kind="provider_transient_error",
                classification="known_retryable",
                policy_action="recommend_retry_backoff",
                card=card,
                worker=worker,
                details={"recommendation": "retry with backoff", "matched": "transient_provider_marker"},
            )
        elif worker["handoff_status"] in {"invalid", "missing"} or worker["handoff_error"]:
            issue = _issue(
                kind="handoff_invalid",
                classification="known_needs_review",
                policy_action="proposal_only",
                card=card,
                worker=worker,
                details={"handoff_status": worker["handoff_status"], "handoff_error": worker["handoff_error"]},
            )
        elif card.get("status") == "failed_retry" or worker["status"] == "failed":
            issue = _issue(
                kind="unknown_failed_card",
                classification="unknown",
                policy_action="proposal_only",
                card=card,
                worker=worker,
                details={"summary": (worker["error_summary"] or card.get("result_log") or "")[:500]},
            )
        else:
            continue
        key = (issue["kind"], issue.get("card_id"), issue.get("worker_run_id"))
        if key in seen:
            continue
        seen.add(key)
        issues.append(issue)
    return issues


def _scan_config_drift(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = conn.execute("SELECT * FROM cards WHERE status IN ('ready', 'running', 'failed_retry', 'needs_human')").fetchall()
    issues: list[dict[str, Any]] = []
    for row in rows:
        card = _row_dict(row)
        refs = _json_dict(card.get("refs"))
        workdir = refs.get("workdir")
        if isinstance(workdir, str) and workdir and not Path(workdir).expanduser().exists():
            issues.append(
                _issue(
                    kind="missing_workdir",
                    classification="config_drift",
                    policy_action="proposal_only",
                    card=card,
                    details={"workdir": workdir},
                )
            )
    return issues


def scan(conn: sqlite3.Connection, *, now: str | None = None, stale_after_seconds: int = 300) -> dict[str, Any]:
    conn.row_factory = sqlite3.Row
    current = _parse_time(now) if now else datetime.now()
    issues = []
    issues.extend(_scan_stale_workers(conn, now=current, stale_after_seconds=stale_after_seconds))
    issues.extend(_scan_worker_errors(conn))
    issues.extend(_scan_config_drift(conn))
    return {
        "schema": "task_supervisor_report_v1",
        "generated_at": current.isoformat(timespec="seconds"),
        "issue_count": len(issues),
        "issues": issues,
    }


def _audit(conn: sqlite3.Connection, issue: dict[str, Any], *, now: str, applied: bool) -> None:
    conn.execute(
        """
        INSERT INTO task_supervisor_audit (
          detected_at, card_id, worker_run_id, issue_kind, classification,
          policy_action, applied, details_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            now,
            issue.get("card_id"),
            issue.get("worker_run_id"),
            issue["kind"],
            issue["classification"],
            issue["policy_action"],
            1 if applied else 0,
            json.dumps(issue.get("details") or {}, ensure_ascii=False, sort_keys=True),
        ),
    )


def _proposal_text(issue: dict[str, Any]) -> str:
    return (
        "Human approval required before repair.\n"
        f"Issue: {issue['kind']}\n"
        f"Card: #{issue.get('card_id')}\n"
        f"Classification: {issue['classification']}\n"
        "No automatic state mutation was performed."
    )


def _proposal_exists(conn: sqlite3.Connection, issue: dict[str, Any]) -> bool:
    worker_run_id = issue.get("worker_run_id")
    card_id = issue.get("card_id")
    if worker_run_id is not None:
        row = conn.execute(
            """
            SELECT 1 FROM task_supervisor_proposals
            WHERE worker_run_id = ? AND issue_kind = ?
            LIMIT 1
            """,
            (worker_run_id, issue["kind"]),
        ).fetchone()
        return row is not None
    if card_id is not None:
        row = conn.execute(
            """
            SELECT 1 FROM task_supervisor_proposals
            WHERE card_id = ? AND issue_kind = ?
            LIMIT 1
            """,
            (card_id, issue["kind"]),
        ).fetchone()
        return row is not None
    return False


def _create_proposal(conn: sqlite3.Connection, issue: dict[str, Any], *, now: str) -> bool:
    if _proposal_exists(conn, issue):
        return False
    conn.execute(
        """
        INSERT INTO task_supervisor_proposals (
          created_at, card_id, worker_run_id, issue_kind, policy_action,
          status, proposal_text, details_json
        ) VALUES (?, ?, ?, ?, ?, 'needs_human', ?, ?)
        """,
        (
            now,
            issue.get("card_id"),
            issue.get("worker_run_id"),
            issue["kind"],
            issue["policy_action"],
            _proposal_text(issue),
            json.dumps(issue.get("details") or {}, ensure_ascii=False, sort_keys=True),
        ),
    )
    return True


def _table_columns(conn: sqlite3.Connection, table: str) -> set[str]:
    if not table_exists(conn, table):
        return set()
    return {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}


def _create_proposal_card(conn: sqlite3.Connection, issue: dict[str, Any], *, now: str) -> int | None:
    columns = _table_columns(conn, "cards")
    if not columns:
        return None
    source = conn.execute("SELECT * FROM cards WHERE id = ?", (issue.get("card_id"),)).fetchone()
    source_card = _row_dict(source)
    refs = {
        "supervisor": "auto_repair_loop",
        "source_card_id": issue.get("card_id"),
        "source_worker_run_id": issue.get("worker_run_id"),
        "issue_kind": issue["kind"],
        "requires_human_approval": True,
    }
    values: dict[str, Any] = {
        "project_slug": source_card.get("project_slug") or "agent-board",
        "parent_id": issue.get("card_id"),
        "type": "custom",
        "title": f"Repair proposal for task #{issue.get('card_id')}: {issue['kind']}",
        "status": "needs_human",
        "priority": source_card.get("priority") or "normal",
        "suggested_model": "codex",
        "dispatch_mode": "inline",
        "spec": _proposal_text(issue),
        "refs": json.dumps(refs, ensure_ascii=False, sort_keys=True),
        "result_log": None,
        "created_at": now,
        "updated_at": now,
    }
    insert_cols = [column for column in values if column in columns]
    placeholders = ", ".join("?" for _ in insert_cols)
    cursor = conn.execute(
        f"INSERT INTO cards ({', '.join(insert_cols)}) VALUES ({placeholders})",
        tuple(values[column] for column in insert_cols),
    )
    return int(cursor.lastrowid)


def _apply_stale_reconcile(conn: sqlite3.Connection, issue: dict[str, Any], *, now: str) -> None:
    card_id = issue.get("card_id")
    worker_run_id = issue.get("worker_run_id")
    row = conn.execute("SELECT status FROM cards WHERE id = ?", (card_id,)).fetchone()
    if row is None or row["status"] == "done":
        return
    lease_id = (issue.get("details") or {}).get("lease_id")
    log_path = (issue.get("details") or {}).get("log_path") or "-"
    summary = f"worker stale/dead; lease_id={lease_id} log={log_path}"
    conn.execute(
        """
        UPDATE worker_runs
        SET status = 'stale', error_summary = ?, updated_at = ?
        WHERE id = ? AND status IN ('starting', 'running')
        """,
        (summary, now, worker_run_id),
    )
    conn.execute(
        """
        UPDATE cards
        SET status = 'failed_retry', result_log = ?, updated_at = ?
        WHERE id = ? AND status != 'done'
        """,
        (summary, now, card_id),
    )


def _apply_handoff_recovered(conn: sqlite3.Connection, issue: dict[str, Any], *, now: str) -> None:
    conn.execute(
        """
        UPDATE worker_runs
        SET handoff_status = 'valid',
            handoff_error = NULL,
            updated_at = ?
        WHERE id = ?
        """,
        (now, issue.get("worker_run_id")),
    )


def _apply_verdict_alias_normalization(conn: sqlite3.Connection, issue: dict[str, Any], *, now: str) -> None:
    worker_run_id = issue.get("worker_run_id")
    row = conn.execute("SELECT handoff_json FROM worker_runs WHERE id = ?", (worker_run_id,)).fetchone()
    payload = _json_dict(row["handoff_json"] if row else None)
    canonical = (issue.get("details") or {}).get("canonical_verdict")
    if not payload or not canonical:
        return
    payload["verdict"] = canonical
    conn.execute(
        """
        UPDATE worker_runs
        SET handoff_json = ?,
            handoff_status = COALESCE(handoff_status, 'valid'),
            updated_at = ?
        WHERE id = ?
        """,
        (json.dumps(payload, ensure_ascii=False, sort_keys=True), now, worker_run_id),
    )


def _apply_known_low_risk(conn: sqlite3.Connection, issue: dict[str, Any], *, now: str) -> bool:
    if issue["policy_action"] == "reconcile_stale_lease":
        _apply_stale_reconcile(conn, issue, now=now)
        return True
    if issue["policy_action"] == "mark_handoff_recovered":
        _apply_handoff_recovered(conn, issue, now=now)
        return True
    if issue["policy_action"] == "normalize_verdict_alias":
        _apply_verdict_alias_normalization(conn, issue, now=now)
        return True
    return False


def apply_safe(conn: sqlite3.Connection, *, now: str | None = None, stale_after_seconds: int = 300) -> dict[str, Any]:
    conn.row_factory = sqlite3.Row
    current = (_parse_time(now) if now else datetime.now()).isoformat(timespec="seconds")
    ensure_supervisor_schema(conn)
    report = scan(conn, now=current, stale_after_seconds=stale_after_seconds)
    applied = 0
    proposals = 0
    for issue in report["issues"]:
        did_apply = False
        if _apply_known_low_risk(conn, issue, now=current):
            did_apply = True
            applied += 1
        elif issue["policy_action"] == "proposal_only":
            if _create_proposal(conn, issue, now=current):
                proposals += 1
        _audit(conn, issue, now=current, applied=did_apply)
    conn.commit()
    report["applied"] = applied
    report["proposals"] = proposals
    return report


def run_auto(
    conn: sqlite3.Connection,
    *,
    now: str | None = None,
    stale_after_seconds: int = 300,
    safe_apply: bool = False,
    create_proposals: bool = False,
) -> dict[str, Any]:
    conn.row_factory = sqlite3.Row
    current = (_parse_time(now) if now else datetime.now()).isoformat(timespec="seconds")
    if not safe_apply and not create_proposals:
        report = scan(conn, now=current, stale_after_seconds=stale_after_seconds)
        report["dry_run"] = True
        report["applied"] = 0
        report["proposals"] = 0
        report["proposal_cards"] = 0
        return report

    ensure_supervisor_schema(conn)
    report = scan(conn, now=current, stale_after_seconds=stale_after_seconds)
    applied = 0
    proposals = 0
    proposal_cards = 0
    for issue in report["issues"]:
        did_apply = False
        if safe_apply and _apply_known_low_risk(conn, issue, now=current):
            did_apply = True
            applied += 1
        elif issue["policy_action"] == "proposal_only" and create_proposals:
            if _create_proposal(conn, issue, now=current):
                proposals += 1
            else:
                _audit(conn, issue, now=current, applied=did_apply)
                continue
            if _create_proposal_card(conn, issue, now=current) is not None:
                proposal_cards += 1
        _audit(conn, issue, now=current, applied=did_apply)
    conn.commit()
    report["dry_run"] = False
    report["applied"] = applied
    report["proposals"] = proposals
    report["proposal_cards"] = proposal_cards
    return report


def classify_task_chain_failure(reason: str, artifact_text: str | None = None) -> str:
    text = _text_blob(reason, artifact_text)
    if "[task_handoff_v1]" in text or "task_handoff_v1" in text:
        return "recoverable_handoff_format_error"
    if "verdict" in text and "alias" in text:
        return "verdict_alias_drift"
    if "handoff" in text:
        return "handoff_invalid"
    return "task_chain_needs_human"


def record_task_chain_failure(
    conn: sqlite3.Connection,
    *,
    parent_id: int,
    source_card_id: int | None,
    reason: str,
    artifact_text: str | None = None,
    now: str | None = None,
) -> dict[str, Any]:
    conn.row_factory = sqlite3.Row
    current = (_parse_time(now) if now else datetime.now()).isoformat(timespec="seconds")
    ensure_supervisor_schema(conn)
    card = {"id": source_card_id, "status": None}
    if source_card_id is not None:
        row = conn.execute("SELECT * FROM cards WHERE id = ?", (source_card_id,)).fetchone()
        card = _row_dict(row) or card
    issue = _issue(
        kind=classify_task_chain_failure(reason, artifact_text),
        classification="known_needs_review",
        policy_action="proposal_only",
        card=card,
        details={"parent_id": parent_id, "reason": reason},
    )
    _create_proposal(conn, issue, now=current)
    _audit(conn, issue, now=current, applied=False)
    conn.commit()
    return issue
