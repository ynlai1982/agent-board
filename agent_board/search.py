"""SQLite/FTS search helpers for Agent Board task cards."""

from __future__ import annotations

import json
import re
import sqlite3
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any


FTS_TABLE = "task_card_search_fts"
CJK_RE = re.compile(r"[\u3400-\u9fff]+")
BARE_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


@dataclass(frozen=True)
class SearchOptions:
    query: str = ""
    status: str | None = None
    card_type: str | None = None
    project: str | None = None
    parent_id: int | None = None
    chain_id: str | None = None
    created_from: str | None = None
    created_to: str | None = None
    limit: int = 20


@dataclass(frozen=True)
class SearchResult:
    card_id: int
    source: str
    source_id: int | None
    title: str
    status: str | None
    card_type: str | None
    project: str | None
    parent_id: int | None
    chain_id: str | None
    created_at: str | None
    updated_at: str | None
    score: float
    snippet: str

    def to_json(self) -> dict[str, Any]:
        return {
            "card_id": self.card_id,
            "source": self.source,
            "source_id": self.source_id,
            "title": self.title,
            "status": self.status,
            "type": self.card_type,
            "project": self.project,
            "parent_id": self.parent_id,
            "chain_id": self.chain_id,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "score": self.score,
            "snippet": self.snippet,
        }


def _table_exists(conn: sqlite3.Connection, table: str) -> bool:
    return conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type IN ('table', 'view') AND name = ?",
        (table,),
    ).fetchone() is not None


def _value(row: sqlite3.Row | dict[str, Any], key: str) -> Any:
    try:
        return row[key]  # type: ignore[index]
    except (KeyError, IndexError):
        return None


def _json_chain_id(*values: Any) -> str | None:
    for value in values:
        if not value:
            continue
        try:
            decoded = json.loads(str(value))
        except (TypeError, json.JSONDecodeError):
            continue
        if isinstance(decoded, dict) and decoded.get("chain_id"):
            return str(decoded["chain_id"])
    return None


def _join_text(*values: Any) -> str:
    return "\n".join(str(value) for value in values if value not in (None, ""))


def _cjk_terms(text: str) -> list[str]:
    terms: list[str] = []
    for match in CJK_RE.finditer(text):
        run = match.group(0)
        terms.extend(run)
        terms.extend(run[index:index + 2] for index in range(len(run) - 1))
    return terms


def _index_text(text: str) -> str:
    cjk = _cjk_terms(text)
    if not cjk:
        return text
    return text + "\n" + " ".join(cjk)


def ensure_search_schema(conn: sqlite3.Connection) -> None:
    conn.execute(
        f"""
        CREATE VIRTUAL TABLE IF NOT EXISTS {FTS_TABLE}
        USING fts5(
          card_id UNINDEXED,
          source UNINDEXED,
          source_id UNINDEXED,
          status UNINDEXED,
          type UNINDEXED,
          project_slug UNINDEXED,
          parent_id UNINDEXED,
          chain_id UNINDEXED,
          created_at UNINDEXED,
          updated_at UNINDEXED,
          title,
          body,
          tokenize='unicode61'
        )
        """
    )
    conn.commit()


def _insert_doc(
    conn: sqlite3.Connection,
    *,
    card_id: int,
    source: str,
    source_id: int | None,
    status: Any,
    card_type: Any,
    project_slug: Any,
    parent_id: Any,
    chain_id: Any,
    created_at: Any,
    updated_at: Any,
    title: Any,
    body: str,
) -> None:
    conn.execute(
        f"""
        INSERT INTO {FTS_TABLE} (
          card_id, source, source_id, status, type, project_slug, parent_id,
          chain_id, created_at, updated_at, title, body
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            str(card_id),
            source,
            "" if source_id is None else str(source_id),
            "" if status is None else str(status),
            "" if card_type is None else str(card_type),
            "" if project_slug is None else str(project_slug),
            "" if parent_id is None else str(parent_id),
            "" if chain_id is None else str(chain_id),
            "" if created_at is None else str(created_at),
            "" if updated_at is None else str(updated_at),
            "" if title is None else str(title),
            _index_text(body),
        ),
    )


def rebuild_search_index(conn: sqlite3.Connection) -> None:
    ensure_search_schema(conn)
    conn.row_factory = sqlite3.Row
    conn.execute(f"DELETE FROM {FTS_TABLE}")

    card_meta: dict[int, sqlite3.Row] = {}
    if _table_exists(conn, "cards"):
        for row in conn.execute("SELECT * FROM cards").fetchall():
            card_id = int(row["id"])
            card_meta[card_id] = row
            title = _value(row, "title") or _value(row, "spec") or f"Task #{card_id}"
            chain_id = _json_chain_id(_value(row, "refs"), _value(row, "provenance"))
            body = _join_text(
                title,
                _value(row, "spec"),
                _value(row, "context"),
                _value(row, "acceptance"),
                _value(row, "refs"),
                _value(row, "provenance"),
                _value(row, "trigger_context"),
                _value(row, "result_log"),
                _value(row, "result_log_full_path"),
            )
            _insert_doc(
                conn,
                card_id=card_id,
                source="card",
                source_id=card_id,
                status=_value(row, "status"),
                card_type=_value(row, "type"),
                project_slug=_value(row, "project_slug"),
                parent_id=_value(row, "parent_id"),
                chain_id=chain_id,
                created_at=_value(row, "created_at"),
                updated_at=_value(row, "updated_at"),
                title=title,
                body=body,
            )

    if _table_exists(conn, "card_discussion"):
        for row in conn.execute("SELECT * FROM card_discussion").fetchall():
            card_id = int(row["card_id"])
            card = card_meta.get(card_id)
            title = _value(card, "title") if card is not None else f"Task #{card_id}"
            chain_id = _json_chain_id(_value(card, "refs") if card is not None else None)
            _insert_doc(
                conn,
                card_id=card_id,
                source="discussion",
                source_id=_value(row, "id"),
                status=_value(card, "status") if card is not None else None,
                card_type=_value(card, "type") if card is not None else None,
                project_slug=_value(card, "project_slug") if card is not None else None,
                parent_id=_value(card, "parent_id") if card is not None else None,
                chain_id=chain_id,
                created_at=_value(row, "ts") or (_value(card, "created_at") if card is not None else None),
                updated_at=_value(row, "ts") or (_value(card, "updated_at") if card is not None else None),
                title=title,
                body=_join_text(
                    _value(row, "author"),
                    _value(row, "session"),
                    _value(row, "type"),
                    _value(row, "content"),
                    _value(row, "refs"),
                ),
            )

    if _table_exists(conn, "worker_runs"):
        for row in conn.execute("SELECT * FROM worker_runs").fetchall():
            card_id = int(row["card_id"])
            card = card_meta.get(card_id)
            title = _value(card, "title") if card is not None else f"Task #{card_id}"
            chain_id = _value(row, "chain_id") or _json_chain_id(
                _value(card, "refs") if card is not None else None,
                _value(card, "provenance") if card is not None else None,
            )
            _insert_doc(
                conn,
                card_id=card_id,
                source="worker_run",
                source_id=_value(row, "id"),
                status=_value(card, "status") if card is not None else _value(row, "status"),
                card_type=_value(card, "type") if card is not None else None,
                project_slug=_value(row, "project_slug") or (_value(card, "project_slug") if card is not None else None),
                parent_id=_value(row, "parent_id") or (_value(card, "parent_id") if card is not None else None),
                chain_id=chain_id,
                created_at=_value(row, "created_at") or (_value(card, "created_at") if card is not None else None),
                updated_at=_value(row, "updated_at") or (_value(card, "updated_at") if card is not None else None),
                title=title,
                body=_join_text(
                    _value(row, "status"),
                    _value(row, "role"),
                    _value(row, "mode_name"),
                    _value(row, "provider"),
                    _value(row, "model"),
                    _value(row, "transcript_path"),
                    _value(row, "stdout_path"),
                    _value(row, "stderr_path"),
                    _value(row, "jsonl_path"),
                    _value(row, "final_assistant_message_path"),
                    _value(row, "handoff_block_path"),
                    _value(row, "handoff_status"),
                    _value(row, "handoff_role"),
                    _value(row, "handoff_verdict"),
                    _value(row, "handoff_json"),
                    _value(row, "handoff_error"),
                    _value(row, "result_summary"),
                    _value(row, "error_summary"),
                ),
            )

    conn.commit()


def _fts_query(query: str) -> str:
    tokens: list[str] = []
    for token in re.findall(r"[A-Za-z0-9_]+(?:[-.][A-Za-z0-9_]+)*|[\u3400-\u9fff]+", query):
        if CJK_RE.fullmatch(token) and len(token) > 2:
            tokens.extend(token[index:index + 2] for index in range(len(token) - 1))
        else:
            tokens.append(token)
    return " AND ".join(f'"{token}"' for token in tokens)


def _next_day(value: str) -> str:
    parsed = date.fromisoformat(value)
    return (parsed + timedelta(days=1)).isoformat()


def _add_filters(where: list[str], params: list[Any], options: SearchOptions) -> None:
    if options.status:
        where.append("status = ?")
        params.append(options.status)
    if options.card_type:
        where.append("type = ?")
        params.append(options.card_type)
    if options.project:
        where.append("project_slug = ?")
        params.append(options.project)
    if options.parent_id is not None:
        where.append("parent_id = ?")
        params.append(str(options.parent_id))
    if options.chain_id:
        where.append("chain_id = ?")
        params.append(options.chain_id)
    if options.created_from:
        where.append("created_at >= ?")
        params.append(options.created_from)
    if options.created_to:
        if BARE_DATE_RE.match(options.created_to):
            where.append("created_at < ?")
            params.append(_next_day(options.created_to))
        else:
            where.append("created_at <= ?")
            params.append(options.created_to)


def _to_result(row: sqlite3.Row) -> SearchResult:
    source_id = row["source_id"]
    parent_id = row["parent_id"]
    return SearchResult(
        card_id=int(row["card_id"]),
        source=row["source"],
        source_id=int(source_id) if str(source_id or "").isdigit() else None,
        title=row["title"] or f"Task #{row['card_id']}",
        status=row["status"] or None,
        card_type=row["type"] or None,
        project=row["project_slug"] or None,
        parent_id=int(parent_id) if str(parent_id or "").isdigit() else None,
        chain_id=row["chain_id"] or None,
        created_at=row["created_at"] or None,
        updated_at=row["updated_at"] or None,
        score=float(row["score"]),
        snippet=(row["snippet"] or "").replace("\n", " ").strip(),
    )


def search_cards(conn: sqlite3.Connection, options: SearchOptions) -> list[SearchResult]:
    ensure_search_schema(conn)
    conn.row_factory = sqlite3.Row
    where: list[str] = []
    params: list[Any] = []
    normalized_query = _fts_query(options.query)
    if normalized_query:
        where.append(f"{FTS_TABLE} MATCH ?")
        params.append(normalized_query)
    _add_filters(where, params, options)
    where_sql = " AND ".join(where) if where else "1 = 1"
    limit = max(1, min(int(options.limit or 20), 100))

    if normalized_query:
        sql = f"""
            SELECT card_id, source, source_id, status, type, project_slug,
                   parent_id, chain_id, created_at, updated_at, title,
                   -bm25({FTS_TABLE}) AS score,
                   snippet({FTS_TABLE}, 11, '[', ']', ' ... ', 18) AS snippet
            FROM {FTS_TABLE}
            WHERE {where_sql}
            ORDER BY score DESC, card_id ASC, source ASC, source_id ASC
            LIMIT ?
        """
    else:
        sql = f"""
            SELECT card_id, source, source_id, status, type, project_slug,
                   parent_id, chain_id, created_at, updated_at, title,
                   0.0 AS score,
                   substr(body, 1, 240) AS snippet
            FROM {FTS_TABLE}
            WHERE {where_sql}
            ORDER BY updated_at DESC, card_id ASC, source ASC, source_id ASC
            LIMIT ?
        """
    rows = conn.execute(sql, (*params, limit)).fetchall()
    return [_to_result(row) for row in rows]


def format_human(results: list[SearchResult]) -> str:
    if not results:
        return "No matching task cards.\n"
    lines: list[str] = []
    for result in results:
        meta = [
            f"#{result.card_id}",
            result.source,
            result.status or "-",
            result.card_type or "-",
            result.project or "-",
        ]
        if result.parent_id is not None:
            meta.append(f"parent=#{result.parent_id}")
        if result.chain_id:
            meta.append(f"chain={result.chain_id}")
        lines.append(f"{' · '.join(meta)} · score={result.score:.4f}")
        lines.append(f"  {result.title}")
        if result.snippet:
            lines.append(f"  {result.snippet}")
    return "\n".join(lines) + "\n"
