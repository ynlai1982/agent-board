"""Discord sync orchestration for Agent Board task cards.

Storage is provided by ``agent_board.card_store``. CLI output is injected via a
small notifier callback so this service does not print directly.
"""

from __future__ import annotations

import json
import sqlite3
from typing import Any, Callable, Dict, List, Optional

from agent_board.card_store import CardStoreError, TaskCardStore
from agent_board.sync import (
    DISCORD_SYNC_ERROR,
    DISCORD_SYNC_PENDING,
    DISCORD_SYNCED,
    VALID_DISCORD_SYNC_STATUSES,
)

Notify = Callable[[str, str], None]
PostDiscord = Callable[[str], Optional[str]]
EditDiscord = Callable[[str, str], bool]
CardMarkdown = Callable[[Dict[str, Any]], str]


def _noop_notify(_stream: str, _message: str) -> None:
    return None


def mark_sync(
    store: TaskCardStore,
    card_id: int,
    status: str,
    error: Optional[str] = None,
    discord_message_id: Optional[str] = None,
) -> Optional[sqlite3.Row]:
    return store.mark_discord_sync(card_id, status, error, discord_message_id)


def record_sync_attempt(
    store: TaskCardStore,
    card_id: Optional[int],
    operation: str,
    status: str,
    error: Optional[str] = None,
    discord_message_id: Optional[str] = None,
    details: Optional[Dict[str, Any]] = None,
) -> None:
    store.record_discord_sync_attempt(card_id, operation, status, error, discord_message_id, details)


def _row_sync_updates(row: Optional[sqlite3.Row]) -> Dict[str, Any]:
    if row is None:
        return {}
    return {
        "sync_version": row["sync_version"],
        "sync_attempted_at": row["sync_attempted_at"],
    }


def _safe_post_discord(post_discord: PostDiscord, text: str, notify: Notify) -> Optional[str]:
    try:
        return post_discord(text)
    except SystemExit as e:
        notify("stderr", f"⚠️ Discord adapter skipped: {e}")
        return None
    except Exception as e:
        notify("stderr", f"⚠️ Discord adapter failed: {e}")
        return None


def _safe_edit_discord(edit_discord: EditDiscord, msg_id: str, text: str, notify: Notify) -> bool:
    try:
        return edit_discord(msg_id, text)
    except SystemExit as e:
        notify("stderr", f"⚠️ Discord adapter skipped: {e}")
        return False
    except Exception as e:
        notify("stderr", f"⚠️ Discord adapter failed: {e}")
        return False


def sync_after_create(
    store: TaskCardStore,
    card_id: int,
    card: Dict[str, Any],
    *,
    post_discord: PostDiscord,
    card_markdown: CardMarkdown,
    notify: Notify = _noop_notify,
) -> None:
    msg_id = _safe_post_discord(post_discord, card_markdown(card), notify)
    if msg_id:
        synced_row = mark_sync(store, card_id, DISCORD_SYNCED, discord_message_id=msg_id)
        record_sync_attempt(store, card_id, "create", DISCORD_SYNCED, discord_message_id=msg_id)
        updates = {
            "discord_message_id": msg_id,
            "discord_sync_status": DISCORD_SYNCED,
            "last_sync_error": None,
            **_row_sync_updates(synced_row),
        }
        store.update_pending_cache(card_id, updates, store.fetch_cache_card(card_id) or card)
        notify("stdout", f"✅ Task #{card_id} created · Discord message: {msg_id}")
        return

    sync_error = "Discord 發送失敗，卡片留在佇列中"
    errored_row = mark_sync(store, card_id, DISCORD_SYNC_ERROR, sync_error)
    record_sync_attempt(store, card_id, "create", DISCORD_SYNC_ERROR, sync_error)
    updates = {
        "result_log": sync_error,
        "discord_sync_status": DISCORD_SYNC_ERROR,
        "last_sync_error": sync_error,
        **_row_sync_updates(errored_row),
    }
    store.update_pending_cache(card_id, updates, store.fetch_cache_card(card_id) or card)
    notify("stdout", f"⚠️ Task #{card_id} 已建立但 Discord 未同步（discord_sync_status=sync_error）")


def sync_after_update(
    store: TaskCardStore,
    card_id: int,
    status: str,
    snapshot: Dict[str, Any],
    *,
    edit_discord: EditDiscord,
    card_markdown: CardMarkdown,
    notify: Notify = _noop_notify,
) -> bool:
    msg_id = snapshot.get("discord_message_id")
    if not msg_id:
        return False
    if not _safe_edit_discord(edit_discord, msg_id, card_markdown(snapshot), notify):
        error = f"Discord 編輯失敗 (msg_id={msg_id})"
        errored_row = mark_sync(store, card_id, DISCORD_SYNC_ERROR, error)
        record_sync_attempt(store, card_id, "update", DISCORD_SYNC_ERROR, error, msg_id)
        updates = {
            "discord_sync_status": DISCORD_SYNC_ERROR,
            "last_sync_error": error,
            **_row_sync_updates(errored_row),
        }
        if errored_row is None:
            updates.update(store.mark_pending_sync(card_id, DISCORD_SYNC_ERROR, error))
        store.update_pending_cache(card_id, updates, store.fetch_cache_card(card_id) or snapshot)
        notify("stderr", f"⚠️ 本地 status={status} 已寫入但 Discord 未同步")
        notify("stdout", f"✅ Task #{card_id} → {status}")
        return True

    synced_row = mark_sync(store, card_id, DISCORD_SYNCED)
    record_sync_attempt(store, card_id, "update", DISCORD_SYNCED, discord_message_id=msg_id)
    updates = {
        "discord_sync_status": DISCORD_SYNCED,
        "last_sync_error": None,
        **_row_sync_updates(synced_row),
    }
    if synced_row is None:
        updates.update(store.mark_pending_sync(card_id, DISCORD_SYNCED, None))
    store.update_pending_cache(card_id, updates, store.fetch_cache_card(card_id) or snapshot)
    return False


def sync_after_worker_finish(
    store: TaskCardStore,
    card_id: int,
    card_status: str,
    snapshot: Dict[str, Any],
    *,
    edit_discord: EditDiscord,
    card_markdown: CardMarkdown,
    notify: Notify = _noop_notify,
) -> None:
    msg_id = snapshot.get("discord_message_id")
    if not msg_id:
        return
    if _safe_edit_discord(edit_discord, msg_id, card_markdown(snapshot), notify):
        synced_row = mark_sync(store, card_id, DISCORD_SYNCED)
        record_sync_attempt(store, card_id, "worker_finish", DISCORD_SYNCED, discord_message_id=msg_id)
        updates = {
            "discord_sync_status": DISCORD_SYNCED,
            "last_sync_error": None,
            **_row_sync_updates(synced_row),
        }
        store.update_pending_cache(card_id, updates)
        return

    error = f"Discord 編輯失敗 (msg_id={msg_id})"
    errored_row = mark_sync(store, card_id, DISCORD_SYNC_ERROR, error)
    record_sync_attempt(store, card_id, "worker_finish", DISCORD_SYNC_ERROR, error, msg_id)
    updates = {
        "discord_sync_status": DISCORD_SYNC_ERROR,
        "last_sync_error": error,
        **_row_sync_updates(errored_row),
    }
    store.update_pending_cache(card_id, updates)
    notify("stderr", f"⚠️ 本地 status={card_status} 已寫入但 Discord 未同步")


def sync_report(store: TaskCardStore, args: List[str], *, notify: Notify = _noop_notify) -> None:
    as_json = "--json" in args
    limit = 50
    statuses: Optional[List[str]] = None
    for arg in args:
        if arg == "--json":
            continue
        if arg.startswith("--limit="):
            try:
                limit = int(arg.split("=", 1)[1])
            except ValueError:
                raise CardStoreError(f"invalid limit: {arg!r}")
            continue
        if arg.startswith("--status="):
            raw = arg.split("=", 1)[1]
            if raw not in VALID_DISCORD_SYNC_STATUSES:
                raise CardStoreError(f"--status must be one of {sorted(VALID_DISCORD_SYNC_STATUSES)}")
            statuses = [raw]
            continue
        raise CardStoreError(f"unknown sync-report arg: {arg}")
    if statuses is None:
        statuses = [DISCORD_SYNC_ERROR, DISCORD_SYNC_PENDING]

    cards = store.discord_sync_report_cards(statuses, limit)
    payload = {
        "schema": "discord_sync_report_v1",
        "statuses": statuses,
        "count": len(cards),
        "cards": cards,
    }
    if as_json:
        notify("stdout", json.dumps(payload, ensure_ascii=False, indent=2))
        return
    notify("stdout", f"discord_sync_report count={len(cards)} statuses={','.join(statuses)}")
    for card in cards:
        attempt = card["last_attempt"] or {}
        notify(
            "stdout",
            f"#{card['card_id']} card_status={card['card_status']} "
            f"sync={card['discord_sync_status']} operation={attempt.get('operation') or '-'} "
            f"error={card['last_sync_error'] or '-'}",
        )


def public_sync_candidate(candidate: Dict[str, Any], max_attempts: int) -> Dict[str, Any]:
    return {
        "card_id": candidate["card_id"],
        "title": candidate["title"],
        "card_status": candidate["card_status"],
        "discord_sync_status": candidate["discord_sync_status"],
        "discord_message_id": candidate["discord_message_id"],
        "operation": candidate["operation"],
        "action": candidate["action"],
        "failed_attempts": candidate["failed_attempts"],
        "max_attempts": max_attempts,
        "budget_remaining": max(0, max_attempts - candidate["failed_attempts"]),
        "last_error": candidate["last_error"],
        "last_attempt": candidate["last_attempt"],
    }


def sync_retry(
    store: TaskCardStore,
    args: List[str],
    *,
    post_discord: PostDiscord,
    edit_discord: EditDiscord,
    card_markdown: CardMarkdown,
    notify: Notify = _noop_notify,
) -> None:
    as_json = "--json" in args
    dry_run = "--dry-run" in args
    limit = 50
    max_attempts = 3
    statuses: Optional[List[str]] = None
    operation_filter: Optional[str] = None
    valid_operations = {"create", "update", "worker_finish"}
    for arg in args:
        if arg in {"--json", "--dry-run"}:
            continue
        if arg.startswith("--limit="):
            try:
                limit = int(arg.split("=", 1)[1])
            except ValueError:
                raise CardStoreError(f"invalid limit: {arg!r}")
            continue
        if arg.startswith("--max-attempts="):
            try:
                max_attempts = int(arg.split("=", 1)[1])
            except ValueError:
                raise CardStoreError(f"invalid max attempts: {arg!r}")
            if max_attempts < 1:
                raise CardStoreError("--max-attempts must be >= 1")
            continue
        if arg.startswith("--status="):
            raw = arg.split("=", 1)[1]
            if raw not in VALID_DISCORD_SYNC_STATUSES:
                raise CardStoreError(f"--status must be one of {sorted(VALID_DISCORD_SYNC_STATUSES)}")
            statuses = [raw]
            continue
        if arg.startswith("--operation="):
            raw = arg.split("=", 1)[1]
            if raw not in valid_operations:
                raise CardStoreError(f"--operation must be one of {sorted(valid_operations)}")
            operation_filter = raw
            continue
        raise CardStoreError(f"unknown sync-retry arg: {arg}")
    if statuses is None:
        statuses = [DISCORD_SYNC_ERROR, DISCORD_SYNC_PENDING]

    candidates = store.discord_sync_retry_candidates(statuses, operation_filter, limit)
    visible_candidates = (
        [candidate for candidate in candidates if candidate["failed_attempts"] < max_attempts]
        if dry_run
        else candidates
    )
    public_candidates = [public_sync_candidate(candidate, max_attempts) for candidate in visible_candidates]
    results: List[Dict[str, Any]] = []
    if not dry_run:
        for candidate in candidates:
            public = public_sync_candidate(candidate, max_attempts)
            card_id = candidate["card_id"]
            operation = candidate["operation"]
            action = candidate["action"]
            if candidate["failed_attempts"] >= max_attempts:
                public["result"] = "skipped_retry_budget"
                results.append(public)
                continue
            card = candidate["_card"]
            if action == "post":
                msg_id = _safe_post_discord(post_discord, card_markdown(card), notify)
                if msg_id:
                    row = mark_sync(store, card_id, DISCORD_SYNCED, discord_message_id=msg_id)
                    record_sync_attempt(
                        store,
                        card_id,
                        operation,
                        DISCORD_SYNCED,
                        discord_message_id=msg_id,
                        details={"retry": True, "action": action},
                    )
                    store.update_pending_cache(
                        card_id,
                        {
                            "discord_message_id": msg_id,
                            "discord_sync_status": DISCORD_SYNCED,
                            "last_sync_error": None,
                            "sync_attempted_at": row["sync_attempted_at"] if row else None,
                            "sync_version": row["sync_version"] if row else None,
                        },
                    )
                    public.update({"result": "synced", "discord_message_id": msg_id})
                else:
                    error = "Discord retry post failed"
                    row = mark_sync(store, card_id, DISCORD_SYNC_ERROR, error)
                    record_sync_attempt(
                        store,
                        card_id,
                        operation,
                        DISCORD_SYNC_ERROR,
                        error,
                        details={"retry": True, "action": action},
                    )
                    store.update_pending_cache(
                        card_id,
                        {
                            "discord_sync_status": DISCORD_SYNC_ERROR,
                            "last_sync_error": error,
                            "sync_attempted_at": row["sync_attempted_at"] if row else None,
                            "sync_version": row["sync_version"] if row else None,
                        },
                    )
                    public.update({"result": "sync_error", "error": error})
            else:
                msg_id = candidate["discord_message_id"]
                if _safe_edit_discord(edit_discord, msg_id, card_markdown(card), notify):
                    row = mark_sync(store, card_id, DISCORD_SYNCED)
                    record_sync_attempt(
                        store,
                        card_id,
                        operation,
                        DISCORD_SYNCED,
                        discord_message_id=msg_id,
                        details={"retry": True, "action": action},
                    )
                    store.update_pending_cache(
                        card_id,
                        {
                            "discord_sync_status": DISCORD_SYNCED,
                            "last_sync_error": None,
                            "sync_attempted_at": row["sync_attempted_at"] if row else None,
                            "sync_version": row["sync_version"] if row else None,
                        },
                    )
                    public.update({"result": "synced"})
                else:
                    error = f"Discord retry edit failed (msg_id={msg_id})"
                    row = mark_sync(store, card_id, DISCORD_SYNC_ERROR, error)
                    record_sync_attempt(
                        store,
                        card_id,
                        operation,
                        DISCORD_SYNC_ERROR,
                        error,
                        msg_id,
                        details={"retry": True, "action": action},
                    )
                    store.update_pending_cache(
                        card_id,
                        {
                            "discord_sync_status": DISCORD_SYNC_ERROR,
                            "last_sync_error": error,
                            "sync_attempted_at": row["sync_attempted_at"] if row else None,
                            "sync_version": row["sync_version"] if row else None,
                        },
                    )
                    public.update({"result": "sync_error", "error": error})
            results.append(public)

    payload = {
        "schema": "discord_sync_retry_result_v1",
        "dry_run": dry_run,
        "statuses": statuses,
        "operation": operation_filter,
        "max_attempts": max_attempts,
        "count": len(public_candidates),
        "candidates": public_candidates,
        "results": results,
    }
    if as_json:
        notify("stdout", json.dumps(payload, ensure_ascii=False, indent=2))
        return
    notify("stdout", f"discord_sync_retry count={payload['count']} dry_run={dry_run}")
    for item in results if results else public_candidates:
        notify(
            "stdout",
            f"#{item['card_id']} action={item['action']} operation={item['operation']} "
            f"failed_attempts={item['failed_attempts']} result={item.get('result', 'candidate')}",
        )
