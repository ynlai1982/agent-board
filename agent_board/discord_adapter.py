"""Optional HTTP notification adapter for Agent Board task cards.

The core board does not require a chat transport. This module provides a small
Discord-compatible HTTP client that can be pointed at any local adapter exposing
`/reply` and `/edit_message`.
"""

from __future__ import annotations

import json
import os
import re
import sys
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

from agent_board.dispatch import DISPATCH_MODEL_LABELS
from agent_board.sync import DISCORD_SYNC_ERROR, VALID_DISCORD_SYNC_STATUSES
from agent_board.timestamps import tpe_timestamp

ENV_PATH = Path(os.environ.get("AGENT_BOARD_ADAPTER_ENV", Path.home() / ".config" / "agent-board" / "adapter.env"))
TASK_BOARD_CHANNEL = os.environ.get("AGENT_BOARD_ADAPTER_CHANNEL", "task-board")
ROUTER_URL = os.environ.get("AGENT_BOARD_ADAPTER_URL", "http://localhost:8080")

STATUS_EMOJI = {
    "ready": "🟢",
    "running": "🟠",
    "done": "✅",
    "failed_retry": "🔄",
    "needs_human": "⚠️",
    "discord_sync_error": "🟣",
}


def discord_sync_version(card: Dict[str, Any]) -> int:
    try:
        return int(card.get("sync_version") or 0)
    except (TypeError, ValueError):
        return 0


def mark_discord_sync_attempt(card: Dict[str, Any], status: str, error: Optional[str] = None) -> None:
    if status not in VALID_DISCORD_SYNC_STATUSES:
        raise ValueError(f"invalid Discord sync status: {status}")
    card["discord_sync_status"] = status
    card["last_sync_error"] = error if status == DISCORD_SYNC_ERROR else None
    card["sync_attempted_at"] = tpe_timestamp()
    card["sync_version"] = discord_sync_version(card) + 1


def escape_discord(text: str, limit: int = 500) -> str:
    """Remove broad Discord mentions and enforce message-field length."""
    text = re.sub(r"@(everyone|here)", lambda m: "@\u200b" + m.group(1), text)
    text = re.sub(r"<@[!&]?\d+>", "[mention]", text)
    if len(text) > limit:
        text = text[:limit] + " …(truncated)"
    return text


def card_markdown(card: Dict[str, Any]) -> str:
    emoji = STATUS_EMOJI.get(card["status"], "❓")
    spec = escape_discord(card["spec"])
    model_label = DISPATCH_MODEL_LABELS.get(card.get("dispatch_mode") or "", card["suggested_model"])
    body = [
        f"{emoji} **Task #{card['id']}** · {card['type']}",
        "",
        f"**Spec:** {spec}",
        f"**Priority:** {card['priority']} · **Model:** {model_label}",
        f"**Status:** `{card['status']}`",
        f"**Created:** {card['created_at']}",
    ]
    dispatch_parts = []
    if card.get("dispatch_mode"):
        dispatch_parts.append(f"mode={card['dispatch_mode']}")
    if card.get("depends_on"):
        deps = ", ".join(f"#{d}" for d in card["depends_on"])
        dispatch_parts.append(f"depends={deps}")
    if dispatch_parts:
        body.append(f"⚙️ **Dispatch:** {' · '.join(dispatch_parts)}")

    provenance_parts = []
    if card.get("source_session_id"):
        provenance_parts.append(f"session={escape_discord(str(card['source_session_id']), limit=80)}")
    if card.get("source_channel"):
        provenance_parts.append(f"channel={escape_discord(str(card['source_channel']), limit=80)}")
    if card.get("parent_refs"):
        parents = ", ".join(str(ref) for ref in card["parent_refs"])
        provenance_parts.append(f"parents={escape_discord(parents, limit=120)}")
    if provenance_parts:
        body.append(f"🔗 **Provenance:** {' · '.join(provenance_parts)}")
    if card.get("trigger_context"):
        body.append(f"↳ {escape_discord(str(card['trigger_context']), limit=220)}")
    if card.get("result_log"):
        body.append("")
        body.append("**Result:**")
        body.append("```")
        body.append(escape_discord(card["result_log"], limit=800))
        body.append("```")
    text = "\n".join(body)
    if len(text) > 1900:
        text = text[:1897] + "..."
    return text


def load_router_token() -> str:
    env_token = os.environ.get("AGENT_BOARD_ADAPTER_TOKEN")
    if env_token:
        return env_token
    if not ENV_PATH.exists():
        print(f"❌ 找不到 env: {ENV_PATH}", file=sys.stderr)
        raise SystemExit(1)
    for line in ENV_PATH.read_text().splitlines():
        m = re.match(r"^AGENT_BOARD_ADAPTER_TOKEN=(.*)$", line)
        if m:
            return m.group(1).strip().strip('"').strip("'")
    print("❌ env 中找不到 AGENT_BOARD_ADAPTER_TOKEN", file=sys.stderr)
    raise SystemExit(1)


def router_post(path: str, payload: Dict[str, Any], timeout: int = 10) -> Tuple[bool, Dict[str, Any]]:
    token = load_router_token()
    req = urllib.request.Request(
        f"{ROUTER_URL}{path}",
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = json.loads(resp.read())
            return bool(body.get("ok")), body
    except urllib.error.HTTPError as e:
        return False, {"error": f"HTTP {e.code}: {e.read()[:200].decode('utf-8', 'replace')}"}
    except Exception as e:
        return False, {"error": str(e)}


def post_discord(text: str) -> Optional[str]:
    ok, body = router_post("/reply", {"chat_id": TASK_BOARD_CHANNEL, "text": text})
    if not ok:
        print(f"⚠️ Discord reply failed: {body.get('error', body)}", file=sys.stderr)
        return None
    ids = body.get("message_ids") or []
    return ids[0] if ids else None


def edit_discord(msg_id: str, text: str) -> bool:
    ok, body = router_post("/edit_message", {"chat_id": TASK_BOARD_CHANNEL, "message_id": msg_id, "text": text})
    if not ok:
        print(f"⚠️ Discord edit failed (msg_id={msg_id}): {body.get('error', body)}", file=sys.stderr)
    return ok
