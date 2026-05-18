"""Discord sync status contract shared by Agent Board adapters."""

from __future__ import annotations

DISCORD_SYNC_PENDING = "sync_pending"
DISCORD_SYNCED = "synced"
DISCORD_SYNC_ERROR = "sync_error"

VALID_DISCORD_SYNC_STATUSES = frozenset(
    {
        DISCORD_SYNC_PENDING,
        DISCORD_SYNCED,
        DISCORD_SYNC_ERROR,
    }
)


def is_valid_discord_sync_status(status: str) -> bool:
    return status in VALID_DISCORD_SYNC_STATUSES
