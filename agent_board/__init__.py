"""Agent Board core package boundary.

This package is the home for hub-backed Agent Board logic that is being
prepared as a standalone local coordination board. The scripts in this
repository are supported entrypoints for CLI use and automation.
"""

__all__ = [
    "compat",
    "cache_mirror",
    "card_store",
    "discord_adapter",
    "discord_sync",
    "dispatch",
    "hub_db",
    "search",
    "supervisor",
    "sync",
    "task_chain",
    "timestamps",
    "worker_sessions",
]
