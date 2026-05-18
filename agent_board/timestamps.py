"""Shared Agent Board timestamp helpers.

Legacy scripts use second-precision ISO timestamps. Keep that formatting
centralized while preserving the existing Asia/Taipei session semantics.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone


TPE_TIMEZONE_NAME = "Asia/Taipei"
TPE = timezone(timedelta(hours=8))


def now_tpe() -> datetime:
    """Return the current timezone-aware Asia/Taipei datetime."""
    return datetime.now(TPE)


def as_tpe(now: datetime | None = None) -> datetime:
    """Normalize a datetime to Asia/Taipei, treating naive values as TPE."""
    now = now or now_tpe()
    if now.tzinfo is None:
        now = now.replace(tzinfo=TPE)
    return now.astimezone(TPE)


def tpe_timestamp(now=now_tpe) -> str:
    """Return a second-precision Asia/Taipei ISO timestamp."""
    return as_tpe(now()).isoformat(timespec="seconds")


def local_timestamp(now=datetime.now) -> str:
    """Return a second-precision local naive ISO timestamp."""
    return now().isoformat(timespec="seconds")
