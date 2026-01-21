from __future__ import annotations

import os
from datetime import datetime
from zoneinfo import ZoneInfo


def tz() -> ZoneInfo:
    """Project timezone.

    We intentionally default to Asia/Kolkata and avoid UTC in the app layer.
    """
    return ZoneInfo(os.getenv("TIMEZONE", "Asia/Kolkata"))


IST = ZoneInfo("Asia/Kolkata")


def now_local() -> datetime:
    """Timezone-aware current datetime in configured timezone."""
    return datetime.now(tz())


def now_ist() -> datetime:
    """Timezone-aware current datetime in Asia/Kolkata."""
    return datetime.now(IST)


def now_naive_local() -> datetime:
    """Naive datetime representing local time (Asia/Kolkata by default).

    SQLite + SQLAlchemy often store naive datetimes; we store them as local-time
    naive values consistently across the project.
    """
    return now_local().replace(tzinfo=None)


def to_local(dt: datetime | None) -> datetime | None:
    """Convert a datetime to configured local timezone.

    If the incoming datetime is naive, we assume it already represents local time.
    """
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=tz())
    return dt.astimezone(tz())


def fmt(dt: datetime | None, *, with_seconds: bool = False) -> str:
    """Format datetime for UI in local timezone."""
    if not dt:
        return ""
    d = to_local(dt)
    if not d:
        return ""
    return d.strftime("%Y-%m-%d %H:%M:%S" if with_seconds else "%Y-%m-%d %H:%M")


def human_duration(seconds: float | int | None) -> str:
    """Convert seconds to a compact human readable duration.

    Examples: 3s, 2m 10s, 1h 5m, 2d 3h
    """
    if seconds is None:
        return ""
    try:
        s = int(round(float(seconds)))
    except Exception:
        return ""
    if s < 0:
        s = 0

    days, rem = divmod(s, 86400)
    hours, rem = divmod(rem, 3600)
    minutes, secs = divmod(rem, 60)

    parts = []
    if days:
        parts.append(f"{days}d")
    if hours:
        parts.append(f"{hours}h")
    if minutes and len(parts) < 2:
        parts.append(f"{minutes}m")
    if (secs and len(parts) < 2) or not parts:
        parts.append(f"{secs}s")
    return " ".join(parts)
