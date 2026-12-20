"""Time helpers with explicit timezone awareness.

All helpers default to UTC and accept timezone-aware datetimes. A naive
datetime is interpreted in the timezone passed as ``tz``; a timezone-aware
datetime keeps its own zone unless it is converted by ``stamp2dt``.
"""

from __future__ import annotations

import time as _time
from datetime import UTC, datetime, tzinfo

DEFAULT_DATE = "%Y/%m/%d"
DEFAULT_TIME = "%H:%M:%S"
DEFAULT_DATETIME = DEFAULT_DATE + " " + DEFAULT_TIME


def _attach_tz(dt: datetime, tz: tzinfo) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=tz)
    return dt


def time_str(
    dt: datetime | None = None, fmt: str | None = None, tz: tzinfo = UTC
) -> str:
    """Format a datetime, defaulting to now in UTC.

    >>> time_str(datetime(2026, 12, 21, 10, 0, 5, tzinfo=UTC), '%Y-%m-%d %H:%M:%S')
    '2026-12-21 10:00:05'
    """
    dt = datetime.now(tz) if dt is None else _attach_tz(dt, tz)
    if not fmt:
        fmt = DEFAULT_DATETIME
    return dt.strftime(fmt)


def time_str_simplified(dt: datetime | None = None, tz: tzinfo = UTC) -> str:
    """Format a datetime as ``%Y%m%d%H%M%S``.

    >>> time_str_simplified(datetime(2026, 12, 21, 10, 0, 5, tzinfo=UTC))
    '20261221100005'
    """
    return time_str(dt, fmt="%Y%m%d%H%M%S", tz=tz)


def get_time_ten_min_align(t: datetime | None = None, tz: tzinfo = UTC) -> datetime:
    """Floor a datetime to its ten-minute slot.

    The minute part becomes 00, 10, 20, 30, 40 or 50 and seconds and
    microseconds are cleared. Minute 0 and exact ten-minute boundaries stay
    in their own slot.

    >>> get_time_ten_min_align(datetime(2026, 12, 21, 10, 0, 5, tzinfo=UTC))
    datetime.datetime(2026, 12, 21, 10, 0, tzinfo=datetime.timezone.utc)
    >>> get_time_ten_min_align(datetime(2026, 12, 21, 10, 10, 7, tzinfo=UTC))
    datetime.datetime(2026, 12, 21, 10, 10, tzinfo=datetime.timezone.utc)
    """
    t = datetime.now(tz) if t is None else _attach_tz(t, tz)
    return t.replace(minute=(t.minute // 10) * 10, second=0, microsecond=0)


def get_timestamp(keep_int: bool = False) -> float | int:
    """Return the current Unix timestamp in seconds."""
    ts = _time.time()
    return int(ts) if keep_int else ts


def get_timestamp_ms(keep_int: bool = False) -> float | int:
    """Return the current Unix timestamp in milliseconds."""
    ts = get_timestamp() * 1000
    return int(ts) if keep_int else ts


def get_timestamp_us(keep_int: bool = False) -> float | int:
    """Return the current Unix timestamp in microseconds."""
    ts = get_timestamp() * 1000000
    return int(ts) if keep_int else ts


def dt2stamp(dt: datetime, tz: tzinfo = UTC) -> float:
    """Convert a datetime to a Unix timestamp; a naive value uses ``tz``."""
    return _attach_tz(dt, tz).timestamp()


def stamp2dt(stamp: float, tz: tzinfo = UTC) -> datetime:
    """Convert a Unix timestamp to a timezone-aware datetime.

    >>> stamp2dt(0)
    datetime.datetime(1970, 1, 1, 0, 0, tzinfo=datetime.timezone.utc)
    """
    return datetime.fromtimestamp(stamp, tz=tz)


def stamp2str(stamp: float, fmt: str | None = None, tz: tzinfo = UTC) -> str:
    """Format a Unix timestamp in ``tz``.

    >>> stamp2str(0, '%Y-%m-%d', tz=UTC)
    '1970-01-01'
    """
    return time_str(stamp2dt(stamp, tz=tz), fmt=fmt, tz=tz)
