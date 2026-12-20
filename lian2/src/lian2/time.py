"""Time helpers with explicit timezone awareness.

All helpers default to UTC and accept timezone-aware datetimes. A naive
datetime is interpreted in the timezone passed as ``tz``; a timezone-aware
datetime keeps its own zone unless it is converted by ``stamp2dt``.
"""

from __future__ import annotations

import time as _time
from datetime import UTC, date, datetime, timedelta, tzinfo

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


def date_str(dt: datetime | date, tz: tzinfo = UTC) -> str:
    """Format a date or datetime as ``%Y/%m/%d``.

    A naive datetime is interpreted in ``tz``; an aware datetime keeps its
    own zone.
    """
    if isinstance(dt, datetime):
        dt = _attach_tz(dt, tz)
    return dt.strftime("%Y/%m/%d")


def str2datetime(
    text: str, fmt: str = "%Y-%m-%d %H:%M:%S", tz: tzinfo = UTC
) -> datetime:
    """Parse a datetime string and return an aware datetime.

    A naive parsed value is attached to ``tz``. ``python-dateutil``'s
    parser is the reference for the wider accepted syntax; this helper uses
    :meth:`datetime.strptime` with an explicit format.
    """
    return _attach_tz(datetime.strptime(text, fmt), tz)


def str2stamp(text: str, fmt: str = "%Y-%m-%d %H:%M:%S", tz: tzinfo = UTC) -> float:
    """Parse a datetime string and return its Unix timestamp."""
    return str2datetime(text, fmt=fmt, tz=tz).timestamp()


def parse_datetime(text: str, fmt: str | None = None, tz: tzinfo = UTC) -> datetime:
    """Parse ISO 8601 text, or a custom format when ``fmt`` is given.

    :meth:`datetime.fromisoformat` covers ISO 8601; ``dateutil.parser
    .parse`` is the reference for other free-form inputs. A naive result is
    attached to ``tz``.

    >>> parse_datetime("2026-12-21T10:00:05Z")
    datetime.datetime(2026, 12, 21, 10, 0, 5, tzinfo=datetime.timezone.utc)
    """
    if fmt is not None:
        return _attach_tz(datetime.strptime(text, fmt), tz)
    return _attach_tz(datetime.fromisoformat(text), tz)


def to_timezone(dt: datetime, tz: tzinfo) -> datetime:
    """Convert an aware datetime to ``tz``.

    A naive datetime is treated as UTC before conversion. ``dateutil.tz``
    is the reference for timezone handling; ``zoneinfo.ZoneInfo`` provides
    IANA zones in the standard library.

    >>> from datetime import timezone
    >>> tz8 = timezone(timedelta(hours=8))
    >>> converted = to_timezone(datetime(2026, 1, 1, tzinfo=UTC), tz8)
    >>> converted.hour, converted.utcoffset()
    (8, datetime.timedelta(seconds=28800))
    """
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(tz)


def _week_base(dt: datetime | date | None, tz: tzinfo) -> tuple[date, tzinfo]:
    if dt is None:
        return datetime.now(tz).date(), tz
    if isinstance(dt, datetime):
        return dt.date(), dt.tzinfo or tz
    if isinstance(dt, date):
        return dt, tz
    raise TypeError("dt must be a date, datetime or None")


def get_weekday(
    dt: datetime | date | None = None,
    offset: int = 0,
    weekday: int = 0,
    return_date: bool = False,
    tz: tzinfo = UTC,
) -> date | datetime:
    """Return the date or midnight datetime of a weekday in a week.

    ``weekday`` uses Monday=0 through Sunday=6. ``offset`` moves whole weeks
    forward or back. A ``None`` value uses today in ``tz``; the check for
    ``None`` happens before type validation so the default works.
    """
    if (
        not isinstance(weekday, int)
        or isinstance(weekday, bool)
        or not 0 <= weekday <= 6
    ):
        raise ValueError("weekday must be between 0 and 6")
    if not isinstance(offset, int) or isinstance(offset, bool):
        raise TypeError("offset must be an integer")
    base_date, base_tz = _week_base(dt, tz)
    someday = base_date + timedelta(days=weekday - base_date.weekday() + 7 * offset)
    if return_date:
        return someday
    return datetime(someday.year, someday.month, someday.day, tzinfo=base_tz)


def get_monday(
    dt: datetime | date | None = None,
    offset: int = 0,
    return_date: bool = False,
    tz: tzinfo = UTC,
) -> date | datetime:
    """Return Monday of the week containing ``dt`` (or today)."""
    return get_weekday(dt, offset=offset, weekday=0, return_date=return_date, tz=tz)


def get_sunday(
    dt: datetime | date | None = None,
    offset: int = 0,
    return_date: bool = False,
    tz: tzinfo = UTC,
) -> date | datetime:
    """Return Sunday of the week containing ``dt`` (or today)."""
    return get_weekday(dt, offset=offset, weekday=6, return_date=return_date, tz=tz)


def last_week(
    dt: datetime | date | None = None, tz: tzinfo = UTC
) -> tuple[datetime, datetime]:
    """Return (Monday, Sunday) of the previous week as midnight datetimes."""
    base_date, base_tz = _week_base(dt, tz)
    previous = base_date - timedelta(days=7)
    monday = get_weekday(previous, weekday=0, tz=base_tz)
    sunday = get_weekday(previous, weekday=6, tz=base_tz)
    assert isinstance(monday, datetime) and isinstance(sunday, datetime)
    return monday, sunday


def current_week(
    dt: datetime | date | None = None, tz: tzinfo = UTC
) -> tuple[datetime, datetime]:
    """Return (Monday, Sunday) of the current week as midnight datetimes."""
    base_date, base_tz = _week_base(dt, tz)
    monday = get_weekday(base_date, weekday=0, tz=base_tz)
    sunday = get_weekday(base_date, weekday=6, tz=base_tz)
    assert isinstance(monday, datetime) and isinstance(sunday, datetime)
    return monday, sunday


def get_yesterday(dt: datetime | date | None = None, tz: tzinfo = UTC) -> datetime:
    """Return yesterday at midnight in ``tz``."""
    base_date, base_tz = _week_base(dt, tz)
    yesterday = base_date - timedelta(days=1)
    return datetime(yesterday.year, yesterday.month, yesterday.day, tzinfo=base_tz)


def get_time_str(year: int, month: int) -> str:
    """Return ``YYYY-MM`` for a valid year and month.

    >>> get_time_str(2026, 1)
    '2026-01'
    """
    if not isinstance(month, int) or isinstance(month, bool) or not 1 <= month <= 12:
        raise ValueError("month must be between 1 and 12")
    return f"{year}-{month:02d}"


def _relative_amount(amount: int, unit: str, future: bool) -> str:
    suffix = "s" if amount != 1 else ""
    phrase = f"{amount} {unit}{suffix}"
    return f"in {phrase}" if future else f"{phrase} ago"


def relative_time(dt: datetime, now: datetime | None = None, tz: tzinfo = UTC) -> str:
    """Describe a datetime relative to ``now`` in English.

    ``dateutil.relativedelta`` is the reference for calendar-aware
    differences; this helper uses fixed-length approximations (30 days per
    month, 365 days per year). Naive values are interpreted in ``tz``.

    >>> relative_time(datetime(2026, 1, 1, 12, 5, tzinfo=UTC),
    ...               datetime(2026, 1, 1, 12, 0, tzinfo=UTC))
    'in 5 minutes'
    """
    dt = _attach_tz(dt, tz)
    now = datetime.now(tz) if now is None else _attach_tz(now, tz)
    seconds = (dt - now).total_seconds()
    future = seconds > 0
    seconds = abs(seconds)
    if seconds < 10:
        return "just now"
    if seconds < 60:
        return _relative_amount(int(seconds), "second", future)
    if seconds < 3600:
        return _relative_amount(int(seconds // 60), "minute", future)
    if seconds < 86400:
        return _relative_amount(int(seconds // 3600), "hour", future)
    if seconds < 7 * 86400:
        return _relative_amount(int(seconds // 86400), "day", future)
    if seconds < 30 * 86400:
        return _relative_amount(int(seconds // (7 * 86400)), "week", future)
    if seconds < 365 * 86400:
        return _relative_amount(int(seconds // (30 * 86400)), "month", future)
    return _relative_amount(int(seconds // (365 * 86400)), "year", future)
