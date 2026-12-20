import datetime
from zoneinfo import ZoneInfo

from lian2.time import (
    dt2stamp,
    get_time_ten_min_align,
    stamp2dt,
    stamp2str,
    time_str,
    time_str_simplified,
)


def test_get_time_ten_min_align_minute_zero_and_boundaries():
    utc = datetime.UTC
    assert get_time_ten_min_align(
        datetime.datetime(2026, 12, 21, 10, 0, 5, tzinfo=utc)
    ) == datetime.datetime(2026, 12, 21, 10, 0, tzinfo=utc)
    assert get_time_ten_min_align(
        datetime.datetime(2026, 12, 21, 10, 10, 7, tzinfo=utc)
    ) == datetime.datetime(2026, 12, 21, 10, 10, tzinfo=utc)
    assert get_time_ten_min_align(
        datetime.datetime(2026, 12, 21, 10, 59, 59, 999999, tzinfo=utc)
    ) == datetime.datetime(2026, 12, 21, 10, 50, tzinfo=utc)


def test_time_functions_are_timezone_aware():
    shanghai = ZoneInfo("Asia/Shanghai")
    dt = datetime.datetime(2026, 12, 21, 10, 5, tzinfo=shanghai)
    aligned = get_time_ten_min_align(dt)
    assert aligned.tzinfo == shanghai
    assert time_str(dt, "%H:%M") == "10:05"
    assert (
        time_str_simplified(
            datetime.datetime(2026, 12, 21, 10, 0, 5, tzinfo=datetime.UTC)
        )
        == "20261221100005"
    )

    naive = datetime.datetime(2026, 12, 21, 10, 0, 5)
    assert time_str(naive).endswith("10:00:05")
    aware = datetime.datetime(2026, 12, 21, 10, 0, 5, tzinfo=datetime.UTC)
    assert dt2stamp(aware) == aware.timestamp()
    assert stamp2dt(0).tzinfo == datetime.UTC
    assert stamp2str(0, "%Y-%m-%d", tz=datetime.UTC) == "1970-01-01"


def test_string_conversion_helpers():
    from lian2.time import date_str, parse_datetime, str2datetime, str2stamp

    dt = datetime.datetime(2026, 12, 21, 10, 0, 5, tzinfo=datetime.UTC)
    assert date_str(dt) == "2026/12/21"
    assert str2datetime("2026-12-21 10:00:05", tz=datetime.UTC) == dt
    assert str2stamp("2026-12-21 10:00:05", tz=datetime.UTC) == dt.timestamp()
    assert parse_datetime("2026-12-21T10:00:05Z") == dt
    assert parse_datetime("2026-12-21 10:00:05", fmt="%Y-%m-%d %H:%M:%S") == dt


def test_to_timezone_converts_aware_and_naive_values():
    from lian2.time import to_timezone

    shanghai = ZoneInfo("Asia/Shanghai")
    utc_dt = datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC)
    assert to_timezone(utc_dt, shanghai) == datetime.datetime(
        2026, 1, 1, 8, tzinfo=shanghai
    )
    assert to_timezone(datetime.datetime(2026, 1, 1), shanghai).hour == 8


def test_week_helpers_accept_default_and_return_aware_midnight():
    from lian2.time import (
        current_week,
        get_monday,
        get_sunday,
        get_weekday,
        get_yesterday,
        last_week,
    )

    monday = datetime.date(2026, 12, 21)
    monday_dt = get_monday(monday)
    sunday_dt = get_sunday(monday)
    next_monday = get_monday(monday, offset=1)
    assert isinstance(monday_dt, datetime.datetime)
    assert isinstance(sunday_dt, datetime.datetime)
    assert isinstance(next_monday, datetime.datetime)
    assert monday_dt.date() == monday
    assert monday_dt.tzinfo == datetime.UTC
    assert sunday_dt.date() == datetime.date(2026, 12, 27)
    assert next_monday.date() == datetime.date(2026, 12, 28)
    assert get_weekday(monday, weekday=2, return_date=True) == datetime.date(
        2026, 12, 23
    )
    assert isinstance(get_monday(), datetime.datetime)
    assert current_week(monday) == (
        datetime.datetime(2026, 12, 21, tzinfo=datetime.UTC),
        datetime.datetime(2026, 12, 27, tzinfo=datetime.UTC),
    )
    assert last_week(monday) == (
        datetime.datetime(2026, 12, 14, tzinfo=datetime.UTC),
        datetime.datetime(2026, 12, 20, tzinfo=datetime.UTC),
    )
    assert get_yesterday(monday) == datetime.datetime(2026, 12, 20, tzinfo=datetime.UTC)


def test_get_time_str_validates_month():
    import pytest

    from lian2.time import get_time_str

    assert get_time_str(2026, 1) == "2026-01"
    with pytest.raises(ValueError):
        get_time_str(2026, 13)


def test_relative_time():
    from lian2.time import relative_time

    now = datetime.datetime(2026, 1, 1, 12, 0, tzinfo=datetime.UTC)
    assert relative_time(now + datetime.timedelta(seconds=5), now) == "just now"
    assert relative_time(now - datetime.timedelta(minutes=5), now) == "5 minutes ago"
    assert relative_time(now + datetime.timedelta(hours=1), now) == "in 1 hour"
    assert relative_time(now - datetime.timedelta(days=2), now) == "2 days ago"
    assert relative_time(now - datetime.timedelta(days=8), now) == "1 week ago"
    assert relative_time(now - datetime.timedelta(days=35), now) == "1 month ago"
    assert relative_time(now - datetime.timedelta(days=400), now) == "1 year ago"
