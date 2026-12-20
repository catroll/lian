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
