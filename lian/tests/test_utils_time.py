import datetime

from lian.utils.time import get_time_ten_min_align


def test_get_time_ten_min_align_minute_zero():
    dt = datetime.datetime(2026, 12, 21, 10, 0, 5)
    assert get_time_ten_min_align(dt) == datetime.datetime(2026, 12, 21, 10, 0, 0)


def test_get_time_ten_min_align_exact_ten_minutes_stays():
    dt = datetime.datetime(2026, 12, 21, 10, 10, 7)
    assert get_time_ten_min_align(dt) == datetime.datetime(2026, 12, 21, 10, 10, 0)


def test_get_time_ten_min_align_floors_to_previous_slot():
    dt = datetime.datetime(2026, 12, 21, 10, 59, 59, 999999)
    assert get_time_ten_min_align(dt) == datetime.datetime(2026, 12, 21, 10, 50, 0)
