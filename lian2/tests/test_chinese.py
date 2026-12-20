from typing import Any, cast

import pytest

from lian2.chinese import NotIntegerError, OutOfRangeError, to_chinese, to_int


def test_to_chinese_decides_ten_is_shi():
    assert to_chinese(10) == "十"
    assert to_chinese(11) == "十一"
    assert to_chinese(110) == "一百一十"
    assert to_chinese(101) == "一百零一"


def test_to_chinese_roundtrip():
    values = (
        0,
        2,
        10,
        11,
        12,
        22,
        502,
        520,
        1000,
        1002,
        1010,
        1050,
        1500,
        1503,
        10000,
        10001,
        15201,
        99999,
        100000,
        9999999999999999,
        1056345102012015,
    )
    for value in values:
        assert to_int(to_chinese(value)) == value


def test_to_chinese_and_to_int_support_negative():
    assert to_chinese(-12) == "负十二"
    assert to_int("负十二") == -12


def test_to_chinese_rejects_invalid_and_out_of_range():
    with pytest.raises(NotIntegerError):
        to_chinese(cast(Any, "10"))
    with pytest.raises(NotIntegerError):
        to_chinese(cast(Any, True))
    with pytest.raises(OutOfRangeError):
        to_chinese(10**16)


def test_to_int_reads_upper_case_and_rejects_bad_text():
    assert to_int("壹佰贰拾叁亿壹仟伍佰壹拾伍万零叁佰零贰") == 12315150302
    with pytest.raises(ValueError):
        to_int("abc")
