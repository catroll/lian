from typing import Any, cast

import pytest

from lian2.words import int2ordinal


def test_int2ordinal_teens():
    assert [int2ordinal(n) for n in (11, 12, 13)] == ["11th", "12th", "13th"]


def test_int2ordinal_regular_values():
    expected = {
        1: "1st",
        2: "2nd",
        3: "3rd",
        4: "4th",
        21: "21st",
        22: "22nd",
        23: "23rd",
        111: "111th",
        112: "112th",
        113: "113th",
    }
    for number, text in expected.items():
        assert int2ordinal(number) == text


def test_int2ordinal_rejects_invalid_input():
    with pytest.raises(TypeError):
        int2ordinal(cast(Any, "1"))
    with pytest.raises(ValueError):
        int2ordinal(0)
