import pytest

from lian2.nested import get_in, merge, set_in, update_in


def test_get_in_mapping_and_sequence():
    data = {"a": [{"b": 1}]}
    assert get_in(data, ["a", 0, "b"]) == 1
    assert get_in(data, [], default="empty") == data
    assert get_in(data, ["a", 1], default="missing") == "missing"
    assert get_in(data, ["a", "x"], default=None) is None


def test_set_in_creates_and_mutates():
    data = {}
    assert set_in(data, ["a", "b"], 1) == {"a": {"b": 1}}
    set_in(data, ["a", "b"], 2)
    assert data == {"a": {"b": 2}}
    values = [{"a": 1}]
    set_in(values, [0, "a"], 5)
    assert values == [{"a": 5}]
    with pytest.raises(ValueError):
        set_in(data, [], 1)


def test_update_in_and_merge():
    data = {"a": {"b": 1}}
    assert update_in(data, ["a", "b"], lambda value: value + 1) == {"a": {"b": 2}}
    assert update_in({}, ["a", "b"], lambda value: (value or 0) + 1) == {"a": {"b": 1}}
    assert merge({"a": 1}, {"b": 2}, {"a": 3}) == {"a": 3, "b": 2}
