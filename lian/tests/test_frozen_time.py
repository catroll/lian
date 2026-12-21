import pytest

from lian.frozen_time import FrozenTime


def setup_function(function):
    FrozenTime._data.clear()


def teardown_function(function):
    FrozenTime._data.clear()


def test_setdefault_keeps_existing_value():
    FrozenTime.setdefault("task", 5)
    FrozenTime.setdefault("task", 9)
    assert FrozenTime.get_seconds("task") == 5


def test_init_replaces_value():
    FrozenTime.init("task", 5)
    FrozenTime.init("task", 9)
    assert FrozenTime.get_seconds("task") == 9


def test_frozen_accumulates_per_key():
    FrozenTime.frozen("a", 3)
    FrozenTime.frozen("a", 4)
    FrozenTime.frozen("b", 1)
    assert FrozenTime.get_seconds("a") == 7
    assert FrozenTime.get_seconds("b") == 1
    with pytest.raises(KeyError):
        FrozenTime.get_seconds("missing")


def test_init_random_uses_inclusive_bounds(monkeypatch):
    calls = []

    def fake_randint(low, high):
        calls.append((low, high))
        return high

    monkeypatch.setattr("lian.frozen_time.random.randint", fake_randint)
    FrozenTime.init_random("task", 5, 10)
    assert calls == [(5, 10)]
    assert FrozenTime.get_seconds("task") == 10
