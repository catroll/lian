import pytest

from lian2.functional import compose, curry


def test_compose_applies_right_to_left():
    def double(value):
        return value * 2

    def increment(value):
        return value + 1

    assert compose(double, increment)(3) == 8
    assert compose(increment, double)(3) == 7
    assert compose(increment)(3) == 4
    with pytest.raises(ValueError):
        compose()


def test_curry_collects_required_arguments():
    def add(a, b, c):
        return a + b + c

    assert curry(add)(1)(2)(3) == 6
    assert curry(add, 1, 2)(3) == 6
    assert curry(add)(1, b=2)(c=3) == 6

    def with_default(a, b=2):
        return a + b

    assert curry(with_default)(1) == 3
    with pytest.raises(TypeError):
        curry(add)(1, 2, 3, 4)
