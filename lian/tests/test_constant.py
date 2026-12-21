from lian.constant import Constant


class Colors(Constant):
    RED = 1
    BLUE = 2


def test_contains_on_constant_class():
    assert 'RED' in Colors
    assert 'GREEN' not in Colors
    assert Colors.is_valid(2)
    assert not Colors.is_valid(3)
