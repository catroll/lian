import lian2


def test_version_is_a_string():
    assert isinstance(lian2.__version__, str)
    assert lian2.__version__.count(".") == 2
