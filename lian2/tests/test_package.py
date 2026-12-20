import importlib.metadata

import lian2


def test_version_is_a_string():
    assert isinstance(lian2.__version__, str)
    assert lian2.__version__.count(".") == 2


def test_version_matches_installed_metadata():
    assert lian2.__version__ == importlib.metadata.version("lian2")
