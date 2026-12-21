import sys
import warnings

import pytest
from pathlib import Path

from lian import config


def test_config_has_no_invalid_escape_warnings():
    source = Path(config.__file__).read_text()
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        compile(source, config.__file__, 'exec')
    assert not [item for item in caught if issubclass(item.category, SyntaxWarning)]


def test_simplify_accepts_string_args_and_tuples(monkeypatch):
    monkeypatch.setattr(sys, 'argv', ['prog'])
    options = config.simplify(
        [],
        [
            (('--foo',), {'action': 'store_true'}),
            ('--bar', {'default': 5}),
        ],
    )
    assert options.foo is False
    assert options.bar == 5


def test_simplify_assertion_names_the_argument():
    with pytest.raises(AssertionError) as excinfo:
        config.simplify([], [('--broken',)])
    assert "'--broken'" in str(excinfo.value)
