import secrets

import pytest

import lian2.random_string as module


def test_random_string_uses_secrets_and_custom_charset(monkeypatch):
    assert module.secrets.choice is secrets.choice
    monkeypatch.setattr(module.secrets, "choice", lambda chars: chars[0])
    assert module.random_string(4, chars="ab") == "aaaa"
    value = module.random_string(64, chars="ab")
    assert len(value) == 64
    assert set(value) <= {"a", "b"}


def test_random_string_rejects_bad_arguments():
    with pytest.raises(ValueError):
        module.random_string(-1)
    with pytest.raises(ValueError):
        module.random_string(3, chars="")
