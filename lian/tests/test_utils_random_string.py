import random

from lian.utils import random_string as module


def test_random_string_uses_secrets_and_custom_charset():
    assert isinstance(module._choice.__self__, random.SystemRandom)
    value = module.random_string(64, chars='ab')
    assert len(value) == 64
    assert set(value) <= {'a', 'b'}


def test_random_string_does_not_use_random_choice(monkeypatch):
    def fail(*args, **kwargs):
        raise AssertionError('random.choice must not be used')

    monkeypatch.setattr(random, 'choice', fail)
    assert len(module.random_string(10)) == 10
