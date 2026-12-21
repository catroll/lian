import threading
import time
from typing import Any, cast

import pytest

from lian2.singleton import Singleton, singleton


def teardown_function(function):
    # Each test creates local wrappers; nothing global to clear.
    pass


def test_decorator_returns_one_lazy_instance():
    calls = []

    @singleton
    class Config:
        def __init__(self, value=0):
            calls.append(value)
            self.value = value

    assert calls == []
    first = Config(1)
    second = Config(2)
    assert first is second
    assert first.value == 1
    assert calls == [1]
    assert Config.instance() is first
    assert isinstance(first, cast(Any, Config))
    assert Config.__name__ == "Config"


def test_singleton_class_can_be_used_directly():
    class Item:
        pass

    wrapper = Singleton(Item)
    assert wrapper() is wrapper()
    assert wrapper() is wrapper.instance()


def test_reset_instance_creates_a_new_object():
    @singleton
    class Config:
        pass

    first = Config()
    Config.reset_instance()
    second = Config()
    assert first is not second


def test_concurrent_first_calls_construct_once():
    started = threading.Event()
    release = threading.Event()
    count = []

    @singleton
    class Slow:
        def __init__(self):
            count.append(1)
            started.set()
            release.wait(timeout=2)

    results = []
    first_thread = threading.Thread(target=lambda: results.append(Slow()))
    second_thread = threading.Thread(target=lambda: results.append(Slow()))
    first_thread.start()
    assert started.wait(timeout=2)
    second_thread.start()
    time.sleep(0.05)
    release.set()
    first_thread.join(timeout=2)
    second_thread.join(timeout=2)
    assert len(count) == 1
    assert len(results) == 2
    assert results[0] is results[1]


def test_decorator_rejects_non_classes():
    with pytest.raises(TypeError):
        Singleton(cast(Any, 42))
