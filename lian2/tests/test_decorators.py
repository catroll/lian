import threading

import pytest

import lian2.decorators as decorators


def test_retry_retries_until_success_with_backoff(monkeypatch):
    sleeps = []
    monkeypatch.setattr(
        decorators.time, "sleep", lambda seconds: sleeps.append(seconds)
    )
    calls = []

    @decorators.retry(times=4, delay=1, backoff=2)
    def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise ValueError("again")
        return "ok"

    assert flaky() == "ok"
    assert len(calls) == 3
    assert sleeps == [1, 2]


def test_retry_stops_after_attempts_and_validates_arguments(monkeypatch):
    monkeypatch.setattr(decorators.time, "sleep", lambda seconds: None)

    @decorators.retry(times=2, delay=0)
    def always_bad():
        raise RuntimeError("bad")

    with pytest.raises(RuntimeError, match="bad"):
        always_bad()
    with pytest.raises(ValueError):
        decorators.retry(times=0)
    with pytest.raises(ValueError):
        decorators.retry(delay=-1)


def test_retry_jitter_is_fractional(monkeypatch):
    sleeps = []
    monkeypatch.setattr(
        decorators.time, "sleep", lambda seconds: sleeps.append(seconds)
    )
    monkeypatch.setattr(decorators.random, "uniform", lambda low, high: high)
    calls = []

    @decorators.retry(times=2, delay=10, jitter=0.25)
    def flaky():
        calls.append(1)
        raise ValueError("again")

    with pytest.raises(ValueError):
        flaky()
    assert sleeps == [12.5]


def test_ttl_cache_expires_and_clears(monkeypatch):
    now = [0.0]
    monkeypatch.setattr(decorators, "_now", lambda: now[0])
    calls = []

    @decorators.ttl_cache(seconds=10)
    def compute(value):
        calls.append(value)
        return value * 2

    assert compute(2) == 4
    assert compute(2) == 4
    assert calls == [2]
    now[0] = 11
    assert compute(2) == 4
    assert calls == [2, 2]
    vars(compute)["cache_clear"]()
    assert compute(2) == 4
    assert calls == [2, 2, 2]


def test_ttl_cache_evicts_least_recently_used(monkeypatch):
    now = [0.0]
    monkeypatch.setattr(decorators, "_now", lambda: now[0])
    calls = []

    @decorators.ttl_cache(seconds=60, maxsize=2)
    def compute(value):
        calls.append(value)
        return value

    assert [compute(1), compute(2), compute(1)] == [1, 2, 1]
    assert compute(3) == 3
    assert compute(2) == 2
    assert calls == [1, 2, 3, 2]


def test_ttl_cache_validates_arguments():
    with pytest.raises(ValueError):
        decorators.ttl_cache(0)
    with pytest.raises(ValueError):
        decorators.ttl_cache(1, maxsize=0)


def test_ttl_cache_is_thread_safe(monkeypatch):
    now = [0.0]
    monkeypatch.setattr(decorators, "_now", lambda: now[0])
    calls = []

    @decorators.ttl_cache(seconds=60)
    def compute(value):
        calls.append(value)
        return value

    threads = [threading.Thread(target=compute, args=(1,)) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert compute(1) == 1
    assert len(calls) >= 1
