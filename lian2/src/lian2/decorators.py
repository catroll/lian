"""Decorators for retrying calls and caching results with a TTL."""

from __future__ import annotations

import random
import threading
import time
from collections import OrderedDict
from collections.abc import Callable
from functools import wraps
from typing import Any, ParamSpec, TypeVar

P = ParamSpec("P")
R = TypeVar("R")


def _now() -> float:
    return time.monotonic()


def retry(
    *,
    times: int = 3,
    delay: float = 0.5,
    backoff: float = 2.0,
    jitter: float = 0.0,
    exceptions: tuple[type[BaseException], ...] = (Exception,),
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """Retry a function with exponential backoff and optional jitter.

    ``times`` is the total number of attempts. ``delay`` is the wait before
    the second attempt, multiplied by ``backoff`` each round. ``jitter`` is
    a fraction of the wait (0.25 means +/-25%). The wrapped function must
    be safe to call again; the caller owns that decision.

    >>> attempts = {"n": 0}
    >>> @retry(times=2, delay=0)
    ... def flaky():
    ...     attempts["n"] += 1
    ...     if attempts["n"] < 2:
    ...         raise ValueError("again")
    ...     return "ok"
    >>> flaky(), attempts["n"]
    ('ok', 2)
    """
    if not isinstance(times, int) or isinstance(times, bool) or times < 1:
        raise ValueError("times must be a positive integer")
    if delay < 0:
        raise ValueError("delay must not be negative")
    if backoff < 0:
        raise ValueError("backoff must not be negative")
    if jitter < 0:
        raise ValueError("jitter must not be negative")

    def decorator(func: Callable[P, R]) -> Callable[P, R]:
        @wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            attempt = 0
            while True:
                try:
                    return func(*args, **kwargs)
                except exceptions:
                    attempt += 1
                    if attempt >= times:
                        raise
                    wait = delay * (backoff ** (attempt - 1))
                    if jitter and wait:
                        wait *= 1 + random.uniform(-jitter, jitter)
                    if wait > 0:
                        time.sleep(wait)

        return wrapper

    return decorator


def ttl_cache(
    seconds: float, maxsize: int = 128
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """Cache results for ``seconds`` seconds, with at most ``maxsize`` entries.

    Thread-safe and bounded; the cache is dropped least-recently-used when
    full. ``functools.lru_cache`` has no TTL; ``boltons.cacheutils`` and the
    ``ttl_cache`` from the vendored tasks copy are references. The wrapper
    exposes ``cache_clear()``.

    >>> calls = []
    >>> @ttl_cache(seconds=60)
    ... def double(x):
    ...     calls.append(x)
    ...     return x * 2
    >>> double(2), double(2), calls
    (4, 4, [2])
    >>> double.cache_clear()
    """
    if seconds <= 0:
        raise ValueError("seconds must be positive")
    if not isinstance(maxsize, int) or isinstance(maxsize, bool) or maxsize < 1:
        raise ValueError("maxsize must be a positive integer")

    def decorator(func: Callable[P, R]) -> Callable[P, R]:
        cache: OrderedDict[Any, tuple[float, R]] = OrderedDict()
        lock = threading.RLock()

        @wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            key = (args, tuple(sorted(kwargs.items())))
            now = _now()
            with lock:
                entry = cache.get(key)
                if entry is not None:
                    expires, value = entry
                    if expires > now:
                        cache.move_to_end(key)
                        return value
                    del cache[key]
            value = func(*args, **kwargs)
            with lock:
                cache[key] = (now + seconds, value)
                cache.move_to_end(key)
                while len(cache) > maxsize:
                    cache.popitem(last=False)
            return value

        def cache_clear() -> None:
            with lock:
                cache.clear()

        setattr(wrapper, "cache_clear", cache_clear)  # noqa: B010
        return wrapper

    return decorator
