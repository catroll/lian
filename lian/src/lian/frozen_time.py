"""Per-key accumulator for frozen time.

FrozenTime is intentionally not a clock and does not intercept, patch, or
replace ``time`` / ``datetime``. It only stores a number of seconds for each
key and lets callers set, reset, add to, or read that accumulated duration.
Some projects use it to sum how long a named operation was frozen (for
example, paused or held) across calls.

Keys are independent strings. Callers own the meaning of each key; values are
plain seconds (int or float). The shared class-level mapping is process-local
and is not locked, so callers that share keys across threads should add their
own synchronization.
"""

import random


class FrozenTime:
    """Accumulate frozen seconds under independent string keys."""

    _data = {}

    @classmethod
    def setdefault(cls, key, seconds):
        """Set ``key`` to ``seconds`` only when the key does not exist yet."""
        cls._data.setdefault(key, seconds)

    @classmethod
    def init(cls, key, seconds):
        """Set or replace the accumulated seconds for ``key``."""
        cls._data[key] = seconds

    @classmethod
    def init_random(cls, key, seconds_min, seconds_max):
        """Set ``key`` to a random integer in [seconds_min, seconds_max]."""
        seconds = random.randint(seconds_min, seconds_max)
        cls.init(key, seconds)

    @classmethod
    def frozen(cls, key, seconds):
        """Add ``seconds`` to ``key``; a missing key starts from zero."""
        cls._data.setdefault(key, 0)
        cls._data[key] += seconds

    @classmethod
    def get_seconds(cls, key):
        """Return the accumulated seconds for ``key`` (raises KeyError)."""
        return cls._data[key]
