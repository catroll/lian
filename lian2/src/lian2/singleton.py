"""Thread-safe singleton helper.

Use the ``@singleton`` decorator (or ``Singleton(cls)``) when a class should
have one lazily created instance. The wrapper creates the instance under a
re-entrant lock, so concurrent first calls cannot construct two instances.
The first call's arguments are used for construction; later arguments are
ignored because the cached instance is returned.
"""

from __future__ import annotations

import threading
from typing import Any


class Singleton[T]:
    """Wrap a class so calling it returns one lazily created instance.

    >>> @Singleton
    ... class Settings:
    ...     def __init__(self, value=0):
    ...         self.value = value
    >>> Settings(1).value
    1
    >>> Settings(2) is Settings()
    True
    """

    def __init__(self, cls: type[T]) -> None:
        if not isinstance(cls, type):
            raise TypeError(f"Singleton expects a class, got {type(cls)!r}")
        self._cls = cls
        self._instance: T | None = None
        self._lock = threading.RLock()
        self.__wrapped__ = cls

    def __call__(self, *args: Any, **kwargs: Any) -> T:
        instance = self._instance
        if instance is None:
            with self._lock:
                if self._instance is None:
                    self._instance = self._cls(*args, **kwargs)
                instance = self._instance
        assert instance is not None
        return instance

    def instance(self, *args: Any, **kwargs: Any) -> T:
        """Return the singleton, constructing it on the first call."""
        return self(*args, **kwargs)

    def reset_instance(self) -> None:
        """Drop the cached instance; intended for tests and controlled reloads."""
        with self._lock:
            self._instance = None

    def __getattr__(self, name: str) -> Any:
        return getattr(self._cls, name)

    def __instancecheck__(self, instance: object) -> bool:
        return isinstance(instance, self._cls)

    def __repr__(self) -> str:
        return f"<Singleton {self._cls.__module__}.{self._cls.__qualname__}>"


def singleton[T](cls: type[T]) -> Singleton[T]:
    """Decorate a class with a thread-safe lazy singleton wrapper.

    >>> @singleton
    ... class Registry:
    ...     pass
    >>> Registry() is Registry.instance()
    True
    """
    return Singleton(cls)


__all__ = ["Singleton", "singleton"]
