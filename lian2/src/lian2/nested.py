"""Helpers for reading and changing nested mappings and sequences."""

from __future__ import annotations

from collections.abc import Callable, Mapping, MutableMapping, MutableSequence
from typing import Any


def get_in(data: Any, path: list[Any] | tuple[Any, ...], default: Any = None) -> Any:
    """Read a nested value by path, returning ``default`` when missing.

    ``toolz.get_in`` and ``glom`` are the reference implementations.
    Integer keys index sequences.

    >>> get_in({'a': [{'b': 1}]}, ['a', 0, 'b'])
    1
    >>> get_in({'a': 1}, ['a', 'b'], default=0)
    0
    """
    current = data
    try:
        for key in path:
            if isinstance(current, (Mapping, list, tuple)):
                current = current[key]
            else:
                return default
    except (KeyError, IndexError, TypeError):
        return default
    return current


def set_in(data: Any, path: list[Any] | tuple[Any, ...], value: Any) -> Any:
    """Set a nested value, creating missing mapping levels.

    The structure is modified in place and returned. ``toolz.assoc_in``
    returns a copy; this helper is the mutating counterpart.

    >>> data = {'a': {'b': 1}}
    >>> set_in(data, ['a', 'b'], 2)
    {'a': {'b': 2}}
    """
    if not path:
        raise ValueError("path must not be empty")
    current = data
    for key in path[:-1]:
        if isinstance(current, MutableMapping):
            if key not in current:
                current[key] = {}
            current = current[key]
        elif isinstance(current, MutableSequence):
            current = current[key]
        else:
            raise TypeError(f"cannot traverse {type(current)!r}")
    last = path[-1]
    if isinstance(current, (MutableMapping, MutableSequence)):
        current[last] = value
    else:
        raise TypeError(f"cannot assign into {type(current)!r}")
    return data


def update_in(
    data: Any,
    path: list[Any] | tuple[Any, ...],
    func: Callable[[Any], Any],
    default: Any = None,
) -> Any:
    """Replace a nested value with ``func(old_value)``.

    ``toolz.update_in`` is the reference implementation.
    """
    set_in(data, path, func(get_in(data, path, default=default)))
    return data


def merge(*mappings: Mapping[Any, Any]) -> dict[Any, Any]:
    """Shallow-merge mappings from left to right.

    ``dict |`` already handles two mappings; this helper accepts any number.
    ``toolz.merge`` is the reference implementation.

    >>> merge({'a': 1}, {'b': 2}, {'a': 3})
    {'a': 3, 'b': 2}
    """
    result: dict[Any, Any] = {}
    for mapping in mappings:
        result.update(mapping)
    return result
