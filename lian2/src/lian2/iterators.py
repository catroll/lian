"""Iterator and sequence helpers.

``chunked`` and ``flatten`` are documented aliases of standard library
primitives. The other helpers fill gaps that ``itertools`` and
``collections`` do not cover directly.
"""

from __future__ import annotations

from collections import defaultdict, deque
from collections.abc import Callable, Iterable, Iterator
from itertools import batched, chain
from typing import Any


def chunked[T](iterable: Iterable[T], size: int) -> Iterator[tuple[T, ...]]:
    """Yield chunks of ``size`` items.

    This is a thin alias of :func:`itertools.batched` (Python 3.12+).
    ``more-itertools.chunked`` is the reference implementation.

    >>> list(chunked(range(5), 2))
    [(0, 1), (2, 3), (4,)]
    """
    if not isinstance(size, int) or isinstance(size, bool) or size < 1:
        raise ValueError("size must be a positive integer")
    return batched(iterable, size)


def flatten[T](iterable: Iterable[Iterable[T]]) -> Iterator[T]:
    """Chain one level of nested iterables.

    This is an alias of :func:`itertools.chain.from_iterable`;
    ``more-itertools.flatten`` is the reference implementation.

    >>> list(flatten([[1, 2], [3]]))
    [1, 2, 3]
    """
    return chain.from_iterable(iterable)


def unique[T](iterable: Iterable[T], key: Callable[[T], Any] | None = None) -> list[T]:
    """Return items without duplicates, preserving first-seen order.

    The standard library has no equivalent that also accepts a key;
    ``more-itertools.unique_everseen`` is the reference implementation.
    The key or item must be hashable.
    """
    seen: set[Any] = set()
    result: list[T] = []
    for item in iterable:
        marker = key(item) if key is not None else item
        if marker in seen:
            continue
        seen.add(marker)
        result.append(item)
    return result


def group_by[T, K](iterable: Iterable[T], key: Callable[[T], K]) -> dict[K, list[T]]:
    """Group items into lists by ``key``.

    ``itertools.groupby`` requires sorted input and returns iterators;
    ``toolz.groupby`` is the reference implementation.
    """
    groups: dict[K, list[T]] = defaultdict(list)
    for item in iterable:
        groups[key(item)].append(item)
    return dict(groups)


def partition[T](
    iterable: Iterable[T], predicate: Callable[[T], bool]
) -> tuple[list[T], list[T]]:
    """Split items into (predicate true, predicate false).

    ``more-itertools.partition`` is the reference implementation.
    """
    truthy: list[T] = []
    falsy: list[T] = []
    for item in iterable:
        (truthy if predicate(item) else falsy).append(item)
    return truthy, falsy


def sliding_window[T](iterable: Iterable[T], width: int) -> Iterator[tuple[T, ...]]:
    """Yield overlapping windows of ``width`` items.

    ``more-itertools.windowed`` is the reference implementation;
    ``itertools.pairwise`` only covers width two.

    >>> list(sliding_window([1, 2, 3, 4], 3))
    [(1, 2, 3), (2, 3, 4)]
    """
    if not isinstance(width, int) or isinstance(width, bool) or width < 1:
        raise ValueError("width must be a positive integer")
    window: deque[T] = deque(maxlen=width)
    for item in iterable:
        window.append(item)
        if len(window) == width:
            yield tuple(window)
