import pytest

from lian2.iterators import (
    chunked,
    flatten,
    group_by,
    partition,
    sliding_window,
    unique,
)


def test_chunked_and_flatten_aliases():
    assert list(chunked(range(5), 2)) == [(0, 1), (2, 3), (4,)]
    assert list(flatten([[1, 2], [3]])) == [1, 2, 3]
    with pytest.raises(ValueError):
        chunked(range(3), 0)


def test_unique_preserves_order_and_supports_key():
    assert unique([1, 2, 1, 3, 2]) == [1, 2, 3]
    assert unique(["a", "A", "b"], key=str.lower) == ["a", "b"]


def test_group_and_partition():
    assert group_by([1, 2, 3, 4], lambda n: n % 2) == {1: [1, 3], 0: [2, 4]}
    assert partition([1, 2, 3, 4], lambda n: n % 2 == 0) == ([2, 4], [1, 3])


def test_sliding_window():
    assert list(sliding_window([1, 2, 3, 4], 3)) == [(1, 2, 3), (2, 3, 4)]
    assert list(sliding_window([1, 2], 3)) == []
    with pytest.raises(ValueError):
        list(sliding_window([1], 0))
