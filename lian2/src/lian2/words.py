"""Word helpers."""

from __future__ import annotations


def int2ordinal(num: int) -> str:
    """Return an integer with its English ordinal suffix.

    >>> int2ordinal(1), int2ordinal(11), int2ordinal(22)
    ('1st', '11th', '22nd')
    """
    if not isinstance(num, int) or isinstance(num, bool):
        raise TypeError("num must be an integer")
    if num <= 0:
        raise ValueError("num must be positive")
    if 10 <= num % 100 <= 20:
        suffix = "th"
    else:
        suffix = {1: "st", 2: "nd", 3: "rd"}.get(num % 10, "th")
    return f"{num}{suffix}"
