"""Cryptographically secure random strings."""

from __future__ import annotations

import secrets
import string

UPPERCASE = string.ascii_uppercase
LOWERCASE = string.ascii_lowercase
DIGITS = string.digits
LETTERS = UPPERCASE + LOWERCASE
CHARS = LETTERS + DIGITS


def random_string(length: int = 5, chars: str = CHARS) -> str:
    """Return a random string of ``length`` characters from ``chars``.

    The characters come from :func:`secrets.choice`, so this is suitable for
    tokens and identifiers. Passing an empty ``chars`` or a negative length
    raises ``ValueError``.

    >>> len(random_string(8))
    8
    >>> set(random_string(20, chars='ab')) <= {'a', 'b'}
    True
    """
    if not isinstance(length, int) or isinstance(length, bool) or length < 0:
        raise ValueError("length must be a non-negative integer")
    if not chars:
        raise ValueError("chars must not be empty")
    return "".join(secrets.choice(chars) for _ in range(length))
