"""String and text helpers.

These follow the usage of ``boltons.strutils`` (``slugify``,
``bytes2human`` and case helpers) without importing it. Standard library
equivalents are noted in each docstring.
"""

from __future__ import annotations

import re
import unicodedata

_UNITS = ("B", "KiB", "MiB", "GiB", "TiB", "PiB")
_FIRST_BOUNDARY = re.compile(r"(.)([A-Z][a-z]+)")
_SECOND_BOUNDARY = re.compile(r"([a-z0-9])([A-Z])")


def slugify(text: str, separator: str = "-", lowercase: bool = True) -> str:
    """Turn text into a URL-friendly slug.

    Unicode is NFKD-normalized and combining marks are removed; runs of
    non-alphanumeric characters become one separator. ``boltons.strutils
    .slugify`` is the reference implementation.

    >>> slugify("Héllo, World!")
    'hello-world'
    >>> slugify("  foo---bar  ")
    'foo-bar'
    """
    if not isinstance(text, str):
        raise TypeError("text must be a string")
    if not separator:
        raise ValueError("separator must not be empty")
    normalized = unicodedata.normalize("NFKD", text)
    parts: list[str] = []
    for char in normalized:
        if unicodedata.combining(char):
            continue
        if char.isalnum():
            parts.append(char.lower() if lowercase else char)
        else:
            parts.append(separator)
    slug = "".join(parts)
    escaped = re.escape(separator)
    slug = re.sub(escaped + "+", separator, slug)
    return re.sub(f"^{escaped}+|{escaped}+$", "", slug)


def truncate(text: str, max_length: int, suffix: str = "...") -> str:
    """Truncate ``text`` to at most ``max_length`` characters.

    The suffix is included in the limit. ``textwrap.shorten`` already covers
    word-boundary truncation; this helper is character-based.

    >>> truncate("hello world", 8)
    'hello...'
    """
    if (
        not isinstance(max_length, int)
        or isinstance(max_length, bool)
        or max_length < 0
    ):
        raise ValueError("max_length must be a non-negative integer")
    if len(text) <= max_length:
        return text
    if max_length <= len(suffix):
        return suffix[:max_length]
    return text[: max_length - len(suffix)] + suffix


def bytes2human(num_bytes: float, precision: int = 1) -> str:
    """Format a byte count with binary (1024-based) units.

    ``boltons.strutils.bytes2human`` is the reference implementation.

    >>> bytes2human(1024)
    '1.0 KiB'
    >>> bytes2human(1536)
    '1.5 KiB'
    >>> bytes2human(0)
    '0 B'
    """
    if not isinstance(precision, int) or isinstance(precision, bool) or precision < 0:
        raise ValueError("precision must be a non-negative integer")
    value = float(num_bytes)
    sign = "-" if value < 0 else ""
    value = abs(value)
    index = 0
    while value >= 1024 and index < len(_UNITS) - 1:
        value /= 1024
        index += 1
    if index == 0:
        return f"{sign}{int(value)} {_UNITS[index]}"
    return f"{sign}{value:.{precision}f} {_UNITS[index]}"


def _split_words(text: str) -> list[str]:
    if not isinstance(text, str):
        raise TypeError("text must be a string")
    text = _FIRST_BOUNDARY.sub(r"\1 \2", text)
    text = _SECOND_BOUNDARY.sub(r"\1 \2", text)
    return [word for word in re.split(r"[\W_]+", text, flags=re.UNICODE) if word]


def to_snake_case(text: str) -> str:
    """Convert arbitrary text or camelCase to snake_case.

    ``str.lower`` alone does not split words; ``boltons.strutils
    .camel2underscore`` is the reference for camel boundaries.

    >>> to_snake_case("HTTPServerResponse")
    'http_server_response'
    """
    return "_".join(word.lower() for word in _split_words(text))


def to_kebab_case(text: str) -> str:
    """Convert arbitrary text or camelCase to kebab-case.

    ``pydash.kebab_case`` is a reference; no standard library function
    combines word splitting and joining.
    """
    return "-".join(word.lower() for word in _split_words(text))


def to_title_case(text: str) -> str:
    """Convert arbitrary text to Title Case words.

    ``str.title`` does not split camelCase and treats apostrophes as word
    boundaries, so this helper splits words first.
    """
    return " ".join(word.capitalize() for word in _split_words(text))
