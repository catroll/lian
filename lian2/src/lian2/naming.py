"""CamelCase and underline_case conversion."""

from __future__ import annotations

import re

_FIRST_BOUNDARY = re.compile("(.)([A-Z][a-z]+)")
_SECOND_BOUNDARY = re.compile("([a-z0-9])([A-Z])")


def camel2underline(name: str) -> str:
    """Convert CamelCase or PascalCase to underline_case.

    Consecutive capitals form one word.

    >>> camel2underline('HTTPServer')
    'http_server'
    >>> camel2underline('HTTP_server')
    'http_server'
    """
    if not isinstance(name, str):
        raise TypeError("name must be a string")
    first = _FIRST_BOUNDARY.sub(r"\1_\2", name)
    return _SECOND_BOUNDARY.sub(r"\1_\2", first).lower()


def underline2camel(name: str) -> str:
    """Convert underline_case to PascalCase.

    >>> underline2camel('http_server')
    'HttpServer'
    """
    if not isinstance(name, str):
        raise TypeError("name must be a string")
    return "".join(word.capitalize() for word in name.split("_"))
