"""JSON encoding helpers for values the standard encoder rejects.

``Decimal`` values are emitted as strings so no precision is lost. Sets and
frozensets become arrays, timedeltas and UUIDs become strings, bytes are
decoded as UTF-8, and objects with a ``__json__`` method are delegated to.
"""

from __future__ import annotations

import datetime
import decimal
import json
import uuid
from typing import Any


class JsonEncoder(json.JSONEncoder):
    """JSON encoder with support for common Python value types."""

    def default(self, o: Any) -> Any:
        if isinstance(o, datetime.datetime):
            return o.strftime("%Y-%m-%d %H:%M:%S")
        if isinstance(o, datetime.date):
            return o.strftime("%Y-%m-%d")
        if isinstance(o, datetime.time):
            return o.strftime("%H:%M:%S")
        if isinstance(o, datetime.timedelta):
            return str(o)
        if isinstance(o, decimal.Decimal):
            return format(o, "f")
        if isinstance(o, (set, frozenset)):
            return list(o)
        if isinstance(o, uuid.UUID):
            return str(o)
        if isinstance(o, bytes):
            return o.decode("utf-8")
        if hasattr(o, "__json__"):
            return o.__json__()
        return super().default(o)


def json_encode(data: Any, /, **kwargs: Any) -> str:
    """Encode ``data`` to JSON, with keyword-only options.

    >>> json_encode({'a': 1}, indent=2)
    '{\\n  "a": 1\\n}'
    >>> json_encode({'v': decimal.Decimal('1.50')})
    '{"v": "1.50"}'
    """
    kwargs.setdefault("cls", JsonEncoder)
    kwargs.setdefault("ensure_ascii", False)
    return json.dumps(data, **kwargs)
