import datetime
import decimal
import json
import uuid
from typing import Any

import pytest

from lian2.json_encoder import json_encode


def test_decimal_is_lossless():
    value = decimal.Decimal("12345678901234567890.123456789")
    encoded = json_encode({"value": value})
    assert encoded == '{"value": "12345678901234567890.123456789"}'
    assert decimal.Decimal(json.loads(encoded)["value"]) == value


def test_frozenset_timedelta_uuid_and_bytes():
    uid = uuid.UUID("12345678-1234-5678-1234-567812345678")
    data = {
        "frozen": frozenset([1]),
        "delta": datetime.timedelta(seconds=90),
        "uuid": uid,
        "raw": b"text",
    }
    decoded = json.loads(json_encode(data))
    assert decoded == {
        "frozen": [1],
        "delta": "0:01:30",
        "uuid": str(uid),
        "raw": "text",
    }


def test_json_encode_is_keyword_only_for_options():
    assert json_encode({"a": 1}, indent=2) == '{\n  "a": 1\n}'
    untyped: Any = json_encode
    with pytest.raises(TypeError):
        untyped({"a": 1}, 2)


def test_unknown_object_raises():
    with pytest.raises(TypeError):
        json_encode({"value": object()})
