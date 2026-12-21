import datetime
import json
import uuid
from decimal import Decimal

from lian.utils.json_encoder import json_encode


def test_decimal_keeps_precision():
    value = Decimal('12345678901234567890.123456789')
    encoded = json_encode({'value': value})
    assert encoded == '{"value": "12345678901234567890.123456789"}'
    assert Decimal(json.loads(encoded)['value']) == value


def test_frozenset_timedelta_and_uuid_are_supported():
    uid = uuid.UUID('12345678-1234-5678-1234-567812345678')
    data = {
        'frozen': frozenset([1]),
        'delta': datetime.timedelta(seconds=90),
        'uuid': uid,
    }
    decoded = json.loads(json_encode(data))
    assert decoded == {'frozen': [1], 'delta': '0:01:30', 'uuid': str(uid)}


def test_json_encode_accepts_keyword_arguments():
    assert json_encode({'a': 1}, indent=4) == '{\n    "a": 1\n}'
