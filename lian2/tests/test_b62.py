from typing import Any, cast

import pytest

from lian2.b62 import decode, decode_bytes, decode_int, encode, encode_bytes, encode_int


def test_encode_int_rejects_negative_and_non_int():
    with pytest.raises(ValueError):
        encode_int(-1)
    with pytest.raises(TypeError):
        encode_int(cast(Any, "1"))


def test_base62_integer_roundtrip():
    for number in (0, 1, 61, 62, 123456789):
        assert decode_int(encode_int(number)) == number


def test_encode_bytes_keeps_leading_zero_bytes():
    for data in (b"", b"\x00", b"\x00\x00", b"\x00\x01", b"\x00\x00\xff", b"\x01\x00"):
        assert decode_bytes(encode_bytes(data)) == data


def test_text_roundtrip():
    assert decode(encode("我是中国人，我爱中国")) == "我是中国人，我爱中国"


def test_decode_rejects_invalid_payloads():
    with pytest.raises(ValueError):
        decode_int("!")
    with pytest.raises(ValueError):
        decode_bytes("")
    with pytest.raises(ValueError):
        decode_bytes(encode_int(0))
