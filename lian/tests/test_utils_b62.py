import pytest

from lian.utils.b62 import (
    decode,
    decode_bytes,
    decode_int,
    encode,
    encode_bytes,
    encode_int,
)


def test_encode_int_rejects_negative():
    with pytest.raises(ValueError):
        encode_int(-1)


def test_encode_bytes_keeps_leading_zero_bytes():
    for data in (b'', b'\x00', b'\x00\x00', b'\x00\x01', b'\x00\x00\xff', b'\x01\x00'):
        assert decode_bytes(encode_bytes(data)) == data


def test_encode_decode_text_roundtrip():
    text = '我是中国人，我爱中国'
    assert decode(encode(text)) == text


def test_decode_int_roundtrip():
    assert decode_int(encode_int(0)) == 0
    assert decode_int(encode_int(123456789)) == 123456789
