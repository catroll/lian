"""Base62 encoding for non-negative integers and bytes.

The alphabet is ``0-9a-zA-Z``. Byte strings are encoded with a leading
sentinel byte so leading zero bytes survive a round trip.
"""

from __future__ import annotations

ALPHABET = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
ALPHABET_SIZE = len(ALPHABET)


def encode_int(number: int) -> str:
    """Encode a non-negative integer as base62.

    >>> encode_int(62)
    '10'
    >>> encode_int(-1)
    Traceback (most recent call last):
        ...
    ValueError: number must not be negative
    """
    if not isinstance(number, int) or isinstance(number, bool):
        raise TypeError("number must be an integer")
    if number < 0:
        raise ValueError("number must not be negative")
    if number < ALPHABET_SIZE:
        return ALPHABET[number]
    result: list[str] = []
    while number > 0:
        number, remainder = divmod(number, ALPHABET_SIZE)
        result.append(ALPHABET[remainder])
    result.reverse()
    return "".join(result)


def decode_int(encoded: str) -> int:
    """Decode a base62 string into a non-negative integer.

    >>> decode_int('10')
    62
    """
    if not isinstance(encoded, str):
        raise TypeError("encoded must be a string")
    result = 0
    for char in encoded:
        try:
            value = ALPHABET.index(char)
        except ValueError:
            raise ValueError(f"invalid base62 character: {char!r}") from None
        result = result * ALPHABET_SIZE + value
    return result


def encode_bytes(data: bytes) -> str:
    """Encode bytes so leading zero bytes round-trip.

    >>> encode_bytes(b'\\x00\\x01')
    'h33'
    >>> decode_bytes(encode_bytes(b'\\x00\\x01'))
    b'\\x00\\x01'
    """
    if not isinstance(data, (bytes, bytearray)):
        raise TypeError("data must be bytes")
    payload = b"\x01" + bytes(data)
    return encode_int(int.from_bytes(payload, "big"))


def decode_bytes(encoded: str) -> bytes:
    """Decode bytes produced by :func:`encode_bytes`.

    >>> decode_bytes('h33')
    b'\\x00\\x01'
    """
    number = decode_int(encoded)
    if number <= 0:
        raise ValueError("invalid base62 byte payload")
    length = (number.bit_length() + 7) // 8
    raw = number.to_bytes(length, "big")
    if not raw or raw[0] != 1:
        raise ValueError("invalid base62 byte payload")
    return raw[1:]


def encode(text: str) -> str:
    """Encode a UTF-8 string.

    >>> decode(encode('中文'))
    '中文'
    """
    if not isinstance(text, str):
        raise TypeError("text must be a string")
    return encode_bytes(text.encode("utf-8"))


def decode(encoded: str) -> str:
    """Decode a UTF-8 string encoded by :func:`encode`."""
    return decode_bytes(encoded).decode("utf-8")
