"""Core cryptographic helpers built on the standard library.

Symmetric encryption and password hashing live in the optional
``lian2[crypto]`` extra because they need ``cryptography``. The helpers
here use only ``hashlib``, ``hmac`` and ``secrets``.
"""

from __future__ import annotations

import hashlib
import hmac
import secrets


def hmac_hex(key: str | bytes, message: str | bytes, algorithm: str = "sha256") -> str:
    """Return an HMAC hex digest.

    ``hashlib`` provides the digest and ``hmac`` provides the construction;
    this helper accepts text as UTF-8.

    >>> hmac_hex("key", "message") == hmac_hex(b"key", b"message")
    True
    """
    if isinstance(key, str):
        key = key.encode("utf-8")
    if isinstance(message, str):
        message = message.encode("utf-8")
    if not isinstance(key, (bytes, bytearray)) or not isinstance(
        message, (bytes, bytearray)
    ):
        raise TypeError("key and message must be str or bytes")
    return hmac.new(bytes(key), bytes(message), algorithm).hexdigest()


def verify_hmac(
    key: str | bytes, message: str | bytes, signature: str, algorithm: str = "sha256"
) -> bool:
    """Compare an HMAC signature in constant time."""
    expected = hmac_hex(key, message, algorithm=algorithm)
    return hmac.compare_digest(expected, signature)


def secure_compare(left: str | bytes, right: str | bytes) -> bool:
    """Compare two values in constant time with :func:`hmac.compare_digest`."""
    if isinstance(left, str) and isinstance(right, str):
        left = left.encode("utf-8")
        right = right.encode("utf-8")
    if not isinstance(left, (bytes, bytearray)) or not isinstance(
        right, (bytes, bytearray)
    ):
        raise TypeError("left and right must both be str or both be bytes")
    return hmac.compare_digest(bytes(left), bytes(right))


def secure_token(nbytes: int = 32) -> str:
    """Return a URL-safe random token using :func:`secrets.token_urlsafe`.

    ``secrets`` is the standard library source of cryptographic randomness;
    this is a thin alias that validates the byte count.
    """
    if not isinstance(nbytes, int) or isinstance(nbytes, bool) or nbytes < 1:
        raise ValueError("nbytes must be a positive integer")
    return secrets.token_urlsafe(nbytes)


def sha256_hex(data: str | bytes) -> str:
    """Return the SHA-256 hex digest of text or bytes."""
    if isinstance(data, str):
        data = data.encode("utf-8")
    if not isinstance(data, (bytes, bytearray)):
        raise TypeError("data must be str or bytes")
    return hashlib.sha256(bytes(data)).hexdigest()
