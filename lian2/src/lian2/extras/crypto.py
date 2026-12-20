"""Symmetric encryption and password hashing with ``cryptography``.

Install the optional dependency with ``pip install lian2[crypto]``.
"""

from __future__ import annotations

import base64
import hmac
import os

try:
    from cryptography.fernet import Fernet, InvalidToken
    from cryptography.hazmat.primitives.kdf.scrypt import Scrypt
except ImportError as error:  # pragma: no cover - exercised without extras
    raise ImportError("install lian2[crypto] to use lian2.extras.crypto") from error

_SCRYPT_MAX_N = 2**20
_SCRYPT_MAX_R = 32
_SCRYPT_MAX_P = 16


def generate_key() -> str:
    """Return a URL-safe Fernet key as text."""
    return Fernet.generate_key().decode("ascii")


def encrypt_text(text: str, key: str | bytes) -> str:
    """Encrypt UTF-8 text and return a URL-safe token.

    Fernet provides authenticated encryption (AES-CBC with HMAC), so a
    modified token is rejected instead of decrypted.
    """
    if isinstance(key, str):
        key = key.encode("ascii")
    if not isinstance(text, str):
        raise TypeError("text must be a string")
    return Fernet(key).encrypt(text.encode("utf-8")).decode("ascii")


def decrypt_text(token: str, key: str | bytes) -> str:
    """Decrypt a token from :func:`encrypt_text`.

    A wrong key or a modified token raises
    ``cryptography.fernet.InvalidToken``.
    """
    if isinstance(key, str):
        key = key.encode("ascii")
    return Fernet(key).decrypt(token.encode("ascii")).decode("utf-8")


def _encode_part(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode("ascii")


def _decode_part(text: str) -> bytes:
    return base64.urlsafe_b64decode(text.encode("ascii"))


def hash_password(password: str, *, n: int = 2**14, r: int = 8, p: int = 1) -> str:
    """Hash a password with Scrypt and a random salt.

    The result stores the parameters and salt next to the digest, for
    example ``scrypt$16384$8$1$...$...``. Raise ``ValueError`` for
    non-positive parameters; the verification path also bounds them.
    """
    if not isinstance(password, str):
        raise TypeError("password must be a string")
    if (
        not 1 < n <= _SCRYPT_MAX_N
        or not 1 <= r <= _SCRYPT_MAX_R
        or not 1 <= p <= _SCRYPT_MAX_P
    ):
        raise ValueError("invalid scrypt parameters")
    salt = os.urandom(16)
    digest = Scrypt(salt=salt, length=32, n=n, r=r, p=p).derive(
        password.encode("utf-8")
    )
    return f"scrypt${n}${r}${p}${_encode_part(salt)}${_encode_part(digest)}"


def verify_password(password: str, encoded: str) -> bool:
    """Verify a password against a hash produced by :func:`hash_password`.

    Malformed or out-of-range parameters return ``False`` rather than
    consuming unbounded memory.
    """
    if not isinstance(password, str) or not isinstance(encoded, str):
        return False
    parts = encoded.split("$")
    if len(parts) != 6 or parts[0] != "scrypt":
        return False
    try:
        n, r, p = int(parts[1]), int(parts[2]), int(parts[3])
        salt = _decode_part(parts[4])
        expected = _decode_part(parts[5])
    except (ValueError, TypeError):
        return False
    if (
        not 1 < n <= _SCRYPT_MAX_N
        or not 1 <= r <= _SCRYPT_MAX_R
        or not 1 <= p <= _SCRYPT_MAX_P
    ):
        return False
    if len(salt) < 8 or len(expected) != 32:
        return False
    try:
        digest = Scrypt(salt=salt, length=32, n=n, r=r, p=p).derive(
            password.encode("utf-8")
        )
    except Exception:
        return False
    return hmac.compare_digest(digest, expected)


__all__ = [
    "InvalidToken",
    "decrypt_text",
    "encrypt_text",
    "generate_key",
    "hash_password",
    "verify_password",
]
