"""Hash helpers.

``md5_hex`` exists for checksums and non-security uses only. Do not use MD5
to protect passwords or to make security decisions; use SHA-256 or a
password KDF instead.
"""

from __future__ import annotations

import hashlib
import os

PathLike = str | os.PathLike[str]


def md5_hex(data: str | bytes) -> str:
    """Return the MD5 hex digest of ``data`` for non-security checksums.

    >>> md5_hex('abc')
    '900150983cd24fb0d6963f7d28e17f72'
    """
    if isinstance(data, str):
        data = data.encode("utf-8")
    if not isinstance(data, (bytes, bytearray)):
        raise TypeError("data must be str or bytes")
    return hashlib.md5(bytes(data)).hexdigest()


def checksum(path: PathLike, hash_type: str = "sha256", chunk_size: int = 65536) -> str:
    """Return the hex digest of a file.

    ``hash_type`` names any algorithm supported by :mod:`hashlib`. SHA-256
    is the default; ``md5`` is available for compatibility only.

    >>> import tempfile
    >>> fd, name = tempfile.mkstemp()
    >>> os.write(fd, b'abc'); os.close(fd)
    3
    >>> checksum(name) == hashlib.sha256(b'abc').hexdigest()
    True
    >>> os.remove(name)
    """
    try:
        digest = hashlib.new(hash_type)
    except (ValueError, TypeError):
        raise ValueError(f"unsupported hash type: {hash_type!r}") from None
    with open(path, "rb") as file:
        while True:
            chunk = file.read(chunk_size)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()
