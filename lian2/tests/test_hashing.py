import hashlib
from typing import Any, cast

import pytest

import lian2.hashing as hashing


def test_md5_hex_is_documented_as_non_security():
    assert hashing.md5_hex("abc") == "900150983cd24fb0d6963f7d28e17f72"
    doc = (hashing.md5_hex.__doc__ or "").lower()
    assert "not" in doc or "non-security" in doc
    with pytest.raises(TypeError):
        hashing.md5_hex(cast(Any, 123))


def test_checksum_defaults_to_sha256_and_supports_md5(tmp_path):
    path = tmp_path / "data.bin"
    path.write_bytes(b"abc")
    assert hashing.checksum(path) == hashlib.sha256(b"abc").hexdigest()
    assert hashing.checksum(path, "md5") == hashlib.md5(b"abc").hexdigest()
    with pytest.raises(ValueError):
        hashing.checksum(path, "not-a-hash")
