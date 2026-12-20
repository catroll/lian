import hashlib
import hmac
from typing import Any, cast

import pytest

from lian2.crypto import (
    hmac_hex,
    secure_compare,
    secure_token,
    sha256_hex,
    verify_hmac,
)


def test_hmac_helpers_match_stdlib():
    expected = hmac.new(b"key", b"message", hashlib.sha256).hexdigest()
    assert hmac_hex("key", "message") == expected
    assert verify_hmac("key", "message", expected)
    assert not verify_hmac("key", "other", expected)


def test_secure_compare_and_token():
    assert secure_compare("abc", "abc")
    assert not secure_compare("abc", "abd")
    with pytest.raises(TypeError):
        secure_compare("abc", b"abc")
    token = secure_token(16)
    assert len(token) >= 16
    with pytest.raises(ValueError):
        secure_token(0)


def test_sha256_hex():
    assert sha256_hex("abc") == hashlib.sha256(b"abc").hexdigest()
    with pytest.raises(TypeError):
        sha256_hex(cast(Any, 1))
