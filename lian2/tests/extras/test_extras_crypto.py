from typing import Any, cast

import pytest

pytest.importorskip("cryptography")

from cryptography.fernet import InvalidToken

from lian2.extras import crypto


def test_encrypt_decrypt_roundtrip_and_authentication():
    key = crypto.generate_key()
    token = crypto.encrypt_text("secret text", key)
    assert token != "secret text"
    assert crypto.decrypt_text(token, key) == "secret text"
    with pytest.raises(InvalidToken):
        crypto.decrypt_text(token, crypto.generate_key())
    with pytest.raises(InvalidToken):
        crypto.decrypt_text(token[:-1] + ("A" if token[-1] != "A" else "B"), key)


def test_password_hash_and_verify():
    encoded = crypto.hash_password("correct horse")
    assert encoded.startswith("scrypt$")
    assert crypto.verify_password("correct horse", encoded) is True
    assert crypto.verify_password("wrong", encoded) is False
    assert crypto.verify_password("correct horse", "not-a-hash") is False
    assert (
        crypto.verify_password("correct horse", "scrypt$999999999$8$1$AAAA$AAAA")
        is False
    )
    assert crypto.hash_password("correct horse") != encoded


def test_password_validation():
    with pytest.raises(TypeError):
        crypto.hash_password(cast(Any, b"bytes"))
    with pytest.raises(ValueError):
        crypto.hash_password("pw", n=1)
