import pytest

from lian2.strings import (
    bytes2human,
    slugify,
    to_kebab_case,
    to_snake_case,
    to_title_case,
    truncate,
)


def test_slugify_normalizes_and_collapses():
    assert slugify("Héllo, World!") == "hello-world"
    assert slugify("  foo---bar  ") == "foo-bar"
    assert slugify("中文 测试") == "中文-测试"
    with pytest.raises(ValueError):
        slugify("x", separator="")


def test_truncate_includes_suffix():
    assert truncate("hello world", 8) == "hello..."
    assert truncate("hello", 10) == "hello"
    assert truncate("hello", 2) == ".."
    with pytest.raises(ValueError):
        truncate("hello", -1)


def test_bytes2human_binary_units():
    assert bytes2human(0) == "0 B"
    assert bytes2human(1023) == "1023 B"
    assert bytes2human(1024) == "1.0 KiB"
    assert bytes2human(1536) == "1.5 KiB"
    assert bytes2human(1024**2) == "1.0 MiB"
    assert bytes2human(-1024) == "-1.0 KiB"
    assert bytes2human(1536, precision=2) == "1.50 KiB"


def test_case_conversions_split_camel_and_symbols():
    assert to_snake_case("HTTPServerResponse") == "http_server_response"
    assert to_snake_case("Hello, world!") == "hello_world"
    assert to_kebab_case("HTTPServerResponse") == "http-server-response"
    assert to_title_case("hello_world") == "Hello World"
