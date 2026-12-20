from typing import Any, cast

import pytest

from lian2.naming import camel2underline, underline2camel


def test_camel2underline_consecutive_capitals():
    assert camel2underline("HTTPServer") == "http_server"
    assert camel2underline("HTTP_server") == "http_server"
    assert camel2underline("XMLHttpRequest") == "xml_http_request"
    assert camel2underline("ZfjiyKjif") == "zfjiy_kjif"


def test_naming_raises_for_non_strings():
    with pytest.raises(TypeError):
        camel2underline(cast(Any, None))
    with pytest.raises(TypeError):
        underline2camel(cast(Any, 123))


def test_underline2camel():
    assert underline2camel("http_server") == "HttpServer"
