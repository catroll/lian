import pytest

from lian.utils.naming import camel2underline, underline2camel


def test_camel2underline_consecutive_uppercase():
    assert camel2underline('HTTPServer') == 'http_server'
    assert camel2underline('HTTP_server') == 'http_server'
    assert camel2underline('ZfjiyKjif') == 'zfjiy_kjif'


def test_naming_rejects_non_string():
    with pytest.raises(TypeError):
        camel2underline(None)
    with pytest.raises(TypeError):
        underline2camel(123)


def test_underline2camel():
    assert underline2camel('http_server') == 'HttpServer'
