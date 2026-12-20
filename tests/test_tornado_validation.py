import datetime

from lian.utils.tornado_validation import _ARG_DEFAULT, ValidationMixin


class Dummy(ValidationMixin):
    def __init__(self, args):
        self.args = args
        self.errors = None

    def get_argument(self, name, default=_ARG_DEFAULT):
        if name in self.args:
            return self.args[name]
        return default


def test_missing_required_and_optional_arguments():
    dummy = Dummy({})
    assert dummy.valid('name') == ''
    assert dummy.errors['Name'] == 'Name is required'
    assert dummy.valid('other', required=False) is None
    assert dummy.valid('with_default', required=False, default='x') == 'x'


def test_string_and_callable_validators():
    dummy = Dummy({'name': 'ok', 'bad': 'no!'})
    assert dummy.valid('name', validator=r'^\w+$') == 'ok'
    dummy.valid('bad', validator=r'^\w+$')
    assert dummy.errors['Bad'].endswith('is not valid')
    dummy.valid('num', validator=int, required=False) is None
    assert Dummy({'num': '42'}).valid('num', validator=int) == 42


def test_bool_and_date_validators():
    assert Dummy({'flag': 'yes'}).valid('flag', validator=bool) is True
    assert Dummy({'flag': 'no'}).valid('flag', validator=bool) is False
    assert Dummy({'day': '2026-12-21'}).valid('day', validator=datetime.date).date() == datetime.date(2026, 12, 21)


def test_must_match_validator():
    dummy = Dummy({'password': 'a', 'confirm': 'b'})
    dummy.valid('password', validator='confirm')
    assert dummy.errors['Password'].endswith(" doesn't match")
