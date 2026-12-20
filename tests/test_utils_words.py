from lian.utils.words import int2ordinal


def test_int2ordinal_teens_use_th():
    assert [int2ordinal(n) for n in (11, 12, 13)] == ['11th', '12th', '13th']


def test_int2ordinal_regular_suffixes():
    expected = {1: '1st', 2: '2nd', 3: '3rd', 4: '4th', 21: '21st',
                22: '22nd', 23: '23rd', 111: '111th', 112: '112th', 113: '113th'}
    for number, text in expected.items():
        assert int2ordinal(number) == text
