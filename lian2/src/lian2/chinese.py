"""Chinese numeral conversion.

``to_chinese`` converts integers in ``[-9999999999999999, 9999999999999999]``
to Chinese numerals. Negative numbers use the ``负`` prefix and the number
10 is written as ``十`` rather than ``一十``. ``to_int`` parses both ordinary
and upper-case (financial) Chinese digits.

Upper-case money output (for example ``壹佰贰拾元``) is not provided; pass
``to_chinese`` results through a formatting layer if a currency form is
needed.
"""

from __future__ import annotations

import re

_MAPPING = "零一二三四五六七八九"
_P0 = ("", "十", "百", "千")
_S4 = 10**4
_S8 = 10**8
_MAX = 9999999999999999


class NotIntegerError(TypeError):
    """Raised when a value is not an integer."""


class OutOfRangeError(ValueError):
    """Raised when an integer cannot be represented."""


def _four_to_chinese(num: int) -> str:
    if num < 10:
        return _MAPPING[num]
    digits: list[int] = []
    while num >= 10:
        digits.append(num % 10)
        num //= 10
    digits.append(num)
    count = len(digits)
    result = ""
    for index, value in enumerate(digits):
        if value == 0:
            continue
        zero = "零" if index < count - 1 and digits[index + 1] == 0 else ""
        result += _P0[index] + _MAPPING[value] + zero
    return result[::-1]


def _eight_to_chinese(num: int) -> str:
    if num < _S4:
        return _four_to_chinese(num)
    high, low = divmod(num, _S4)
    if low == 0:
        return _four_to_chinese(high) + "万"
    if low < _S4 // 10:
        return _four_to_chinese(high) + "万零" + _four_to_chinese(low)
    return _four_to_chinese(high) + "万" + _four_to_chinese(low)


def _sixteen_to_chinese(num: int) -> str:
    high, low = divmod(num, _S8)
    if low == 0:
        return _eight_to_chinese(high) + "亿"
    if low < _S8 // 10:
        return _eight_to_chinese(high) + "亿零" + _eight_to_chinese(low)
    return _eight_to_chinese(high) + "亿" + _eight_to_chinese(low)


def to_chinese(num: int) -> str:
    """Convert an integer to Chinese numerals.

    >>> to_chinese(10)
    '十'
    >>> to_chinese(110)
    '一百一十'
    >>> to_chinese(-12)
    '负十二'
    """
    if not isinstance(num, int) or isinstance(num, bool):
        raise NotIntegerError(f"{num!r} is not an integer")
    sign = ""
    if num < 0:
        sign = "负"
        num = -num
    if num > _MAX:
        raise OutOfRangeError(f"{num} out of range [0, {_MAX}]")
    if num == 0:
        return "零"
    if num < _S4:
        result = _four_to_chinese(num)
    elif num < _S8:
        result = _eight_to_chinese(num)
    else:
        result = _sixteen_to_chinese(num)
    if result.startswith("一十"):
        result = result[1:]
    return sign + result


CHS_UNITS = {
    "十": 1,
    "百": 2,
    "千": 3,
    "万": 4,
    "亿": 8,
    "拾": 1,
    "佰": 2,
    "仟": 3,
    "萬": 4,
    "億": 8,
}
CHS_NUMBERS = {
    "零": 0,
    "一": 1,
    "二": 2,
    "三": 3,
    "四": 4,
    "五": 5,
    "六": 6,
    "七": 7,
    "八": 8,
    "九": 9,
    "〇": 0,
    "壹": 1,
    "贰": 2,
    "叁": 3,
    "肆": 4,
    "伍": 5,
    "陆": 6,
    "柒": 7,
    "捌": 8,
    "玖": 9,
    "貮": 2,
    "两": 2,
}
RE_LITER_NUMBER = re.compile(
    "^[零〇{numbers}{units}]+$".format(
        numbers="".join(CHS_NUMBERS.keys()),
        units="".join(CHS_UNITS.keys()),
    )
)


def to_int(num_str: str, rest_mode: bool = True) -> int:
    """Parse a Chinese numeral string into an integer.

    >>> to_int('一百一十')
    110
    >>> to_int('负十二')
    -12
    >>> to_int('壹佰贰拾叁')
    123
    """
    if not isinstance(num_str, str):
        raise TypeError("num_str must be a string")
    if not num_str:
        return 0
    if num_str.startswith("负"):
        return -to_int(num_str[1:], rest_mode=rest_mode)

    for chs_sep in "億亿萬万":
        if chs_sep in num_str:
            if num_str.count(chs_sep) != 1:
                raise ValueError(f"this chinese number string seem wrong: {num_str}")
            part_a, part_b = num_str.split(chs_sep)
            part_a_num = to_int(part_a, rest_mode=False) * (10 ** CHS_UNITS[chs_sep])
            part_b_num = to_int(part_b)
            return part_a_num + part_b_num

    if not RE_LITER_NUMBER.fullmatch(num_str):
        raise ValueError(f"this chinese number string seem wrong: {num_str}")

    number = part_number = 0
    digits = 0
    for char in num_str:
        if char in "零〇":
            digits = 0
        elif char in CHS_NUMBERS:
            part_number = CHS_NUMBERS[char]
        elif char in "拾十佰百仟千":
            digits = CHS_UNITS[char]
            if part_number == 0:
                if number == 0:
                    number = 10**digits
                    continue
                part_number = 1
            number += part_number * (10**digits)
            part_number = 0

    if rest_mode:
        number += part_number * ((10 ** (digits - 1)) if digits > 1 else 1)
    else:
        number += part_number
    return number
