from decimal import Decimal

import pytest

from lian.utils.compute import change_rate, decimal_align


def test_change_rate_division_by_zero_has_clear_error():
    with pytest.raises(ZeroDivisionError, match='price_before'):
        change_rate('1.2', '0')


def test_decimal_align_uses_explicit_rounding_and_precision():
    assert decimal_align('1.234567885') == Decimal('1.23456789')
    assert decimal_align('12345678901234567890.123456789') == Decimal('12345678901234567890.12345679')
    assert decimal_align('1.234567885', places=2) == Decimal('1.23')
