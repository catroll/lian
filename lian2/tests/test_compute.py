from decimal import Decimal

import pytest

from lian2.compute import change_rate, decimal_align


def test_change_rate_division_by_zero_has_clear_error():
    with pytest.raises(ZeroDivisionError, match="price_before"):
        change_rate("1.2", "0")


def test_decimal_align_rounds_half_up_with_enough_precision():
    assert decimal_align("1.234567885") == Decimal("1.23456789")
    assert decimal_align("12345678901234567890.123456789") == Decimal(
        "12345678901234567890.12345679"
    )
    assert decimal_align("1.234567885", places=2) == Decimal("1.23")
    with pytest.raises(ValueError):
        decimal_align("1", places=-1)
