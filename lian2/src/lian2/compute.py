"""Arithmetic helpers with explicit Decimal behaviour."""

from __future__ import annotations

from decimal import ROUND_HALF_UP, Decimal, localcontext
from typing import Any


def _to_decimal(value: Any) -> Decimal:
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value))


def change_rate(price_after: Any, price_before: Any, percent: bool = True) -> Decimal:
    """Return the change from ``price_before`` to ``price_after``.

    A zero ``price_before`` raises ``ZeroDivisionError``.

    >>> change_rate('120', '100')
    Decimal('20')
    >>> change_rate('1', '0')
    Traceback (most recent call last):
        ...
    ZeroDivisionError: price_before must not be zero
    """
    before = _to_decimal(price_before)
    if before == 0:
        raise ZeroDivisionError("price_before must not be zero")
    change = _to_decimal(price_after) - before
    if percent:
        change *= 100
    return change / before


def decimal_align(a: Any, places: int = 8, rounding: str = ROUND_HALF_UP) -> Decimal:
    """Quantize a value to ``places`` decimal places.

    The precision of the context is enlarged to fit the input, and the
    rounding mode is explicit (half-up by default).

    >>> decimal_align('1.234567885')
    Decimal('1.23456789')
    >>> decimal_align('1.234567885', places=2)
    Decimal('1.23')
    """
    if not isinstance(places, int) or isinstance(places, bool) or places < 0:
        raise ValueError("places must be a non-negative integer")
    value = _to_decimal(a)
    exponent = value.as_tuple().exponent
    if not isinstance(exponent, int):
        exponent = 0
    with localcontext() as context:
        context.prec = max(len(value.as_tuple().digits), 1) + abs(exponent) + places + 2
        return value.quantize(Decimal(1).scaleb(-places), rounding=rounding)
