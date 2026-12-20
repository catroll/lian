# -*- coding: utf-8 -*-

from __future__ import absolute_import, print_function

from decimal import Decimal, ROUND_HALF_UP, localcontext


def change_rate(price_after, price_before, percent=True):
    before = Decimal(price_before)
    if before == 0:
        raise ZeroDivisionError('price_before must not be zero')
    change = Decimal(price_after) - before
    if percent:
        change *= 100
    return change / before


def decimal_align(a, places=8):
    if places < 0:
        raise ValueError('places must not be negative')
    value = Decimal(a)
    with localcontext() as ctx:
        ctx.prec = max(len(value.as_tuple().digits), 1) + abs(value.as_tuple().exponent) + places + 2
        return value.quantize(Decimal(1).scaleb(-places), rounding=ROUND_HALF_UP)


def __test():
    print(change_rate('1.222222222222', '2.333333333333'))
    print(repr(decimal_align('0.733293923238')))


if __name__ == '__main__':
    __test()
