# -*- coding: utf-8 -*-

from __future__ import absolute_import, print_function

import itertools


def combinations(*iterables):
    result = [[]]
    for iterable in iterables:
        result = [x+[y] for x in result for y in iterable]
    return result


def permutation(iterable, r=2):
    return [list(item) for item in itertools.permutations(iterable, r)]


def permutation_unique(iterable, r=3):
    """组合

    [0, 1, 2] => [[0, 1], [0, 2], [1, 2]]
    """
    return [list(item) for item in itertools.combinations(iterable, r)]


def __test():
    # x = permutation_unique('abcdefghijklmnopqrstuvwxyz', 3)
    import time
    started_at = time.time()
    x = permutation_unique(range(1, 6), 3)
    time_cost = (time.time() - started_at) * 1000
    x_str = '\n'.join([
        '  '.join([
            ('[%s]' % (', '.join(['%3s' % z for z in j])))
            for j in x[i:i+5]
        ])
        for i in range(0, len(x), 5)
    ])
    print('=' * 50)
    print('Cost %0.3f ms, result (length: %s):\n%s' % (time_cost, len(x), x_str))


if __name__ == '__main__':
    __test()
