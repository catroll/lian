# -*- coding: utf-8 -*-

"""
- 驼峰式命名法 CamelCase
  - 小驼峰式命名法 lower Camel case
  - 大驼峰式命名法 upper Camel case，又叫帕斯卡命名法 PascalCase
- 下划线命名法 UnderLineCase
"""

import re

import six

_FIRST_BOUNDARY = re.compile('(.)([A-Z][a-z]+)')
_SECOND_BOUNDARY = re.compile('([a-z0-9])([A-Z])')


def camel2underline(name):
    if not isinstance(name, six.string_types):
        raise TypeError('name must be a string, got %r' % (type(name),))
    first = _FIRST_BOUNDARY.sub(r'\1_\2', name)
    return _SECOND_BOUNDARY.sub(r'\1_\2', first).lower()


def underline2camel(name):
    if not isinstance(name, six.string_types):
        raise TypeError('name must be a string, got %r' % (type(name),))
    return ''.join(word.capitalize() for word in name.split('_'))


def __test():
    cases = (
        ('ZfjiyKjif', 'zfjiy_kjif'),
    )
    for a, b in cases:
        assert camel2underline(a) == b
        assert underline2camel(b) == a


if __name__ == '__main__':
    __test()
