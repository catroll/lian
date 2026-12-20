# -*- coding: utf-8 -*-

"""
一个小轮子：轻量级 ORM

逻辑关系：[] 表示 OR；()，{} 表示 AND
运算符：支持 is null，like，比较运算等
其他：字段与值都经过转义，避免注入
"""

from __future__ import absolute_import, print_function

import logging
import re

import six
import pymysql

LOG = logging.getLogger(__name__)

RE_IDENTIFIER = re.compile('^[A-Za-z_][A-Za-z0-9_]*$')


def validate_identifier(name):
    if not isinstance(name, six.string_types):
        raise TypeError('identifier must be a string, got %r' % (type(name),))
    if not RE_IDENTIFIER.match(name):
        raise ValueError('invalid identifier: %r' % (name,))
    return name


def escaped_identifier(name):
    return validate_identifier(name)


def escaped_str(_str):
    assert isinstance(_str, six.string_types)
    return pymysql.converters.escape_string(_str)


def escaped_var(_var):
    return pymysql.converters.escape_item(_var, 'utf-8')


def escaped_like(_str):
    if not isinstance(_str, six.string_types):
        raise TypeError('value must be a string, got %r' % (type(_str),))
    escaped = _str.replace('\\', '\\\\').replace('%', '\\%').replace('_', '\\_')
    return escaped_str(escaped)


class SQLNode(object):
    def __init__(self, key, value):
        if not isinstance(key, six.string_types):
            raise TypeError('condition key must be a string, got %r' % (type(key),))
        self.key_orig = key
        if value is None:
            self.key = key
            self.exp = 'is_null'
            self.value = True
        else:
            parts = key.split('__')
            if len(parts) == 2 and callable(getattr(self, '_exp_' + parts[1], None)):
                self.key, self.exp = parts
                self.value = value
            else:
                self.key = key
                if isinstance(value, (list, tuple, set)):
                    self.exp = 'in'
                    self.value = list(value)
                else:
                    self.exp = None
                    self.value = value

    @property
    def escaped_value(self):
        return escaped_var(self.value)

    @property
    def escaped_key(self):
        return escaped_identifier(self.key)

    @property
    def escaped_value_str(self):
        return escaped_like(self.value)

    def _exp_nq(self):
        return "`%s` != %s" % (self.escaped_key, self.escaped_value)

    def _exp_like(self):
        return "`%s` LIKE '%%%s%%'" % (self.escaped_key, self.escaped_value_str)

    def _exp_not_like(self):
        return "`%s` NOT LIKE '%%%s%%'" % (self.escaped_key, self.escaped_value_str)

    def _exp_startswith(self):
        return "`%s` LIKE '%s%%'" % (self.escaped_key, self.escaped_value_str)

    def _exp_not_startswith(self):
        return "`%s` NOT LIKE '%s%%'" % (self.escaped_key, self.escaped_value_str)

    def _exp_endswith(self):
        return "`%s` LIKE '%%%s'" % (self.escaped_key, self.escaped_value_str)

    def _exp_not_endswith(self):
        return "`%s` NOT LIKE '%%%s'" % (self.escaped_key, self.escaped_value_str)

    def _exp_lt(self):
        return '`%s` < %s' % (self.escaped_key, self.escaped_value)

    def _exp_lte(self):
        return '`%s` <= %s' % (self.escaped_key, self.escaped_value)

    def _exp_gt(self):
        return '`%s` > %s' % (self.escaped_key, self.escaped_value)

    def _exp_gte(self):
        return '`%s` >= %s' % (self.escaped_key, self.escaped_value)

    def _exp_in(self):
        values = list(self.value)
        if not values:
            return '`%s` IN (NULL)' % (self.escaped_key,)
        return '`%s` IN (%s)' % (self.escaped_key, ', '.join([escaped_var(v) for v in values]))

    def _exp_is_null(self):
        return '`%s` IS %sNULL' % (self.escaped_key, '' if self.value else 'NOT ')

    def _exp_between(self):
        assert isinstance(self.value, (list, tuple)) and len(self.value) == 2
        return '`%s` BETWEEN %s AND %s' % (self.escaped_key, escaped_var(self.value[0]), escaped_var(self.value[1]))

    def __str__(self):
        if self.exp:
            exp = getattr(self, '_exp_' + self.exp, None)
            if callable(exp):
                return exp()
        return '`%s` = %s' % (self.escaped_key, self.escaped_value)


class SQLNodeTree(object):
    def __init__(self, nodes, relation='AND', reverse=False):
        assert relation in ('AND', 'OR')
        self.relation = relation
        self.reverse = reverse
        self.nodes = nodes

    def __str__(self):
        if not self.nodes:
            return '1'
        template = 'NOT (%s)' if self.reverse else '(%s)'
        join_str = ' %s ' % self.relation
        conditions = map(str, self.nodes)
        return template % join_str.join(conditions)


def make_tree(conditions, logger=LOG):
    if not conditions:
        return SQLNodeTree([])

    if isinstance(conditions, six.string_types):
        return conditions

    assert isinstance(conditions, (tuple, list, dict))

    # AND
    if isinstance(conditions, dict):
        nodes = [SQLNode(k, v) for k, v in conditions.items()]
        return SQLNodeTree(nodes)

    if isinstance(conditions, (list, tuple)):
        reverse = conditions[0] == 'NOT'
        if reverse:
            conditions = conditions[1:]
        relation = 'AND' if isinstance(conditions, tuple) else 'OR'
        return SQLNodeTree([make_tree(i) for i in conditions], relation=relation, reverse=reverse)

    raise Exception('make_tree error: condition type must be tuple, list, or dict, got %s' % type(conditions))


def __test():
    print(make_tree({'a': 1}))
    print(make_tree({'a': []}))
    print(make_tree({'a__in': []}))
    print(make_tree({'a__in': [], 'b': None}))
    print(make_tree(({'a__in': [], 'b': None}, ({'c': 1},), ())))
    print(make_tree([{'a__in': [], 'b': None}, ({'c': 1},), ()]))


if __name__ == '__main__':
    __test()
