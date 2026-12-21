# -*- coding: utf-8 -*-


from __future__ import absolute_import, print_function

import logging
import re

import six
from cached_property import cached_property

from lian.orm.nodes import (
    escaped_identifier,
    escaped_var,
    make_tree,
    validate_identifier,
)

LOG = logging.getLogger(__name__)
SET_OPS = ('ADD',)
RE_SET_OP = re.compile('^(%s):(.+)$' % ('|'.join(SET_OPS)))


def _set_sql(values):
    def _set_v(key, value):
        _re_op_result = RE_SET_OP.search(key)
        if _re_op_result:
            op, new_k = _re_op_result.groups()
            new_k = escaped_identifier(new_k)
            if op == 'ADD':
                return '`%s` = `%s` + %s' % (new_k, new_k, escaped_var(value))
        key = escaped_identifier(key)
        return '`%s` = %s' % (key, escaped_var(value))

    return ', '.join([_set_v(k, v) for k, v in values.items()])


FUNCS = (
    'SUM',
    'MAX',
    'MIN',
)
RE_FUNC = re.compile('^(%s):(.+)$' % ('|'.join(FUNCS)))


def _fields_sql(fields, select_mode=False):
    def _sql_func(field):
        if not isinstance(field, six.string_types):
            raise TypeError('field must be a string, got %r' % (type(field),))
        _re_func_result = RE_FUNC.search(field)
        if _re_func_result:
            func, field = _re_func_result.groups()
            return '%s(`%s`)' % (func, escaped_identifier(field))
        if field.startswith('*'):
            rest = field[1:]
            if not rest:
                return '*'
            return 'DISTINCT `%s`' % escaped_identifier(rest)
        return '`%s`' % escaped_identifier(field)

    def _inner(field):
        if select_mode:
            if isinstance(field, tuple):
                assert len(field) == 2 and isinstance(field[0], six.string_types) and isinstance(field[1], six.string_types)
                return '%s AS `%s`' % (_sql_func(field[0]), escaped_identifier(field[1]))
        return _sql_func(field)

    if isinstance(fields, (tuple, list)) and fields:
        fields_str = ', '.join([_inner(f) for f in fields])
        return fields_str

    return None


class SQL:
    def __init__(self, table, database=None, logger=None):
        self.database = validate_identifier(database) if database else None
        self.table = validate_identifier(table)
        self.logger = logger or LOG

    @cached_property
    def sql_table(self):
        if self.database:
            return '`%s`.`%s`' % (escaped_identifier(self.database), escaped_identifier(self.table))
        return '`%s`' % escaped_identifier(self.table)

    def select(self, fields=None, conditions=None, limit=None, offset=None, order_by=None, group_by=None):
        fields_str = _fields_sql(fields, select_mode=True) or '*'
        conditions_sql = make_tree(conditions, self.logger)
        sql = 'SELECT %s FROM %s WHERE %s' % (fields_str, self.sql_table, conditions_sql)

        if isinstance(group_by, (tuple, list, str)) and group_by:
            if isinstance(group_by, str):
                group_by = [group_by]
            sql += ' GROUP BY ' + (', '.join(['`%s`' % escaped_identifier(field) for field in group_by]))

        if isinstance(order_by, str):
            order_by = [order_by]
        elif isinstance(order_by, (tuple, list)):
            order_by = list(order_by)
        else:
            order_by = []
        _order_by_sql = []
        for i in order_by:
            assert isinstance(i, str) and i
            if i.startswith('-'):
                i = '`%s` DESC' % escaped_identifier(i[1:])
            else:
                i = '`%s`' % escaped_identifier(i)
            _order_by_sql.append(i)
        if _order_by_sql:
            sql += ' ORDER BY %s' % (', '.join(_order_by_sql))

        if isinstance(limit, int):
            sql += ' LIMIT %d' % limit
        if isinstance(offset, int):
            if not isinstance(limit, int):
                sql += ' LIMIT 18446744073709551615'
            sql += ' OFFSET %d' % offset

        return sql

    def insert(self, values, fields=None, mode='insert', update=None, conditions=None):
        assert isinstance(values, (dict, list, tuple))
        if isinstance(values, dict):
            fields = list(values.keys())
            values = [values[i] for i in fields]
        else:
            assert len(values) == len(fields)
        values_str = ', '.join([escaped_var(val) for val in values])

        if mode in ('insert', 'insert-ignore'):
            prefix = 'INSERT IGNORE' if mode == 'insert-ignore' else 'INSERT'
            sql = '%s INTO %s (%s) VALUES (%s)' % (prefix, self.sql_table, _fields_sql(fields), values_str)
            if update:
                sql += ' ON DUPLICATE KEY UPDATE %s' % (update if isinstance(update, str) else _set_sql(update))
        elif mode == 'replace':
            sql = 'REPLACE INTO %s (%s) VALUES (%s)' % (self.sql_table, _fields_sql(fields), values_str)
        elif mode == 'insert-not-exists':  # must: conditions
            if not conditions:
                raise Exception('insert(mode insert-not-exists): must has conditions param')
            conditions_sql = make_tree(conditions, self.logger)
            sql = 'INSERT INTO %s (%s) SELECT * FROM (SELECT %s) AS tmp WHERE NOT EXISTS (SELECT 1 FROM %s WHERE %s) LIMIT 1' % (
                self.sql_table,
                _fields_sql(fields),
                values_str,
                self.sql_table,
                conditions_sql,
            )
        else:
            raise Exception('error insert mode: %s' % mode)

        return sql

    def insert_many(self, fields, values_list, update_fields=None, ignore=False):
        # ON DUPLICATE KEY UPDATE a_field = VALUES(a_field), date=VALUES(date)
        values_str_list = []
        for values in values_list:
            assert isinstance(values, (list, tuple))
            assert len(values) == len(fields)
            values_str_list.append(', '.join([escaped_var(val) for val in values]))
        prefix = 'INSERT IGNORE' if ignore else 'INSERT'
        sql = '%s INTO %s (%s) VALUES (%s)' % (prefix, self.sql_table, _fields_sql(fields), '), ('.join(values_str_list))
        if update_fields:
            assert isinstance(update_fields, (list, tuple))
            sql += ' ON DUPLICATE KEY UPDATE %s' % (', '.join(['`%s` = VALUES(`%s`)' % (escaped_identifier(f), escaped_identifier(f)) for f in update_fields]))
        return sql

    def update(self, values, conditions=None):
        if not conditions:
            raise ValueError('update requires conditions')
        conditions_sql = make_tree(conditions, self.logger)
        sql = 'UPDATE %s SET %s WHERE %s' % (self.sql_table, _set_sql(values), conditions_sql)
        return sql

    def count(self, conditions=None):
        conditions_sql = make_tree(conditions, self.logger)
        sql = 'SELECT COUNT(1) FROM %s WHERE %s' % (self.sql_table, conditions_sql)
        return sql

    def delete(self, conditions=None):
        if not conditions:
            raise ValueError('delete requires conditions')
        conditions_sql = make_tree(conditions, self.logger)
        sql = 'DELETE FROM %s WHERE %s' % (self.sql_table, conditions_sql)
        return sql
