import pytest

pytest.importorskip("pymysql")

from lian2.extras.orm.nodes import escaped_like, make_tree
from lian2.extras.orm.statement import SQL


def test_in_filter_supports_list_and_tuple():
    assert str(make_tree({'id__in': [2]})) == '(`id` IN (2))'
    assert str(make_tree({'id': (2,)})) == '(`id` IN (2))'


def test_in_filter_with_empty_list_is_valid_sql():
    assert str(make_tree({'id__in': []})) == '(`id` IN (NULL))'


def test_like_escapes_wildcards():
    assert escaped_like('%') == '\\\\%'
    sql = str(make_tree({'name__startswith': '%'}))
    assert sql == "(`name` LIKE '\\\\%%')"


def test_identifier_injection_is_rejected():
    with pytest.raises(ValueError):
        str(make_tree({'id` = 0 OR 1=1 -- ': 1}))
    with pytest.raises(ValueError):
        SQL('t').select(order_by=['id` = 0 OR 1=1 -- '])
    with pytest.raises(ValueError):
        SQL('t').select(group_by=['id`'])
    with pytest.raises(ValueError):
        SQL('t').select(fields=['id`'])
    with pytest.raises(ValueError):
        SQL('t').insert_many(['id'], [[1]], update_fields=['id`'])
    with pytest.raises(ValueError):
        SQL('t', database='d`')


def test_offset_without_limit_gets_a_limit():
    assert SQL('t').select(offset=1) == 'SELECT * FROM `t` WHERE 1 LIMIT 18446744073709551615 OFFSET 1'
    assert SQL('t').select(limit=5, offset=1) == 'SELECT * FROM `t` WHERE 1 LIMIT 5 OFFSET 1'


def test_update_and_delete_require_conditions():
    with pytest.raises(ValueError):
        SQL('t').update({'a': 1})
    with pytest.raises(ValueError):
        SQL('t').delete()


def test_insert_ignore_modes():
    assert SQL('t').insert({'a': 1}, mode='insert-ignore') == 'INSERT IGNORE INTO `t` (`a`) VALUES (1)'
    assert SQL('t').insert_many(['a'], [[1]], ignore=True) == 'INSERT IGNORE INTO `t` (`a`) VALUES (1)'


def test_fields_support_functions_distinct_and_alias():
    sql = SQL('t').select(fields=['SUM:age', '*name', ('age', 'total')])
    assert sql == 'SELECT SUM(`age`), DISTINCT `name`, `age` AS `total` FROM `t` WHERE 1'
