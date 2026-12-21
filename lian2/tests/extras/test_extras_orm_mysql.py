import os

import pymysql
import pytest

pytest.importorskip("pymysql")

from lian2.extras.orm.db import BASE, ConnectionPool, execute, query, transaction

MYSQL_HOST = os.environ.get('LIAN_TEST_MYSQL_HOST')


pytestmark = pytest.mark.skipif(not MYSQL_HOST, reason='LIAN_TEST_MYSQL_HOST is not set')


def _config():
    return {
        'main': {
            'host': MYSQL_HOST,
            'port': int(os.environ.get('LIAN_TEST_MYSQL_PORT', '3306')),
            'user': os.environ.get('LIAN_TEST_MYSQL_USER', 'root'),
            'password': os.environ.get('LIAN_TEST_MYSQL_PASSWORD', ''),
            'database': os.environ.get('LIAN_TEST_MYSQL_DATABASE', 'lian_test'),
            'MaxConnections': 3,
            'AcquireTimeout': 5,
        }
    }


class Item(BASE):
    __table__ = 'lian2_test_items'
    __fields__ = ('name', 'age')


@pytest.fixture(scope='module')
def mysql_pool():
    ConnectionPool.reset()
    ConnectionPool.init(_config())
    pool = ConnectionPool.instance()
    execute('DROP TABLE IF EXISTS lian2_test_items', db_label='main')
    execute(
        'CREATE TABLE lian2_test_items (' 'id INT AUTO_INCREMENT PRIMARY KEY, ' 'name VARCHAR(50) NOT NULL UNIQUE, ' 'age INT)',
        db_label='main',
    )
    yield pool
    execute('DROP TABLE IF EXISTS lian2_test_items', db_label='main')
    ConnectionPool.reset()


@pytest.fixture
def clean(mysql_pool):
    execute('DELETE FROM lian2_test_items', db_label='main')
    return mysql_pool


def test_execute_commits_by_default_and_propagates_errors(clean):
    holder = clean.acquire('main')
    try:
        execute('INSERT INTO lian2_test_items (name, age) VALUES (%s, %s)', ('alice', 30), db_label='main')
        cursor = holder.cursor()
        try:
            cursor.execute('SELECT COUNT(1) AS c FROM lian2_test_items')
            assert cursor.fetchone()['c'] == 1
        finally:
            cursor.close()
    finally:
        clean.release(holder, 'main')

    with pytest.raises(pymysql.err.MySQLError):
        execute('INSERT INTO lian2_test_items (missing_column) VALUES (1)', db_label='main')
    rows = query('SELECT COUNT(1) AS c FROM lian2_test_items', db_label='main')['rows']
    assert rows[0]['c'] == 1


def test_parameterized_query_and_in_filter(clean):
    alice_id = execute('INSERT INTO lian2_test_items (name, age) VALUES (%s, %s)', ('alice', 30), db_label='main')['lastrowid']
    execute('INSERT INTO lian2_test_items (name, age) VALUES (%s, %s)', ('bob', 20), db_label='main')
    row = query('SELECT * FROM lian2_test_items WHERE name = %s', ('alice',), db_label='main')['rows'][0]
    assert row['age'] == 30
    item = Item()
    assert [r['name'] for r in item.select(conditions={'id__in': [alice_id]})] == ['alice']
    assert sorted(r['name'] for r in item.select(conditions={'name': ['alice', 'bob']})) == ['alice', 'bob']


def test_like_wildcards_are_escaped(clean):
    item = Item()
    item.insert({'name': '100%', 'age': 1})
    item.insert({'name': '100x', 'age': 2})
    rows = item.select(conditions={'name__startswith': '100%'})
    assert [r['name'] for r in rows] == ['100%']


def test_insert_ignore_find_and_offset(clean):
    item = Item()
    first_id = item.insert({'name': 'alice', 'age': 30})
    assert first_id > 0
    item.insert({'name': 'alice', 'age': 31}, mode='insert-ignore')
    assert item.count(conditions={'name': 'alice'}) == 1

    found = item.find(conditions={'name': 'alice'})
    assert found is not None
    assert found['age'] == 30
    assert item.find(conditions={'name': 'nobody'}) is None
    found_raw = item.find(raw_sql="SELECT * FROM lian2_test_items WHERE name = 'alice'")
    assert found_raw is not None
    assert found_raw['name'] == 'alice'

    item.insert({'name': 'bob', 'age': 20})
    rows = item.select(offset=1, order_by='id')
    assert [r['name'] for r in rows] == ['bob']


def test_update_and_delete_require_conditions(clean):
    item = Item()
    alice_id = item.insert({'name': 'alice', 'age': 30})
    with pytest.raises(ValueError):
        item.update({'age': 1})
    with pytest.raises(ValueError):
        item.delete()
    assert item.update({'age': 31}, conditions={'name': 'alice'}) == 1
    assert item.get(alice_id)['age'] == 31
    assert item.delete(conditions={'name': 'alice'}) == 1
    assert item.count() == 0


def test_transaction_commit_and_rollback(clean):
    with transaction('main') as conn:
        cursor = conn.cursor()
        try:
            cursor.execute("INSERT INTO lian2_test_items (name, age) VALUES ('committed', 1)")
        finally:
            cursor.close()
    assert Item().count(conditions={'name': 'committed'}) == 1

    with pytest.raises(RuntimeError), transaction('main') as conn:
        cursor = conn.cursor()
        try:
            cursor.execute("INSERT INTO lian2_test_items (name, age) VALUES ('rolled-back', 2)")
        finally:
            cursor.close()
        raise RuntimeError('abort')
    assert Item().count(conditions={'name': 'rolled-back'}) == 0
