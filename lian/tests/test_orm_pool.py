import gc

import pytest

from lian.orm import db
from lian.orm.db import ConnectionPool
from lian.orm.db import PooledConnection
from lian.orm.db import PooledConnection as _Pooled
from lian.orm.db import PoolTimeout


class FakeCursor(object):
    def __init__(self, fail=False):
        self.fail = fail
        self.description = None
        self.lastrowid = 7
        self.closed = False

    def execute(self, sql, args=None):
        if self.fail or 'FAIL' in sql:
            raise RuntimeError('sql failed')
        return 1

    def fetchall(self):
        return [{'x': 1}]

    def close(self):
        self.closed = True


class FakeConnection(object):
    def __init__(self, fail=False):
        self.fail = fail
        self.pings = 0
        self.closed = False
        self.commits = 0
        self.rollbacks = 0

    def ping(self):
        self.pings += 1

    def close(self):
        self.closed = True

    def cursor(self):
        return FakeCursor(self.fail)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


@pytest.fixture(autouse=True)
def reset_pool():
    ConnectionPool.reset()
    yield
    ConnectionPool.reset()


def make_pool(max_connections=1, **extra):
    config = {'main': {'host': 'localhost', 'MaxConnections': max_connections}}
    config['main'].update(extra)
    ConnectionPool.init(config)
    pool = ConnectionPool()
    ConnectionPool._instance = pool
    return pool


def test_pool_is_lazy_and_release_is_idempotent(monkeypatch):
    pool = make_pool()
    created = []

    def connect(label):
        conn = FakeConnection()
        created.append(conn)
        return conn

    monkeypatch.setattr(pool, 'connect', connect)
    assert pool._idle['main'] == []
    conn = pool.acquire('main')
    assert created == [conn]
    assert pool.is_connection_using(conn, 'main')
    assert pool.release(conn, 'main') is True
    assert pool.release(conn, 'main') is False
    assert not pool.is_connection_using(conn, 'main')


def test_wrapper_destructor_does_not_release(monkeypatch):
    pool = make_pool()
    monkeypatch.setattr(pool, 'connect', lambda label: FakeConnection())
    conn = pool.acquire('main')
    wrapper = PooledConnection(pool, 'main', conn)
    del wrapper
    gc.collect()
    assert pool.is_connection_using(conn, 'main')


def test_acquire_times_out_when_pool_is_exhausted(monkeypatch):
    pool = make_pool(max_connections=1)
    monkeypatch.setattr(pool, 'connect', lambda label: FakeConnection())
    conn = pool.acquire('main')
    with pytest.raises(PoolTimeout):
        pool.acquire('main', timeout=0.05)
    pool.release(conn, 'main')
    assert pool.acquire('main', timeout=0.05) is conn


def test_connect_retries_are_bounded(monkeypatch):
    pool = make_pool(ConnectRetries=2, ConnectRetryInterval=0)
    calls = []

    def fail(**kwargs):
        calls.append(kwargs)
        raise RuntimeError('connection refused')

    monkeypatch.setattr(db.pymysql, 'connect', fail)
    with pytest.raises(RuntimeError, match='connection refused'):
        pool.connect('main')
    assert len(calls) == 2


def test_execute_defaults_to_commit_and_rolls_back_on_error(monkeypatch):
    pool = make_pool(AcquireTimeout=None)
    conn = FakeConnection()
    monkeypatch.setattr(pool, 'connect', lambda label: conn)
    result = db.execute('INSERT INTO t VALUES (1)', db_label='main')
    assert result['rowcount'] == 1
    assert conn.commits == 1
    assert pool._idle['main'] == [conn]

    with pytest.raises(RuntimeError):
        db.execute('FAIL', db_label='main')
    assert conn.rollbacks >= 1
    assert pool._idle['main'] == [conn]


def test_query_passes_parameters_and_returns_rows(monkeypatch):
    pool = make_pool(AcquireTimeout=None)
    conn = FakeConnection()
    monkeypatch.setattr(pool, 'connect', lambda label: conn)
    result = db.query('SELECT * FROM t WHERE id = %s', (3,), db_label='main')
    assert result['rows'] == [{'x': 1}]


def test_slow_sql_threshold_is_one_second(monkeypatch, caplog):
    pool = make_pool(AcquireTimeout=None)
    monkeypatch.setattr(pool, 'connect', lambda label: FakeConnection())
    times = iter([100.0, 102.0])

    class FakeTime(object):
        def time(self):
            return next(times)

    monkeypatch.setattr(db, 'time', FakeTime())
    with caplog.at_level('WARNING', logger='lian.orm.db'):
        db.execute('SELECT 1', db_label='main')
    assert any('slow sql' in record.message for record in caplog.records)


def test_find_runs_one_select_and_honours_raw_sql():
    calls = []

    class Dummy(db.BASE):
        def __init__(self):
            pass

        def select(self, *args, **kwargs):
            calls.append((args, kwargs))
            return [{'id': 1}]

        def count(self, *args, **kwargs):
            raise AssertionError('find must not run count')

    row = Dummy().find(raw_sql='SELECT 1', offset=2)
    assert row == {'id': 1}
    assert len(calls) == 1
    assert calls[0][1]['raw_sql'] == 'SELECT 1'
    assert calls[0][1]['offset'] == 2


def test_transaction_commits_and_rolls_back(monkeypatch):
    pool = make_pool(AcquireTimeout=None)
    conn = FakeConnection()
    monkeypatch.setattr(pool, 'connect', lambda label: conn)
    with db.transaction('main'):
        pass
    assert conn.commits == 1
    with pytest.raises(RuntimeError):
        with db.transaction('main'):
            raise RuntimeError('boom')
    assert conn.rollbacks == 1


def test_sql_literals_are_not_logged(monkeypatch, caplog):
    pool = make_pool(AcquireTimeout=None)
    monkeypatch.setattr(pool, 'connect', lambda label: FakeConnection())
    with caplog.at_level('DEBUG'):
        db.execute("INSERT INTO t VALUES ('secret-value')", db_label='main')
    assert 'secret-value' not in caplog.text
