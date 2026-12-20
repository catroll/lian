# -*- coding: utf-8 -*-

"""
DB Connection

host=None, user=None, password="",
database=None, port=0, unix_socket=None,
charset='', sql_mode=None,
read_default_file=None, conv=None, use_unicode=None,
client_flag=0, cursorclass=Cursor, init_command=None,
connect_timeout=10, ssl=None, read_default_group=None,
compress=None, named_pipe=None,
autocommit=False, db=None, passwd=None, local_infile=False,
max_allowed_packet=16*1024*1024, defer_connect=False,
auth_plugin_map=None, read_timeout=None, write_timeout=None,
bind_address=None, binary_prefix=False, program_name=None,
server_public_key=None
"""

from __future__ import absolute_import, print_function

import copy
import inspect
import logging
import threading
import time
import uuid

import pymysql

from lian.orm import statement
from lian.utils.naming import camel2underline

DEFAULT_DB = 'default'
DEFAULT_CONNECTIONS = 5
DEFAULT_ACQUIRE_TIMEOUT = 30
DEFAULT_CONNECT_RETRIES = 3
DEFAULT_CONNECT_RETRY_INTERVAL = 0.5
SLOW_SQL_SECONDS = 1
DEFAULT_CONFIG = {
    'host': 'localhost',
    'user': 'root',
    'charset': 'utf8mb4',
    'cursorclass': pymysql.cursors.DictCursor,
    'MaxConnections': DEFAULT_CONNECTIONS,
}
LOGGER_NAME = 'lian.orm.db'
LOG = logging.getLogger(LOGGER_NAME)
VALID_DB_PARAMS = inspect.getargs(pymysql.connections.Connection.__init__.__code__).args[1:]


class PoolTimeout(Exception):
    pass


class PooledConnection(object):
    """连接"""

    def __init__(self, pool, db_label, connection):
        self._connection = connection
        self._db_label = db_label
        self._pool = pool
        self.logger = pool.get_logger(db_label)

    def close(self):
        if self._connection is not None:
            self._pool.release(self._connection, self._db_label)
            self._connection = None

    def __getattr__(self, name):
        # All other members are the same.
        return getattr(self._connection, name)


def init(config):
    ConnectionPool.init(config)


class ConnectionPool(object):
    """连接池"""
    _instance_lock = threading.Lock()
    _instance = None

    _config = {}
    _config_grouped = {}
    logger = None
    default_db = DEFAULT_DB

    @classmethod
    def init(cls, config):
        if not cls.logger:
            cls.logger = LOG
        cls.logger.debug('ConnectionPool.init')
        if cls.is_inited():
            raise Exception('ConnectionPool inited already')

        assert isinstance(config, dict)
        for db_label, db_config in config.items():
            assert isinstance(db_label, str)
            assert isinstance(db_config, dict)
            db_config = dict(db_config)
            if db_config.get('disabled', False):
                cls.logger.info('%s: disabled', db_label)
                continue
            db_config.update({k: copy.deepcopy(v) for k, v in DEFAULT_CONFIG.items() if k not in db_config})
            db_config['db_label'] = db_label
            if 'database' not in db_config:
                db_config['database'] = db_config.get('db', db_label)
            cls._config[db_label] = db_config
            cls._config_grouped.setdefault(db_config['database'], []).append(db_label)

        if cls.default_db not in cls._config:
            db_labels = list(cls._config.keys())
            cls.default_db = db_labels[0]
            cls.logger.debug('All databases: %r', db_labels)
            cls.logger.info('The database config has not DEFAULT_DB, choose %s as default database', cls.default_db)

    @classmethod
    def is_inited(cls):
        return cls._config != {}

    @classmethod
    def ensure_inited(cls):
        if not cls.is_inited():
            raise Exception('ConnectionPool need initialize')

    @classmethod
    def reset(cls):
        instance = getattr(cls, '_instance', None)
        if instance is not None:
            instance.close_all()
        cls._instance = None
        cls._config = {}
        cls._config_grouped = {}
        cls.default_db = DEFAULT_DB

    @classmethod
    def real_db(cls, db_label=None):
        if not db_label or db_label == DEFAULT_DB:
            db_label = cls.default_db
        return db_label

    @classmethod
    def db_labels(cls, db_name):
        return cls._config_grouped.get(db_name, [])

    @classmethod
    def set_logger(cls, logger):
        cls.logger = logger

    @classmethod
    def get_config(cls, db_label=None):
        return cls._config[cls.real_db(db_label)]

    def get_logger(self, db_label=None):
        return self._loggers.get(self.real_db(db_label), self.logger)

    def __init__(self):
        self.ensure_inited()
        self.logger.info('init')

        self._condition = threading.Condition(threading.RLock())
        self._idle = {}
        self._using = {}
        self._building = {}
        self._max = {}
        self._loggers = {}

        for db_label in self._config:
            db_config = self.get_config(db_label)

            logger = db_config.get('Logger') or logging.getLogger('%s:%s' % (LOGGER_NAME, db_label))
            assert isinstance(logger, logging.Logger), 'param logger of db config error: %r' % logger
            self._loggers[db_label] = logger

            _max_connections = db_config.get('MaxConnections', DEFAULT_CONNECTIONS)
            assert isinstance(_max_connections, int) and _max_connections > 0

            self._idle[db_label] = []
            self._using[db_label] = []
            self._building[db_label] = 0
            self._max[db_label] = _max_connections

    def close_all(self):
        if not hasattr(self, '_condition'):
            return
        with self._condition:
            for connections in self._idle.values():
                for conn in connections:
                    try:
                        conn.close()
                    except Exception:
                        pass
                del connections[:]

    def get_queue_status(self, db_label):
        db_label = self.real_db(db_label)
        with self._condition:
            return 'queue of %s size: %s + %s + %s / %s' % (
                db_label, len(self._idle[db_label]), len(self._using[db_label]),
                self._building[db_label], self._max[db_label])

    def _remove_identity(self, connections, target):
        for index, conn in enumerate(connections):
            if conn is target:
                del connections[index]
                return True
        return False

    def is_connection_using(self, conn, db_label=None):
        if db_label is None:
            return any((self.is_connection_using(conn, label) for label in self._config))
        db_label = self.real_db(db_label)
        with self._condition:
            return any((item is conn for item in self._using[db_label]))

    def build_connection(self, db_label):
        """Pre-create one connection if the pool has room for it."""
        logger = self.get_logger(db_label)
        db_label = self.real_db(db_label)
        with self._condition:
            total = len(self._idle[db_label]) + len(self._using[db_label]) + self._building[db_label]
            if total >= self._max[db_label]:
                return
            self._building[db_label] += 1
        try:
            conn = self.connect(db_label)
        except Exception:
            with self._condition:
                self._building[db_label] -= 1
                self._condition.notify_all()
            raise
        with self._condition:
            self._building[db_label] -= 1
            self._idle[db_label].append(conn)
            self._condition.notify_all()
        logger.debug('after build connection, %s', self.get_queue_status(db_label))

    @classmethod
    def instance(cls):
        cls.ensure_inited()
        if getattr(cls, '_instance', None) is None:
            with cls._instance_lock:
                if getattr(cls, '_instance', None) is None:
                    cls._instance = cls()
        return cls._instance

    def connect(self, db_label):
        logger = self.get_logger(db_label)
        self.ensure_inited()

        db_label = self.real_db(db_label)
        config = self.get_config(db_label)
        _config = copy.deepcopy(config)
        if 'passwd' in _config:
            _config['passwd'] = '*' * 6
        if 'password' in _config:
            _config['password'] = '*' * 6
        logger.debug('connecting database: %r', _config)

        retries = config.get('ConnectRetries', DEFAULT_CONNECT_RETRIES)
        if not isinstance(retries, int) or retries < 1:
            retries = 1
        interval = config.get('ConnectRetryInterval', DEFAULT_CONNECT_RETRY_INTERVAL)
        last_error = None
        for attempt in range(1, retries + 1):
            try:
                params = {k: v for k, v in config.items() if k in VALID_DB_PARAMS}
                conn = pymysql.connect(**params)
                logger.debug('ping...')
                conn.ping()
                logger.info('database connected')
                return conn
            except Exception as e:
                last_error = e
                logger.warning('connect failed (attempt %s/%s): %s', attempt, retries, e)
                if attempt < retries:
                    time.sleep(interval * (2 ** (attempt - 1)))
        raise last_error

    def acquire(self, db_label, timeout=None):
        logger = self.get_logger(db_label)
        self.ensure_inited()

        db_label = self.real_db(db_label)
        if timeout is None:
            timeout = self.get_config(db_label).get('AcquireTimeout', DEFAULT_ACQUIRE_TIMEOUT)
        deadline = None if timeout is None else time.time() + timeout
        logger.debug('acquire connection at %s', db_label)

        while True:
            conn = None
            reserve = False
            with self._condition:
                while True:
                    if self._idle[db_label]:
                        conn = self._idle[db_label].pop()
                        self._using[db_label].append(conn)
                        break
                    total = len(self._using[db_label]) + self._building[db_label]
                    if total < self._max[db_label]:
                        self._building[db_label] += 1
                        reserve = True
                        break
                    if deadline is not None:
                        remaining = deadline - time.time()
                        if remaining <= 0:
                            raise PoolTimeout('no connection available for %s' % db_label)
                        self._condition.wait(remaining)
                    else:
                        self._condition.wait()

            if reserve:
                try:
                    new_conn = self.connect(db_label)
                except Exception:
                    with self._condition:
                        self._building[db_label] -= 1
                        self._condition.notify_all()
                    raise
                with self._condition:
                    self._building[db_label] -= 1
                    self._using[db_label].append(new_conn)
                    self._condition.notify_all()
                logger.debug('after acquire connection, %s', self.get_queue_status(db_label))
                return new_conn

            try:
                logger.debug('ping...')
                conn.ping()
            except Exception as e:
                logger.warning('connection error, discarding it: %s', e)
                try:
                    conn.close()
                except Exception as close_error:
                    logger.debug('close failed: %s', close_error)
                with self._condition:
                    self._remove_identity(self._using[db_label], conn)
                    self._condition.notify_all()
                continue
            logger.debug('after acquire connection, %s', self.get_queue_status(db_label))
            return conn

    def release(self, conn, db_label):
        logger = self.get_logger(db_label)
        self.ensure_inited()

        db_label = self.real_db(db_label)
        with self._condition:
            using = self._using[db_label]
            if not self._remove_identity(using, conn):
                logger.warning('The connection is not in use, ignore release... (using: %d)', len(using))
                return False
            self._idle[db_label].append(conn)
            self._condition.notify_all()
        logger.debug('after release connection, %s', self.get_queue_status(db_label))
        return True


class ConnectionContext:
    def __init__(self, db_label):
        self.db_label = db_label
        self.connection = None  # pymysql.Connection

    def __enter__(self):
        pool = ConnectionPool.instance()
        self.connection = pool.acquire(self.db_label)
        return PooledConnection(pool, self.db_label, self.connection)

    def __exit__(self, exc_type, exc_value, traceback):
        pool = ConnectionPool.instance()
        if self.connection is not None:
            if exc_type is not None:
                try:
                    self.connection.rollback()
                except Exception:
                    pool.get_logger(self.db_label).exception('rollback failed')
            pool.release(self.connection, self.db_label)
            self.connection = None
        return False


class TransactionContext:
    """Run several statements on one connection and commit or roll back."""

    def __init__(self, db_label=None):
        self.db_label = db_label
        self.connection = None
        self.pool = None

    def __enter__(self):
        self.pool = ConnectionPool.instance()
        self.connection = self.pool.acquire(self.db_label)
        return self.connection

    def __exit__(self, exc_type, exc_value, traceback):
        try:
            if exc_type is None:
                self.connection.commit()
            else:
                self.connection.rollback()
        finally:
            self.pool.release(self.connection, self.db_label)
            self.connection = None
        return False


def transaction(db_label=None):
    return TransactionContext(db_label)


def _execute(sql, args=None, need_return=False, auto_commit=True, db_label=None):
    """Execute SQL

    :param sql:
    :param args: optional parameters for a parameterized statement
    :param need_return:
    :param auto_commit:
    :param db_label:
    :return:
    """
    with ConnectionContext(db_label) as conn:
        query_uuid = uuid.uuid1()
        conn.logger.debug('[%s] db %s: sql execute start...', query_uuid, db_label)
        cur = None
        started_at = time.time()
        try:
            cur = conn.cursor()
            if args is None:
                rowcount = cur.execute(sql)
            else:
                rowcount = cur.execute(sql, args)

            if need_return:
                result = {'rows': cur.fetchall()}
            else:
                result = {'rows': None}

            result.update({
                'conn': conn,
                'rowcount': rowcount,
                'description': cur.description,
                'lastrowid': cur.lastrowid,
            })
            if auto_commit:
                conn.commit()
            else:
                conn.rollback()
            return result
        except Exception as e:
            try:
                conn.rollback()
            except Exception:
                conn.logger.exception('[%s] db_label %s: rollback failed', query_uuid, db_label)
            conn.logger.exception('[%s] db_label %s: %s', query_uuid, db_label, e)
            raise
        finally:
            time_cost = time.time() - started_at
            if time_cost > SLOW_SQL_SECONDS:
                conn.logger.warning('[%s] slow sql, cost: %f', query_uuid, time_cost)
            else:
                conn.logger.debug('[%s] cost: %f', query_uuid, time_cost)
            if cur:
                conn.logger.debug('[%s] close cursor...', query_uuid)
                cur.close()
            conn.logger.debug('[%s] db_label %s: sql execute over...', query_uuid, db_label)


def execute(sql, args=None, auto_commit=True, db_label=None):
    return _execute(sql, args=args, need_return=False, auto_commit=auto_commit, db_label=db_label)


def query(sql, args=None, auto_commit=True, db_label=None):
    return _execute(sql, args=args, need_return=True, auto_commit=auto_commit, db_label=db_label)


class ObjectNotFound(Exception):
    pass


class BASE(object):
    __database__ = DEFAULT_DB  # 真实的数据库名称或 default
    __table__ = ''  # 表名
    __pk__ = 'id'  # 主键
    __fields__ = tuple()

    def __init__(self):
        pool = ConnectionPool.instance()
        if self.__database__ == DEFAULT_DB:
            self.database_name = pool.get_config(pool.default_db)['database']
        else:
            self.database_name = self.__database__
        self.logger = pool.logger
        self.sql = statement.SQL(self.table_name, database=self.database_name, logger=self.logger)

    @property
    def table_name(self):
        if self.__class__ is BASE:
            raise NotImplementedError
        if self.__table__:
            return self.__table__
        return camel2underline(self.__class__.__name__)

    @property
    def full_table_name(self):
        return '%s.%s' % (self.database_name, self.table_name)

    def get_logger(self, db_label):
        pool = ConnectionPool.instance()
        return pool.get_logger(db_label)

    def get(self, pk, key=None):
        if not key:
            key = self.__pk__
        rows = self.select(conditions={key: pk})
        if not rows:
            raise ObjectNotFound('%s #%s' % (self.full_table_name, pk))
        return rows[0]

    def select(self, fields=None, conditions=None, limit=None, offset=None, order_by=None, group_by=None, raw_sql=None, flag=None):
        if not flag:
            flag = {'table': self.table_name, 'action': 'select'}
        sql = raw_sql or self.sql.select(fields, conditions, limit, offset, order_by, group_by)
        result = query(sql, db_label=self.strategy(flag))
        return result['rows'] if result else []

    def find(self, fields=None, conditions=None, offset=None, order_by=None, raw_sql=None):
        rows = self.select(fields, conditions, limit=1, offset=offset, order_by=order_by, raw_sql=raw_sql)
        return rows[0] if rows else None

    def insert(self, values, fields=None, mode='insert',
               update=None,  # mode = update
               conditions=None,  # mode = insert-not-exists
               refetch=False,
               flag=None):
        if not fields:
            fields = self.__fields__
        if not flag:
            flag = {'table': self.table_name, 'action': 'insert'}
        db_label = self.strategy(flag)
        sql = self.sql.insert(values, fields=fields, mode=mode, update=update, conditions=conditions)
        result = execute(sql, auto_commit=True, db_label=db_label)
        return self.get(result['lastrowid']) if refetch else result['lastrowid']

    def insert_many(self, fields, values_list, update_fields=None, ignore=False, flag=None):
        if not fields:
            fields = self.__fields__
        if not flag:
            flag = {'table': self.table_name, 'action': 'insert'}
        db_label = self.strategy(flag)
        logger = self.get_logger(db_label)
        sql = self.sql.insert_many(fields, values_list, update_fields, ignore=ignore)
        result = execute(sql, auto_commit=True, db_label=db_label)
        excepted_rows = len(values_list)
        if result['rowcount'] != excepted_rows:
            logger.warning('insert %s rows (excepted: %s)', result['rowcount'], excepted_rows)
        return result

    def update(self, values, conditions=None, flag=None):
        if not conditions:
            raise ValueError('update requires conditions')
        if not flag:
            flag = {'table': self.table_name, 'action': 'update'}
        db_label = self.strategy(flag)
        sql = self.sql.update(values, conditions=conditions)
        result = execute(sql, auto_commit=True, db_label=db_label)
        return result['rowcount']  # 影响行数

    def count(self, conditions=None, flag=None):
        if not flag:
            flag = {'table': self.table_name, 'action': 'count'}
        db_label = self.strategy(flag)
        sql = self.sql.count(conditions)
        result = query(sql, db_label=db_label)
        return result['rows'][0]['COUNT(1)'] if result else 0

    def delete(self, conditions=None, flag=None):
        if not conditions:
            raise ValueError('delete requires conditions')
        if not flag:
            flag = {'table': self.table_name, 'action': 'delete'}
        db_label = self.strategy(flag)
        sql = self.sql.delete(conditions)
        result = execute(sql, auto_commit=True, db_label=db_label)
        return result['rowcount']  # 影响行数

    def strategy(self, flag=None):
        pool = ConnectionPool.instance()
        chosen = None
        db_labels = pool.db_labels(self.database_name)
        assert db_labels, 'no config is availabled for %s' % self.database_name
        if not flag:
            return db_labels[0]
        for db_label in db_labels:
            config = pool.get_config(db_label)
            tables = config.get('tables', None)
            if tables and flag['table'] not in tables:
                self.logger.debug('%s: denied by table restriction: %r, %r',
                                  db_label, flag['table'], tables)
                continue
            actions = config.get('actions', None)
            if actions and flag['action'] not in actions:
                self.logger.debug('%s: denied by action restriction: %r, %r',
                                  db_label, flag['action'], actions)
                continue
            chosen = db_label
            break
        assert chosen, 'no config matched for %s' % self.database_name
        self.logger.debug('choose %s', chosen)
        return chosen
