"""MySQL connection pool and lightweight ORM for the optional ORM extra.

This is the fixed lian ORM ported to Python 3.12 with type hints. It keeps
the useful behaviour of the original: multiple labelled databases, routing
by table/action, lazy connections, a bounded pool, parameterized
statements, ``INSERT IGNORE`` and a transaction context manager.
"""

from __future__ import annotations

import contextlib
import copy
import inspect
import logging
import threading
import time
import uuid
from typing import Any, Literal

try:
    import pymysql
    import pymysql.cursors
except ImportError as error:  # pragma: no cover - exercised without extras
    raise ImportError("install lian2[orm] to use lian2.extras.orm") from error

from lian2.naming import camel2underline

from . import statement

DEFAULT_DB = "default"
DEFAULT_CONNECTIONS = 5
DEFAULT_ACQUIRE_TIMEOUT = 30.0
DEFAULT_CONNECT_RETRIES = 3
DEFAULT_CONNECT_RETRY_INTERVAL = 0.5
SLOW_SQL_SECONDS = 1.0
DEFAULT_CONFIG: dict[str, Any] = {
    "host": "localhost",
    "user": "root",
    "charset": "utf8mb4",
    "cursorclass": pymysql.cursors.DictCursor,
    "MaxConnections": DEFAULT_CONNECTIONS,
}
LOGGER_NAME = "lian2.extras.orm.db"
LOG = logging.getLogger(LOGGER_NAME)
VALID_DB_PARAMS = [name for name in inspect.signature(pymysql.connections.Connection.__init__).parameters if name != "self"]


class PoolTimeout(Exception):
    """Raised when no connection becomes free within the acquire timeout."""


class PooledConnection:
    def __init__(self, pool: ConnectionPool, db_label: str, connection: Any) -> None:
        self._connection = connection
        self._db_label = db_label
        self._pool = pool
        self.logger = pool.get_logger(db_label)

    def close(self) -> None:
        if self._connection is not None:
            self._pool.release(self._connection, self._db_label)
            self._connection = None

    def __getattr__(self, name: str) -> Any:
        return getattr(self._connection, name)


def init(config: dict[str, dict[str, Any]]) -> None:
    ConnectionPool.init(config)


class ConnectionPool:
    _instance_lock = threading.Lock()
    _instance: ConnectionPool | None = None
    _config: dict[str, dict[str, Any]] = {}
    _config_grouped: dict[str, list[str]] = {}
    logger: logging.Logger | None = None
    default_db = DEFAULT_DB

    @classmethod
    def init(cls, config: dict[str, dict[str, Any]]) -> None:
        if not cls.logger:
            cls.logger = LOG
        cls.logger.debug("ConnectionPool.init")
        if cls.is_inited():
            raise RuntimeError("ConnectionPool inited already")
        if not isinstance(config, dict):
            raise TypeError("config must be a dict")
        for db_label, db_config in config.items():
            if not isinstance(db_label, str) or not isinstance(db_config, dict):
                raise TypeError("database labels must be strings and configs dicts")
            db_config = dict(db_config)
            if db_config.get("disabled", False):
                cls.logger.info("%s: disabled", db_label)
                continue
            db_config.update({key: copy.deepcopy(value) for key, value in DEFAULT_CONFIG.items() if key not in db_config})
            db_config["db_label"] = db_label
            if "database" not in db_config:
                db_config["database"] = db_config.get("db", db_label)
            cls._config[db_label] = db_config
            cls._config_grouped.setdefault(db_config["database"], []).append(db_label)
        if cls.default_db not in cls._config:
            db_labels = list(cls._config)
            if not db_labels:
                raise RuntimeError("ConnectionPool needs at least one enabled database")
            cls.default_db = db_labels[0]
            cls.logger.debug("All databases: %r", db_labels)
            cls.logger.info("The database config has not DEFAULT_DB, choose %s as default database", cls.default_db)

    @classmethod
    def is_inited(cls) -> bool:
        return bool(cls._config)

    @classmethod
    def ensure_inited(cls) -> None:
        if not cls.is_inited():
            raise RuntimeError("ConnectionPool need initialize")

    @classmethod
    def reset(cls) -> None:
        instance = cls._instance
        if instance is not None:
            instance.close_all()
        cls._instance = None
        cls._config = {}
        cls._config_grouped = {}
        cls.default_db = DEFAULT_DB

    @classmethod
    def real_db(cls, db_label: str | None = None) -> str:
        if not db_label or db_label == DEFAULT_DB:
            return cls.default_db
        return db_label

    @classmethod
    def db_labels(cls, db_name: str) -> list[str]:
        return cls._config_grouped.get(db_name, [])

    @classmethod
    def set_logger(cls, logger: logging.Logger) -> None:
        cls.logger = logger

    @classmethod
    def get_config(cls, db_label: str | None = None) -> dict[str, Any]:
        return cls._config[cls.real_db(db_label)]

    def get_logger(self, db_label: str | None = None) -> logging.Logger:
        return self._loggers.get(self.real_db(db_label), self.logger or LOG)

    def __init__(self) -> None:
        self.ensure_inited()
        assert self.logger is not None
        self.logger.info("init")
        self._condition = threading.Condition(threading.RLock())
        self._idle: dict[str, list[Any]] = {}
        self._using: dict[str, list[Any]] = {}
        self._building: dict[str, int] = {}
        self._max: dict[str, int] = {}
        self._loggers: dict[str, logging.Logger] = {}
        for db_label in self._config:
            db_config = self.get_config(db_label)
            logger = db_config.get("Logger") or logging.getLogger(f"{LOGGER_NAME}:{db_label}")
            if not isinstance(logger, logging.Logger):
                raise TypeError(f"param logger of db config error: {logger!r}")
            self._loggers[db_label] = logger
            max_connections = db_config.get("MaxConnections", DEFAULT_CONNECTIONS)
            if not isinstance(max_connections, int) or max_connections <= 0:
                raise ValueError(f"MaxConnections must be a positive integer: {max_connections!r}")
            self._idle[db_label] = []
            self._using[db_label] = []
            self._building[db_label] = 0
            self._max[db_label] = max_connections

    def close_all(self) -> None:
        for connections in self._idle.values():
            for connection in connections:
                with contextlib.suppress(Exception):
                    connection.close()
            connections.clear()

    def get_queue_status(self, db_label: str | None) -> str:
        db_label = self.real_db(db_label)
        with self._condition:
            return (
                f"queue of {db_label} size: {len(self._idle[db_label])} + " f"{len(self._using[db_label])} + {self._building[db_label]} / {self._max[db_label]}"
            )

    @staticmethod
    def _remove_identity(connections: list[Any], target: Any) -> bool:
        for index, connection in enumerate(connections):
            if connection is target:
                del connections[index]
                return True
        return False

    def is_connection_using(self, connection: Any, db_label: str | None = None) -> bool:
        if db_label is None:
            return any(self.is_connection_using(connection, label) for label in self._config)
        db_label = self.real_db(db_label)
        with self._condition:
            return any(item is connection for item in self._using[db_label])

    def build_connection(self, db_label: str) -> None:
        """Pre-create one connection if the pool has room for it."""
        logger = self.get_logger(db_label)
        db_label = self.real_db(db_label)
        with self._condition:
            total = len(self._idle[db_label]) + len(self._using[db_label]) + self._building[db_label]
            if total >= self._max[db_label]:
                return
            self._building[db_label] += 1
        try:
            connection = self.connect(db_label)
        except Exception:
            with self._condition:
                self._building[db_label] -= 1
                self._condition.notify_all()
            raise
        with self._condition:
            self._building[db_label] -= 1
            self._idle[db_label].append(connection)
            self._condition.notify_all()
        logger.debug("after build connection, %s", self.get_queue_status(db_label))

    @classmethod
    def instance(cls) -> ConnectionPool:
        cls.ensure_inited()
        if cls._instance is None:
            with cls._instance_lock:
                if cls._instance is None:
                    cls._instance = cls()
        return cls._instance

    def connect(self, db_label: str) -> Any:
        logger = self.get_logger(db_label)
        self.ensure_inited()
        db_label = self.real_db(db_label)
        config = self.get_config(db_label)
        masked = copy.deepcopy(config)
        if "passwd" in masked:
            masked["passwd"] = "*" * 6
        if "password" in masked:
            masked["password"] = "*" * 6
        logger.debug("connecting database: %r", masked)

        retries = config.get("ConnectRetries", DEFAULT_CONNECT_RETRIES)
        if not isinstance(retries, int) or retries < 1:
            retries = 1
        interval = config.get("ConnectRetryInterval", DEFAULT_CONNECT_RETRY_INTERVAL)
        last_error: Exception = RuntimeError("connection failed")
        for attempt in range(1, retries + 1):
            try:
                params = {key: value for key, value in config.items() if key in VALID_DB_PARAMS}
                connection = pymysql.connect(**params)
                logger.debug("ping...")
                connection.ping()
                logger.info("database connected")
                return connection
            except Exception as error:
                last_error = error
                logger.warning("connect failed (attempt %s/%s): %s", attempt, retries, error)
                if attempt < retries:
                    time.sleep(interval * (2 ** (attempt - 1)))
        raise last_error

    def acquire(self, db_label: str | None, timeout: float | None = None) -> Any:
        logger = self.get_logger(db_label)
        self.ensure_inited()
        db_label = self.real_db(db_label)
        if timeout is None:
            timeout = self.get_config(db_label).get("AcquireTimeout", DEFAULT_ACQUIRE_TIMEOUT)
        deadline = None if timeout is None else time.time() + timeout
        logger.debug("acquire connection at %s", db_label)
        while True:
            connection: Any = None
            reserve = False
            with self._condition:
                while True:
                    if self._idle[db_label]:
                        connection = self._idle[db_label].pop()
                        self._using[db_label].append(connection)
                        break
                    total = len(self._using[db_label]) + self._building[db_label]
                    if total < self._max[db_label]:
                        self._building[db_label] += 1
                        reserve = True
                        break
                    if deadline is not None:
                        remaining = deadline - time.time()
                        if remaining <= 0:
                            raise PoolTimeout(f"no connection available for {db_label}")
                        self._condition.wait(remaining)
                    else:
                        self._condition.wait()
            if reserve:
                try:
                    new_connection = self.connect(db_label)
                except Exception:
                    with self._condition:
                        self._building[db_label] -= 1
                        self._condition.notify_all()
                    raise
                with self._condition:
                    self._building[db_label] -= 1
                    self._using[db_label].append(new_connection)
                    self._condition.notify_all()
                logger.debug("after acquire connection, %s", self.get_queue_status(db_label))
                return new_connection
            try:
                logger.debug("ping...")
                connection.ping()
            except Exception as error:
                logger.warning("connection error, discarding it: %s", error)
                try:
                    connection.close()
                except Exception as close_error:
                    logger.debug("close failed: %s", close_error)
                with self._condition:
                    self._remove_identity(self._using[db_label], connection)
                    self._condition.notify_all()
                continue
            logger.debug("after acquire connection, %s", self.get_queue_status(db_label))
            return connection

    def release(self, connection: Any, db_label: str | None) -> bool:
        logger = self.get_logger(db_label)
        self.ensure_inited()
        db_label = self.real_db(db_label)
        with self._condition:
            using = self._using[db_label]
            if not self._remove_identity(using, connection):
                logger.warning("The connection is not in use, ignore release... (using: %d)", len(using))
                return False
            self._idle[db_label].append(connection)
            self._condition.notify_all()
        logger.debug("after release connection, %s", self.get_queue_status(db_label))
        return True


class ConnectionContext:
    def __init__(self, db_label: str | None) -> None:
        self.db_label = db_label
        self.connection: Any = None

    def __enter__(self) -> PooledConnection:
        pool = ConnectionPool.instance()
        self.connection = pool.acquire(self.db_label)
        return PooledConnection(pool, self.db_label or "", self.connection)

    def __exit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> Literal[False]:
        pool = ConnectionPool.instance()
        if self.connection is not None:
            if exc_type is not None:
                try:
                    self.connection.rollback()
                except Exception:
                    pool.get_logger(self.db_label).exception("rollback failed")
            pool.release(self.connection, self.db_label or "")
            self.connection = None
        return False


class TransactionContext:
    """Run several statements on one connection and commit or roll back."""

    def __init__(self, db_label: str | None = None) -> None:
        self.db_label = db_label
        self.connection: Any = None
        self.pool: ConnectionPool | None = None

    def __enter__(self) -> Any:
        self.pool = ConnectionPool.instance()
        self.connection = self.pool.acquire(self.db_label)
        return self.connection

    def __exit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> Literal[False]:
        assert self.pool is not None
        try:
            if exc_type is None:
                self.connection.commit()
            else:
                self.connection.rollback()
        finally:
            self.pool.release(self.connection, self.db_label or "")
            self.connection = None
        return False


def transaction(db_label: str | None = None) -> TransactionContext:
    return TransactionContext(db_label)


def _execute(sql: str, args: Any = None, need_return: bool = False, auto_commit: bool = True, db_label: str | None = None) -> dict[str, Any]:
    with ConnectionContext(db_label) as connection:
        query_uuid = uuid.uuid1()
        connection.logger.debug("[%s] db %s: sql execute start...", query_uuid, db_label)
        cursor = None
        started_at = time.time()
        try:
            cursor = connection.cursor()
            rowcount = cursor.execute(sql) if args is None else cursor.execute(sql, args)
            result: dict[str, Any] = {"rows": cursor.fetchall() if need_return else None}
            result.update(
                {
                    "conn": connection,
                    "rowcount": rowcount,
                    "description": cursor.description,
                    "lastrowid": cursor.lastrowid,
                }
            )
            if auto_commit:
                connection.commit()
            else:
                connection.rollback()
            return result
        except Exception as error:
            try:
                connection.rollback()
            except Exception:
                connection.logger.exception("[%s] db_label %s: rollback failed", query_uuid, db_label)
            connection.logger.exception("[%s] db_label %s: %s", query_uuid, db_label, error)
            raise
        finally:
            time_cost = time.time() - started_at
            if time_cost > SLOW_SQL_SECONDS:
                connection.logger.warning("[%s] slow sql, cost: %f", query_uuid, time_cost)
            else:
                connection.logger.debug("[%s] cost: %f", query_uuid, time_cost)
            if cursor:
                cursor.close()
            connection.logger.debug("[%s] db_label %s: sql execute over...", query_uuid, db_label)


def execute(sql: str, args: Any = None, auto_commit: bool = True, db_label: str | None = None) -> dict[str, Any]:
    return _execute(sql, args=args, need_return=False, auto_commit=auto_commit, db_label=db_label)


def query(sql: str, args: Any = None, auto_commit: bool = True, db_label: str | None = None) -> dict[str, Any]:
    return _execute(sql, args=args, need_return=True, auto_commit=auto_commit, db_label=db_label)


class ObjectNotFound(Exception):
    pass


class BASE:
    __database__ = DEFAULT_DB
    __table__ = ""
    __pk__ = "id"
    __fields__: tuple[str, ...] = ()

    def __init__(self) -> None:
        pool = ConnectionPool.instance()
        if self.__database__ == DEFAULT_DB:
            self.database_name: str = pool.get_config(pool.default_db)["database"]
        else:
            self.database_name = self.__database__
        self.logger = pool.logger or LOG
        self.sql = statement.SQL(self.table_name, database=self.database_name, logger=self.logger)

    @property
    def table_name(self) -> str:
        if self.__class__ is BASE:
            raise NotImplementedError
        if self.__table__:
            return self.__table__
        return camel2underline(self.__class__.__name__)

    @property
    def full_table_name(self) -> str:
        return f"{self.database_name}.{self.table_name}"

    def get_logger(self, db_label: str | None) -> logging.Logger:
        return ConnectionPool.instance().get_logger(db_label)

    def get(self, pk: Any, key: str | None = None) -> dict[str, Any]:
        if not key:
            key = self.__pk__
        rows = self.select(conditions={key: pk})
        if not rows:
            raise ObjectNotFound(f"{self.full_table_name} #{pk}")
        return rows[0]

    def select(
        self,
        fields: Any = None,
        conditions: Any = None,
        limit: int | None = None,
        offset: int | None = None,
        order_by: Any = None,
        group_by: Any = None,
        raw_sql: str | None = None,
        flag: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        if not flag:
            flag = {"table": self.table_name, "action": "select"}
        sql = raw_sql or self.sql.select(fields, conditions, limit, offset, order_by, group_by)
        result = query(sql, db_label=self.strategy(flag))
        return result["rows"] if result else []

    def find(
        self,
        fields: Any = None,
        conditions: Any = None,
        offset: int | None = None,
        order_by: Any = None,
        raw_sql: str | None = None,
    ) -> dict[str, Any] | None:
        rows = self.select(fields, conditions, limit=1, offset=offset, order_by=order_by, raw_sql=raw_sql)
        return rows[0] if rows else None

    def insert(
        self,
        values: Any,
        fields: Any = None,
        mode: str = "insert",
        update: Any = None,
        conditions: Any = None,
        refetch: bool = False,
        flag: dict[str, Any] | None = None,
    ) -> Any:
        if not fields:
            fields = self.__fields__
        if not flag:
            flag = {"table": self.table_name, "action": "insert"}
        db_label = self.strategy(flag)
        sql = self.sql.insert(values, fields=fields, mode=mode, update=update, conditions=conditions)
        result = execute(sql, auto_commit=True, db_label=db_label)
        return self.get(result["lastrowid"]) if refetch else result["lastrowid"]

    def insert_many(
        self,
        fields: Any,
        values_list: Any,
        update_fields: Any = None,
        ignore: bool = False,
        flag: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if not fields:
            fields = self.__fields__
        if not flag:
            flag = {"table": self.table_name, "action": "insert"}
        db_label = self.strategy(flag)
        logger = self.get_logger(db_label)
        sql = self.sql.insert_many(fields, values_list, update_fields, ignore=ignore)
        result = execute(sql, auto_commit=True, db_label=db_label)
        expected_rows = len(values_list)
        if result["rowcount"] != expected_rows:
            logger.warning("insert %s rows (excepted: %s)", result["rowcount"], expected_rows)
        return result

    def update(self, values: Any, conditions: Any = None, flag: dict[str, Any] | None = None) -> int:
        if not conditions:
            raise ValueError("update requires conditions")
        if not flag:
            flag = {"table": self.table_name, "action": "update"}
        db_label = self.strategy(flag)
        sql = self.sql.update(values, conditions=conditions)
        result = execute(sql, auto_commit=True, db_label=db_label)
        return result["rowcount"]

    def count(self, conditions: Any = None, flag: dict[str, Any] | None = None) -> int:
        if not flag:
            flag = {"table": self.table_name, "action": "count"}
        db_label = self.strategy(flag)
        sql = self.sql.count(conditions)
        result = query(sql, db_label=db_label)
        return result["rows"][0]["COUNT(1)"] if result else 0

    def delete(self, conditions: Any = None, flag: dict[str, Any] | None = None) -> int:
        if not conditions:
            raise ValueError("delete requires conditions")
        if not flag:
            flag = {"table": self.table_name, "action": "delete"}
        db_label = self.strategy(flag)
        sql = self.sql.delete(conditions)
        result = execute(sql, auto_commit=True, db_label=db_label)
        return result["rowcount"]

    def strategy(self, flag: dict[str, Any] | None = None) -> str:
        pool = ConnectionPool.instance()
        chosen = None
        db_labels = pool.db_labels(self.database_name)
        if not db_labels:
            raise RuntimeError(f"no config is available for {self.database_name}")
        if not flag:
            return db_labels[0]
        for db_label in db_labels:
            config = pool.get_config(db_label)
            tables = config.get("tables", None)
            if tables and flag["table"] not in tables:
                self.logger.debug("%s: denied by table restriction: %r, %r", db_label, flag["table"], tables)
                continue
            actions = config.get("actions", None)
            if actions and flag["action"] not in actions:
                self.logger.debug("%s: denied by action restriction: %r, %r", db_label, flag["action"], actions)
                continue
            chosen = db_label
            break
        if not chosen:
            raise RuntimeError(f"no config matched for {self.database_name}")
        self.logger.debug("choose %s", chosen)
        return chosen
