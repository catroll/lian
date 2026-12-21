"""SQL statement construction for the optional ORM extra."""

from __future__ import annotations

import logging
import re
from collections.abc import Mapping, Sequence
from functools import cached_property
from typing import Any

from .nodes import escaped_identifier, escaped_var, make_tree, validate_identifier

LOG = logging.getLogger(__name__)
SET_OPS = ("ADD",)
RE_SET_OP = re.compile(rf"^({'|'.join(SET_OPS)}):(.+)$")


def _set_sql(values: Mapping[str, Any]) -> str:
    def _set_v(key: str, value: Any) -> str:
        match = RE_SET_OP.search(key)
        if match:
            op, new_key = match.groups()
            new_key = escaped_identifier(new_key)
            if op == "ADD":
                return f"`{new_key}` = `{new_key}` + {escaped_var(value)}"
        key = escaped_identifier(key)
        return f"`{key}` = {escaped_var(value)}"

    return ", ".join(_set_v(key, value) for key, value in values.items())


FUNCS = ("SUM", "MAX", "MIN")
RE_FUNC = re.compile(rf"^({'|'.join(FUNCS)}):(.+)$")


def _fields_sql(fields: Sequence[Any] | None, select_mode: bool = False) -> str | None:
    def _sql_func(field: Any) -> str:
        if not isinstance(field, str):
            raise TypeError(f"field must be a string, got {type(field)!r}")
        match = RE_FUNC.search(field)
        if match:
            func, field = match.groups()
            return f"{func}(`{escaped_identifier(field)}`)"
        if field.startswith("*"):
            rest = field[1:]
            if not rest:
                return "*"
            return f"DISTINCT `{escaped_identifier(rest)}`"
        return f"`{escaped_identifier(field)}`"

    def _inner(field: Any) -> str:
        if select_mode and isinstance(field, tuple):
            if len(field) != 2 or not isinstance(field[0], str) or not isinstance(field[1], str):
                raise ValueError(f"field alias must be a pair of strings: {field!r}")
            return f"{_sql_func(field[0])} AS `{escaped_identifier(field[1])}`"
        return _sql_func(field)

    if isinstance(fields, (tuple, list)) and fields:
        return ", ".join(_inner(field) for field in fields)
    return None


class SQL:
    def __init__(self, table: str, database: str | None = None, logger: logging.Logger | None = None) -> None:
        self.database = validate_identifier(database) if database else None
        self.table = validate_identifier(table)
        self.logger = logger or LOG

    @cached_property
    def sql_table(self) -> str:
        if self.database:
            return f"`{escaped_identifier(self.database)}`.`{escaped_identifier(self.table)}`"
        return f"`{escaped_identifier(self.table)}`"

    def select(
        self,
        fields: Sequence[Any] | None = None,
        conditions: Any = None,
        limit: int | None = None,
        offset: int | None = None,
        order_by: str | Sequence[str] | None = None,
        group_by: str | Sequence[str] | None = None,
    ) -> str:
        fields_str = _fields_sql(fields, select_mode=True) or "*"
        conditions_sql = make_tree(conditions, self.logger)
        sql = f"SELECT {fields_str} FROM {self.sql_table} WHERE {conditions_sql}"

        if isinstance(group_by, (tuple, list, str)) and group_by:
            if isinstance(group_by, str):
                group_by = [group_by]
            sql += " GROUP BY " + ", ".join(f"`{escaped_identifier(field)}`" for field in group_by)

        if isinstance(order_by, str):
            order_by = [order_by]
        elif isinstance(order_by, (tuple, list)):
            order_by = list(order_by)
        else:
            order_by = []
        order_sql = []
        for item in order_by:
            if not isinstance(item, str) or not item:
                raise ValueError(f"order_by entries must be non-empty strings: {item!r}")
            item = f"`{escaped_identifier(item[1:])}` DESC" if item.startswith("-") else f"`{escaped_identifier(item)}`"
            order_sql.append(item)
        if order_sql:
            sql += " ORDER BY " + ", ".join(order_sql)

        if isinstance(limit, int):
            sql += f" LIMIT {limit}"
        if isinstance(offset, int):
            if not isinstance(limit, int):
                sql += " LIMIT 18446744073709551615"
            sql += f" OFFSET {offset}"
        return sql

    def insert(
        self,
        values: Mapping[str, Any] | Sequence[Any],
        fields: Sequence[str] | None = None,
        mode: str = "insert",
        update: Mapping[str, Any] | str | None = None,
        conditions: Any = None,
    ) -> str:
        if isinstance(values, dict):
            fields = list(values.keys())
            value_list = [values[field] for field in fields]
        else:
            if fields is None or len(values) != len(fields):
                raise ValueError("values and fields must have the same length")
            value_list = list(values)
        values_str = ", ".join(escaped_var(value) for value in value_list)

        if mode in ("insert", "insert-ignore"):
            prefix = "INSERT IGNORE" if mode == "insert-ignore" else "INSERT"
            sql = f"{prefix} INTO {self.sql_table} ({_fields_sql(fields)}) VALUES ({values_str})"
            if update:
                sql += " ON DUPLICATE KEY UPDATE " + (update if isinstance(update, str) else _set_sql(update))
        elif mode == "replace":
            sql = f"REPLACE INTO {self.sql_table} ({_fields_sql(fields)}) VALUES ({values_str})"
        elif mode == "insert-not-exists":
            if not conditions:
                raise ValueError("insert(mode insert-not-exists): conditions are required")
            conditions_sql = make_tree(conditions, self.logger)
            sql = (
                f"INSERT INTO {self.sql_table} ({_fields_sql(fields)}) "
                f"SELECT * FROM (SELECT {values_str}) AS tmp "
                f"WHERE NOT EXISTS (SELECT 1 FROM {self.sql_table} WHERE {conditions_sql}) LIMIT 1"
            )
        else:
            raise ValueError(f"error insert mode: {mode}")
        return sql

    def insert_many(
        self,
        fields: Sequence[str],
        values_list: Sequence[Sequence[Any]],
        update_fields: Sequence[str] | None = None,
        ignore: bool = False,
    ) -> str:
        rows = []
        for values in values_list:
            if len(values) != len(fields):
                raise ValueError("values and fields must have the same length")
            rows.append(", ".join(escaped_var(value) for value in values))
        prefix = "INSERT IGNORE" if ignore else "INSERT"
        sql = f"{prefix} INTO {self.sql_table} ({_fields_sql(fields)}) VALUES ({'), ('.join(rows)})"
        if update_fields:
            sql += " ON DUPLICATE KEY UPDATE " + ", ".join(f"`{escaped_identifier(field)}` = VALUES(`{escaped_identifier(field)}`)" for field in update_fields)
        return sql

    def update(self, values: Mapping[str, Any], conditions: Any = None) -> str:
        if not conditions:
            raise ValueError("update requires conditions")
        conditions_sql = make_tree(conditions, self.logger)
        return f"UPDATE {self.sql_table} SET {_set_sql(values)} WHERE {conditions_sql}"

    def count(self, conditions: Any = None) -> str:
        conditions_sql = make_tree(conditions, self.logger)
        return f"SELECT COUNT(1) FROM {self.sql_table} WHERE {conditions_sql}"

    def delete(self, conditions: Any = None) -> str:
        if not conditions:
            raise ValueError("delete requires conditions")
        conditions_sql = make_tree(conditions, self.logger)
        return f"DELETE FROM {self.sql_table} WHERE {conditions_sql}"
