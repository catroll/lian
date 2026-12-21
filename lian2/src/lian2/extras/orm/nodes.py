"""Condition tree construction for the optional ORM extra.

Values are escaped and identifiers are validated before they reach a SQL
string. Conditions use ``[]`` for OR and ``()``/``{}`` for AND; keys may use
the ``__op`` suffix for comparisons, ``in``, ``between`` and LIKE helpers.
"""

from __future__ import annotations

import logging
import re
from typing import Any

try:
    import pymysql
    import pymysql.converters
except ImportError as error:  # pragma: no cover - exercised without extras
    raise ImportError("install lian2[orm] to use lian2.extras.orm") from error

LOG = logging.getLogger(__name__)
RE_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def validate_identifier(name: str) -> str:
    if not isinstance(name, str):
        raise TypeError(f"identifier must be a string, got {type(name)!r}")
    if not RE_IDENTIFIER.match(name):
        raise ValueError(f"invalid identifier: {name!r}")
    return name


def escaped_identifier(name: str) -> str:
    return validate_identifier(name)


def escaped_str(value: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"value must be a string, got {type(value)!r}")
    return pymysql.converters.escape_string(value)


def escaped_var(value: Any) -> str:
    return pymysql.converters.escape_item(value, "utf-8")


def escaped_like(value: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"value must be a string, got {type(value)!r}")
    escaped = value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return escaped_str(escaped)


class SQLNode:
    def __init__(self, key: str, value: Any) -> None:
        if not isinstance(key, str):
            raise TypeError(f"condition key must be a string, got {type(key)!r}")
        self.key_orig = key
        self.exp: str | None
        if value is None:
            self.key = key
            self.exp = "is_null"
            self.value: Any = True
        else:
            parts = key.split("__")
            if len(parts) == 2 and callable(getattr(self, "_exp_" + parts[1], None)):
                self.key, self.exp = parts
                self.value = value
            else:
                self.key = key
                if isinstance(value, (list, tuple, set)):
                    self.exp = "in"
                    self.value = list(value)
                else:
                    self.exp = None
                    self.value = value

    @property
    def escaped_value(self) -> str:
        return escaped_var(self.value)

    @property
    def escaped_key(self) -> str:
        return escaped_identifier(self.key)

    @property
    def escaped_value_str(self) -> str:
        return escaped_like(self.value)

    def _exp_nq(self) -> str:
        return f"`{self.escaped_key}` != {self.escaped_value}"

    def _exp_like(self) -> str:
        return f"`{self.escaped_key}` LIKE '%{self.escaped_value_str}%'"

    def _exp_not_like(self) -> str:
        return f"`{self.escaped_key}` NOT LIKE '%{self.escaped_value_str}%'"

    def _exp_startswith(self) -> str:
        return f"`{self.escaped_key}` LIKE '{self.escaped_value_str}%'"

    def _exp_not_startswith(self) -> str:
        return f"`{self.escaped_key}` NOT LIKE '{self.escaped_value_str}%'"

    def _exp_endswith(self) -> str:
        return f"`{self.escaped_key}` LIKE '%{self.escaped_value_str}'"

    def _exp_not_endswith(self) -> str:
        return f"`{self.escaped_key}` NOT LIKE '%{self.escaped_value_str}'"

    def _exp_lt(self) -> str:
        return f"`{self.escaped_key}` < {self.escaped_value}"

    def _exp_lte(self) -> str:
        return f"`{self.escaped_key}` <= {self.escaped_value}"

    def _exp_gt(self) -> str:
        return f"`{self.escaped_key}` > {self.escaped_value}"

    def _exp_gte(self) -> str:
        return f"`{self.escaped_key}` >= {self.escaped_value}"

    def _exp_in(self) -> str:
        values = list(self.value)
        if not values:
            return f"`{self.escaped_key}` IN (NULL)"
        return f"`{self.escaped_key}` IN ({', '.join(escaped_var(value) for value in values)})"

    def _exp_is_null(self) -> str:
        return f"`{self.escaped_key}` IS {'' if self.value else 'NOT '}NULL"

    def _exp_between(self) -> str:
        if not isinstance(self.value, (list, tuple)) or len(self.value) != 2:
            raise ValueError("between requires exactly two values")
        return f"`{self.escaped_key}` BETWEEN {escaped_var(self.value[0])} AND {escaped_var(self.value[1])}"

    def __str__(self) -> str:
        if self.exp:
            exp = getattr(self, "_exp_" + self.exp, None)
            if callable(exp):
                return exp()
        return f"`{self.escaped_key}` = {self.escaped_value}"


class SQLNodeTree:
    def __init__(self, nodes: list[Any], relation: str = "AND", reverse: bool = False) -> None:
        if relation not in ("AND", "OR"):
            raise ValueError(f"invalid relation: {relation!r}")
        self.relation = relation
        self.reverse = reverse
        self.nodes = nodes

    def __str__(self) -> str:
        if not self.nodes:
            return "1"
        template = "NOT (%s)" if self.reverse else "(%s)"
        join_str = f" {self.relation} "
        conditions = map(str, self.nodes)
        return template % join_str.join(conditions)


def make_tree(conditions: Any, logger: logging.Logger = LOG) -> str | SQLNodeTree:
    if not conditions:
        return SQLNodeTree([])
    if isinstance(conditions, str):
        return conditions
    if not isinstance(conditions, (tuple, list, dict)):
        raise ValueError(f"make_tree error: condition type must be tuple, list, or dict, got {type(conditions)}")
    if isinstance(conditions, dict):
        nodes = [SQLNode(key, value) for key, value in conditions.items()]
        return SQLNodeTree(nodes)
    reverse = conditions[0] == "NOT"
    if reverse:
        conditions = conditions[1:]
    relation = "AND" if isinstance(conditions, tuple) else "OR"
    return SQLNodeTree([make_tree(item) for item in conditions], relation=relation, reverse=reverse)
