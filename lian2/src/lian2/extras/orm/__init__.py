"""Optional MySQL ORM and connection pool (``lian2[orm]``).

The implementation follows lian's fixed ORM: labelled connection pools,
identifier validation, escaping, parameterized statements, ``INSERT
IGNORE`` and transactions. Install the extra to pull in PyMySQL.
"""

from .db import (
    BASE,
    DEFAULT_CONFIG,
    ConnectionContext,
    ConnectionPool,
    ObjectNotFound,
    PooledConnection,
    PoolTimeout,
    TransactionContext,
    execute,
    init,
    query,
    transaction,
)
from .nodes import (
    SQLNode,
    SQLNodeTree,
    escaped_identifier,
    escaped_like,
    escaped_str,
    escaped_var,
    make_tree,
    validate_identifier,
)
from .statement import SQL

__all__ = [
    "BASE",
    "ConnectionContext",
    "ConnectionPool",
    "DEFAULT_CONFIG",
    "ObjectNotFound",
    "PoolTimeout",
    "PooledConnection",
    "SQL",
    "SQLNode",
    "SQLNodeTree",
    "TransactionContext",
    "escaped_identifier",
    "escaped_like",
    "escaped_str",
    "escaped_var",
    "execute",
    "init",
    "make_tree",
    "query",
    "transaction",
    "validate_identifier",
]
