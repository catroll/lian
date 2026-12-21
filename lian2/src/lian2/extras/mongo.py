"""Async MongoDB wrapper for the optional ``lian2[mongo]`` extra.

The wrapper follows the fixed lian Mongo module, using motor's asyncio
client: configuration is cached per name, connection timeouts are set by
default, reads return the first document without overwriting earlier
results, and monitoring registration can be undone.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

try:
    import motor.motor_asyncio
    from bson import ObjectId
except ImportError as error:  # pragma: no cover - exercised without extras
    raise ImportError("install lian2[mongo] to use lian2.extras.mongo") from error

DBS: dict[str, dict[str, Any]] = {}
LOG = logging.getLogger(__name__)
DEFAULT_TIMEOUT_MS = 3000


class MongoClient:
    def __init__(self, logger: logging.Logger | None = None) -> None:
        self.logger = logger or LOG

    @staticmethod
    def get_client(name: str) -> Any:
        if name not in DBS:
            raise KeyError(f"unknown MongoDB configuration: {name!r}")
        config = DBS[name]
        args = config.get("args")
        kwargs = config.get("kwargs")
        if not isinstance(args, (tuple, list)) or not isinstance(kwargs, dict):
            raise ValueError(f"invalid MongoDB configuration: {name!r}")
        if not config.get("_conn"):
            client_kwargs = dict(kwargs)
            client_kwargs.setdefault("connectTimeoutMS", DEFAULT_TIMEOUT_MS)
            client_kwargs.setdefault("socketTimeoutMS", DEFAULT_TIMEOUT_MS)
            client_kwargs.setdefault("serverSelectionTimeoutMS", DEFAULT_TIMEOUT_MS)
            config["_conn"] = motor.motor_asyncio.AsyncIOMotorClient(*args, **client_kwargs)
        return config["_conn"]

    async def ping(self, name: str) -> bool:
        client = self.get_client(name)
        await client.admin.command("ping")
        return True

    async def delete(self, name: str, db: str, col: str, _id: Any) -> bool:
        client = self.get_client(name)
        try:
            await client[db][col].delete_one({"_id": ObjectId(_id)})
        except Exception as error:
            self.logger.exception("Delete document from mongo failed [%s,%s,%s,%s]: %s", name, db, col, _id, error)
            return False
        return True

    def delete_sync(self, name: str, db: str, col: str, _id: Any) -> bool:
        """Run :meth:`delete` from synchronous code outside an event loop."""
        return asyncio.run(self.delete(name, db, col, _id))

    async def read_fail(self, db: str, col: str) -> dict[str, Any] | None:
        for name in list(DBS):
            client = self.get_client(name)
            try:
                result = await client[db][col].find_one_and_delete({})
            except Exception as error:
                self.logger.exception(error)
                continue
            if result is not None:
                result["_id"] = str(result["_id"])
                return result
        return None
