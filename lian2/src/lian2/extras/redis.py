"""Redis wrapper for the optional ``lian2[redis]`` extra.

The wrapper keeps the useful parts of lian's Redis helper: a thread-safe
``instance()``, configurable TTL, atomic hash pops, paginated ``keys()``,
connection keyword pass-through and forwarding of unwrapped commands.
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Any

try:
    import redis
except ImportError as error:  # pragma: no cover - exercised without extras
    raise ImportError("install lian2[redis] to use lian2.extras.redis") from error

REDIS_HOST = "localhost"
REDIS_PORT = 6379
REDIS_DB = "0"
REDIS_CACHE_PERIOD: int | None = None
LOG = logging.getLogger(__name__)

_POP_HASH_SCRIPT = """
local keys = redis.call('HKEYS', KEYS[1])
if #keys == 0 then
    return nil
end
local value = redis.call('HGET', KEYS[1], keys[1])
redis.call('HDEL', KEYS[1], keys[1])
return value
"""


def _to_text(value: Any) -> Any:
    if isinstance(value, bytes):
        return value.decode("utf-8")
    return value


class StrictRedisWrapper(redis.Redis):
    def execute_command(self, *args: Any, **options: Any) -> Any:
        start_time = time.time()
        try:
            return super().execute_command(*args, **options)
        finally:
            time_cost = (time.time() - start_time) * 1000
            if time_cost > 50:
                command = args[0] if args else ""
                LOG.warning("redis slow: %s, cost: %f", command, time_cost)


class Redis:
    _instance_lock = threading.Lock()
    _instance: Redis | None = None

    def __init__(
        self,
        host: str = REDIS_HOST,
        port: int = REDIS_PORT,
        db: int | str = REDIS_DB,
        decode_responses: bool = True,
        cache_period: int | None = REDIS_CACHE_PERIOD,
        **kwargs: Any,
    ) -> None:
        self.redis = StrictRedisWrapper(host=host, port=port, db=int(db), decode_responses=decode_responses, **kwargs)
        self.cache_period = cache_period

    @staticmethod
    def instance(*args: Any, **kwargs: Any) -> Redis:
        instance = getattr(Redis, "_instance", None)
        if instance is None:
            with Redis._instance_lock:
                instance = getattr(Redis, "_instance", None)
                if instance is None:
                    instance = Redis(*args, **kwargs)
                    Redis._instance = instance
        return instance

    def __getattr__(self, name: str) -> Any:
        redis_obj = self.__dict__.get("redis")
        if redis_obj is None:
            raise AttributeError(name)
        return getattr(redis_obj, name)

    def get(self, key: str) -> Any:
        return self.redis.get(key)

    def lrange(self, name: str, start: int, end: int) -> Any:
        return self.redis.lrange(name, start, end)

    def delete(self, key: str) -> Any:
        return self.redis.delete(key)

    def set(self, key: str, value: Any, seconds: int | None = None) -> Any:
        if seconds is None:
            seconds = self.cache_period
        if seconds is None:
            return self.redis.set(key, value)
        return self.redis.set(key, value, ex=seconds)

    def set_no_expire(self, key: str, value: Any) -> Any:
        return self.redis.set(key, value)

    def set_list(self, key: str, value: Any, seconds: int | None = None, first_push: bool = True) -> None:
        pipe = self.redis.pipeline()
        if first_push:
            pipe.delete(key)
        for item in value:
            pipe.rpush(key, item)
        if seconds:
            pipe.expire(key, seconds)
        pipe.execute()
        pipe.reset()

    def get_list(self, key: str) -> list[Any]:
        result = self.redis.lrange(key, 0, -1)
        return [_to_text(item) for item in result] if result else []

    def push(self, key: str, value: Any) -> None:
        pipe = self.redis.pipeline()
        pipe.rpush(key, value)
        pipe.execute()
        pipe.reset()

    def hpop(self, name: str) -> Any:
        value = self.redis.eval(_POP_HASH_SCRIPT, 1, name)
        if value is None:
            return None
        return _to_text(value)

    def hset(self, name: str, key: str, value: Any) -> Any:
        return self.redis.hset(name, key, value)

    def keys(self, name: str) -> list[Any]:
        cursor = 0
        result: list[Any] = []
        while True:
            cursor, batch = self.redis.scan(cursor=cursor, match=name, count=1000)
            result.extend(batch)
            if int(cursor) == 0:
                break
        return result

    def mget(self, keys: Any, *args: Any) -> Any:
        return self.redis.mget(keys, *args)

    def hmget(self, name: str, keys: Any, *args: Any) -> Any:
        return self.redis.hmget(name, keys, *args)

    def gets(self, keys: Any, as_list: bool = False) -> list[Any]:
        if isinstance(keys, str):
            keys = self.keys(keys)
        pipe = self.redis.pipeline()
        for key in keys:
            if as_list:
                pipe.lrange(key, 0, -1)
            else:
                pipe.get(key)
        return pipe.execute()
