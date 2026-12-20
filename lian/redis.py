# -*- coding: utf-8 -*-

from __future__ import absolute_import, print_function

import logging
import threading
import time

import redis

REDIS_HOST = 'localhost'
REDIS_PORT = 6379
REDIS_DB = '0'
REDIS_CACHE_PERIOD = None

__all__ = 'Redis',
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


def _to_text(value):
    if isinstance(value, bytes):
        return value.decode('utf-8')
    return value


class StrictRedisWrapper(redis.StrictRedis):
    def execute_command(self, *args, **options):
        start_time = time.time()
        try:
            return super(StrictRedisWrapper, self).execute_command(*args, **options)
        finally:
            time_cost = (time.time() - start_time) * 1000
            if time_cost > 50:
                command = args[0] if args else ''
                LOG.warning('redis slow: %s, cost: %f', command, time_cost)


class Redis(object):
    _instance_lock = threading.Lock()

    def __init__(self, host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB,
                 decode_responses=True, cache_period=REDIS_CACHE_PERIOD, **kwargs):
        self.redis = StrictRedisWrapper(
            host=host, port=port, db=db, decode_responses=decode_responses, **kwargs)
        self.cache_period = cache_period

    @staticmethod
    def instance(*args, **kwargs):
        if getattr(Redis, '_instance', None) is None:
            with Redis._instance_lock:
                if getattr(Redis, '_instance', None) is None:
                    Redis._instance = Redis(*args, **kwargs)
        return Redis._instance

    def __getattr__(self, name):
        redis_obj = self.__dict__.get('redis')
        if redis_obj is None:
            raise AttributeError(name)
        return getattr(redis_obj, name)

    def get(self, key):
        return self.redis.get(key)

    def lrange(self, name, start, end):
        return self.redis.lrange(name, start, end)

    def delete(self, key):
        return self.redis.delete(key)

    def set(self, key, value, seconds=None):
        if seconds is None:
            seconds = self.cache_period
        if seconds is None:
            return self.redis.set(key, value)
        return self.redis.set(key, value, ex=seconds)

    def set_no_expire(self, key, value):
        return self.redis.set(key, value)

    def set_list(self, key, value, seconds=None, first_push=True):
        pipe = self.redis.pipeline()
        if first_push:
            pipe.delete(key)
        for item in value:
            pipe.rpush(key, item)
        if seconds:
            pipe.expire(key, seconds)
        pipe.execute()
        pipe.reset()

    def get_list(self, key):
        res = self.redis.lrange(key, 0, -1)
        return [_to_text(i) for i in res] if res else []

    def push(self, key, value):
        pipe = self.redis.pipeline()
        pipe.rpush(key, value)
        pipe.execute()
        pipe.reset()

    def hpop(self, name):
        value = self.redis.eval(_POP_HASH_SCRIPT, 1, name)
        if value is None:
            return None
        return _to_text(value)

    def hset(self, name, key, value):
        self.redis.hset(name, key, value)

    def keys(self, name):
        cursor = 0
        result = []
        while True:
            cursor, batch = self.redis.scan(cursor=cursor, match=name, count=1000)
            result.extend(batch)
            if int(cursor) == 0:
                break
        return result

    def mget(self, keys, *args):
        return self.redis.mget(keys, *args)

    def hmget(self, name, keys, *args):
        return self.redis.hmget(name, keys, *args)

    def gets(self, keys, as_list=False):
        if isinstance(keys, str):
            keys = self.keys(keys)
        pipe = self.redis.pipeline()
        for key in keys:
            if as_list:
                pipe.lrange(key, 0, -1)
            else:
                pipe.get(key)
        return pipe.execute()
