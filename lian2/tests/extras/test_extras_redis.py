import os
import threading
from urllib.parse import urlparse

import pytest

pytest.importorskip("redis")

from lian2.extras.redis import Redis

REDIS_URL = os.environ.get("LIAN_TEST_REDIS_URL", "")

pytestmark = pytest.mark.skipif(not REDIS_URL, reason='LIAN_TEST_REDIS_URL is not set')


def _address():
    parsed = urlparse(REDIS_URL)
    return parsed.hostname or "localhost", parsed.port or 6379, int((parsed.path or "/0").lstrip("/") or 0)


@pytest.fixture
def client():
    host, port, db = _address()
    r = Redis(host=host, port=port, db=db)
    r.redis.flushdb()
    yield r
    r.redis.flushdb()
    r.redis.close()


def test_get_list_and_hpop_decode_values(client):
    client.set_list('list', ['a', '中文'])
    assert client.get_list('list') == ['a', '中文']
    client.hset('hash', 'k', 'v')
    assert client.hpop('hash') == 'v'
    assert client.hpop('hash') is None

    host, port, db = _address()
    raw = Redis(host=host, port=port, db=db, decode_responses=False)
    raw.set_list('raw-list', ['x'])
    raw.hset('raw-hash', 'k', 'v')
    assert raw.get_list('raw-list') == ['x']
    assert raw.hpop('raw-hash') == 'v'
    raw.redis.close()


def test_keys_scans_every_page(client):
    pipe = client.redis.pipeline()
    for i in range(1200):
        pipe.set(f"scan:{i}", i)
    pipe.execute()
    assert len(client.keys('scan:*')) == 1200


def test_gets_uses_an_isolated_pipeline(client):
    client.set('a', '1')
    client.set('b', '2')
    assert client.gets(['a', 'b']) == ['1', '2']
    assert client.gets(['a']) == ['1']


def test_hpop_is_atomic_across_threads(client):
    for i in range(50):
        client.hset("pop", f"k{i}", f"v{i}")
    results = []

    def worker():
        while True:
            value = client.hpop('pop')
            if value is None:
                return
            results.append(value)

    threads = [threading.Thread(target=worker) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert sorted(results) == sorted(f"v{i}" for i in range(50))


def test_instance_accepts_connection_arguments(client):
    host, port, db = _address()
    Redis._instance = None
    instance = None
    try:
        instance = Redis.instance(host=host, port=port, db=db, socket_timeout=1)
        kwargs = instance.redis.connection_pool.connection_kwargs
        assert kwargs["host"] == host
        assert kwargs["port"] == port
        assert kwargs["socket_timeout"] == 1
        assert Redis.instance() is instance
    finally:
        if instance is not None:
            instance.redis.close()
        Redis._instance = None


def test_set_does_not_expire_by_default(client):
    client.set('plain', 'v')
    assert client.redis.ttl('plain') == -1
    client.set('ttl', 'v', seconds=100)
    assert 0 < client.redis.ttl('ttl') <= 100

    host, port, db = _address()
    cached = Redis(host=host, port=port, db=db, cache_period=100)
    cached.set('cached', 'v')
    assert 0 < cached.redis.ttl('cached') <= 100
    cached.redis.close()


def test_set_list_first_push_false_appends(client):
    client.set_list('l', ['a', 'b'])
    client.set_list('l', ['c'], first_push=False)
    assert client.get_list('l') == ['a', 'b', 'c']
    client.set_list('l', ['z'])
    assert client.get_list('l') == ['z']


def test_unknown_commands_are_passed_through(client):
    client.set('k', 'v')
    assert client.exists('k') == 1
