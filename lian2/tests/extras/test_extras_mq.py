import logging
import time
from types import SimpleNamespace

import pytest

pytest.importorskip("pika")

from lian2.extras import mq


class FakeChannel:
    def __init__(self, owner):
        self.owner = owner
        self.is_open = True
        self.declared = []

    def queue_declare(self, queue, durable):
        self.declared.append((queue, durable))

    def basic_publish(self, exchange, routing_key, body, properties):
        if self.owner.fail_times > 0:
            self.owner.fail_times -= 1
            raise RuntimeError('publish failed')
        self.owner.published.append(body)

    def close(self):
        self.is_open = False


class FakeConnection:
    def __init__(self, owner):
        self.owner = owner
        self.is_open = True
        self.closed = False

    def channel(self):
        return FakeChannel(self.owner)

    def close(self):
        self.closed = True
        self.is_open = False


class FakePika:
    def __init__(self, published=None, fail_times=0, connect_error=None):
        self.published = [] if published is None else published
        self.fail_times = fail_times
        self.connect_error = connect_error
        self.params = []
        self.connections = []

    def ConnectionParameters(self, **kwargs):
        self.params.append(kwargs)
        return SimpleNamespace(**kwargs)

    def BlockingConnection(self, params):
        if self.connect_error is not None:
            raise self.connect_error
        conn = FakeConnection(self)
        self.connections.append(conn)
        return conn

    def BasicProperties(self, **kwargs):
        return SimpleNamespace(**kwargs)


def wait_for(predicate, timeout=2.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return predicate()


def test_produce_publishes_and_shut_down_stops_thread(monkeypatch):
    fake = FakePika()
    monkeypatch.setattr(mq, 'pika', fake)
    instance = mq.MQInstance({'host': 'localhost'}, 'queue')
    instance.connect()
    assert fake.params[0]['heartbeat'] == 30
    instance.produce('a')
    instance.produce('b')
    thread = instance._thread
    assert thread is not None
    assert thread.daemon is True
    assert wait_for(lambda: fake.published == ['a', 'b'])
    assert instance.shut_down(timeout=5) is True
    assert thread.is_alive() is False
    assert instance._channel is None
    assert instance._connection is None
    assert fake.published == ['a', 'b']


def test_no_heartbeat_messages_and_low_latency(monkeypatch):
    fake = FakePika()
    monkeypatch.setattr(mq, 'pika', fake)
    instance = mq.MQInstance({'host': 'localhost'}, 'queue')
    instance.connect()
    started = time.time()
    instance.produce('a')
    assert wait_for(lambda: fake.published == ['a'])
    assert time.time() - started < 1.0
    time.sleep(0.3)
    assert fake.published == ['a']
    assert instance.shut_down(timeout=5) is True


def test_local_queue_is_bounded(monkeypatch):
    fake = FakePika()
    monkeypatch.setattr(mq, 'pika', fake)
    instance = mq.MQInstance({'host': 'localhost'}, 'queue', max_queue_size=1)
    instance.message_queue.put('a')
    with pytest.raises(mq.MQQueueFull):
        instance.produce('b')


def test_reconnect_does_not_swallow_errors(monkeypatch):
    fake = FakePika(connect_error=RuntimeError('broker down'))
    monkeypatch.setattr(mq, 'pika', fake)
    instance = mq.MQInstance({'host': 'localhost'}, 'queue')
    with pytest.raises(RuntimeError, match='broker down'):
        instance.reconnect()


def test_close_clears_handles_and_checks_is_open(monkeypatch):
    fake = FakePika()
    monkeypatch.setattr(mq, 'pika', fake)
    instance = mq.MQInstance({'host': 'localhost'}, 'queue')
    instance.connect()
    channel = instance._channel
    connection = instance._connection
    channel.is_open = False
    instance.close()
    assert instance._channel is None
    assert instance._connection is None
    assert connection.closed is True


def test_publish_failure_recovers_without_log_spam(monkeypatch, caplog):
    fake = FakePika(fail_times=1)
    monkeypatch.setattr(mq, 'pika', fake)
    monkeypatch.setattr(mq.time, 'sleep', lambda seconds: None)
    instance = mq.MQInstance({'host': 'localhost'}, 'queue', retry_interval=0)
    instance.connect()
    with caplog.at_level('WARNING'):
        instance.produce('a')
        assert wait_for(lambda: fake.published == ['a'])
        assert instance.shut_down(timeout=5) is True
    warnings = [r for r in caplog.records if r.levelno >= logging.WARNING and 'MQ publish failed' in r.message]
    assert len(warnings) <= 1
