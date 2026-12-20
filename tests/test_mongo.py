import logging
from types import SimpleNamespace

import pytest
from bson.objectid import ObjectId
from tornado.concurrent import Future
from tornado.ioloop import IOLoop

import motor.motor_tornado
from lian import mongo


def resolved(value):
    future = Future()
    future.set_result(value)
    return future


class FakeCollection(object):
    def __init__(self, doc=None, fail=False):
        self.doc = doc
        self.fail = fail
        self.delete_filters = []
        self.find_calls = 0

    def delete_one(self, filter):
        if self.fail:
            raise RuntimeError('delete failed')
        self.delete_filters.append(filter)
        return resolved(SimpleNamespace(deleted_count=1))

    def find_one_and_delete(self, filter):
        self.find_calls += 1
        return resolved(self.doc)


class FakeDatabase(object):
    def __init__(self, collections):
        self.collections = collections

    def __getitem__(self, name):
        return self.collections[name]


class FakeClient(object):
    def __init__(self, collections):
        self.collections = collections
        self.admin = SimpleNamespace(command=lambda name: resolved({'ok': 1}))

    def __getitem__(self, name):
        return FakeDatabase(self.collections[name])


@pytest.fixture(autouse=True)
def clean_dbs():
    saved = dict(mongo.DBS)
    mongo.DBS.clear()
    yield
    mongo.DBS.clear()
    mongo.DBS.update(saved)


def run_sync(factory):
    return IOLoop.current().run_sync(factory)


def test_get_client_caches_and_sets_timeouts(monkeypatch):
    created = []

    class FakeMotorClient(object):
        def __init__(self, *args, **kwargs):
            created.append((args, kwargs))

    monkeypatch.setattr(motor.motor_tornado, 'MotorClient', FakeMotorClient)
    mongo.DBS['main'] = {'args': ('mongodb://localhost',), 'kwargs': {}}
    first = mongo.MongoClient.get_client('main')
    second = mongo.MongoClient.get_client('main')
    assert first is second
    assert len(created) == 1
    kwargs = created[0][1]
    assert kwargs['connectTimeoutMS'] == 3000
    assert kwargs['socketTimeoutMS'] == 3000


def test_get_client_rejects_unknown_name():
    with pytest.raises(Exception):
        mongo.MongoClient.get_client('missing')


def test_delete_uses_delete_one():
    collection = FakeCollection()
    mongo.DBS['main'] = {'args': (), 'kwargs': {}, '_conn': FakeClient({'db': {'col': collection}})}
    oid = str(ObjectId())
    assert run_sync(lambda: mongo.MongoClient().delete('main', 'db', 'col', oid)) is True
    assert collection.delete_filters == [{'_id': ObjectId(oid)}]


def test_delete_returns_false_on_error():
    collection = FakeCollection(fail=True)
    mongo.DBS['main'] = {'args': (), 'kwargs': {}, '_conn': FakeClient({'db': {'col': collection}})}
    assert run_sync(lambda: mongo.MongoClient().delete('main', 'db', 'col', str(ObjectId()))) is False


def test_delete_sync_uses_delete_one():
    collection = FakeCollection()
    mongo.DBS['main'] = {'args': (), 'kwargs': {}, '_conn': FakeClient({'db': {'col': collection}})}
    oid = str(ObjectId())
    assert mongo.MongoClient().delete_sync('main', 'db', 'col', oid) is True
    assert collection.delete_filters == [{'_id': ObjectId(oid)}]


def test_read_fail_returns_first_document_and_does_not_overwrite():
    oid1 = ObjectId()
    oid2 = ObjectId()
    first = FakeCollection(doc={'_id': oid1, 'which': 1})
    second = FakeCollection(doc={'_id': oid2, 'which': 2})
    mongo.DBS['first'] = {'args': (), 'kwargs': {}, '_conn': FakeClient({'db': {'col': first}})}
    mongo.DBS['second'] = {'args': (), 'kwargs': {}, '_conn': FakeClient({'db': {'col': second}})}
    result = run_sync(lambda: mongo.MongoClient().read_fail('db', 'col'))
    assert result == {'_id': str(oid1), 'which': 1}
    assert first.find_calls == 1
    assert second.find_calls == 0


def test_read_fail_uses_passed_collection_names():
    collection = FakeCollection(doc=None)
    mongo.DBS['main'] = {'args': (), 'kwargs': {}, '_conn': FakeClient({'other': {'thing': collection}})}
    assert run_sync(lambda: mongo.MongoClient().read_fail('other', 'thing')) is None
    assert collection.find_calls == 1


def test_ping():
    mongo.DBS['main'] = {'args': (), 'kwargs': {}, '_conn': FakeClient({})}
    assert run_sync(lambda: mongo.MongoClient().ping('main')) is True
