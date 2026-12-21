import logging

import pytest

pytest.importorskip("pymongo")

from pymongo import monitoring

from lian2.extras import mongo_monitoring


def _counts():
    listeners = monitoring._LISTENERS
    return (
        len(listeners.command_listeners),
        len(listeners.server_listeners),
        len(listeners.server_heartbeat_listeners),
        len(listeners.topology_listeners),
    )


@pytest.fixture(autouse=True)
def clean_registry():
    mongo_monitoring.unregister()
    yield
    mongo_monitoring.unregister()


def test_register_is_idempotent_and_unregister_removes_listeners():
    before = _counts()
    logger = logging.getLogger('test.mongo.monitoring')
    mongo_monitoring.register(logger)
    after_first = _counts()
    assert after_first == tuple(count + 1 for count in before)
    mongo_monitoring.register(logger)
    assert _counts() == after_first
    mongo_monitoring.unregister()
    assert _counts() == before
