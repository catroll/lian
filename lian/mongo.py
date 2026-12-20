# -*- coding: utf-8-*-

"""
MongoDB wrapper

database
collection => table
document   => row
field

client.get_database() : name, codec_options, read_preference, write_concern
                        if no name, return default database
"""

import logging

import motor
from bson.objectid import ObjectId
from tornado import gen

DBS = {}  # 'name': {}

LOG = logging.getLogger(__name__)
DEFAULT_TIMEOUT_MS = 3000


class MongoClient(object):
    def __init__(self, logger=None):
        self.logger = logger or LOG

    @staticmethod
    def get_client(name):
        if name not in DBS:
            raise Exception('Get a wrong MongoDB configuration name')

        config = DBS.get(name)
        if 'args' not in config or not isinstance(config['args'], tuple) \
                or 'kwargs' not in config or not isinstance(config['kwargs'], dict):
            raise Exception('Get a wrong MongoDB configuration name')

        if not config.get('_conn'):
            kwargs = dict(config['kwargs'])
            kwargs.setdefault('connectTimeoutMS', DEFAULT_TIMEOUT_MS)
            kwargs.setdefault('socketTimeoutMS', DEFAULT_TIMEOUT_MS)
            config['_conn'] = motor.motor_tornado.MotorClient(*config['args'], **kwargs)
        return config['_conn']

    @gen.coroutine
    def ping(self, name):
        client = self.get_client(name)
        yield client.admin.command('ping')
        raise gen.Return(True)

    @gen.coroutine
    def delete(self, name, db, col, _id):
        client = self.get_client(name)
        try:
            yield client[db][col].delete_one({'_id': ObjectId(_id)})
        except Exception as e:
            self.logger.exception('Delete document from mongo failed [%s,%s,%s,%s]: %s', name, db, col, _id, e)
            raise gen.Return(False)
        raise gen.Return(True)

    def delete_sync(self, name, db, col, _id):
        client = self.get_client(name)
        try:
            from tornado.ioloop import IOLoop
            IOLoop.current().run_sync(
                lambda: client[db][col].delete_one({'_id': ObjectId(_id)}))
        except Exception as e:
            self.logger.exception(e)
            return False
        return True

    @gen.coroutine
    def read_fail(self, db, col):
        for name in list(DBS):
            client = self.get_client(name)
            res = None
            try:
                res = yield client[db][col].find_one_and_delete({})
            except Exception as e:
                self.logger.exception(e)
                continue
            if res is not None:
                res['_id'] = str(res['_id'])
                raise gen.Return(res)
        raise gen.Return(None)
