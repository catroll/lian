# -*- coding: utf-8 -*-

"""
Thread-local context.

The original implementation depended on tornado.stack_context, which was
removed in Tornado 6.2. This version keeps the same context-manager API and
adds ThreadContext.set() for replacing the current thread's data at once.
"""

import threading

import six


def global_context(**kwargs):
    return ThreadContext(**kwargs)


class ThreadContextMetaclass(type):
    _state = threading.local()

    @property
    def data(cls):
        return getattr(cls._state, 'data', {})

    def get(cls, item, default=None):
        return cls.data.get(item, default)

    def __getitem__(cls, item):
        return cls.data[item]

    def set(cls, **data):
        cls._state.data = data


class ThreadContext(six.with_metaclass(ThreadContextMetaclass, object)):
    def __init__(self, **data):
        self._data = data

    def __enter__(self):
        self._prev_data = self.__class__.data
        self.__class__._state.data = self._data
        return self

    def __exit__(self, *exc):
        self.__class__._state.data = self._prev_data
        del self._prev_data
        return False


__all__ = (
    'ThreadContext',
    'global_context',
)
