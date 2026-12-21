# -*- coding: utf-8 -*-

import re

import six

EMPTY_MAPPING = {}
RE_CONSTANT_NAME = re.compile('^[A-Z_]+$')


class ConstantMeta(type):
    def initialize(cls):
        if cls.__mapping__ is EMPTY_MAPPING:
            cls.__mapping__ = {k: v for k, v in cls.__dict__.items() if RE_CONSTANT_NAME.match(k)}

    def __contains__(cls, item):
        cls.initialize()
        return item in cls.__mapping__

    def is_valid(cls, item):
        cls.initialize()
        return item in cls.__mapping__.values()


class Constant(six.with_metaclass(ConstantMeta, object)):
    # __names__ = filter(RE_CONSTANT_NAME.match, locals().keys())
    __mapping__ = EMPTY_MAPPING
