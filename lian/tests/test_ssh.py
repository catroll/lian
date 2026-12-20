# -*- coding: utf-8 -*-

"""Live SSH tests.

They run only against a host named by the environment and skip otherwise:

    LIAN_TEST_SSH_HOST           host to connect to
    LIAN_TEST_SSH_USER           user to log in as
    LIAN_TEST_SSH_PASSWORD       password, for password authentication
    LIAN_TEST_SSH_KEY_FILENAME   key file name under ~/.ssh, for key authentication

The password is read from the environment because a credential does not
belong in a tracked file.
"""

import logging
import os
import unittest

from lian import settings
from lian.ssh import SSHChain, SSHConnection

logging.basicConfig(level=settings.LOG_LEVEL, format=settings.LOG_FORMAT)
LOG = logging.getLogger(__name__)

HOST = os.environ.get('LIAN_TEST_SSH_HOST')
USER = os.environ.get('LIAN_TEST_SSH_USER')
PASSWORD = os.environ.get('LIAN_TEST_SSH_PASSWORD')
KEY_FILENAME = os.environ.get('LIAN_TEST_SSH_KEY_FILENAME')


def _connection():
    return {
        'host': HOST,
        'username': USER,
        'password': PASSWORD,
        'key_filename': KEY_FILENAME,
    }


def _execute(conn, command):
    code, out, err = conn.execute(command)
    LOG.info('ExitCode: %s', code)
    LOG.info('StdOut: %s', out)
    LOG.info('StdErr: %s', err)


@unittest.skipUnless(HOST, 'LIAN_TEST_SSH_HOST is not set')
class SSHTests(unittest.TestCase):
    def test_conn(self):
        conn = SSHConnection(**_connection()).connect()
        try:
            _execute(conn, 'uname -a')
        finally:
            conn.close()

    def test_chains(self):
        with SSHChain() as chain:
            for _ in range(4):
                chain.append(**_connection())
                _execute(chain, 'w')


if __name__ == '__main__':
    unittest.main()
