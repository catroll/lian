import errno
import os
import signal
import sys

import pytest

from lian import daemon


def test_daemon_pidfile_stale_and_foreign_process(tmp_path, monkeypatch):
    pidfile = tmp_path / 'daemon.pid'
    pidfile.write_text('99999999')
    assert daemon._check_pidfile(str(pidfile), sys.argv[0]) is None
    assert not pidfile.exists()

    pidfile.write_text(str(os.getpid()))
    assert daemon._check_pidfile(str(pidfile), sys.argv[0]) == os.getpid()
    with pytest.raises(RuntimeError):
        daemon._check_pidfile(str(pidfile), 'not-this-program')


def test_daemon_stop_checks_identity_and_sends_sigterm(tmp_path, monkeypatch):
    pidfile = tmp_path / 'daemon.pid'
    pidfile.write_text(str(os.getpid()))
    killed = []

    def fake_kill(pid, sig):
        if pid == 99999999:
            raise OSError(errno.ESRCH, 'no such process')
        killed.append((pid, sig))

    monkeypatch.setattr(daemon.os, 'kill', fake_kill)
    assert daemon.stop(str(pidfile), sys.argv[0]) is True
    assert (os.getpid(), signal.SIGTERM) in killed

    pidfile.write_text('99999999')
    assert daemon.stop(str(pidfile), sys.argv[0]) is False
