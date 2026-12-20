#!/usr/bin/env python3
# daemon.py from <<Python Cookbook>> 3rd Edition

import atexit
import errno
import os
import signal
import sys


def _pid_is_alive(pid):
    try:
        os.kill(pid, 0)
    except OSError as error:
        return error.errno == errno.EPERM
    return True


def _cmdline_matches(pid, argv0):
    try:
        with open('/proc/%d/cmdline' % pid, 'rb') as _file:
            raw = _file.read()
    except (IOError, OSError):
        return False
    target = os.path.basename(argv0)
    for part in raw.split(b'\0'):
        if not part:
            continue
        if os.path.basename(part.decode('utf-8', 'replace')) == target:
            return True
    return False


def _check_pidfile(pidfile, argv0):
    if not os.path.exists(pidfile):
        return None
    try:
        with open(pidfile) as _file:
            pid = int(_file.read().strip())
    except (IOError, ValueError):
        os.remove(pidfile)
        return None
    if not _pid_is_alive(pid):
        os.remove(pidfile)
        return None
    if not _cmdline_matches(pid, argv0):
        raise RuntimeError('pid file %s belongs to another process (%s)' % (pidfile, pid))
    return pid


def _remove_pidfile(pidfile):
    try:
        os.remove(pidfile)
    except OSError:
        pass


def stop(pidfile, argv0=None):
    argv0 = argv0 or sys.argv[0]
    pid = _check_pidfile(pidfile, argv0)
    if pid is None:
        return False
    os.kill(pid, signal.SIGTERM)
    return True


def daemonize(pidfile, *, stdin='/dev/null',
              stdout='/dev/null',
              stderr='/dev/null'):
    if _check_pidfile(pidfile, sys.argv[0]) is not None:
        raise RuntimeError('Already running')

    # First fork (detaches from parent)
    try:
        if os.fork() > 0:
            raise SystemExit(0)  # Parent exit
    except OSError as e:
        raise RuntimeError('fork #1 failed.')

    os.chdir('/')
    os.umask(0)
    os.setsid()
    # Second fork (relinquish session leadership)
    try:
        if os.fork() > 0:
            raise SystemExit(0)
    except OSError as e:
        raise RuntimeError('fork #2 failed.')

    # Flush I/O buffers
    sys.stdout.flush()
    sys.stderr.flush()

    # Replace file descriptors for stdin, stdout, and stderr
    with open(stdin, 'rb', 0) as f:
        os.dup2(f.fileno(), sys.stdin.fileno())
    with open(stdout, 'ab', 0) as f:
        os.dup2(f.fileno(), sys.stdout.fileno())
    with open(stderr, 'ab', 0) as f:
        os.dup2(f.fileno(), sys.stderr.fileno())

    # Write the PID file
    with open(pidfile, 'w') as f:
        print(os.getpid(), file=f)

    # Arrange to have the PID file removed on exit/signal
    atexit.register(_remove_pidfile, pidfile)

    # Signal handler for termination (required)
    def sigterm_handler(signo, frame):
        raise SystemExit(1)

    signal.signal(signal.SIGTERM, sigterm_handler)


def main():
    import time
    sys.stdout.write('Daemon started with pid {}\n'.format(os.getpid()))
    while True:
        sys.stdout.write('Daemon Alive! {}\n'.format(time.ctime()))
        time.sleep(10)


if __name__ == '__main__':
    PIDFILE = '/tmp/daemon.pid'

    if len(sys.argv) != 2:
        print('Usage: {} [start|stop]'.format(sys.argv[0]), file=sys.stderr)
        raise SystemExit(1)

    if sys.argv[1] == 'start':
        try:
            daemonize(PIDFILE,
                      stdout='/tmp/daemon.log',
                      stderr='/tmp/dameon.log')
        except RuntimeError as e:
            print(e, file=sys.stderr)
            raise SystemExit(1)

        main()

    elif sys.argv[1] == 'stop':
        if not stop(PIDFILE):
            print('Not running', file=sys.stderr)
            raise SystemExit(1)

    else:
        print('Unknown command {!r}'.format(sys.argv[1]), file=sys.stderr)
        raise SystemExit(1)
