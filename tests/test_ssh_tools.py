import os
import re
from types import SimpleNamespace

import paramiko
import pytest

from lian import ssh, ssh_deploy
from lian.tools import deploy


def test_key_loading_supports_non_rsa_keys(tmp_path):
    key_path = tmp_path / 'id_ecdsa'
    key = paramiko.ECDSAKey.generate()
    with open(str(key_path), 'w') as f:
        key.write_private_key(f)
    conn = ssh.SSHConnection(host='example.com', key_filename=str(key_path))
    assert conn.key is not None
    assert 'ecdsa' in conn.key.get_name().lower()


def test_host_key_verification_accepts_known_and_rejects_unknown(tmp_path):
    known_hosts = tmp_path / 'known_hosts'
    host_keys = paramiko.HostKeys()
    key = paramiko.RSAKey.generate(2048)
    host_keys.add('example.com', key.get_name(), key)
    host_keys.add('[example.com]:2222', key.get_name(), key)
    host_keys.save(str(known_hosts))

    transport = SimpleNamespace(get_remote_server_key=lambda: key)
    ssh.SSHConnection('example.com', known_hosts=str(known_hosts))._verify_host_key(transport)
    ssh.SSHConnection('example.com', port=2222, known_hosts=str(known_hosts))._verify_host_key(transport)

    other = paramiko.RSAKey.generate(2048)
    bad_transport = SimpleNamespace(get_remote_server_key=lambda: other)
    with pytest.raises(paramiko.SSHException):
        ssh.SSHConnection('example.com', known_hosts=str(known_hosts))._verify_host_key(bad_transport)
    with pytest.raises(paramiko.SSHException):
        ssh.SSHConnection('unknown.example', known_hosts=str(known_hosts))._verify_host_key(transport)


def test_upload_quotes_remote_directory_and_propagates_errors(tmp_path, monkeypatch):
    local_file = tmp_path / 'file.txt'
    local_file.write_text('data')
    conn = ssh.SSHConnection(host='example.com')
    commands = []
    uploaded = []
    conn.execute = lambda command: commands.append(command)
    conn.sftp = SimpleNamespace(put=lambda local, remote: uploaded.append((local, remote)))
    conn.upload(str(local_file), '/tmp/remote dir/file.txt')
    assert commands == ["mkdir -p '/tmp/remote dir'"]
    assert uploaded == [(str(local_file), '/tmp/remote dir/file.txt')]

    class FailingSFTP(object):
        def put(self, local, remote):
            raise IOError('put failed')

    conn.sftp = FailingSFTP()
    with pytest.raises(IOError, match='put failed'):
        conn.upload(str(local_file), '/tmp/other/file.txt')
    with pytest.raises(RuntimeError):
        ssh.SSHConnection(host='example.com').upload(str(local_file), '/tmp/file.txt')


def test_download_propagates_errors(tmp_path):
    class FailingSFTP(object):
        def get(self, remote, local):
            raise IOError('get failed')

    conn = ssh.SSHConnection(host='example.com')
    conn.sftp = FailingSFTP()
    with pytest.raises(IOError, match='get failed'):
        conn.download('/remote/file', str(tmp_path / 'file'))
    with pytest.raises(RuntimeError):
        ssh.SSHConnection(host='example.com').download('/remote/file', str(tmp_path / 'file'))


def test_execute_sleeps_while_draining(monkeypatch):
    sleeps = []
    monkeypatch.setattr(ssh.time, 'sleep', lambda seconds: sleeps.append(seconds))

    class FakeChannel(object):
        def __init__(self):
            self.checks = 0

        @property
        def closed(self):
            self.checks += 1
            return self.checks > 4

        def settimeout(self, timeout):
            pass

        def exec_command(self, command):
            pass

        def exit_status_ready(self):
            return True

        def recv_ready(self):
            return False

        def recv_stderr_ready(self):
            return False

        def recv_exit_status(self):
            return 0

        def close(self):
            pass

    channel = FakeChannel()
    conn = ssh.SSHConnection(host='example.com')
    conn.transport = SimpleNamespace(open_session=lambda: channel)
    assert conn.execute('true') == (0, b'', b'')
    assert len(sleeps) >= 2


def test_md5sum_command_quotes_paths_and_patterns():
    command = ssh_deploy.md5sum_command(directory='/tmp/a b', match='.*\\.txt')
    assert "'/tmp/a b'" in command
    assert "'.*\\.txt'" in command


def test_check_sum_quotes_remote_directory(tmp_path, monkeypatch):
    commands = []
    monkeypatch.setattr(ssh_deploy.subprocess, 'Popen',
                        lambda *args, **kwargs: SimpleNamespace(communicate=lambda: (b'', b'')))

    class FakeChain(object):
        def execute(self, command, buff_size=0):
            commands.append(command)
            return 0, b'', b''

    ssh_deploy.check_sum(FakeChain(), str(tmp_path), '/tmp/remote dir')
    assert any("cd '/tmp/remote dir';" in command for command in commands)


def test_upload_files_applies_ignore_patterns(tmp_path):
    (tmp_path / '.git').mkdir()
    (tmp_path / '.git' / 'config').write_text('x')
    (tmp_path / 'keep.txt').write_text('x')
    (tmp_path / 'secret').write_text('x')
    uploaded = []

    class FakeConn(object):
        def upload(self, local, remote):
            uploaded.append((local, remote))

    class FakeChain(object):
        def use(self):
            return FakeConn()

    ssh_deploy.upload_files(FakeChain(), str(tmp_path), '/remote', files=['.'],
                            ignore_patterns=[r'(^|/)\.git/', r'(^|/)secret$'])
    assert len(uploaded) == 1
    assert uploaded[0][0].endswith('keep.txt')
    with pytest.raises(IOError):
        ssh_deploy.upload_files(FakeChain(), str(tmp_path), '/remote', files=['missing'])


def test_invalid_action_raises():
    with pytest.raises(ValueError):
        ssh_deploy.main(None, '.', '/tmp', action='bogus')


def test_deploy_ignores_plaintext_password_and_reads_environment(monkeypatch):
    monkeypatch.setenv('LIAN_DEPLOY_PASSWORD', 'env-password')
    config = deploy.host_connection('h', {'h': {'host': 'h', 'password': 'plain', 'username': 'u'}})
    assert config == {'host': 'h', 'username': 'u', 'password': 'env-password'}
    monkeypatch.delenv('LIAN_DEPLOY_PASSWORD')
    config = deploy.host_connection('h', {'h': {'host': 'h', 'password': 'plain'}})
    assert config == {'host': 'h'}


def test_deploy_ignore_patterns_and_no_exit(monkeypatch):
    args = SimpleNamespace(ignore_dirs=['.git'], ignore_files=['secret'], ignore=None)
    patterns = deploy.ignore_patterns_from_args(args)
    assert any(re.search(pattern, '/tmp/.git/config') for pattern in patterns)
    assert any(re.search(pattern, '/tmp/secret') for pattern in patterns)
    assert not any(re.search(pattern, '/tmp/keep.txt') for pattern in patterns)
    with pytest.raises(ValueError):
        deploy.build_chain([], {})


def test_deploy_build_chain_uses_environment_password(monkeypatch):
    recorded = []

    class FakeChain(object):
        def append(self, **kwargs):
            recorded.append(kwargs)

        def execute(self, command):
            pass

        def close(self):
            pass

    monkeypatch.setenv('LIAN_DEPLOY_PASSWORD', 'env-password')
    monkeypatch.setattr(deploy, 'SSHChain', FakeChain)
    deploy.build_chain(['h'], {'h': {'host': 'h', 'password': 'plain'}})
    assert recorded == [{'host': 'h', 'password': 'env-password'}]
