"""Pinned, hash-verified Versity S3 Gateway; private local managed service.

Only this provisioning module knows the bundled provider. Collections always
use the generic S3 adapter. No Docker or always-on indexer is needed.
"""
from __future__ import annotations
import hashlib
import json
import os
import platform
import secrets
import signal
import subprocess
import tempfile
import time
from pathlib import Path
from contextlib import nullcontext
from urllib.parse import quote
import boto3
import requests
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.config import Config
from botocore.credentials import Credentials
from filelock import FileLock

VERSION = '1.11.0'


def _root(root):
    p = Path(root).expanduser().resolve()
    p.mkdir(parents=True, exist_ok=True, mode=0o700)
    p.chmod(0o700)
    return p


def _private(path, value):
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix='.' + path.name)
    try:
        with os.fdopen(fd, 'w') as stream:
            json.dump(value, stream, indent=2)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp, path)
    finally:
        Path(tmp).unlink(missing_ok=True)


def install(root):
    """Build the security-qualified pin once; verify its exact binary on reuse."""
    from . import secure_binary
    root = Path(root).expanduser().resolve()
    if platform.system() != 'Linux' or platform.machine().lower() not in ('x86_64', 'amd64'):
        raise ValueError('The verified bundled S3 build supports Linux x86_64; use filesystem collections or institution S3 on this platform')
    binary = root / 'versitygw'
    receipt = root / 'binary.json'
    def installed():
        if not (binary.exists() and receipt.exists()):
            return False
        record = json.loads(receipt.read_text())
        if record.get('build_id') != secure_binary.BUILD_ID or record.get('binary_sha256') != secure_binary.BINARY_SHA256:
            raise ValueError('Installed binary receipt does not match the security-qualified pin; reinstall the bundled binary')
        if hashlib.sha256(binary.read_bytes()).hexdigest() != secure_binary.BINARY_SHA256:
            raise ValueError('Installed S3 executable hash mismatch; remove it and reinstall')
        return True
    if installed():
        return str(binary)
    root = _root(root)
    with FileLock(str(root / '.install.lock'), mode=0o600):
        if installed():
            return str(binary)
        record = secure_binary.build(binary)
        _private(receipt, record)
        return str(binary)


def _config(root, port=19010, bucket='imaging-data', host='127.0.0.1'):
    import re
    if not re.fullmatch(r'[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]', bucket):
        raise ValueError('Invalid bucket name')
    if host not in {'127.0.0.1', '0.0.0.0', '::1'} or not 1024 <= int(port) < 65535:
        raise ValueError('Use a valid local bind and unprivileged port')
    path = root / 'service.json'
    if path.exists():
        return json.loads(path.read_text())
    endpoint_host = '[::1]' if host == '::1' else '127.0.0.1'
    value = {'backend': 's3', 'provider': 'bundled', 'bundled_root': str(root),
             'endpoint': f'http://{endpoint_host}:{port}', 'region': 'us-east-1', 'bucket': bucket,
             'access_key': os.environ.get('DSIMAGING_ACCESS_KEY') or 'manager' + secrets.token_hex(12), 'secret_key': os.environ.get('DSIMAGING_SECRET_KEY') or secrets.token_urlsafe(32),
             'read_access_key': 'reader' + secrets.token_hex(12), 'read_secret_key': secrets.token_urlsafe(32),
             'port': port, 'host': host}
    _private(path, value)
    return value


def _client(c):
    return boto3.client('s3', endpoint_url=c['endpoint'], region_name=c['region'],
        aws_access_key_id=c['access_key'], aws_secret_access_key=c['secret_key'],
        config=Config(connect_timeout=2, read_timeout=5, retries={'max_attempts': 1}, s3={'addressing_style': 'path'}))


def _admin(c, route, payload=b''):
    req = AWSRequest(method='PATCH', url=c['endpoint'] + route, data=payload,
                     headers={'Content-Type': 'application/xml', 'X-Amz-Content-Sha256': hashlib.sha256(payload).hexdigest()})
    SigV4Auth(Credentials(c['access_key'], c['secret_key']), 's3', c['region']).add_auth(req)
    response = requests.patch(req.url, data=payload, headers=dict(req.headers), timeout=10, allow_redirects=False)
    if response.status_code not in {200, 201, 204, 409}:
        raise RuntimeError(f'Bundled identity operation failed ({response.status_code})')


def _reader(c):
    from xml.sax.saxutils import escape
    payload = ('<Account><Access>' + escape(c['read_access_key']) + '</Access><Secret>' + escape(c['read_secret_key']) +
               '</Secret><Role>user</Role></Account>').encode()
    _admin(c, '/create-user', payload)
    bucket = c['bucket']
    policy = {'Version': '2012-10-17', 'Statement': [
        {'Effect': 'Allow', 'Principal': {'AWS': [c['read_access_key']]},
         'Action': ['s3:GetObject', 's3:GetObjectVersion'], 'Resource': [f'arn:aws:s3:::{bucket}/*']},
        {'Effect': 'Allow', 'Principal': {'AWS': [c['read_access_key']]},
         'Action': ['s3:ListBucket', 's3:GetBucketLocation'], 'Resource': [f'arn:aws:s3:::{bucket}']}]}
    _client(c).put_bucket_policy(Bucket=bucket, Policy=json.dumps(policy))


def _alive(root):
    record = root / 'process.json'
    if not record.exists():
        return False
    try:
        info = json.loads(record.read_text())
        os.kill(info['pid'], 0)
        proc = Path(f"/proc/{info['pid']}/cmdline")
        if proc.exists() and str(root).encode() not in proc.read_bytes():
            return False  # Never signal a reused PID.
        stat = Path(f"/proc/{info['pid']}/stat")
        if stat.exists() and stat.read_text().split()[2] == 'Z':
            return False
        return True
    except (OSError, KeyError, ValueError):
        return False


def _service_environment(c):
    # Provider environment flags can otherwise enable extra listeners, identity
    # providers or audit webhooks that the manager did not configure.
    env = {key: value for key, value in os.environ.items()
           if not key.startswith(('VGW_', 'ROOT_ACCESS_', 'ROOT_SECRET_'))
           and key not in {'WEBHOOK', 'LOGFILE'}}
    env.update(ROOT_ACCESS_KEY_ID=c['access_key'], ROOT_SECRET_ACCESS_KEY=c['secret_key'])
    return env


def start(root, port=19010, bucket='imaging-data', host='127.0.0.1', *, _locked=False):
    root = _root(root)
    with (nullcontext() if _locked else FileLock(str(root / '.service.lock'), mode=0o600)):
        c = _config(root, port, bucket, host)
        if not _alive(root):
            binary_root = os.environ.get('DSIMAGING_BUNDLED_BIN_HOME', str(root / 'bin'))
            binary = install(binary_root)
            for name in ['data', 'versions', 'iam']:
                (root / name).mkdir(mode=0o700, exist_ok=True)
            env = _service_environment(c)
            bind_host = '[::1]' if c['host'] == '::1' else c['host']
            args = [binary, '--port', f"{bind_host}:{c['port']}", '--iam-dir', str(root / 'iam'),
                    '--iam-cache-disable', '--health', '/health', '--quiet',
                    'posix', '--versioning-dir', str(root / 'versions'), '--fsync',
                    '--dir-perms', '0700', '--file-perms', '0600', str(root / 'data')]
            logfd = os.open(root / 'service.log', os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
            with os.fdopen(logfd, 'ab') as log:
                proc = subprocess.Popen(args, env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True)
            _private(root / 'process.json', {'pid': proc.pid})
        client = _client(c)
        for attempt in range(60):
            try:
                client.list_buckets()
                break
            except Exception:
                if not _alive(root):
                    raise RuntimeError('Bundled S3 stopped; inspect its private service.log')
                if attempt == 59:
                    raise RuntimeError('Bundled S3 did not become ready in 30 seconds')
                time.sleep(.5)
        try:
            client.head_bucket(Bucket=c['bucket'])
        except client.exceptions.ClientError as exc:
            if exc.response['ResponseMetadata']['HTTPStatusCode'] != 404:
                raise
            client.create_bucket(Bucket=c['bucket'])
        client.put_bucket_versioning(Bucket=c['bucket'], VersioningConfiguration={'Status': 'Enabled'})
        _reader(c)
        return c


def stop(root, *, _locked=False):
    root = _root(root)
    with (nullcontext() if _locked else FileLock(str(root / '.service.lock'), mode=0o600)):
        if _alive(root):
            pid = json.loads((root / 'process.json').read_text())['pid']
            os.kill(pid, signal.SIGTERM)
            for _ in range(50):
                if not _alive(root):
                    break
                time.sleep(.1)
            if _alive(root):
                raise RuntimeError('S3 did not stop in 5 seconds; inspect the process before retrying')
        (root / 'process.json').unlink(missing_ok=True)
    return {'running': False}


def status(root):
    from .secure_binary import BUILD_ID
    root = _root(root)
    result = {'provider': 'Versity S3 Gateway', 'version': VERSION, 'build_id': BUILD_ID, 'running': _alive(root)}
    if (root / 'service.json').exists():
        c = json.loads((root / 'service.json').read_text())
        result.update(endpoint=c['endpoint'], bucket=c['bucket'])
        if result['running']:
            _client(c).head_bucket(Bucket=c['bucket'])
    return result


def rotate_keys(root):
    """Rotate manager secret and reader credentials; restart and revoke old keys."""
    root = _root(root)
    with FileLock(str(root / '.service.lock'), mode=0o600):
        c = _config(root)
        old = c['read_access_key']
        c['read_access_key'] = 'reader' + secrets.token_hex(12)
        c['read_secret_key'] = secrets.token_urlsafe(32)
        _reader(c)
        _admin(c, '/delete-user?access=' + quote(old, safe=''))
        c['secret_key'] = secrets.token_urlsafe(32)
        _private(root / 'service.json', c)
        stop(root, _locked=True)
        return start(root, _locked=True)
