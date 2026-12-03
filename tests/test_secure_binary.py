import hashlib
import io
import os
import sys
import tarfile
import time

import pytest

from dsimaging_store import secure_binary as secure


def test_pinned_dependency_files_and_fixed_versions():
    pins = secure._PINS
    assert pins['toolchain']['version'] == 'go1.27.4'
    assert pins['source']['commit'] == 'e42ae7ab8107201e64e52ee024824e8cab3683b3'
    assert len(secure.BINARY_SHA256) == 64
    for name in ('go.mod', 'go.sum'):
        assert secure._sha256(secure._INPUTS / name) == pins['lockfiles'][name]
    assert 'golang.org/x/crypto v0.59.0' in (secure._INPUTS / 'go.mod').read_text()


@pytest.mark.parametrize('bad_name', ['../outside', '/absolute'])
def test_extract_rejects_archive_traversal(tmp_path, bad_name):
    archive = tmp_path / 'malicious.tar.gz'
    with tarfile.open(archive, 'w:gz') as stream:
        item = tarfile.TarInfo(bad_name)
        item.size = 3
        stream.addfile(item, io.BytesIO(b'bad'))
    with pytest.raises(RuntimeError, match='Unsafe path'):
        secure._extract(archive, tmp_path / 'output', 100)
    assert not (tmp_path.parent / 'outside').exists()


def test_extract_rejects_links_and_oversize(tmp_path):
    for kind in ('link', 'oversize'):
        archive = tmp_path / (kind + '.tar.gz')
        with tarfile.open(archive, 'w:gz') as stream:
            item = tarfile.TarInfo('file')
            if kind == 'link':
                item.type = tarfile.SYMTYPE
                item.linkname = '/etc/passwd'
                stream.addfile(item)
            else:
                item.size = 20
                stream.addfile(item, io.BytesIO(b'x' * 20))
        with pytest.raises(RuntimeError):
            secure._extract(archive, tmp_path / 'output', 10)


def test_download_rejects_wrong_hash_and_large_body(tmp_path, monkeypatch):
    class Response(io.BytesIO):
        url = 'https://example.invalid/input'
    monkeypatch.setattr(secure.urllib.request, 'urlopen', lambda *a, **k: Response(b'bytes'))
    with pytest.raises(RuntimeError, match='SHA256'):
        secure._download('https://example.invalid/input', tmp_path / 'bad', '0' * 64, 20)
    with pytest.raises(RuntimeError, match='size limit'):
        secure._download('https://example.invalid/input', tmp_path / 'large', '0' * 64, 2)


def _fake_compile(root, *args):
    output = root / 'versitygw'
    output.write_bytes(b'checked-binary')
    return output


def test_failed_build_preserves_existing_binary_and_cleans_scratch(tmp_path, monkeypatch):
    monkeypatch.setattr(secure.platform, 'system', lambda: 'Linux')
    monkeypatch.setattr(secure.platform, 'machine', lambda: 'x86_64')
    monkeypatch.setattr(secure, '_prepare', lambda root, *args: (root, root / 'go', {}))
    monkeypatch.setattr(secure, '_compile', _fake_compile)
    monkeypatch.setattr(secure, 'BINARY_SHA256', '0' * 64)
    destination = tmp_path / 'versitygw'
    destination.write_bytes(b'previous-binary')
    with pytest.raises(RuntimeError, match='SHA256 differs'):
        secure.build(destination)
    assert destination.read_bytes() == b'previous-binary'
    assert list(tmp_path.iterdir()) == [destination]


def test_successful_build_checks_hash_and_returns_provenance(tmp_path, monkeypatch):
    monkeypatch.setattr(secure.platform, 'system', lambda: 'Linux')
    monkeypatch.setattr(secure.platform, 'machine', lambda: 'amd64')
    monkeypatch.setattr(secure, '_prepare', lambda root, *args: (root, root / 'go', {}))
    monkeypatch.setattr(secure, '_compile', _fake_compile)
    digest = hashlib.sha256(b'checked-binary').hexdigest()
    monkeypatch.setattr(secure, 'BINARY_SHA256', digest)
    destination = tmp_path / 'versitygw'
    receipt = secure.build(destination)
    assert receipt['build_id'] == secure.BUILD_ID
    assert receipt['binary_sha256'] == digest
    assert receipt['toolchain']['version'] == 'go1.27.4'
    assert destination.read_bytes() == b'checked-binary'
    assert destination.stat().st_mode & 0o777 == 0o700
    assert set(p.name for p in tmp_path.iterdir()) == {'versitygw', 'VERSITY-LICENSE', 'VERSITY-NOTICE'}
    assert receipt['licenses']['LICENSE']['sha256'] == secure._PINS['licenses']['LICENSE']


def test_unsupported_platform_explains_working_alternatives(tmp_path, monkeypatch):
    monkeypatch.setattr(secure.platform, 'system', lambda: 'Darwin')
    with pytest.raises(RuntimeError, match='filesystem collections.*institution'):
        secure.build(tmp_path / 'versitygw')
    assert not list(tmp_path.iterdir())


def test_command_deadline_terminates_process(tmp_path):
    started = time.monotonic()
    with pytest.raises(RuntimeError, match='time limit'):
        secure._run([sys.executable, '-c', 'import time; time.sleep(20)'],
                    tmp_path, dict(os.environ), tmp_path, started - 1, {})
    assert time.monotonic() - started < 5


def test_go_environment_isolated_without_changing_user_home(tmp_path, monkeypatch):
    monkeypatch.setenv('GOPROXY', 'https://untrusted.invalid')
    monkeypatch.setenv('GOSUMDB', 'off')
    monkeypatch.setenv('GOFLAGS', '-toolexec=/untrusted')
    monkeypatch.setenv('CGO_CFLAGS', '-untrusted')
    def fake_download(url, archive, *args):
        archive.write_bytes(b'archive')
    def fake_extract(archive, root, *args):
        (root / secure._PINS['source']['directory']).mkdir(exist_ok=True)
    monkeypatch.setattr(secure, '_download', fake_download)
    monkeypatch.setattr(secure, '_extract', fake_extract)
    _, _, env = secure._prepare(tmp_path, secure._PINS)
    assert env['GOPROXY'] == 'https://proxy.golang.org'
    assert env['GOSUMDB'] == 'sum.golang.org'
    assert env['GOENV'] == env['GOWORK'] == 'off'
    assert env['GOTOOLCHAIN'] == 'local'
    assert 'GOFLAGS' not in env and 'CGO_CFLAGS' not in env
    assert env.get('HOME') == os.environ.get('HOME')
