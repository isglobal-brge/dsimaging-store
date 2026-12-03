import hashlib,json,os
from pathlib import Path
import pytest
from dsimaging_store import bundled
from dsimaging_store.store import init_store

def test_modified_binary_fails_closed(tmp_path, monkeypatch):
    from dsimaging_store import secure_binary
    monkeypatch.setattr(bundled.platform, 'system', lambda: 'Linux')
    monkeypatch.setattr(bundled.platform, 'machine', lambda: 'x86_64')
    monkeypatch.setattr(secure_binary, 'BINARY_SHA256', hashlib.sha256(b'original').hexdigest())
    binary=tmp_path/'versitygw';binary.write_bytes(b'original')
    bundled._private(tmp_path/'binary.json',{'build_id':secure_binary.BUILD_ID,
        'binary_sha256':hashlib.sha256(b'original').hexdigest()})
    binary.write_bytes(b'modified')
    with pytest.raises(ValueError,match='hash mismatch'):bundled.install(tmp_path)

def test_generated_services_share_image_and_no_required_watcher(tmp_path):
    import yaml
    cfg=init_store(tmp_path)
    doc=yaml.safe_load((tmp_path/'docker-compose.yml').read_text())
    assert doc['services']['watcher']['profiles']==['watch']
    assert cfg.access_key not in str(cfg.to_dict())
    assert cfg.secret_key not in str(cfg.to_dict())
    assert (tmp_path/'.env').stat().st_mode & 0o777==0o600

def test_pid_reuse_cannot_signal_unrelated_process(tmp_path):
    bundled._private(tmp_path/'process.json',{'pid':os.getpid()})
    assert bundled._alive(tmp_path) is False
    assert bundled.stop(tmp_path)=={'running':False}

def test_generated_source_build_uses_unified_package(tmp_path):
    import yaml
    source = tmp_path / 'dsimaging-store'
    source.mkdir()
    (source / 'pyproject.toml').write_text('[project]\nname="dsimaging-store"\n')
    (source / 'Dockerfile').write_text('FROM python:3.11-slim\n')
    destination = tmp_path / 'deployment'
    init_store(destination, store_source=source)
    compose = yaml.safe_load((destination / 'docker-compose.yml').read_text())
    assert compose['services']['manager']['build']['context'] == str(source)

def test_explicit_finalize_cli_can_update_existing_collection(tmp_path):
    from click.testing import CliRunner
    from dsimaging_store.app import main
    from dsimaging_store.collection import CollectionStore
    source = tmp_path / 'source.nii'
    source.write_bytes(b'first reviewed image')
    descriptor = tmp_path / 'assets.json'
    descriptor.write_text(json.dumps([{'path': str(source), 'patient_id': 'p1', 'asset_id': 'ct1'}]))
    runner = CliRunner()
    args = ['--home', str(tmp_path / 'manager'), 'finalize', 'study', str(descriptor), '--idempotency-key']
    first = runner.invoke(main, args + ['first'])
    assert first.exit_code == 0, first.output
    source.write_bytes(b'second reviewed image')
    second = runner.invoke(main, args + ['second'])
    assert second.exit_code == 0, second.output
    assert json.loads(first.output)['revision'] != json.loads(second.output)['revision']

def test_ambient_provider_flags_cannot_open_extra_listeners_or_webhooks(monkeypatch):
    monkeypatch.setenv('VGW_PPROF', ':9876')
    monkeypatch.setenv('VGW_WEBUI_PORT', ':9877')
    monkeypatch.setenv('WEBHOOK', 'https://unexpected.example/audit')
    monkeypatch.setenv('ROOT_SECRET_KEY', 'unrelated-root')
    env = bundled._service_environment({'access_key': 'managed', 'secret_key': 'managed-secret'})
    assert not any(key.startswith('VGW_') for key in env)
    assert 'WEBHOOK' not in env and 'ROOT_SECRET_KEY' not in env
    assert env['ROOT_ACCESS_KEY_ID'] == 'managed'
    assert env['ROOT_SECRET_ACCESS_KEY'] == 'managed-secret'


def test_install_reuses_verified_result_completed_by_another_installer(tmp_path, monkeypatch):
    from dsimaging_store import secure_binary
    from unittest.mock import Mock
    content = b'verified concurrent installation'
    digest = hashlib.sha256(content).hexdigest()
    monkeypatch.setattr(secure_binary, 'BINARY_SHA256', digest)
    monkeypatch.setattr(bundled.platform, 'system', lambda: 'Linux')
    monkeypatch.setattr(bundled.platform, 'machine', lambda: 'x86_64')
    builder = Mock(side_effect=AssertionError('The completed binary must be reused'))
    monkeypatch.setattr(secure_binary, 'build', builder)
    class CompletedWhileWaiting:
        def __init__(self, *args, **kwargs):
            pass
        def __enter__(self):
            (tmp_path / 'versitygw').write_bytes(content)
            bundled._private(tmp_path / 'binary.json', {'build_id': secure_binary.BUILD_ID,
                'binary_sha256': digest})
        def __exit__(self, *args):
            pass
    monkeypatch.setattr(bundled, 'FileLock', CompletedWhileWaiting)
    assert bundled.install(tmp_path) == str(tmp_path / 'versitygw')
    builder.assert_not_called()
