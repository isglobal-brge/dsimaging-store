from pathlib import Path
import yaml
ROOT = Path(__file__).resolve().parents[1]

def test_compose_uses_one_local_build_and_optional_services():
    doc = yaml.safe_load((ROOT/'docker-compose.yml').read_text())
    services = doc['services']
    assert services['manager']['build'] == '../dsimaging-admin'
    assert services['s3']['profiles'] == ['s3']
    assert services['watcher']['profiles'] == ['watch']
    assert len({s['image'] for s in services.values()}) == 1
    assert all(port.startswith('127.0.0.1:') for s in services.values() for port in s.get('ports',[]))

def test_controller_is_package_entrypoint():
    source=(ROOT/'controller/controller.py').read_text()
    assert 'from dsimaging_admin.watcher import' in source
    assert len(source.splitlines()) < 10
    assert 'github.com' not in (ROOT/'controller/requirements.txt').read_text()

def test_chart_private_service_and_bounded_jobs():
    values=yaml.safe_load((ROOT/'helm/dsimaging/values.yaml').read_text())
    assert values['networkPolicy']['enabled']
    assert values['image']['pullPolicy'] == 'Never'
    assert 'type: ClusterIP' in (ROOT/'helm/dsimaging/templates/manager.yaml').read_text()
    assert 'activeDeadlineSeconds: 900' in (ROOT/'helm/dsimaging/templates/repair.yaml').read_text()
