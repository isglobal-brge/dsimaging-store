"""Native handoffs, secret separation and conformance to dsImaging's R helper.

Set R_LIBS_USER to a library with dsImaging >= 0.7.0. Set DSIMAGING_REQUIRE_R=1
to make a missing R helper an error; DSIMAGING_RSCRIPT can select an R runtime.
"""

import json
import os
from pathlib import Path
import shutil
import subprocess
from unittest.mock import Mock
from urllib.parse import parse_qs, urlsplit

import boto3
from click.testing import CliRunner
from moto import mock_aws
import pytest
import requests

from dsimaging_store.app import main
from dsimaging_store.collection import CollectionStore
from dsimaging_store.collection_resource import validate_reader_credentials
from dsimaging_store.manager import register_opal


ROUTES = [
    {"backend": "filesystem"},
    {"backend": "s3", "endpoint": "https://images.institution.example:9443", "region": "eu-west-1", "addressing_style": "path",
     "read_access_key": "reader", "read_secret_key": "reader-secret"},
    {"backend": "s3", "endpoint": "https://images.institution.example", "region": "eu-west-1", "addressing_style": "virtual",
     "reader": {"access_key": "temporary-reader", "secret_key": "temporary-secret", "session_token": "reader-session-token"}},
    {"backend": "s3", "region": "cn-north-1", "addressing_style": "auto", "reader_profile": "renewing-reader"},
    {"backend": "s3", "region": "us-gov-west-1", "addressing_style": "auto"},
    {"backend": "s3", "endpoint": "https://s3-fips.us-gov-west-1.amazonaws.com", "region": "us-gov-west-1",
     "sse": "aws:kms", "sse_kms_key_id": "arn:aws-us-gov:kms:us-gov-west-1:123:key/test", "use_dual_stack": False},
]


@pytest.fixture(params=ROUTES, ids=["folder", "institution", "temporary", "china-profile", "govcloud-iam", "fips-kms"])
def collection(request, tmp_path):
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="research-images")
        client.put_bucket_versioning(Bucket="research-images", VersioningConfiguration={"Status": "Enabled"})
        # Client transport is mocked; routing settings still exercise the real URL builder.
        config = {**request.param, "root": str(tmp_path / "site images"), "prefix": "research",
                  "bucket": "research-images", "client": client, "state_dir": str(tmp_path / "state"),
                  "access_key": "manager-writer", "secret_key": "manager-private-secret"}
        store = CollectionStore(config)
        store.create_collection("lung.study", project="research", title="Lung study")
        path = tmp_path / "scan.nii.gz"
        path.write_bytes(b"reviewed-test-bytes")
        store.finalize("lung.study", [{"path": str(path), "patient_id": "P001", "asset_id": "scan"}], "release-one")
        yield store


@pytest.mark.parametrize("target", ["opal", "armadillo"])
def test_native_handoff_matches_exported_R_helper(collection, target, tmp_path):
    plan = collection.resource_settings("lung.study", target=target)
    text = json.dumps(plan)
    assert "manager-writer" not in text and "manager-private-secret" not in text
    assert "registry" not in plan and "registry_path" not in plan
    assert "imaging+dataset" not in text
    fields = plan["resource"]
    query = parse_qs(urlsplit(fields["url"]).query, keep_blank_values=True)
    assert query["manifest"] == [plan["collection_uri"]]
    assert query["sha256"] == [plan["manifest_sha256"]]
    assert fields["identity"] not in fields["url"] if fields["identity"] else True
    if target == "armadillo":
        assert plan["descriptor"] == {key: fields[key] for key in ("name", "url", "identity", "secret")}
        assert plan["armadillo"]["format"] == "dsimaging-collection:1"
        assert plan["armadillo"]["identity"] == plan["armadillo"]["secret"] == ""
        assert "resource_descriptors%2F" in plan["armadillo"]["url"]
        assert plan["revision"] in plan["armadillo"]["descriptor_path"]
    rscript = os.environ.get("DSIMAGING_RSCRIPT") or shutil.which("Rscript")
    if not rscript:
        if os.environ.get("DSIMAGING_REQUIRE_R"):
            pytest.fail("The required Rscript is missing")
        pytest.skip("Rscript is unavailable; set DSIMAGING_REQUIRE_R=1 for conformance acceptance")
    settings = tmp_path / "settings.json"
    settings.write_text(text)
    settings.chmod(0o600)
    result = subprocess.run([rscript, "--vanilla", str(Path(__file__).with_name("collection_resource_helper.R")), str(settings)],
                            capture_output=True, text=True, timeout=30)
    if result.returncode == 77 and not os.environ.get("DSIMAGING_REQUIRE_R"):
        pytest.skip("Install dsImaging >= 0.7.0 and set R_LIBS_USER to run conformance")
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == {key: fields[key] for key in ("name", "url", "identity", "secret")}


def test_registration_uses_the_same_fields_as_settings(collection):
    plan = collection.resource_settings("lung.study", identity="explicit-reader", secret="explicit-secret")
    session = Mock()
    session.cookies = requests.cookies.RequestsCookieJar()
    session.get.side_effect = [Mock(status_code=200), Mock(status_code=404)]
    session.post.return_value = Mock(status_code=201)
    receipt = register_opal(base_url="https://opal.example.test", token="personal-token", resource=plan["resource"], session=session)
    payload = session.post.call_args.kwargs["json"]
    assert json.loads(payload["parameters"])["url"] == plan["resource"]["url"]
    credentials = json.loads(payload.get("credentials", "{}"))
    assert credentials.get("identity", "") == plan["resource"]["identity"]
    assert credentials.get("secret", "") == plan["resource"]["secret"]
    assert "secret" not in json.dumps(receipt) and "token" not in json.dumps(receipt)


def test_cli_prints_a_direct_handoff_with_environment_credentials(collection, tmp_path, monkeypatch):
    # Keep the mock backend's supplied client out of the saved manager profile.
    monkeypatch.setattr("dsimaging_store.app.store", lambda ctx: collection)
    monkeypatch.setenv("DSIMAGING_RESOURCE_ACCESS_KEY", "environment-reader")
    monkeypatch.setenv("DSIMAGING_RESOURCE_SECRET_KEY", '{"secret_access_key":"private","session_token":"token"}')
    result = CliRunner().invoke(main, ["resource", "lung.study", "--target", "armadillo", "--project", "research"])
    assert result.exit_code == 0, result.output
    plan = json.loads(result.output)
    assert plan["resource"]["url"].startswith("imaging+collection://lung.study?")
    if collection.backend.kind == "s3":
        assert plan["resource"]["identity"] == "environment-reader"
        assert json.loads(plan["resource"]["secret"])["session_token"] == "token"
    else:
        assert plan["resource"]["identity"] == plan["resource"]["secret"] == ""


@pytest.mark.parametrize("identity,secret", [("key", ""), ("", "secret"), ("key", '{"profile":"reader"}'),
                                            ("", '{"profile":""}'), ("key", '{"secret_access_key":"secret","session_token":""}')])
def test_incomplete_credentials_do_not_produce_a_misleading_resource(identity, secret):
    with pytest.raises(ValueError):
        validate_reader_credentials(identity, secret)
