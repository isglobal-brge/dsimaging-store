import json
from unittest.mock import patch

import boto3
import pytest
from click.testing import CliRunner
from moto import mock_aws

from dsimaging_store.cli import main
from dsimaging_store.probe import probe_store


@pytest.fixture
def s3():
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="imaging-data")
        yield client


def test_probe_refuses_unversioned_bucket_without_writes(s3):
    with patch.object(s3, "put_object", wraps=s3.put_object) as put:
        result = probe_store(s3, "imaging-data")
    assert not result["ok"]
    put.assert_not_called()


def test_probe_preserves_datasets_and_cleans_all_scratch_versions(s3):
    s3.put_bucket_versioning(Bucket="imaging-data", VersioningConfiguration={"Status": "Enabled"})
    s3.put_object(Bucket="imaging-data", Key="datasets/study/source/images/a", Body=b"protected")
    result = probe_store(s3, "imaging-data")
    assert result["ok"], result
    assert len(result["checks"]) == 9
    remaining = s3.list_object_versions(Bucket="imaging-data")
    assert [item["Key"] for item in remaining["Versions"]] == ["datasets/study/source/images/a"]
    assert not remaining.get("DeleteMarkers")


def test_probe_rejects_ignored_condition_and_still_cleans(s3):
    s3.put_bucket_versioning(Bucket="imaging-data", VersioningConfiguration={"Status": "Enabled"})
    put = s3.put_object

    def ignoring_condition(**kwargs):
        kwargs.pop("IfNoneMatch", None)
        return put(**kwargs)

    with patch.object(s3, "put_object", side_effect=ignoring_condition):
        result = probe_store(s3, "imaging-data")
    assert not result["ok"]
    assert result["checks"][1]["name"] == "Conditional create"
    assert result["checks"][-1] == {"name": "Cleanup", "status": "OK"}
    assert not s3.list_object_versions(Bucket="imaging-data").get("Versions")


def test_probe_reports_cleanup_failure(s3):
    s3.put_bucket_versioning(Bucket="imaging-data", VersioningConfiguration={"Status": "Enabled"})
    with patch.object(s3, "delete_object", side_effect=PermissionError("denied")):
        result = probe_store(s3, "imaging-data")
    assert not result["ok"]
    assert result["checks"][-1]["name"] == "Cleanup"
    assert result["checks"][-1]["status"] == "FAIL"
    assert result["scratch_prefix"].startswith("_controller/probes/")


def test_cli_probe_requires_explicit_write_flag_before_client_creation():
    with patch("dsimaging_store.cli._get_s3") as client:
        result = CliRunner().invoke(main, ["store", "probe"])
    assert result.exit_code == 1
    assert "--write-checks" in result.output
    client.assert_not_called()


def test_doctor_supports_bucket_scoped_role_and_fails_disabled_versioning(s3):
    # Account-wide bucket inventory must not be required by a bucket operator.
    with patch("dsimaging_store.cli._get_s3", return_value=s3), \
            patch.object(s3, "list_buckets", side_effect=PermissionError("denied")) as listing:
        result = CliRunner().invoke(main, ["doctor", "--skip-controller", "--output", "json"])
    assert result.exit_code == 1
    payload = json.loads(result.output)
    assert any(x["name"] == "Versioning" and x["status"] == "FAIL" for x in payload["checks"])
    listing.assert_not_called()
    s3.put_bucket_versioning(Bucket="imaging-data", VersioningConfiguration={"Status": "Enabled"})
    with patch("dsimaging_store.cli._get_s3", return_value=s3):
        result = CliRunner().invoke(main, ["doctor", "--skip-controller", "--output", "json"])
    assert result.exit_code == 0, result.output


def test_doctor_marker_access_failure_keeps_json_output(s3):
    s3.put_bucket_versioning(Bucket="imaging-data", VersioningConfiguration={"Status": "Enabled"})
    with patch("dsimaging_store.cli._get_s3", return_value=s3), \
            patch("dsimaging_store.cli.head_object", side_effect=PermissionError("denied")):
        result = CliRunner().invoke(main, ["doctor", "--skip-controller", "--output", "json"])
    assert result.exit_code == 1
    assert json.loads(result.output)["ok"] is False
