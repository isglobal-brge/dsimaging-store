"""Producer contract for dsImaging 0.7's path/size/hash series admission."""
import hashlib
import io
import json

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from moto import mock_aws

from dsimaging_store.cli import _publish_dataset_atomic, _rescan_dataset_artifacts
from dsimaging_store.manifest import scan_images
from dsimaging_store.verify import verify_dataset


@pytest.fixture
def published(tmp_path):
    series = tmp_path / "images" / "patient"
    series.mkdir(parents=True)
    (series / "b.dcm").write_bytes(b"second slice")
    (series / "a.dcm").write_bytes(b"first slice")
    samples = scan_images(str(tmp_path))
    metadata = pa.table({"sample_id": ["patient"], "patient_id": ["person"]})
    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket="imaging-data")
        s3.put_bucket_versioning(Bucket="imaging-data", VersioningConfiguration={"Status": "Enabled"})
        _publish_dataset_atomic(s3, "imaging-data", "study", samples, [],
                                extra_metadata=metadata, privacy_unit_col="patient_id",
                                label_col=None, label_levels=None, modality="ct", replace=False,
                                verify_mode="full")
        yield s3, samples


def table(s3, key):
    return pq.read_table(io.BytesIO(s3.get_object(Bucket="imaging-data", Key=key)["Body"].read()))


def write(s3, key, rows):
    buf = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows), buf)
    s3.put_object(Bucket="imaging-data", Key=key, Body=buf.getvalue())


def test_published_series_has_canonical_hash_and_immutable_slice_versions(published):
    s3, samples = published
    # Independent byte contract, matching the R consumer's documented digest.
    payload = ("patient/a.dcm\t11\t" + hashlib.sha256(b"first slice").hexdigest() + "\n"
               "patient/b.dcm\t12\t" + hashlib.sha256(b"second slice").hexdigest() + "\n")
    expected_hash = hashlib.sha256(payload.encode()).hexdigest()
    assert samples[0]["content_hash"] == expected_hash
    sm = table(s3, "datasets/study/metadata/sample_manifests.parquet").to_pylist()[0]
    assert sm["content_hash"] == expected_hash
    for item in json.loads(sm["files_json"]):
        assert item["version_id"] not in ("", "null", None)
        body = s3.get_object(Bucket="imaging-data", Key="datasets/study/source/images/" + item["path"],
                             VersionId=item["version_id"])["Body"].read()
        assert len(body) == item["size"]
        assert hashlib.sha256(body).hexdigest() == item["content_hash"]
    assert verify_dataset(s3, "imaging-data", "study").ok
    s3.put_object(Bucket="imaging-data", Key="datasets/study/source/images/patient/a.dcm", Body=b"first slice")
    assert not verify_dataset(s3, "imaging-data", "study", quick=True).ok


def test_legacy_catalog_verifies_and_rescan_migrates_without_reupload(published):
    s3, _ = published
    sm_key = "datasets/study/metadata/sample_manifests.parquet"
    idx_key = "datasets/study/indexes/content_hash_index.parquet"
    sm = table(s3, sm_key).to_pylist()
    files = json.loads(sm[0]["files_json"])
    old_hash = hashlib.sha256("".join(x["content_hash"] for x in files).encode()).hexdigest()
    sm[0]["files_json"] = json.dumps([{"path": x["path"], "role": "slice"} for x in files])
    sm[0]["content_hash"] = old_hash
    idx = table(s3, idx_key).to_pylist()
    idx[0]["content_hash"] = old_hash
    write(s3, sm_key, sm)
    write(s3, idx_key, idx)
    assert verify_dataset(s3, "imaging-data", "study").ok
    _rescan_dataset_artifacts(s3, "imaging-data", "study")
    migrated = table(s3, sm_key).to_pylist()[0]
    assert migrated["content_hash"] != old_hash
    assert json.loads(migrated["files_json"]) == files
    assert verify_dataset(s3, "imaging-data", "study").ok


def test_partial_or_tampered_slice_identity_fails_verification(published):
    s3, _ = published
    key = "datasets/study/metadata/sample_manifests.parquet"
    sm = table(s3, key).to_pylist()
    files = json.loads(sm[0]["files_json"])
    files[0].pop("content_hash")
    sm[0]["files_json"] = json.dumps(files)
    write(s3, key, sm)
    result = verify_dataset(s3, "imaging-data", "study")
    assert not result.ok
    assert any("slice hash" in item.detail for item in result.issues)
