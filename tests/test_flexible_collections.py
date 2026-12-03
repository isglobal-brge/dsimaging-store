"""Bounded reference-contract tests; exercise real disk and mocked S3 protocol."""

import hashlib
import io
import json
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import boto3
import pyarrow.parquet as pq
import pytest
import yaml
from moto import mock_aws

from dsimaging_store.backends import ConflictError, FilesystemBackend, IntegrityError, S3Backend
from dsimaging_store.collection import CollectionStore


@pytest.fixture(params=["filesystem", "s3"])
def store(request, tmp_path):
    if request.param == "filesystem":
        value = CollectionStore({"root": str(tmp_path / "store"), "cache_roots": [str(tmp_path / "cache")]})
        value.create_collection("study", project="research", title="Research images")
        yield value
    else:
        with mock_aws():
            client = boto3.client("s3", region_name="us-east-1")
            client.create_bucket(Bucket="imaging-data")
            client.put_bucket_versioning(Bucket="imaging-data", VersioningConfiguration={"Status": "Enabled"})
            value = CollectionStore({"backend": "s3", "bucket": "imaging-data", "client": client,
                                    "state_dir": str(tmp_path / "state"), "cache_roots": [str(tmp_path / "cache")]})
            value.create_collection("study", project="research", title="Research images")
            yield value


def asset(tmp_path, name="scan", patient="person", **extra):
    path = tmp_path / (name + ".nii.gz")
    path.write_bytes((name + "-image-bytes").encode())
    return {"path": str(path), "patient_id": patient, "asset_id": name,
            "provenance": {"source_doi": "10.1234/example", "licence": "CC-BY-4.0"}, **extra}


def read_table(store, spec):
    data = store.backend.read(store.backend.key_from_uri(spec["uri"]))
    if spec["format"] == "parquet":
        return pq.read_table(io.BytesIO(data)).to_pylist()
    import csv
    return list(csv.DictReader(io.StringIO(data.decode())))


def test_release_idempotency_immutable_previous_and_cas(store, tmp_path):
    first = asset(tmp_path)
    released = store.finalize("study", [first], "first", expected_revision=None)
    assert store.finalize("study", [first], "first", expected_revision=None) == released
    assert len(store.revisions("study")) == 1
    assert store.repair()["ok"]
    old_uri = released["assets"][0]["files"][0]["uri"]
    old_data = store.backend.read(store.backend.key_from_uri(old_uri))
    Path(first["path"]).write_bytes(b"new image bytes")
    with pytest.raises(ConflictError, match="different input"):
        store.finalize("study", [first], "first", expected_revision=None)
    updated = store.finalize("study", [first], "second", expected_revision=released["revision"])
    assert updated["parent_revision"] == released["revision"]
    assert updated["revision"] != released["revision"]
    assert store.backend.read(store.backend.key_from_uri(old_uri)) == old_data
    with pytest.raises(ConflictError, match="expected_revision"):
        store.finalize("study", [first], "third", expected_revision=released["revision"])


def test_canonical_dicom_reader_view_and_resource_scoping(store, tmp_path):
    series = tmp_path / "series"
    series.mkdir()
    (series / "b.dcm").write_bytes(b"second slice")
    (series / "a.dcm").write_bytes(b"first slice")
    released = store.finalize("study", [{"path": str(series), "asset_id": "ct", "patient_id": "person"}], "dicom")
    manifest = yaml.safe_load(store.backend.read(store.backend.key_from_uri(released["manifest_uri"])))
    samples = read_table(store, manifest["sample_manifests"])
    index = read_table(store, manifest["content_hash_index"])
    files = json.loads(samples[0]["files_json"])
    expected = "".join(f"ct/{name}\t{len(value)}\t{hashlib.sha256(value).hexdigest()}\n"
                       for name, value in [("a.dcm", b"first slice"), ("b.dcm", b"second slice")])
    assert samples[0]["content_hash"] == hashlib.sha256(expected.encode()).hexdigest()
    assert index[0]["content_hash"] == samples[0]["content_hash"]
    assert int(index[0]["size"]) == sum(x["size"] for x in files)
    assert len(files) == 2
    if store.backend.kind == "s3":
        assert all(x["version_id"] for x in files)
    plan = store.resource_settings("study")
    assert "secret_key" not in json.dumps(plan)
    assert plan["revision"] == released["revision"]
    assert plan["registered"] is False
    location = urlsplit(plan["resource"]["url"])
    query = parse_qs(location.query)
    assert location.scheme == "imaging+collection"
    assert location.netloc == "study"
    assert query["manifest"] == [released["collection_uri"]]
    assert query["revision"] == [released["revision"]]
    assert query["sha256"] == [hashlib.sha256(store.backend.read(store.backend.key_from_uri(released["collection_uri"]))).hexdigest()]
    assert "registry" not in plan and "registry_path" not in plan
    if store.backend.kind == "filesystem":
        assert plan["resource"]["identity"] == plan["resource"]["secret"] == ""
    else:
        override = store.resource_settings("study", resource_endpoint="https://images.institution.example:9443")
        assert parse_qs(urlsplit(override["resource"]["url"]).query)["endpoint"] == ["https://images.institution.example:9443"]
        assert parse_qs(urlsplit(override["resource"]["url"]).query)["region"] == ["us-east-1"]
        explicit = store.resource_settings("study", resource_endpoint="https://s3.example.org", resource_region="eu-west-1")
        assert parse_qs(urlsplit(explicit["resource"]["url"]).query)["region"] == ["eu-west-1"]
        with pytest.raises(ValueError, match="resource_endpoint"):
            store.resource_settings("study", resource_endpoint="https://user:secret@example.com/path")


def test_relations_derived_generation_and_deletion_cascade(store, tmp_path):
    first = asset(tmp_path, "p1ct", "p1")
    second = asset(tmp_path, "p2ct", "p2")
    old = store.finalize("study", [first, second], "sources")
    derived = asset(tmp_path, "map", "p2", role="derived", kind="embedding", derived_from=["p1ct", "p2ct"])
    new = store.add_derived("study", [derived], "derive", conversion={"name": "fixture", "parameters": {"spacing": 1}})
    assert len(new["assets"]) == 3
    assert len(new["cases"]) == 2
    assert new["conversion"]["parameters"] == {"spacing": 1}
    assert new["reader_projection"]["unprojected_assets"] == ["map"]
    if store.backend.kind == "filesystem":
        scratch = Path(old["manifest_uri"]).parent / "data" / "p1ct" / ".transfer-abandoned"
    else:
        scratch = store.backend.state_dir / "copies" / "collections" / "study" / "revisions" / old["revision"] / "data" / "p1ct" / "copy-abandoned"
    scratch.parent.mkdir(parents=True, exist_ok=True)
    scratch.write_bytes(b"interrupted private transfer")
    local_cache = tmp_path / "cache" / "cache-1"
    local_cache.mkdir(parents=True)
    (local_cache / "pixels").write_bytes(b"sensitive")
    store.register_cache("study", "cache-1", patient_ids=["p1", "p2"], local_paths=[str(local_cache)])
    receipt = store.delete_patient("study", "p1")
    assert receipt["storage_status"] == "complete"
    assert receipt["compute_cache_coordination_required"]
    assert receipt["removed_asset_count"] == 2
    assert receipt["purged_registered_caches"] == 1
    assert not local_cache.exists()
    assert not scratch.exists()
    assert [a["asset_id"] for a in store.current("study")["assets"]] == ["p2ct"]
    assert store.delete_patient("study", "p1") == receipt
    for rev in (old, new):
        assert not store.backend.all_keys("collections/study/revisions/" + rev["revision"] + "/")
        with pytest.raises(IntegrityError, match="revoked"):
            store._revision("study", rev["revision"])
    with pytest.raises(ValueError, match="deleted patient"):
        store.finalize("study", [first], "reintroduce")


def test_failed_transfer_is_resumed_without_changing_revision(store, tmp_path):
    source = asset(tmp_path)
    original = store.backend.put_file
    with patch.object(store.backend, "put_file", side_effect=OSError("connection interrupted")):
        with pytest.raises(OSError):
            store.finalize("study", [source], "retry")
    assert store.current("study") is None
    pending = store.repair()["pending_jobs"]
    assert len(pending) == 1
    released = store.finalize("study", [source], "retry")
    assert pending[0]["revision"] == released["revision"]
    assert store.repair()["ok"]


def test_crash_after_current_commit_recovers_receipt(store, tmp_path):
    source = asset(tmp_path)
    original = store._write_json
    def fail_receipt(key, value, **kwargs):
        if "/jobs/" in key and value.get("status") == "complete":
            raise OSError("crashed after pointer")
        return original(key, value, **kwargs)
    with patch.object(store, "_write_json", side_effect=fail_receipt):
        with pytest.raises(OSError):
            store.finalize("study", [source], "receipt")
    released = store.current("study")
    assert store.finalize("study", [source], "receipt") == released
    assert store.repair()["ok"]
    if store.backend.kind == "filesystem":
        generated = yaml.safe_load(Path(store.backend.uri("registry.yaml")).read_text())
        assert released["reader_projection"]["resource_id"] in generated


def test_deletion_waits_for_active_writer_and_retries(store, tmp_path):
    store.finalize("study", [asset(tmp_path)], "initial")
    with store._writing("study"):
        with pytest.raises(ConflictError, match="still active"):
            store.delete_patient("study", "person")
        with pytest.raises(ConflictError, match="Deletion"):
            store.finalize("study", [], "blocked")
    assert store.delete_patient("study", "person")["storage_status"] == "complete"
    assert store.current("study")["assets"] == []


def test_deletion_resume_after_backend_failure(store, tmp_path):
    original = store.backend.delete
    store.finalize("study", [asset(tmp_path)], "initial")
    def fail_data(key, **kwargs):
        if "/data/" in key:
            raise OSError("backend offline")
        return original(key, **kwargs)
    with patch.object(store.backend, "delete", side_effect=fail_data):
        with pytest.raises(OSError):
            store.delete_patient("study", "person")
    with pytest.raises(ConflictError, match="Deletion"):
        store.finalize("study", [], "must-wait")
    assert any(item["kind"] == "deletion_pending" for item in store.repair("study")["issues"])
    assert store.delete_patient("study", "person")["storage_status"] == "complete"
    assert store.repair()["ok"]


def test_geometry_provenance_and_invalid_lineage(store, tmp_path):
    source = asset(tmp_path, geometry={"shape": [2, 3, 4], "spacing_mm": [1, 1, 2], "frame_of_reference": "pseudonymous-frame"})
    released = store.finalize("study", [source], "geometry")
    assert released["series"][0]["provenance"]["licence"] == "CC-BY-4.0"
    assert released["series"][0]["geometry"]["spacing_mm"] == [1, 1, 2]
    bad = asset(tmp_path, "derived", derived_from=["unknown"])
    with pytest.raises(ValueError, match="Unknown derived"):
        store.add_derived("study", [bad], "unknown")
    bad["derived_from"] = ["derived"]
    with pytest.raises(ValueError, match="itself"):
        store.add_derived("study", [bad], "self")


def test_derived_identity_retains_original_inputs_and_marks_stale(store, tmp_path):
    source = asset(tmp_path)
    store.finalize("study", [source], "initial")
    derived = asset(tmp_path, "map", role="derived", derived_from=["scan"])
    generation = store.add_derived("study", [derived], "derive", conversion={"tool": "fixture", "version": "1"})
    previous = next(a for a in generation["assets"] if a["asset_id"] == "map")
    assert previous["derived_inputs"][0]["revision"] == generation["revision"]
    assert previous["lineage_status"] == "current"
    Path(source["path"]).write_bytes(b"new image")
    updated = store.finalize("study", [source], "replace-source")
    carried = next(a for a in updated["assets"] if a["asset_id"] == "map")
    assert carried["generation_id"] == previous["generation_id"]
    assert carried["derived_inputs"] == previous["derived_inputs"]
    assert carried["lineage_status"] == "stale"


def test_non_dicom_bundle_is_retained_without_false_dicom_projection(store, tmp_path):
    folder = tmp_path / "wsi-bundle"
    folder.mkdir()
    (folder / "slide.mrxs").write_bytes(b"mrxs")
    (folder / "slide.dat").write_bytes(b"image tiles")
    bundle = {"path": str(folder), "asset_id": "wsi", "patient_id": "person", "kind": "wsi", "primary_file": "slide.mrxs"}
    released = store.finalize("study", [asset(tmp_path), bundle], "bundle")
    saved = next(a for a in released["assets"] if a["asset_id"] == "wsi")
    assert saved["source_kind"] == "file_bundle"
    assert saved["primary_file"] == "slide.mrxs"
    assert released["reader_projection"]["unprojected_assets"] == ["wsi"]


def test_repair_detects_data_and_catalog_corruption(store, tmp_path):
    released = store.finalize("study", [asset(tmp_path)], "integrity")
    item = released["assets"][0]["files"][0]
    key = store.backend.key_from_uri(item["uri"])
    if store.backend.kind == "s3":
        # A current replacement cannot alter a version-pinned release.
        store.backend.write(key, b"corrupt")
        assert store.repair()["ok"]
        store.backend.client.delete_object(Bucket=store.backend.bucket, Key=store.backend.full_key(key), VersionId=item["version_id"])
    else:
        Path(item["uri"]).write_bytes(b"corrupt")
    assert any(issue["kind"] == "integrity" for issue in store.repair()["issues"])


def test_filesystem_refuses_escape_and_symlink(tmp_path):
    backend = FilesystemBackend({"root": str(tmp_path / "store")})
    for key in ("../escape", "/absolute", "a//b", "a/./b"):
        with pytest.raises(ValueError):
            backend.write(key, b"no")
    (backend.root / "alias").symlink_to(tmp_path, target_is_directory=True)
    with pytest.raises(ValueError):
        backend.write("alias/escape", b"no")


def test_s3_import_exact_versions_and_resume(tmp_path):
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="source-data")
        client.put_bucket_versioning(Bucket="source-data", VersioningConfiguration={"Status": "Enabled"})
        client.put_object(Bucket="source-data", Key="export/ct/a.dcm", Body=b"a")
        client.put_object(Bucket="source-data", Key="export/ct/b.dcm", Body=b"b")
        destination = CollectionStore({"root": str(tmp_path / "destination")})
        destination.create_collection("study")
        source = {"bucket": "source-data", "client": client, "state_dir": str(tmp_path / "state"),
                  "deidentification_review": "approved"}
        with pytest.raises(ValueError, match="approved de-identification"):
            destination.import_s3("study", {**source, "deidentification_review": None},
                                  prefix="export/", idempotency_key="unreviewed", patient_map={"ct": "p1"})
        with pytest.raises(ValueError, match="patient mapping"):
            destination.import_s3("study", source, prefix="export/", idempotency_key="import")
        released = destination.import_s3("study", source, prefix="export/", idempotency_key="import", patient_map={"ct": "p1"})
        repeated = destination.import_s3("study", source, prefix="export/", idempotency_key="import", patient_map={"ct": "p1"})
        assert released == repeated
        assert released["assets"][0]["source_kind"] == "dicom_series"
        assert all(obj["version_id"] for obj in released["assets"][0]["provenance"]["objects"])
        assert destination.repair()["ok"]


def test_s3_multipart_resumes_completed_parts(tmp_path):
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="imaging-data")
        backend = S3Backend({"bucket": "imaging-data", "client": client,
                             "state_dir": str(tmp_path / "state"), "multipart_part_size": 5 * 1024 * 1024})
        path = tmp_path / "large.bin"
        path.write_bytes(b"a" * (5 * 1024 * 1024) + b"b" * (1024 * 1024))
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        original = client.upload_part
        def interrupted(**kwargs):
            if kwargs["PartNumber"] == 2:
                raise OSError("connection lost")
            return original(**kwargs)
        with patch.object(client, "upload_part", side_effect=interrupted):
            with pytest.raises(OSError):
                backend.put_file("objects/large", path, sha256=digest)
        with patch.object(client, "upload_part", wraps=original) as resumed:
            backend.put_file("objects/large", path, sha256=digest)
            assert [call.kwargs["PartNumber"] for call in resumed.call_args_list] == [2]
        assert backend.verify("objects/large", digest, path.stat().st_size)


def test_compare_and_swap_rejects_stale_file_etag(tmp_path):
    backend = FilesystemBackend({"root": str(tmp_path)})
    first = backend.write("current.json", b"one", if_absent=True)
    backend.write("current.json", b"two", expected_etag=first["etag"])
    with pytest.raises(ConflictError):
        backend.write("current.json", b"three", expected_etag=first["etag"])


def test_native_aws_handoff_uses_sdk_endpoint_rules_and_signing_region(tmp_path):
    with mock_aws():
        client = boto3.client("s3", region_name="eu-west-1")
        client.create_bucket(Bucket="native-aws-images", CreateBucketConfiguration={"LocationConstraint": "eu-west-1"})
        store = CollectionStore({"backend": "s3", "bucket": "native-aws-images", "region": "eu-west-1",
                                 "client": client, "state_dir": str(tmp_path / "state")})
        store.create_collection("native")
        store.finalize("native", [asset(tmp_path)], "initial")
        plan = store.resource_settings("native")
        query = parse_qs(urlsplit(plan["resource"]["url"]).query, keep_blank_values=True)
        assert query["endpoint"] == [""]
        assert query["region"] == ["eu-west-1"]
        assert store.backend.endpoint is None
        assert store.backend.region == "eu-west-1"
        override = store.resource_settings("native", resource_endpoint="https://institution.example")
        overridden = parse_qs(urlsplit(override["resource"]["url"]).query, keep_blank_values=True)
        assert overridden["endpoint"] == ["https://institution.example"]
        assert overridden["region"] == ["eu-west-1"]
        assert "aws.s3" not in json.dumps(plan)
