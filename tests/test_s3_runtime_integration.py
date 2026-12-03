"""Opt-in bounded local S3 binary qualification; never downloads a dataset.

DSIMAGING_S3_INTEGRATION_CONFIG=/private/service.json pytest -q this_file
The JSON supplies manager credentials. All mutation stays under one random test
prefix in its existing bucket. Credentials are never printed or put in reports.
"""

import hashlib
import json
import os
import secrets
from pathlib import Path
from unittest.mock import patch

import pytest

from dsimaging_store.backends import ConflictError, S3Backend
from dsimaging_store.collection import CollectionStore


@pytest.fixture
def live_store(tmp_path):
    filename = os.environ.get("DSIMAGING_S3_INTEGRATION_CONFIG")
    if not filename:
        pytest.skip("Set DSIMAGING_S3_INTEGRATION_CONFIG for the local S3 binary test")
    original = json.loads(Path(filename).read_text())
    endpoint = original.get("endpoint") or original.get("endpoint_url") or ""
    if not endpoint.startswith(("http://127.0.0.1:", "http://localhost:", "https://127.0.0.1:", "https://localhost:")):
        raise ValueError("This destructive scratch test is restricted to a loopback S3 binary")
    config = {**original, "backend": "s3", "prefix": "qualification/" + secrets.token_hex(12),
              "state_dir": str(tmp_path / "transfers"), "multipart_part_size": 5 * 1024 * 1024,
              "cache_roots": [str(tmp_path / "cache")]}
    store = CollectionStore(config)
    try:
        yield store, config
    finally:
        store.backend.abort_transfers("")
        for key in store.backend.all_keys():
            store.backend.delete(key)


def test_real_s3_conditions_range_multipart_resume_and_deletion(live_store, tmp_path):
    store, config = live_store
    backend = store.backend
    created = backend.write("conditions/key", b"first", if_absent=True)
    with pytest.raises(ConflictError):
        backend.write("conditions/key", b"second", if_absent=True)
    backend.write("conditions/key", b"second", expected_etag=created["etag"])
    with pytest.raises(ConflictError):
        backend.write("conditions/key", b"third", expected_etag=created["etag"])

    large = tmp_path / "large.nii"
    large.write_bytes(b"a" * (5 * 1024 * 1024) + b"b" * (1024 * 1024))
    digest = hashlib.sha256(large.read_bytes()).hexdigest()
    original_upload = backend.client.upload_part
    def interrupt_second(**kwargs):
        if kwargs["PartNumber"] == 2:
            raise OSError("deliberate interruption")
        return original_upload(**kwargs)
    with patch.object(backend.client, "upload_part", side_effect=interrupt_second):
        with pytest.raises(OSError):
            backend.put_file("transfers/large", large, sha256=digest)
    with patch.object(backend.client, "upload_part", wraps=original_upload) as resumed:
        backend.put_file("transfers/large", large, sha256=digest)
        assert [call.kwargs["PartNumber"] for call in resumed.call_args_list] == [2]
    response = backend.client.get_object(Bucket=backend.bucket, Key=backend.full_key("transfers/large"), Range="bytes=5242880-5242884")
    assert response["Body"].read() == b"bbbbb"
    response["Body"].close()

    store.create_collection("smoke")
    first = {"path": str(large), "patient_id": "p1", "asset_id": "ct1"}
    tiny = tmp_path / "second.nii"
    tiny.write_bytes(b"second patient")
    second = {"path": str(tiny), "patient_id": "p2", "asset_id": "ct2"}
    released = store.finalize("smoke", [first, second], "initial")
    assert store.finalize("smoke", [first, second], "initial") == released
    cache = tmp_path / "cache" / "patient-cache"
    cache.mkdir(parents=True)
    (cache / "pixels").write_bytes(b"private")
    store.register_cache("smoke", "local", patient_ids=["p1"], local_paths=[str(cache)])
    assert store.repair("smoke")["ok"]
    receipt = store.delete_patient("smoke", "p1")
    assert receipt["storage_status"] == "complete"
    assert receipt["purged_registered_caches"] == 1
    assert not cache.exists()
    assert [a["patient_id"] for a in store.current("smoke")["assets"]] == ["p2"]
    assert store.repair("smoke")["ok"]
    assert backend.all_keys("collections/smoke/revisions/" + released["revision"] + "/") == []


def test_real_s3_import_hashes_and_pinned_provenance(live_store, tmp_path):
    store, config = live_store
    store.backend.write("sources/series/a.dcm", b"first synthetic slice", if_absent=True)
    store.backend.write("sources/series/b.dcm", b"second synthetic slice", if_absent=True)
    destination = CollectionStore({"root": str(tmp_path / "filesystem")})
    destination.create_collection("imported")
    kwargs = {"prefix": "sources/", "idempotency_key": "import",
              "patient_map": {"series": {"patient_id": "p1", "asset_id": "series", "provenance": {"licence": "CC0-1.0"}}},
              "deidentification_review": "approved"}
    released = destination.import_s3("imported", config, **kwargs)
    assert destination.import_s3("imported", config, **kwargs) == released
    provenance = released["assets"][0]["provenance"]
    assert provenance["deidentification_review"] == "approved"
    assert len(provenance["objects"]) == 2
    assert all(len(item["sha256"]) == 64 for item in provenance["objects"])
    assert destination.repair()["ok"]
