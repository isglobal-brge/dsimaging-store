"""The portable sample never silently downloads an entire remote archive."""

import hashlib
import io
import json
from pathlib import Path
import re
import stat
import zipfile

import pytest

from dsimaging_store import samples
from dsimaging_store.ingest import IntakeError, prepare_public_sample, public_sample_sources


def test_packaged_manifest_has_terms_and_complete_byte_pins():
    manifest = samples.sample_manifest()
    assert manifest["default_sample"] == "lctsc"
    assert manifest["samples"]["lctsc"]["provenance"]["licence"] == "CC BY 3.0"
    assert "Conflicting" in manifest["samples"]["amos"]["provenance"]["licence"]
    for source in manifest["samples"].values():
        assert all(source["provenance"][key] for key in ("source", "source_doi", "licence", "licence_url", "attribution"))
        for asset in source["assets"]:
            assert asset["url"].startswith("https://")
            assert Path(asset["filename"]).name == asset["filename"]
            assert len({pin["name"] for pin in asset["members"]}) == len(asset["members"])
            for pin in asset["members"]:
                assert pin.get("bytes", pin.get("size", 0)) > 0
                assert re.fullmatch("[0-9a-f]{64}", pin["sha256"])


def test_http_download_cache_rehash_repair_and_progress(tmp_path, public_sample_server):
    server = public_sample_server
    cache = tmp_path / "cache"
    updates = []
    folder = samples.download_public_sample(cache, progress=lambda *args: updates.append(args))
    assert {p.name for p in folder.rglob("*") if p.is_file()} == {"ct.dcm", "rt.dcm"}
    assert server.requests == 1
    assert updates[0][0] == 0 and updates[-1][0] == 1
    assert any("Downloading" in message for _, message in updates)
    assert all(0 <= fraction <= 1 for fraction, _ in updates)
    assert samples.download_public_sample(cache) == folder
    assert server.requests == 1
    ct = next(folder.rglob("ct.dcm"))
    ct.write_bytes(b"corrupt")
    samples.download_public_sample(cache)
    assert ct.read_bytes() == server.contents["ct.dcm"]
    assert server.requests == 1  # Re-extract the verified archive, even offline.
    (cache / "lctsc/archives/fixture.zip").write_bytes(b"corrupt archive")
    samples.download_public_sample(cache)
    assert server.requests == 2
    assert not list(cache.rglob(".download-*")) and not list(cache.rglob(".extract-*"))
    assert stat.S_IMODE(folder.stat().st_mode) == 0o700
    assert stat.S_IMODE(ct.stat().st_mode) == 0o600
    receipt = json.loads((cache / "lctsc/source.json").read_text())
    assert receipt["assets"][0]["members"] == server.asset["members"]


def test_zip_timestamp_changes_do_not_change_the_member_pin(tmp_path, public_sample_server):
    server = public_sample_server
    first = server.body
    server.body = server.archive_bytes(server.contents, (2025, 1, 1, 0, 0, 0))
    assert first != server.body
    samples.download_public_sample(tmp_path / "cache")


@pytest.mark.parametrize("failure", ["hash", "inventory", "truncated", "declared-size", "stream-size"])
def test_failed_download_is_never_cached_and_retry_recovers(tmp_path, public_sample_server, failure):
    server = public_sample_server
    original = server.body
    if failure == "hash":
        server.body = server.archive_bytes(dict(server.contents, **{"ct.dcm": b"X" * len(server.contents["ct.dcm"])}))
    elif failure == "inventory":
        server.body = server.archive_bytes({"ct.dcm": server.contents["ct.dcm"]})
    elif failure == "truncated":
        server.body = original[:100]
    elif failure == "declared-size":
        server.headers["Content-Length"] = server.asset["maximum_download_bytes"] + 1
    else:
        server.body = original + b"X" * 256
    cache = tmp_path / "cache"
    with pytest.raises(IntakeError, match="SHA-256|inventory|invalid|size limit"):
        samples.download_public_sample(cache)
    assert not (cache / "lctsc/archives/fixture.zip").exists()
    assert not (cache / "lctsc/files").exists()
    assert not list(cache.rglob(".download-*"))
    server.body, server.headers = original, {}
    assert samples.download_public_sample(cache).is_dir()


def test_offline_mirror_is_verified_and_never_falls_back_to_network(tmp_path, public_sample_server, monkeypatch):
    server = public_sample_server
    mirror = tmp_path / "mirror"
    mirror.mkdir()
    (mirror / "fixture.zip").write_bytes(server.body)
    monkeypatch.setenv("DSIMAGING_SAMPLE_BASE", str(mirror))
    assert public_sample_sources()["lctsc"]["paths"] == [str(mirror / "fixture.zip")]
    assets = prepare_public_sample(tmp_path / "prepared", cache_dir=tmp_path / "cache")
    assert len(assets) == 2 and len({a["patient_id"] for a in assets}) == 1
    assert all(a["provenance"]["licence"] == "CC BY 3.0" for a in assets)
    image = next(a for a in assets if a["kind"] == "dicom")
    assert next(a for a in assets if a["kind"] == "rtstruct")["derived_from"] == [image["asset_id"]]
    (mirror / "fixture.zip").write_bytes(b"bad")
    with pytest.raises(IntakeError, match="invalid"):
        samples.download_public_sample(tmp_path / "second-cache")
    (mirror / "fixture.zip").unlink()
    with pytest.raises(IntakeError, match="mirror is missing"):
        samples.download_public_sample(tmp_path / "third-cache")
    assert server.requests == 0


def test_offline_errors_and_verified_cache_reuse(tmp_path, public_sample_server, monkeypatch):
    import requests

    cache = tmp_path / "cache"
    folder = samples.download_public_sample(cache)
    def offline(*args, **kwargs):
        raise requests.ConnectionError("offline fixture")
    monkeypatch.setattr(requests.Session, "get", offline)
    assert samples.download_public_sample(cache) == folder
    with pytest.raises(IntakeError, match="offline.*DSIMAGING_SAMPLE_BASE"):
        samples.download_public_sample(tmp_path / "empty-cache")
    assert not list((tmp_path / "empty-cache").rglob(".download-*"))


@pytest.mark.parametrize("name", ["../escape.dcm", "/absolute.dcm", "bad\\name.dcm"])
def test_archive_refuses_unsafe_members_even_if_hashed(tmp_path, name):
    archive = tmp_path / "bad.zip"
    with zipfile.ZipFile(archive, "w") as output:
        output.writestr(name, b"data")
    asset = {"maximum_download_bytes": 1024, "members": [{"name": name, "bytes": 4,
             "sha256": hashlib.sha256(b"data").hexdigest()}]}
    with pytest.raises(IntakeError, match="Unsafe"):
        samples._verify_archive(archive, asset)


def test_pinned_member_range_and_rehash_cache(tmp_path, monkeypatch):
    content = b"small public member"
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("sample/image.nii.gz", content)
    value = stream.getvalue()
    with zipfile.ZipFile(io.BytesIO(value)) as archive:
        entry = archive.infolist()[0]
    member = {"name": entry.filename, "filename": "image.nii.gz", "header_offset": entry.header_offset,
              "size": len(content), "compressed_size": entry.compress_size, "crc": entry.CRC,
              "sha256": hashlib.sha256(content).hexdigest()}
    monkeypatch.setattr(samples, "AMOS_MEMBERS", (member,))
    monkeypatch.setattr(samples, "AMOS_ARCHIVE_SIZE", len(value))

    class Response:
        status_code = 206
        def __init__(self, start, end):
            self.value = value[start:end+1]
            self.headers = {"Content-Range": f"bytes {start}-{end}/{len(value)}"}
        def iter_content(self, chunk_size): yield self.value
        def close(self): pass

    class Session:
        calls = 0
        def get(self, url, **kwargs):
            self.calls += 1
            start, end = map(int, kwargs["headers"]["Range"][6:].split("-"))
            return Response(start, end)

    session = Session()
    root = samples.download_public_sample(tmp_path, sample="amos", session=session)
    assert (root / "image.nii.gz").read_bytes() == content
    assert session.calls == 3
    samples.download_public_sample(tmp_path, sample="amos", session=session)
    assert session.calls == 3
    (root / "image.nii.gz").write_bytes(b"corrupt")
    samples.download_public_sample(tmp_path, sample="amos", session=session)
    assert session.calls == 6


def test_full_archive_response_is_refused_before_consuming_body():
    class Response:
        status_code = 200
        headers = {}
        def iter_content(self, chunk_size): raise AssertionError("must not consume full archive")
        def close(self): pass
    class Session:
        def get(self, *args, **kwargs): return Response()
    with pytest.raises(IntakeError, match="full-archive download refused"):
        samples._range(Session(), 0, 30)
