"""Local HTTP contract checks; no hospital/cloud accounts or image downloads."""

import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
from pathlib import Path
import threading
from urllib.parse import parse_qs, urlsplit

import pytest
import requests

from dsimaging_store.connectors import ConnectorError, DICOMwebConnector, IDCConnector, XNATConnector, _HTTPSource
from test_ingest import make_dicom


@pytest.fixture
def source_server(tmp_path):
    first = tmp_path / "source/one.dcm"
    second = tmp_path / "source/two.dcm"
    make_dicom(first, sop="1.2.3.4.1")
    make_dicom(second, sop="1.2.3.4.2", z=1)
    state = {"one": first.read_bytes(), "two": second.read_bytes(), "requests": []}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            parts = urlsplit(self.path)
            state["requests"].append({"path": parts.path, "authorization": self.headers.get("Authorization"),
                                      "range": self.headers.get("Range")})
            body = None
            content_type = "application/json"
            if parts.path == "/dicom/studies/1.2.3/series":
                body = [{"0020000E": {"vr": "UI", "Value": ["1.2.3.4"]},
                         "00201209": {"vr": "IS", "Value": [state.get("expected", 2)]},
                         "00100020": {"vr": "LO", "Value": ["PATIENT"]}}]
            elif parts.path == "/dicom/studies/1.2.3/series/1.2.3.4/instances":
                body = [{"00080018": {"vr": "UI", "Value": ["1.2.3.4.1"]}},
                        {"00080018": {"vr": "UI", "Value": ["1.2.3.4.2"]}}]
            elif parts.path.endswith("/instances/1.2.3.4.1"):
                body, content_type = state["one"], "application/dicom"
            elif parts.path.endswith("/instances/1.2.3.4.2"):
                body = b"--boundary\r\nContent-Type: application/dicom\r\n\r\n" + state["two"] + b"\r\n--boundary--\r\n"
                content_type = 'multipart/related; type="application/dicom"; boundary="boundary"'
            elif parts.path == "/data/projects/P/subjects/S/experiments/E/scans":
                body = {"ResultSet": {"Result": [{"ID": "1", "type": "CT"}]}}
            elif parts.path.endswith("/resources/DICOM/files"):
                body = {"ResultSet": {"Result": [
                    {"Name": "one.dcm", "URI": state.get("xnat_uri", "/files/one.dcm"), "Size": len(state["one"])},
                    {"Name": "two.dcm", "URI": "/files/two.dcm", "Size": len(state["two"])},
                ]}}
            elif parts.path in {"/files/one.dcm", "/files/two.dcm"}:
                body, content_type = state["one" if "one" in parts.path else "two"], "application/dicom"
            if body is None:
                self.send_error(404)
                return
            if not isinstance(body, bytes):
                if isinstance(body, list):
                    query = parse_qs(parts.query)
                    offset, limit = int(query.get("offset", [0])[0]), int(query.get("limit", [100])[0])
                    body = body[offset:offset+limit]
                body = json.dumps(body).encode()
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("ETag", '"unchanged"')
            self.end_headers()
            self.wfile.write(body)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    state["url"] = f"http://127.0.0.1:{server.server_port}"
    try:
        yield state
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)


def test_dicomweb_local_http_inventory_multipart_and_resume(source_server, tmp_path):
    connector = DICOMwebConnector(source_server["url"] + "/dicom")
    series = connector.discover("1.2.3", licence="institutional permission", source_doi="10.1234/fixture")[0]
    assert series["complete"] and series["expected_instances"] == 2
    paths = connector.stage(series, tmp_path / "stage")
    assert len(paths) == 2
    assert paths[0].read_bytes() == source_server["one"]
    assert paths[1].read_bytes() == source_server["two"]
    before = len(source_server["requests"])
    assert connector.stage(series, tmp_path / "stage") == paths
    assert len(source_server["requests"]) == before
    receipt = json.loads((tmp_path / "stage/staged.json").read_text())
    assert receipt["complete"] and receipt["provenance"]["source_doi"] == "10.1234/fixture"


def test_dicomweb_incomplete_inventory_never_stages(source_server, tmp_path):
    source_server["expected"] = 3
    connector = DICOMwebConnector(source_server["url"] + "/dicom")
    series = connector.discover("1.2.3", licence="permission")[0]
    assert not series["complete"]
    with pytest.raises(ConnectorError, match="incomplete"):
        connector.stage(series, tmp_path / "stage")
    assert not (tmp_path / "stage").exists()


def test_dicomweb_staging_checks_sop_inventory(source_server, tmp_path):
    connector = DICOMwebConnector(source_server["url"] + "/dicom")
    series = connector.discover("1.2.3", licence="permission")[0]
    source_server["two"] = source_server["one"]
    with pytest.raises(ConnectorError, match="duplicate"):
        connector.stage(series, tmp_path / "stage")
    assert not (tmp_path / "stage/staged.json").exists()


def test_xnat_local_http_credentials_are_not_in_receipt(source_server, tmp_path):
    session = requests.Session()
    session.auth = ("manager", "secret-credential")
    connector = XNATConnector(source_server["url"], session=session)
    series = connector.discover("P", "S", "E", licence="approved institutional export")[0]
    paths = connector.stage(series, tmp_path / "stage")
    assert len(paths) == 2 and paths[0].read_bytes() == source_server["one"]
    assert source_server["requests"][0]["authorization"].startswith("Basic ")
    receipt = (tmp_path / "stage/staged.json").read_text()
    assert "secret-credential" not in receipt and "Authorization" not in receipt


def test_xnat_rejects_inventory_redirect_to_another_origin(source_server):
    source_server["xnat_uri"] = "https://different.example/steal"
    connector = XNATConnector(source_server["url"])
    with pytest.raises(ConnectorError, match="another origin"):
        connector.discover("P", "S", "E", licence="permission")


def test_idc_http_manifest_selection_hash_and_inventory(source_server, tmp_path):
    connector = IDCConnector()
    rows = [{"SeriesInstanceUID": "1.2.3.4", "StudyInstanceUID": "1.2.3", "PatientID": "P",
             "SOPInstanceUID": f"1.2.3.4.{index}", "url": source_server["url"] + f"/files/{name}.dcm",
             "sha256": hashlib.sha256(source_server[name]).hexdigest(), "size": len(source_server[name]),
             "licence": "CC BY 4.0", "source_doi": "10.1234/fixture", "instanceCount": 2}
            for index, name in enumerate(("one", "two"), 1)]
    series = connector.discover(rows, series_uids=["1.2.3.4"])[0]
    assert series["provenance"]["source_is_public"]
    paths = connector.stage(series, tmp_path / "stage")
    assert len(paths) == 2
    rows[0]["sha256"] = "0" * 64
    series = connector.discover(rows)[0]
    with pytest.raises(ConnectorError, match="SHA-256"):
        connector.stage(series, tmp_path / "bad-stage")


def test_idc_rejects_missing_licence_and_incomplete_inventory():
    connector = IDCConnector()
    with pytest.raises(ConnectorError, match="licence"):
        connector.discover([{"SeriesInstanceUID": "1.2.3.4", "url": "s3://bucket/one"}])
    series = connector.discover([{"SeriesInstanceUID": "1.2.3.4", "url": "s3://bucket/one",
                                 "licence": "CC0", "instanceCount": 2}])[0]
    assert not series["complete"]


def test_idc_s3_prefix_freezes_count_and_conditions_get(source_server, tmp_path):
    class Body:
        def __init__(self, value): self.value = value
        def iter_chunks(self, chunk_size): yield self.value
        def close(self): pass

    class S3:
        calls = []
        def get_paginator(self, _): return self
        def paginate(self, **kwargs):
            yield {"Contents": [{"Key": "prefix/" + name, "Size": len(source_server[name]), "ETag": '"etag"'}
                                 for name in ("one", "two")]}
        def get_object(self, **kwargs):
            self.calls.append(kwargs)
            return {"Body": Body(source_server[kwargs["Key"].split("/")[-1]])}

    s3 = S3()
    connector = IDCConnector(s3_client=s3)
    series = connector.discover([{"SeriesInstanceUID": "1.2.3.4", "instanceCount": 2,
                                 "series_aws_url": "s3://public/prefix/*", "licence": "CC0"}])[0]
    paths = connector.stage(series, tmp_path / "stage")
    assert len(paths) == 2
    assert all(call["IfMatch"] == '"etag"' for call in s3.calls)
    series["expected_instances"] = 1
    with pytest.raises(ConnectorError, match="more files"):
        connector.stage(series, tmp_path / "bad-stage")


def test_http_resume_uses_validator_and_rejects_changed_content_range(tmp_path):
    class Response:
        def __init__(self, status, headers, chunks):
            self.status_code, self.headers, self.chunks = status, headers, chunks
        def raise_for_status(self): pass
        def iter_content(self, chunk_size):
            for chunk in self.chunks:
                if isinstance(chunk, Exception): raise chunk
                yield chunk
        def close(self): pass

    class Session:
        calls = []
        responses = [Response(200, {"ETag": '"v1"', "Content-Length": "6"},
                              [b"abc", requests.ConnectionError("interrupted")]),
                     Response(206, {"ETag": '"v1"', "Content-Range": "bytes 3-5/6", "Content-Length": "3"}, [b"def"])]
        def get(self, url, **kwargs):
            self.calls.append(kwargs)
            return self.responses.pop(0)

    session = Session()
    connector = _HTTPSource("https://institution.example", session)
    target = tmp_path / "data"
    with pytest.raises(requests.ConnectionError):
        connector._download("https://institution.example/file", target, size=6)
    assert not target.exists()
    assert connector._download("https://institution.example/file", target, size=6).read_bytes() == b"abcdef"
    assert session.calls[-1]["headers"]["Range"] == "bytes=3-"
    assert session.calls[-1]["headers"]["If-Range"] == '"v1"'


def test_idc_remote_discovery_checks_echoed_filter_and_bound():
    class Response:
        status_code = 200
        def __init__(self, data): self.data = data
        def raise_for_status(self): pass
        def json(self): return self.data

    class Session:
        def post(self, url, **kwargs):
            return Response({"counts": {"filters_applied": {}}, "total_series": 0, "series": []})

    connector = IDCConnector(session=Session())
    with pytest.raises(ConnectorError, match="filter"):
        connector.discover_remote({"terms": {"PatientID": ["public-patient"]}})
    with pytest.raises(ConnectorError, match="unfiltered"):
        connector.discover_remote({})


def test_transport_rejects_embedded_secrets_and_default_insecure_http():
    with pytest.raises(ConnectorError, match="credentials"):
        DICOMwebConnector("https://user:secret@institution.example")
    with pytest.raises(ConnectorError, match="HTTPS"):
        XNATConnector("http://institution.example")
    assert XNATConnector("http://institution.example", allow_insecure=True)
