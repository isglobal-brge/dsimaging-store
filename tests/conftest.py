"""Make the test suite hermetic: never touch the invoking user's real HOME.

This module is imported by pytest before any test module, so the HOME
override below takes effect before ``dsimaging_store.cli`` computes its
import-time ``CONFIG_PATH``. The explicit ``CONFIG_PATH`` patch afterwards
is belt and braces (and also covers a cli module imported earlier).
"""

import os
import tempfile

_HERMETIC_HOME = tempfile.mkdtemp(prefix="dsimaging-store-tests-home-")
os.environ["HOME"] = _HERMETIC_HOME
os.environ["USERPROFILE"] = _HERMETIC_HOME

import dsimaging_store.cli as _cli  # noqa: E402

_cli.CONFIG_PATH = os.path.join(_HERMETIC_HOME, ".dsimaging.yaml")


import copy
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import threading
from types import SimpleNamespace
from urllib.parse import urlsplit
import zipfile

import pytest
import requests


@pytest.fixture
def public_sample_server(tmp_path, monkeypatch):
    """Synthetic DICOM over real loopback HTTP; any external request is a failure."""
    from dsimaging_store import samples
    from test_ingest import make_dicom

    monkeypatch.delenv("DSIMAGING_SAMPLE_BASE", raising=False)
    send = requests.Session.send
    def local_only(session, request, **kwargs):
        assert urlsplit(request.url).hostname == "127.0.0.1", "Tests must not contact a public data host"
        return send(session, request, **kwargs)
    monkeypatch.setattr(requests.Session, "send", local_only)
    contents = {"LICENSE": b"Synthetic fixture only"}
    for name, options in [("ct.dcm", {}), ("rt.dcm", dict(sop="1.2.3.5.1", series="1.2.3.5",
                                                       modality="RTSTRUCT", reference="1.2.3.4.1"))]:
        path = tmp_path / "original" / name
        make_dicom(path, patient="PUBLIC-FIXTURE", **options)
        contents[name] = path.read_bytes()
    def archive_bytes(entries, timestamp=(2020, 1, 1, 0, 0, 0)):
        stream = io.BytesIO()
        with zipfile.ZipFile(stream, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            for name, value in entries.items():
                entry = zipfile.ZipInfo(name, date_time=timestamp)
                entry.compress_type = zipfile.ZIP_DEFLATED
                archive.writestr(entry, value)
        return stream.getvalue()
    state = SimpleNamespace(body=archive_bytes(contents), status=200, headers={}, requests=0,
                            contents=contents, archive_bytes=archive_bytes)
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            state.requests += 1
            self.send_response(state.status)
            for name, value in state.headers.items():
                self.send_header(name, str(value))
            self.end_headers()
            self.wfile.write(state.body)
        def log_message(self, *args):
            pass
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    manifest = samples.sample_manifest()
    state.asset = {"format": "zip", "filename": "fixture.zip", "maximum_download_bytes": len(state.body) + 128,
                   "url": f"http://127.0.0.1:{server.server_port}/sample.zip",
                   "members": [{"name": name, "bytes": len(value), "sha256": hashlib.sha256(value).hexdigest()}
                               for name, value in contents.items()]}
    manifest["samples"]["lctsc"]["assets"] = [state.asset]
    monkeypatch.setattr(samples, "sample_manifest", lambda: copy.deepcopy(manifest))
    try:
        yield state
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)
