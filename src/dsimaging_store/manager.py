"""Private workstation state and small operations used by the manager UI.

This module deliberately has no dependency on Streamlit. Manager writer and
source-service credentials are never included in an exported resource plan or an audit entry.
Dedicated resource reader credentials are included in private resource downloads.
"""

from __future__ import annotations

import hashlib
import csv
import io
import json
import os
import secrets
import shutil
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Iterable
from urllib.parse import quote, urlsplit

import requests


def home_path(home: str | Path | None = None) -> Path:
    return Path(home or os.environ.get("DSIMAGING_HOME", "~/.dsimaging")).expanduser().resolve()


def private_directory(path: str | Path) -> Path:
    directory = Path(path).expanduser().resolve()
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    directory.chmod(0o700)
    return directory


def _private_json(path: Path, data: dict) -> None:
    private_directory(path.parent)
    descriptor, temporary = tempfile.mkstemp(prefix=".save-", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            json.dump(data, handle, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        path.chmod(0o600)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def load_profile(home: str | Path | None = None) -> dict | None:
    path = home_path(home) / "profile.json"
    if not path.exists():
        return None
    with path.open(encoding="utf-8") as handle:
        profile = json.load(handle)
    if not isinstance(profile, dict) or profile.get("backend") not in {"filesystem", "s3"}:
        raise ValueError("The saved store profile is invalid. Check profile.json in the manager home.")
    path.chmod(0o600)
    return profile


def save_profile(home: str | Path, config: dict) -> None:
    if config.get("backend") not in {"filesystem", "s3"}:
        raise ValueError("Choose a folder or an S3 store.")
    _private_json(home_path(home) / "profile.json", config)


def pseudonym_secret(home: str | Path) -> str:
    """Keep stable HMAC pseudonyms across batches without putting a salt in UI state."""
    root = private_directory(home_path(home))
    path = root / ".pseudonym-key"
    try:
        descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:
        path.chmod(0o600)
        return path.read_text(encoding="ascii").strip()
    value = secrets.token_hex(32)
    with os.fdopen(descriptor, "w", encoding="ascii") as handle:
        handle.write(value + "\n")
    return value


def audit(home: str | Path, action: str, **details) -> None:
    """Write only explicitly non-secret action metadata."""
    safe = {key: value for key, value in details.items()
            if key in {"collection_id", "revision", "backend", "target", "count"}}
    path = private_directory(home_path(home)) / "manager-audit.jsonl"
    descriptor = os.open(path, os.O_APPEND | os.O_CREAT | os.O_WRONLY, 0o600)
    with os.fdopen(descriptor, "a", encoding="utf-8") as handle:
        handle.write(json.dumps({"at": datetime.now(timezone.utc).isoformat(),
                                 "action": action, **safe}) + "\n")
    path.chmod(0o600)


def stage_uploads(home: str | Path, files: Iterable,
                  progress: Callable[[float, str], None] | None = None,
                  max_file_bytes: int = 1024 ** 3) -> list[str]:
    """Stage Streamlit/BytesIO uploads in verifiable, restartable chunks.

    Browser uploads are received by Streamlit first. Reselecting the same files
    resumes local staging; no incomplete source is passed to the indexer.
    """
    from .ingest import SafeUpload, safe_extract_zip

    uploads = list(files)
    if not uploads:
        raise ValueError("Choose at least one file or folder.")
    root = private_directory(home_path(home) / "uploads")
    prepared = []
    for uploaded in uploads:
        digest = hashlib.sha256()
        uploaded.seek(0)
        size = 0
        while chunk := uploaded.read(1024 * 1024):
            digest.update(chunk)
            size += len(chunk)
        prepared.append((uploaded, size, digest.hexdigest()))
    signature = hashlib.sha256(json.dumps(
        sorted((item.name, size, digest) for item, size, digest in prepared)
    ).encode()).hexdigest()
    transfer = SafeUpload(root, max_bytes=max_file_bytes)
    total = sum(size for _, size, _ in prepared)
    completed = 0
    results = []
    for uploaded, size, digest in prepared:
        uploaded.seek(0)
        offset = 0
        result = None
        # Repeated chunks are verified by SafeUpload before being accepted.
        while offset < size or result is None:
            chunk = uploaded.read(1024 * 1024)
            result = transfer.put_chunk(signature, uploaded.name, offset,
                                        chunk, size, sha256=digest)
            offset += len(chunk)
            if progress:
                progress(min(1.0, (completed + offset) / max(total, 1)), uploaded.name)
            if not chunk:
                break
        if not result or not result.get("complete"):
            raise ValueError("The transfer is incomplete. Select the same files to resume it.")
        path = Path(result["path"])
        if path.suffix.lower() == ".zip":
            unpacked = root / (signature + "-unpacked") / digest
            safe_extract_zip(path, unpacked, max_bytes=1024 * 1024 * 1024)
            results.append(str(unpacked))
        else:
            results.append(str(path))
        completed += size
    return results


def clear_intake(home: str | Path) -> None:
    """Remove only owned temporary intake, including failed upload fragments."""
    root = home_path(home)
    for name in ("uploads", "prepared", "connector-stage"):
        path = root / name
        if path.is_symlink():
            path.unlink()
        elif path.exists():
            shutil.rmtree(path)


def mapping_from_rows(rows: list[dict]) -> dict[str, str]:
    mapping = {}
    for row in rows:
        source, patient = row.get("source", ""), row.get("patient_id", "")
        if not source and not patient:
            continue
        if (not isinstance(source, str) or not source.strip() or not isinstance(patient, str)
                or not patient or patient != patient.strip() or len(patient.encode()) > 256
                or any(c in source + patient for c in "\r\n\x00")):
            raise ValueError("Every mapping row needs an original ID and a patient ID without surrounding spaces or line breaks.")
        if source in mapping:
            raise ValueError("Each original ID, filename or folder may appear only once in the mapping.")
        mapping[source] = patient
    return mapping


def read_mapping_csv(data: bytes) -> list[dict]:
    try:
        reader = csv.DictReader(io.StringIO(data.decode("utf-8-sig")), strict=True)
        if reader.fieldnames != ["source", "patient_id"] and reader.fieldnames != ["patient_id", "source"]:
            raise ValueError("Patient mapping CSV needs exactly two columns: source, patient_id.")
        rows = list(reader)
        if any(None in row or None in row.values() for row in rows):
            raise ValueError("Each CSV row must contain both source and patient_id columns.")
        mapping_from_rows(rows)
        return rows
    except (UnicodeDecodeError, csv.Error):
        raise ValueError("Use a UTF-8 CSV with columns source, patient_id.") from None


def register_opal(*, base_url: str, token: str, resource: dict,
                  identity: str | None = None, secret: str | None = None,
                  session: requests.Session | None = None) -> dict:
    """Create an Opal resourcer reference using a manager's personal token.

    Mirrors opalr::opal.resource_extension_create's public HTTP contract. Existing
    references are never replaced. Tokens and reader secrets stay out of results.
    """
    parsed = urlsplit(base_url)
    if (parsed.scheme not in {"https", "http"} or not parsed.hostname
            or parsed.username or parsed.password or parsed.query or parsed.fragment
            or any(part in {".", ".."} for part in parsed.path.split("/"))
            or any(character in base_url for character in "\r\n\t")
            or (parsed.scheme == "http" and parsed.hostname not in {"localhost", "127.0.0.1", "::1"})):
        raise ValueError("Use an HTTPS Opal URL, or HTTP on localhost.")
    if not token:
        raise ValueError("Enter your own Opal personal access token.")
    if not resource.get("project") or not resource.get("name") or not resource.get("url"):
        raise ValueError("The resource must have a project, name and URL.")
    identity = resource.get("identity", "") if identity is None else identity
    secret = resource.get("secret", "") if secret is None else secret
    client = session or requests.Session()
    owns_session = session is None
    root = base_url.rstrip("/")
    root = root if root.endswith("/ws") else root + "/ws"
    headers = {"X-Opal-Auth": token, "Accept": "application/json"}
    try:
        login = client.get(root + "/system/subject-profile/_current", headers=headers, timeout=(5, 30), allow_redirects=False)
        if login.status_code != 200:
            raise ValueError(f"Opal authentication failed (HTTP {login.status_code}).")
        csrf = client.cookies.get("XSRF-TOKEN")
        if csrf:
            headers["X-XSRF-TOKEN"] = csrf
        project = quote(str(resource["project"]), safe="")
        name = quote(str(resource["name"]), safe="")
        exists = client.get(f"{root}/project/{project}/resource/{name}", headers=headers,
                            timeout=(5, 30), allow_redirects=False)
        if exists.status_code == 200:
            raise ValueError("This Opal resource already exists. Choose a new name for this release.")
        if exists.status_code != 404:
            raise ValueError(f"Opal resource lookup failed (HTTP {exists.status_code}).")
        parameters = {"url": resource["url"], "_package": "dsImaging"}
        if resource.get("format"):
            parameters["format"] = resource["format"]
        payload = {"provider": "resourcer", "factory": "default",
                   "project": resource["project"], "name": resource["name"],
                   "parameters": json.dumps(parameters)}
        if identity or secret:
            payload["credentials"] = json.dumps({"identity": identity,
                                                   "identifier": identity, "secret": secret})
        response = client.post(f"{root}/project/{project}/resources", json=payload,
                               headers=headers, timeout=(5, 30), allow_redirects=False)
        if response.status_code not in {200, 201, 204}:
            raise ValueError(f"Opal registration failed (HTTP {response.status_code}).")
        return {"registered": True, "target": "opal", "project": resource["project"],
                "name": resource["name"]}
    except requests.RequestException as exc:
        # Request exceptions can contain authenticated URLs or provider responses.
        raise ValueError("Could not reach Opal. Check its URL, certificate and network access.") from exc
    finally:
        if owns_session:
            client.close()
