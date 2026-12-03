"""Small storage data plane used by explicit collection jobs.

No notification, provisioning, or vendor administration API belongs here. Writers
must support conditional object creation and compare-and-swap; unsupported S3
semantics fail rather than silently weakening publication.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import tempfile
from pathlib import Path
from urllib.parse import urlsplit

from filelock import FileLock


class ConflictError(RuntimeError):
    """The object changed since the caller observed it."""


class IntegrityError(RuntimeError):
    """Stored bytes differ from their admitted identity."""


def sha256_file(path: str | Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def safe_key(key: str) -> str:
    if not isinstance(key, str) or not key or key.startswith("/"):
        raise ValueError("An object key must be a nonempty relative path")
    if any(c in key for c in ("\\", "\r", "\n", "\x00")):
        raise ValueError("Unsafe object key")
    if any(part in ("", ".", "..") for part in key.split("/")):
        raise ValueError("Unsafe object key")
    return key


def _atomic_json(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd, temporary = tempfile.mkstemp(prefix=".state-", dir=path.parent)
    try:
        with os.fdopen(fd, "w") as stream:
            json.dump(value, stream, sort_keys=True)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


class FilesystemBackend:
    kind = "filesystem"

    def __init__(self, config: dict):
        self.root = Path(config.get("root", "~/.local/share/dsimaging/collections")).expanduser().resolve()
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.state_dir = Path(config.get("state_dir", self.root / ".state")).expanduser().resolve()
        self.state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)

    def path(self, key: str) -> Path:
        path = self.root / safe_key(key)
        if not path.resolve().is_relative_to(self.root):
            raise ValueError("Object path escapes the configured store")
        # Reject aliases even when they point inside the root: object identities
        # must not change when an administrator retargets a symbolic link.
        if any(parent.is_symlink() for parent in (path, *path.parents) if parent != self.root):
            raise ValueError("Symbolic links are not storage object identities")
        return path

    def uri(self, key: str) -> str:
        return str(self.path(key))

    def key_from_uri(self, uri: str) -> str:
        return safe_key(str(Path(uri).relative_to(self.root)))

    def info(self, key: str) -> dict | None:
        path = self.path(key)
        if not path.is_file():
            return None
        digest = sha256_file(path)
        return {"key": key, "size": path.stat().st_size, "sha256": digest,
                "etag": digest, "version_id": None}

    def read(self, key: str, *, version_id: str | None = None) -> bytes:
        return self.path(key).read_bytes()

    def write(self, key: str, data: bytes, *, if_absent: bool = False,
              expected_etag: str | None = None, content_type: str = "application/octet-stream") -> dict:
        path = self.path(key)
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        lock = self.state_dir / (hashlib.sha256(key.encode()).hexdigest() + ".lock")
        with FileLock(str(lock), timeout=30):
            current = self.info(key)
            if if_absent and current is not None:
                raise ConflictError("Object already exists")
            if expected_etag is not None and (current is None or current["etag"] != expected_etag):
                raise ConflictError("Object changed before publication")
            fd, temporary = tempfile.mkstemp(prefix=".object-", dir=path.parent)
            try:
                with os.fdopen(fd, "wb") as stream:
                    stream.write(data)
                    stream.flush()
                    os.fsync(stream.fileno())
                os.replace(temporary, path)
            finally:
                if os.path.exists(temporary):
                    os.unlink(temporary)
        return self.info(key)

    def put_file(self, key: str, path: str | Path, *, sha256: str, progress=None) -> dict:
        path = Path(path)
        current = self.info(key)
        if current:
            if current["sha256"] != sha256 or current["size"] != path.stat().st_size:
                raise IntegrityError("An immutable destination already has different bytes")
            if progress:
                progress(current["size"])
            return current
        destination = self.path(key)
        destination.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        fd, temporary = tempfile.mkstemp(prefix=".transfer-", dir=destination.parent)
        try:
            digest = hashlib.sha256()
            with os.fdopen(fd, "wb") as target, path.open("rb") as source:
                for chunk in iter(lambda: source.read(1024 * 1024), b""):
                    target.write(chunk)
                    digest.update(chunk)
                    if progress:
                        progress(len(chunk))
                target.flush()
                os.fsync(target.fileno())
            if digest.hexdigest() != sha256:
                raise IntegrityError("Source changed during transfer")
            # link is an atomic create-only operation; never replace an object.
            try:
                os.link(temporary, destination)
            except FileExistsError:
                current = self.info(key)
                if current is None or current["sha256"] != sha256:
                    raise IntegrityError("Concurrent immutable object conflict")
        finally:
            os.unlink(temporary)
        return self.info(key)

    def copy(self, source: str, destination: str, *, sha256: str,
             version_id: str | None = None) -> dict:
        existing = self.info(destination)
        if existing:
            if existing["sha256"] != sha256:
                raise IntegrityError("Immutable copy destination differs")
            return existing
        if sha256_file(self.path(source)) != sha256:
            raise IntegrityError("Source object failed verification")
        target = self.path(destination)
        target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        try:
            os.link(self.path(source), target)
        except FileExistsError:
            if sha256_file(target) != sha256:
                raise IntegrityError("Concurrent immutable copy differs")
        return self.info(destination)

    def keys(self, prefix: str = "") -> list[str]:
        if prefix:
            safe_key(prefix.rstrip("/"))
        return sorted(str(p.relative_to(self.root)) for p in self.root.rglob("*")
                      if p.is_file() and not p.is_symlink()
                      and not p.is_relative_to(self.state_dir)
                      and str(p.relative_to(self.root)).startswith(prefix)
                      and not p.name.startswith((".object-", ".transfer-")))

    def delete(self, key: str, *, all_versions: bool = True) -> int:
        path = self.path(key)
        if path.exists():
            path.unlink()
            return 1
        return 0

    def all_keys(self, prefix: str = "") -> list[str]:
        # Erasure also covers partial temp files left by a killed process.
        if prefix:
            safe_key(prefix.rstrip("/"))
        return sorted(str(p.relative_to(self.root)) for p in self.root.rglob("*")
                      if p.is_file() and not p.is_symlink() and not p.is_relative_to(self.state_dir)
                      and str(p.relative_to(self.root)).startswith(prefix))

    def abort_transfers(self, prefix: str) -> int:
        return 0

    def purge_local_transfers(self, prefix: str) -> int:
        return 0

    def verify(self, key: str, sha256: str, size: int, *, version_id=None) -> bool:
        info = self.info(key)
        return bool(info and info["sha256"] == sha256 and info["size"] == size)


class S3Backend:
    kind = "s3"

    def __init__(self, config: dict):
        import boto3
        from botocore.config import Config

        self.bucket = config["bucket"]
        self.prefix = config.get("prefix", "").strip("/")
        if self.prefix:
            safe_key(self.prefix)
        self.endpoint = config.get("endpoint_url") or config.get("endpoint") or None
        if self.endpoint:
            parsed = urlsplit(self.endpoint)
            if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
                raise ValueError("An S3 endpoint must be HTTP(S), without embedded credentials, query or fragment")
        self.region = config.get("region_name") or config.get("region") or "us-east-1"
        self.state_dir = Path(config.get("state_dir", "~/.local/state/dsimaging/transfers")).expanduser().resolve()
        self.state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        session = boto3.Session(profile_name=config.get("profile_name")) if config.get("profile_name") else boto3.Session()
        self.client = config.get("client") or session.client(
            "s3", endpoint_url=self.endpoint, region_name=self.region,
            aws_access_key_id=config.get("access_key") or config.get("aws_access_key_id"),
            aws_secret_access_key=config.get("secret_key") or config.get("aws_secret_access_key"),
            aws_session_token=config.get("session_token"),
            verify=config.get("tls_verify", config.get("verify", True)),
            config=Config(signature_version="s3v4", connect_timeout=10, read_timeout=60,
                          retries={"max_attempts": 3}, s3={"addressing_style": config.get("addressing_style", "path")}))
        self.encryption = {}
        if config.get("server_side_encryption") or config.get("sse"):
            self.encryption["ServerSideEncryption"] = config.get("server_side_encryption") or config["sse"]
        if config.get("kms_key_id") or config.get("sse_kms_key_id"):
            self.encryption["SSEKMSKeyId"] = config.get("kms_key_id") or config["sse_kms_key_id"]
        self.part_size = max(5 * 1024 * 1024, int(config.get("multipart_part_size", 8 * 1024 * 1024)))

    def full_key(self, key: str) -> str:
        key = safe_key(key)
        return self.prefix + "/" + key if self.prefix else key

    def uri(self, key: str) -> str:
        return f"s3://{self.bucket}/{self.full_key(key)}"

    def key_from_uri(self, uri: str) -> str:
        prefix = f"s3://{self.bucket}/" + (self.prefix + "/" if self.prefix else "")
        if not uri.startswith(prefix):
            raise ValueError("URI is outside this store")
        return safe_key(uri[len(prefix):])

    @staticmethod
    def _missing(error) -> bool:
        return getattr(error, "response", {}).get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound", "NoSuchVersion")

    @staticmethod
    def _raise(error):
        code = getattr(error, "response", {}).get("Error", {}).get("Code")
        if code in ("412", "409", "PreconditionFailed", "ConditionalRequestConflict"):
            raise ConflictError("Object changed before publication") from error
        raise error

    def info(self, key: str) -> dict | None:
        try:
            value = self.client.head_object(Bucket=self.bucket, Key=self.full_key(key))
        except Exception as error:
            if self._missing(error):
                return None
            raise
        return {"key": key, "size": value["ContentLength"], "etag": value["ETag"],
                "sha256": value.get("Metadata", {}).get("sha256"),
                "version_id": value.get("VersionId") if value.get("VersionId") not in ("null", "") else None}

    def read(self, key: str, *, version_id: str | None = None) -> bytes:
        args = {"Bucket": self.bucket, "Key": self.full_key(key)}
        if version_id:
            args["VersionId"] = version_id
        try:
            response = self.client.get_object(**args)
        except Exception as error:
            if self._missing(error):
                raise FileNotFoundError(key) from error
            raise
        with response["Body"] as body:
            return body.read()

    def write(self, key: str, data: bytes, *, if_absent: bool = False,
              expected_etag: str | None = None, content_type: str = "application/octet-stream") -> dict:
        args = {"Bucket": self.bucket, "Key": self.full_key(key), "Body": data,
                "ContentType": content_type, "Metadata": {"sha256": hashlib.sha256(data).hexdigest()},
                **self.encryption}
        if if_absent:
            args["IfNoneMatch"] = "*"
        if expected_etag is not None:
            args["IfMatch"] = expected_etag
        try:
            self.client.put_object(**args)
        except Exception as error:
            self._raise(error)
        return self.info(key)

    def put_file(self, key: str, path: str | Path, *, sha256: str, progress=None) -> dict:
        path = Path(path)
        size = path.stat().st_size
        existing = self.info(key)
        if existing:
            if not self.verify(key, sha256, size, version_id=existing["version_id"]):
                raise IntegrityError("An immutable destination already has different bytes")
            if progress:
                progress(size)
            return existing
        if size <= self.part_size:
            data = path.read_bytes()
            if hashlib.sha256(data).hexdigest() != sha256:
                raise IntegrityError("Source changed during transfer")
            try:
                self.write(key, data, if_absent=True)
            except ConflictError:
                if not self.verify(key, sha256, size):
                    raise IntegrityError("Concurrent immutable object conflict")
            if progress:
                progress(size)
        else:
            self._multipart(key, path, sha256, progress)
        result = self.info(key)
        if not self.verify(key, sha256, size, version_id=result["version_id"]):
            raise IntegrityError("Uploaded bytes failed verification")
        return result

    def _multipart(self, key: str, path: Path, sha256: str, progress):
        identity = {"endpoint": self.endpoint, "bucket": self.bucket, "key": self.full_key(key),
                    "size": path.stat().st_size, "sha256": sha256, "part_size": self.part_size}
        journal_id = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
        journal = self.state_dir / (journal_id + ".json")
        with FileLock(str(journal) + ".lock", timeout=30):
            state = json.loads(journal.read_text()) if journal.exists() else None
            if state is None:
                created = self.client.create_multipart_upload(Bucket=self.bucket, Key=self.full_key(key),
                    Metadata={"sha256": sha256}, **self.encryption)
                state = {"identity": identity, "upload_id": created["UploadId"], "parts": []}
                _atomic_json(journal, state)
            # The server is authoritative after a crash between UploadPart and
            # the local checkpoint. An unknown expired upload starts afresh.
            args = {"Bucket": self.bucket, "Key": self.full_key(key), "UploadId": state["upload_id"]}
            try:
                remote = {}
                for page in self.client.get_paginator("list_parts").paginate(**args):
                    remote.update({part["PartNumber"]: part for part in page.get("Parts", [])})
            except Exception as error:
                if getattr(error, "response", {}).get("Error", {}).get("Code") != "NoSuchUpload":
                    raise
                journal.unlink()
                raise RuntimeError("Expired multipart transfer cleared; retry this idempotent job") from error
            digest = hashlib.sha256()
            parts = []
            with path.open("rb") as stream:
                number = 0
                while chunk := stream.read(self.part_size):
                    number += 1
                    digest.update(chunk)
                    # Checkpoint hashes bind the resumed part to these bytes.
                    chunk_hash = hashlib.sha256(chunk).hexdigest()
                    saved = next((p for p in state["parts"] if p["PartNumber"] == number), None)
                    if (number in remote and saved and saved.get("sha256") == chunk_hash
                            and remote[number]["ETag"] == saved["ETag"]):
                        etag = remote[number]["ETag"]
                    else:
                        etag = self.client.upload_part(**args, PartNumber=number, Body=chunk)["ETag"]
                    parts.append({"PartNumber": number, "ETag": etag, "sha256": chunk_hash})
                    state["parts"] = parts
                    _atomic_json(journal, state)
                    if progress:
                        progress(len(chunk))
            if digest.hexdigest() != sha256:
                raise IntegrityError("Source changed during multipart transfer")
            try:
                self.client.complete_multipart_upload(**args, IfNoneMatch="*",
                    MultipartUpload={"Parts": [{k: p[k] for k in ("PartNumber", "ETag")} for p in parts]})
            except Exception as error:
                self._raise(error)
            journal.unlink(missing_ok=True)

    def copy(self, source: str, destination: str, *, sha256: str, version_id: str | None = None) -> dict:
        # Download/conditional upload preserves portability and immutable-create
        # semantics (CopyObject destination preconditions are not portable).
        # Keep temporary bytes under their destination namespace so patient
        # erasure can find them even if a process is killed before finally.
        directory = self.state_dir / "copies" / safe_key(destination)
        directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        fd, path = tempfile.mkstemp(prefix="copy-", dir=directory)
        os.close(fd)
        try:
            self.download(source, path, version_id=version_id, expected_sha256=sha256)
            return self.put_file(destination, path, sha256=sha256)
        finally:
            Path(path).unlink(missing_ok=True)
            Path(path + ".part").unlink(missing_ok=True)
            Path(path + ".download.json").unlink(missing_ok=True)

    def download(self, key: str, destination: str | Path, *, version_id: str | None = None,
                 expected_sha256: str | None = None) -> dict:
        destination = Path(destination)
        destination.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        args = {"Bucket": self.bucket, "Key": self.full_key(key)}
        if version_id:
            args["VersionId"] = version_id
        head = self.client.head_object(**args)
        actual_version = head.get("VersionId")
        if actual_version not in (None, "null", ""):
            args["VersionId"] = actual_version
        identity = {"bucket": self.bucket, "key": args["Key"], "endpoint": self.endpoint,
                    "etag": head["ETag"], "size": head["ContentLength"], "version_id": actual_version}
        partial = Path(str(destination) + ".part")
        journal = Path(str(destination) + ".download.json")
        old = json.loads(journal.read_text()) if journal.exists() else None
        if old != identity or partial.exists() and partial.stat().st_size > identity["size"]:
            partial.unlink(missing_ok=True)
        _atomic_json(journal, identity)
        offset = partial.stat().st_size if partial.exists() else 0
        if offset < identity["size"]:
            response = self.client.get_object(**args, IfMatch=identity["etag"], Range=f"bytes={offset}-")
            with response["Body"] as source, partial.open("ab") as target:
                for chunk in iter(lambda: source.read(1024 * 1024), b""):
                    target.write(chunk)
                target.flush()
                os.fsync(target.fileno())
        if not partial.exists():
            partial.touch(mode=0o600)
        digest = sha256_file(partial)
        if partial.stat().st_size != identity["size"] or expected_sha256 and digest != expected_sha256:
            raise IntegrityError("Downloaded bytes failed verification")
        os.replace(partial, destination)
        journal.unlink(missing_ok=True)
        return {**identity, "sha256": digest}

    def keys(self, prefix: str = "") -> list[str]:
        base = self.prefix + "/" if self.prefix else ""
        if prefix:
            safe_key(prefix.rstrip("/"))
        result = []
        for page in self.client.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=base + prefix):
            result.extend(item["Key"][len(base):] for item in page.get("Contents", []))
        return sorted(result)

    def delete(self, key: str, *, all_versions: bool = True) -> int:
        full = self.full_key(key)
        count = 0
        if all_versions:
            # Refuse to claim erasure if history listing/deletion is denied.
            for page in self.client.get_paginator("list_object_versions").paginate(Bucket=self.bucket, Prefix=full):
                for item in page.get("Versions", []) + page.get("DeleteMarkers", []):
                    if item["Key"] == full:
                        self.client.delete_object(Bucket=self.bucket, Key=full, VersionId=item["VersionId"])
                        count += 1
        if not count and self.info(key):
            self.client.delete_object(Bucket=self.bucket, Key=full)
            count += 1
        return count

    def all_keys(self, prefix: str = "") -> list[str]:
        base = self.prefix + "/" if self.prefix else ""
        if prefix:
            safe_key(prefix.rstrip("/"))
        result = set(self.keys(prefix))
        for page in self.client.get_paginator("list_object_versions").paginate(Bucket=self.bucket, Prefix=base + prefix):
            result.update(item["Key"][len(base):] for item in page.get("Versions", []) + page.get("DeleteMarkers", []))
        return sorted(result)

    def abort_transfers(self, prefix: str) -> int:
        base = self.prefix + "/" if self.prefix else ""
        count = 0
        for page in self.client.get_paginator("list_multipart_uploads").paginate(Bucket=self.bucket, Prefix=base + prefix):
            for item in page.get("Uploads", []):
                self.client.abort_multipart_upload(Bucket=self.bucket, Key=item["Key"], UploadId=item["UploadId"])
                count += 1
        return count

    def purge_local_transfers(self, prefix: str) -> int:
        safe_key(prefix.rstrip("/"))
        root = (self.state_dir / "copies").resolve()
        path = root / prefix.rstrip("/")
        if not path.resolve().is_relative_to(root) or path.resolve() == root:
            raise ValueError("Transfer cleanup must remain inside a scoped copy directory")
        count = sum(1 for p in path.rglob("*") if p.is_file()) if path.exists() else 0
        if path.exists():
            shutil.rmtree(path)
        full_prefix = (self.prefix + "/" if self.prefix else "") + prefix
        for journal in self.state_dir.glob("*.json"):
            value = json.loads(journal.read_text())
            if value.get("identity", {}).get("key", "").startswith(full_prefix):
                journal.unlink()
                Path(str(journal) + ".lock").unlink(missing_ok=True)
                count += 1
        return count

    def verify(self, key: str, sha256: str, size: int, *, version_id=None) -> bool:
        args = {"Bucket": self.bucket, "Key": self.full_key(key)}
        if version_id:
            args["VersionId"] = version_id
        try:
            response = self.client.get_object(**args)
        except Exception as error:
            if self._missing(error):
                return False
            raise
        digest, actual_size = hashlib.sha256(), 0
        with response["Body"] as source:
            for chunk in iter(lambda: source.read(1024 * 1024), b""):
                digest.update(chunk)
                actual_size += len(chunk)
        return actual_size == size and digest.hexdigest() == sha256


def open_backend(config: dict):
    backend = config.get("backend", "filesystem")
    if backend in ("file", "filesystem", "local"):
        return FilesystemBackend(config)
    if backend in ("s3", "s3-compatible", "managed-s3"):
        return S3Backend(config)
    raise ValueError("Backend must be filesystem or s3")
