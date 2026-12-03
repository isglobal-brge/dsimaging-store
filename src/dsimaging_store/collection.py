"""Versioned collections with explicit, idempotent publication jobs.

The relational collection.json is the authoritative store contract. Each release
also contains a deliberately limited schema-1 reader projection for existing
dsImaging installations. No source pixels or credentials enter an analyst API.
"""

from __future__ import annotations

import copy
import csv
import os
import hashlib
import io
import json
import re
import secrets
import shutil
import socket
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

import yaml
from filelock import FileLock

from .backends import ConflictError, IntegrityError, S3Backend, open_backend, safe_key, sha256_file


CONTRACT_VERSION = "1.0"
_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_COLLECTION_ID = re.compile(r"^[a-z0-9][a-z0-9._-]{0,127}$")
_UNSET = object()


def _now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _json(value) -> bytes:
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()


def _digest(value) -> str:
    return hashlib.sha256(_json(value)).hexdigest()


def _identifier(value, label="identifier", *, collection=False) -> str:
    if not isinstance(value, str) or not (_COLLECTION_ID if collection else _ID).fullmatch(value):
        raise ValueError(f"{label} must use 1–128 letters, digits, '.', '_' or '-'" +
                         (" (lowercase for collection names)" if collection else ""))
    return value


def _patient(value) -> str:
    if not isinstance(value, str) or not value or value != value.strip() or len(value.encode()) > 256 or any(c in value for c in "\r\n\x00"):
        raise ValueError("Every asset needs a canonical, pseudonymous patient_id")
    return value


class CollectionStore:
    def __init__(self, config: dict | None = None):
        self.config = dict(config or {})
        self.backend = open_backend(self.config)

    def _base(self, collection_id: str) -> str:
        return "collections/" + _identifier(collection_id, "collection_id", collection=True)

    def _read_state(self, key: str) -> tuple[dict | None, str | None]:
        for _ in range(3):
            info = self.backend.info(key)
            if info is None:
                return None, None
            data = self.backend.read(key, version_id=info.get("version_id"))
            if info.get("sha256") and hashlib.sha256(data).hexdigest() != info["sha256"]:
                continue
            return json.loads(data), info["etag"]
        raise ConflictError("State changed while it was being read")

    def _write_json(self, key, value, **kwargs):
        return self.backend.write(key, _json(value), content_type="application/json", **kwargs)

    @staticmethod
    def _process_identity(pid):
        try:
            return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[19]
        except (FileNotFoundError, PermissionError, IndexError):
            return None

    @contextmanager
    def _writing(self, collection_id):
        base = self._base(collection_id)
        pointer, _ = self._read_state(base + "/current.json")
        if pointer and pointer.get("revocation_in_progress"):
            raise ConflictError("Deletion is in progress; resume that job first")
        key = base + "/writers/" + secrets.token_hex(16) + ".json"
        self._write_json(key, {"hostname": socket.gethostname(), "pid": os.getpid(),
            "process_identity": self._process_identity(os.getpid()), "created_at": _now()}, if_absent=True)
        try:
            pointer, _ = self._read_state(base + "/current.json")
            if pointer and pointer.get("revocation_in_progress"):
                raise ConflictError("Deletion started before this writer could begin")
            yield
        finally:
            self.backend.delete(key)

    def _active_writers(self, collection_id):
        active = []
        for key in self.backend.keys(self._base(collection_id) + "/writers/"):
            value, _ = self._read_state(key)
            if value["hostname"] == socket.gethostname() and value.get("process_identity"):
                if self._process_identity(value["pid"]) != value["process_identity"]:
                    self.backend.delete(key)
                    continue
            active.append(key)
        return active

    def _immutable(self, key: str, data: bytes, content_type="application/octet-stream") -> dict:
        try:
            return self.backend.write(key, data, if_absent=True, content_type=content_type)
        except ConflictError:
            existing = self.backend.info(key)
            if existing is None or not self.backend.verify(key, hashlib.sha256(data).hexdigest(), len(data),
                                                           version_id=existing.get("version_id")):
                raise IntegrityError("An immutable catalog already has different bytes")
            return existing

    def _collection(self, collection_id: str) -> dict:
        value, _ = self._read_state(self._base(collection_id) + "/collection.json")
        if value is None:
            raise KeyError(f"Unknown collection: {collection_id}")
        return value

    def create_collection(self, collection_id: str, project: str = "default", title: str | None = None) -> dict:
        base = self._base(collection_id)
        project = _identifier(project, "project")
        existing, _ = self._read_state(base + "/collection.json")
        if existing:
            if existing["project"] != project or title is not None and existing["title"] != title:
                raise ConflictError("Collection exists with different project or title")
            return {k: v for k, v in existing.items() if k != "deletion_salt"}
        value = {"contract": "dsimaging-collection", "contract_version": CONTRACT_VERSION,
                 "collection_id": collection_id, "project": project, "title": title or collection_id,
                 "created_at": _now(), "deletion_salt": secrets.token_hex(32)}
        self._write_json(base + "/collection.json", value, if_absent=True)
        self._audit("collection_created", collection_id)
        return {k: v for k, v in value.items() if k != "deletion_salt"}

    def list_collections(self) -> list[dict]:
        result = []
        for key in self.backend.keys("collections/"):
            if len(key.split("/")) != 3 or not key.endswith("/collection.json"):
                continue
            value, _ = self._read_state(key)
            value.pop("deletion_salt", None)
            pointer, _ = self._read_state(key.rsplit("/", 1)[0] + "/current.json")
            revision = self.current(value["collection_id"]) if pointer and not pointer.get("revocation_in_progress") else None
            value.update(current_revision=pointer.get("revision") if pointer else None,
                         last_release_at=revision["created_at"] if revision else None,
                         asset_count=len(revision["assets"]) if revision else 0,
                         patient_count=len({a["patient_id"] for a in revision["assets"]}) if revision else 0,
                         deletion_in_progress=bool(pointer and pointer.get("revocation_in_progress")))
            result.append(value)
        return sorted(result, key=lambda x: (x["project"], x["collection_id"]))

    def current(self, collection_id: str) -> dict | None:
        self._collection(collection_id)
        pointer, _ = self._read_state(self._base(collection_id) + "/current.json")
        if pointer is None or pointer.get("revision") is None:
            return None
        if pointer.get("revocation_in_progress"):
            raise ConflictError("Patient deletion is in progress; resume the deletion job")
        return self._revision(collection_id, pointer["revision"], pointer.get("manifest_sha256"))

    def _revision(self, collection_id, revision, expected_hash=None):
        _identifier(revision, "revision")
        base = self._base(collection_id)
        if self.backend.info(f"{base}/revoked/{revision}.json"):
            raise IntegrityError("This revision was revoked by a deletion")
        raw = self.backend.read(f"{base}/revisions/{revision}/collection.json")
        if expected_hash and hashlib.sha256(raw).hexdigest() != expected_hash:
            raise IntegrityError("Current pointer does not match the immutable manifest")
        return json.loads(raw)

    def revisions(self, collection_id: str) -> list[dict]:
        base = self._base(collection_id)
        result = []
        for key in self.backend.keys(base + "/revisions/"):
            relative = key[len(base + "/revisions/"):]
            if len(relative.split("/")) == 2 and relative.endswith("/collection.json"):
                value, _ = self._read_state(key)
                result.append(value)
        for key in self.backend.keys(base + "/revoked/"):
            value, _ = self._read_state(key)
            result.append(value)
        return sorted(result, key=lambda item: item.get("created_at", item.get("revoked_at", "")))

    def _prepare(self, asset: dict) -> dict:
        value = copy.deepcopy(asset)
        original_path = Path(value.pop("path")).expanduser()
        if original_path.is_symlink():
            raise ValueError("An ingestion asset cannot be a symbolic link")
        path = original_path.resolve()
        if not path.exists():
            raise FileNotFoundError(path)
        patient = _patient(value.get("patient_id"))
        asset_id = value.get("asset_id") or value.get("series_id") or re.sub(r"[^A-Za-z0-9._-]", "_", path.name)
        asset_id = _identifier(asset_id, "asset_id")
        value.update(asset_id=asset_id, patient_id=patient,
                     case_id=_identifier(value.get("case_id") or ("case-" + hashlib.sha256(patient.encode()).hexdigest()[:16]), "case_id"),
                     series_id=_identifier(value.get("series_id") or asset_id, "series_id"),
                     kind=value.get("kind", "dicom_series" if path.is_dir() else "image"),
                     role=value.get("role", "image"), geometry=value.get("geometry") or {},
                     provenance=value.get("provenance") or {},
                     conversion=value.get("conversion") or {},
                     derived_from=list(value.get("derived_from") or []))
        value["provenance"].setdefault("source_doi", None)
        value["provenance"].setdefault("licence", "unspecified")
        value["provenance"].setdefault("licence_review", "required" if value["provenance"]["licence"] == "unspecified" else "recorded")
        value["geometry"].setdefault("status", "unreviewed")
        files = sorted(path.rglob("*")) if path.is_dir() else [path]
        records = []
        for item in files:
            if item.is_symlink():
                raise ValueError("Ingestion paths must not contain symbolic links")
            if not item.is_file():
                continue
            relative = item.relative_to(path).as_posix() if path.is_dir() else item.name
            safe_key(relative)
            records.append({"relative_path": relative, "sha256": sha256_file(item),
                            "size": item.stat().st_size, "_path": str(item)})
        if not records:
            raise ValueError("An asset must contain at least one file")
        dicom_kinds = {"dicom", "dicom_series", "rtstruct", "dicom-seg", "dicom-wsi", "rtdose", "rtplan", "rtimage"}
        source_kind = ("dicom_series" if value["kind"].lower() in dicom_kinds else "file_bundle") if path.is_dir() else "single_file"
        value.update(source_kind=source_kind, files=records)
        value.pop("uri", None)
        value.pop("size", None)
        value.pop("content_hash", None)
        value.pop("sha256", None)
        # A newly supplied derived output binds to this job's admitted inputs;
        # callers cannot smuggle an unrelated generation identity into it.
        for field in ("derived_inputs", "generation_id", "lineage_status"):
            value.pop(field, None)
        return value

    def _patient_token(self, collection_id, patient_id):
        salt = self._collection(collection_id)["deletion_salt"]
        return hashlib.sha256((salt + "\x00" + patient_id).encode()).hexdigest()

    def _assert_not_deleted(self, collection_id, assets):
        base = self._base(collection_id)
        tokens = {self._patient_token(collection_id, asset["patient_id"]) for asset in assets}
        if any(self.backend.info(f"{base}/deletions/patients/{token}.json") for token in tokens):
            raise ValueError("A deleted patient cannot be reintroduced; use the documented review process")

    @staticmethod
    def _relations(assets):
        cases, series = {}, {}
        all_ids = {a["asset_id"] for a in assets}
        for asset in assets:
            if asset["case_id"] in cases and cases[asset["case_id"]]["patient_id"] != asset["patient_id"]:
                raise ValueError("A case cannot belong to multiple patients")
            cases[asset["case_id"]] = {"case_id": asset["case_id"], "patient_id": asset["patient_id"]}
            record = {"series_id": asset["series_id"], "case_id": asset["case_id"],
                      "patient_id": asset["patient_id"], "provenance": asset["provenance"],
                      "geometry": asset["geometry"]}
            previous = series.get(asset["series_id"])
            if previous and (previous["patient_id"], previous["case_id"]) != (record["patient_id"], record["case_id"]):
                raise ValueError("A series cannot belong to multiple cases or patients")
            series[asset["series_id"]] = record
            for parent in asset["derived_from"]:
                if parent not in all_ids:
                    raise ValueError(f"Unknown derived_from asset: {parent}")
                if parent == asset["asset_id"]:
                    raise ValueError("An asset cannot derive from itself")
        parents = {a["asset_id"]: a["derived_from"] for a in assets}
        def visit(node, active, done):
            if node in active:
                raise ValueError("Derived asset lineage must be acyclic")
            if node in done:
                return
            for parent in parents[node]:
                visit(parent, active | {node}, done)
            done.add(node)
        done = set()
        for node in parents:
            visit(node, set(), done)
        return sorted(cases.values(), key=lambda x: x["case_id"]), sorted(series.values(), key=lambda x: x["series_id"])

    def finalize(self, collection_id: str, assets: list[dict], idempotency_key: str, *,
                 expected_revision=_UNSET, source: dict | None = None, conversion: dict | None = None,
                 metadata: dict | None = None, replace: bool = False, progress=None) -> dict:
        """Upsert assets, verify bytes, write one immutable release, then CAS current.

        Repeating a key with the same input returns the same release; a different
        input is a conflict. ``replace=True`` describes the complete next roster.
        ``expected_revision=None`` explicitly requires an unreleased collection.
        """
        with self._writing(collection_id):
            result = self._finalize(collection_id, assets, idempotency_key, expected_revision=expected_revision,
                source=source, conversion=conversion, metadata=metadata, replace=replace, progress=progress)
        # A retry also repairs a crash after the release receipt but before the
        # generated node configuration was refreshed.
        self._refresh_registry()
        return result

    def _finalize(self, collection_id, assets, idempotency_key, *, expected_revision=_UNSET,
                  source=None, conversion=None, metadata=None, replace=False, progress=None):
        collection = self._collection(collection_id)
        if not isinstance(idempotency_key, str) or not idempotency_key or len(idempotency_key) > 1024:
            raise ValueError("An explicit idempotency_key is required")
        prepared = [self._prepare(asset) for asset in assets]
        if len({a["asset_id"] for a in prepared}) != len(prepared):
            raise ValueError("An upload contains duplicate asset IDs")
        request = {"assets": [{**{k: v for k, v in a.items() if k != "files"},
                               "files": [{k: v for k, v in f.items() if k != "_path"} for f in a["files"]]}
                              for a in prepared], "source": source, "conversion": conversion,
                   "metadata": metadata, "replace": replace,
                   "expected_revision": "unspecified" if expected_revision is _UNSET else expected_revision}
        signature = _digest(request)
        job_id = hashlib.sha256(idempotency_key.encode()).hexdigest()
        base = self._base(collection_id)
        job_key = f"{base}/jobs/{job_id}.json"
        job, job_etag = self._read_state(job_key)
        pointer, pointer_etag = self._read_state(base + "/current.json")
        if pointer and pointer.get("revocation_in_progress"):
            raise ConflictError("Deletion is in progress; resume that job first")
        if job:
            if job["request_sha256"] != signature:
                raise ConflictError("Idempotency key was already used with different input")
            if job.get("status") == "complete":
                return self._revision(collection_id, job["revision"])
            if (pointer or {}).get("revision") == job["revision"]:
                # Crash after pointer commit but before the receipt update.
                result = self._revision(collection_id, job["revision"])
                self._write_json(job_key, {**job, "status": "complete", "completed_at": _now()}, expected_etag=job_etag)
                return result
            if (pointer or {}).get("revision") != job["parent_revision"]:
                raise ConflictError("Another release advanced current; retry with a new idempotency key")
        else:
            current_id = (pointer or {}).get("revision")
            if expected_revision is not _UNSET and expected_revision != current_id:
                raise ConflictError("Current revision differs from expected_revision")
            job = {"job_id": job_id, "request_sha256": signature, "parent_revision": current_id,
                   "revision": "r-" + _digest({"job": job_id, "input": signature, "parent": current_id})[:32],
                   "created_at": _now(), "status": "staging",
                   "patient_tokens": sorted({self._patient_token(collection_id, a["patient_id"]) for a in prepared}),
                   "asset_ids": [a["asset_id"] for a in prepared]}
            self._write_json(job_key, job, if_absent=True)
            _, job_etag = self._read_state(job_key)
        parent = self._revision(collection_id, job["parent_revision"]) if job["parent_revision"] else None
        combined = {} if replace or parent is None else {a["asset_id"]: a for a in parent["assets"]}
        combined.update({a["asset_id"]: a for a in prepared})
        all_assets = sorted(combined.values(), key=lambda x: x["asset_id"])
        self._assert_not_deleted(collection_id, all_assets)
        self._relations(all_assets)
        result = self._publish_revision(collection, job, all_assets,
            source=source if source is not None else (parent or {}).get("source", {}),
            conversion=conversion if conversion is not None else (parent or {}).get("conversion", {}),
            metadata=metadata if metadata is not None else (parent or {}).get("metadata", {}), progress=progress)
        self._assert_not_deleted(collection_id, all_assets)
        pointer_value = {"contract_version": CONTRACT_VERSION, "collection_id": collection_id,
                         "revision": result["revision"], "manifest_sha256": _digest(result), "updated_at": _now()}
        self._write_json(base + "/current.json", pointer_value, if_absent=pointer is None,
                         expected_etag=pointer_etag)
        self._write_json(job_key, {**job, "status": "complete", "completed_at": _now()}, expected_etag=job_etag)
        self._audit("revision_released", collection_id, revision=result["revision"], asset_count=len(all_assets))
        return result

    def _publish_revision(self, collection, job, assets, *, source, conversion, metadata, progress=None):
        collection_id, revision = collection["collection_id"], job["revision"]
        root = f"{self._base(collection_id)}/revisions/{revision}"
        stored = []
        for asset in assets:
            value = {k: copy.deepcopy(v) for k, v in asset.items() if k != "files"}
            records = []
            for item in asset["files"]:
                relative = item["relative_path"]
                key = f"{root}/data/{asset['asset_id']}/{relative}"
                if item.get("_path"):
                    info = self.backend.put_file(key, item["_path"], sha256=item["sha256"], progress=progress)
                else:
                    source_key = self.backend.key_from_uri(item["uri"])
                    info = self.backend.copy(source_key, key, sha256=item["sha256"], version_id=item.get("version_id"))
                records.append({"relative_path": relative, "uri": self.backend.uri(key),
                                "sha256": item["sha256"], "size": item["size"],
                                "version_id": info.get("version_id")})
            value["files"] = records
            value["size"] = sum(f["size"] for f in records)
            value["sha256"] = records[0]["sha256"] if value["source_kind"] == "single_file" else _digest(
                [{k: f[k] for k in ("relative_path", "sha256", "size")} for f in records])
            value["uri"] = records[0]["uri"] if value["source_kind"] == "single_file" else self.backend.uri(f"{root}/data/{asset['asset_id']}")
            stored.append(value)
        by_id = {a["asset_id"]: a for a in stored}
        bound = set()
        def bind_derivation(asset):
            if not asset["derived_from"]:
                return
            if asset["asset_id"] in bound:
                return
            for parent in asset["derived_from"]:
                bind_derivation(by_id[parent])
            if not asset.get("derived_inputs"):
                asset["derived_inputs"] = [{"asset_id": parent, "revision": revision,
                    "sha256": by_id[parent]["sha256"], "geometry_sha256": _digest(by_id[parent]["geometry"]),
                    "generation_id": by_id[parent].get("generation_id"),
                    "files": copy.deepcopy(by_id[parent]["files"])} for parent in asset["derived_from"]]
                if not asset["conversion"]:
                    asset["conversion"] = copy.deepcopy(conversion or {})
                asset["generation_id"] = "g-" + _digest({"asset_sha256": asset["sha256"],
                    "inputs": asset["derived_inputs"], "conversion": asset["conversion"], "geometry": asset["geometry"]})
            asset["lineage_status"] = "current" if all(
                item["sha256"] == by_id[item["asset_id"]]["sha256"] and
                item["geometry_sha256"] == _digest(by_id[item["asset_id"]]["geometry"]) and
                item.get("generation_id") == by_id[item["asset_id"]].get("generation_id") and
                by_id[item["asset_id"]].get("lineage_status") != "stale"
                for item in asset["derived_inputs"]) else "stale"
            bound.add(asset["asset_id"])
        for asset in stored:
            bind_derivation(asset)
        cases, series = self._relations(stored)
        compatibility = self._reader_projection(collection_id, root, stored, metadata)
        result = {"contract": "dsimaging-collection", "contract_version": CONTRACT_VERSION,
                  "collection_id": collection_id, "project": collection["project"], "title": collection["title"],
                  "revision": revision, "parent_revision": job["parent_revision"], "created_at": job["created_at"],
                  "source": source or {}, "conversion": conversion or {}, "metadata": metadata or {},
                  "cases": cases, "series": series, "assets": stored,
                  "manifest_uri": self.backend.uri(root + "/manifest.yaml") if compatibility["sample_count"] else None,
                  "collection_uri": self.backend.uri(root + "/collection.json"), "reader_projection": compatibility}
        self._immutable(root + "/collection.json", _json(result), "application/json")
        self._immutable(f"{self._base(collection_id)}/releases/{revision}.json",
            _json({"revision": revision, "manifest_sha256": _digest(result), "created_at": job["created_at"]}), "application/json")
        return result

    def _table(self, key, rows, columns):
        if self.backend.kind == "filesystem":
            buf = io.StringIO(newline="")
            writer = csv.DictWriter(buf, fieldnames=columns, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(rows)
            body, extension, mime = buf.getvalue().encode(), "csv", "text/csv"
        else:
            import pyarrow as pa
            import pyarrow.parquet as pq
            table = pa.Table.from_pylist([{col: row.get(col) for col in columns} for row in rows])
            buf = io.BytesIO()
            pq.write_table(table, buf)
            body, extension, mime = buf.getvalue(), "parquet", "application/vnd.apache.parquet"
        self._immutable(key + "." + extension, body, mime)
        return {"uri": self.backend.uri(key + "." + extension), "format": extension,
                "sha256": hashlib.sha256(body).hexdigest()}

    def _reader_projection(self, collection_id, root, assets, metadata):
        excluded = {"mask", "masks", "segmentation", "rtstruct", "rt_struct", "rt_seg", "seg", "derived",
                    "embedding", "features", "feature_table", "prediction", "cache", "qc"}
        images = [a for a in assets if not a["derived_from"] and a["source_kind"] != "file_bundle"
                  and a["role"].lower() not in excluded and a["kind"].lower() not in excluded]
        if not images:
            images = [a for a in assets if not a["derived_from"] and a["source_kind"] != "file_bundle"
                      and a["role"].lower() not in {"derived", "cache"}]
        if not images:
            return {"schema_version": 1, "sample_count": 0, "projected_assets": [],
                    "unprojected_assets": [a["asset_id"] for a in assets]}
        metadata_rows, sample_rows, index_rows = [], [], []
        for asset in images:
            aid = asset["asset_id"]
            files = [{"path": f"{aid}/{f['relative_path']}", "role": "slice" if asset["source_kind"] == "dicom_series" else "primary",
                      "size": f["size"], "content_hash": f["sha256"], **({"version_id": f["version_id"]} if f.get("version_id") else {})}
                     for f in asset["files"]]
            if asset["source_kind"] == "dicom_series":
                payload = "".join(f"{f['path']}\t{f['size']}\t{f['content_hash']}\n" for f in sorted(files, key=lambda x: x["path"]))
                digest, primary, uri, version = hashlib.sha256(payload.encode()).hexdigest(), "", asset["uri"], None
            else:
                digest, primary, uri, version = asset["sha256"], files[0]["path"], asset["uri"], asset["files"][0].get("version_id")
            extra = (metadata.get("samples", {}) if isinstance(metadata, dict) else {}).get(aid, {})
            metadata_rows.append({**extra, "sample_id": aid, "patient_id": asset["patient_id"], "case_id": asset["case_id"],
                                  "series_id": asset["series_id"], "source_kind": asset["source_kind"], "n_files": len(files)})
            sample_rows.append({"sample_id": aid, "source_kind": asset["source_kind"], "primary_uri": primary,
                                "files_json": json.dumps(files, ensure_ascii=False), "content_hash": digest, "n_files": len(files)})
            index_rows.append({"sample_id": aid, "uri": uri, "content_hash": digest, "size": asset["size"],
                               "source_kind": asset["source_kind"], "version_id": version})
        meta_columns = list(dict.fromkeys(k for row in metadata_rows for k in row))
        meta = self._table(root + "/metadata/samples", metadata_rows, meta_columns)
        samples = self._table(root + "/metadata/sample_manifests", sample_rows,
                              ["sample_id", "source_kind", "primary_uri", "files_json", "content_hash", "n_files"])
        index = self._table(root + "/indexes/content_hash_index", index_rows,
                            ["sample_id", "uri", "content_hash", "size", "source_kind", "version_id"])
        meta.update(id_col="sample_id", privacy_unit="patient", privacy_unit_col="patient_id",
                    privacy_unit_canonicalization="trim-utf8-v2")
        revision = root.rsplit("/", 1)[-1]
        manifest = {"schema_version": 1, "dataset_id": revision, "modality": (metadata or {}).get("modality", "image"),
                    "metadata": meta, "assets": {"images": {"kind": "image_root", "uri": self.backend.uri(root + "/data"),
                                                             "sample_manifests": samples, "content_hash_index": index}},
                    "sample_manifests": samples, "content_hash_index": index}
        manifest_bytes = yaml.safe_dump(manifest, sort_keys=False).encode()
        self._immutable(root + "/manifest.yaml", manifest_bytes, "application/yaml")
        resource_id = collection_id[:80] + "." + revision
        resource_bytes = yaml.safe_dump({**manifest, "dataset_id": resource_id}, sort_keys=False).encode()
        self._immutable(root + "/resource.yaml", resource_bytes, "application/yaml")
        return {"schema_version": 1, "sample_count": len(images), "projected_assets": [a["asset_id"] for a in images],
                "unprojected_assets": [a["asset_id"] for a in assets if a not in images],
                "resource_id": resource_id, "resource_manifest_uri": self.backend.uri(root + "/resource.yaml"),
                "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
                "resource_manifest_sha256": hashlib.sha256(resource_bytes).hexdigest(),
                "note": "Additional/partial-roster assets remain in the relational contract; reader v2 must consume those relations."}

    def add_derived(self, collection_id, assets, idempotency_key, **kwargs):
        if any(not a.get("derived_from") for a in assets):
            raise ValueError("Every derived asset must name its source asset IDs")
        return self.finalize(collection_id, assets, idempotency_key, **kwargs)

    def _refresh_registry(self):
        if self.backend.kind != "filesystem":
            return
        with FileLock(str(self.backend.state_dir / "registry.lock"), timeout=30):
            self._write_registry()

    def _write_registry(self):
        registry = {"schema_version": 1}
        for entry in self.list_collections():
            if entry["deletion_in_progress"]:
                continue
            for released in self.revisions(entry["collection_id"]):
                projection = released.get("reader_projection", {})
                if projection.get("resource_id"):
                    registry[projection["resource_id"]] = {"enabled": True, "backend": "file", "manifest_uri": projection["resource_manifest_uri"]}
        self.backend.write("registry.yaml", yaml.safe_dump(registry, sort_keys=False).encode(), content_type="application/yaml")

    def resource_settings(self, collection_id: str, target: str = "opal", **kwargs) -> dict:
        if target not in ("opal", "armadillo"):
            raise ValueError("target must be opal or armadillo")
        revision = self.current(collection_id)
        if revision is None or not revision.get("collection_uri"):
            raise ValueError("Release a collection before creating a resource")
        default_project = revision["project"].replace("-", "_").replace(".", "_") if target == "armadillo" else revision["project"]
        default_name = collection_id.replace("-", "_").replace(".", "_") if target == "armadillo" else collection_id
        project = _identifier(kwargs.get("project") or default_project, "project")
        resource_name = _identifier(kwargs.get("resource_name") or default_name, "resource_name")
        from .collection_resource import build_collection_resource_plan

        return build_collection_resource_plan(
            revision=revision, manifest_sha256=_digest(revision), config=self.config,
            backend=self.backend, target=target, project=project, name=resource_name,
            **{key: value for key, value in kwargs.items() if key not in {"project", "resource_name"}})

    def repair(self, collection_id: str | None = None) -> dict:
        """Verify live/historical catalogs and bytes; report pending jobs safely.

        Repair never guesses missing provenance or silently replaces an immutable
        release. Resume the same finalize/import/deletion request after fixing
        source availability; a direct-writer pipeline explicitly imports/finalizes.
        """
        ids = [collection_id] if collection_id else [c["collection_id"] for c in self.list_collections()]
        issues, verified, jobs = [], 0, []
        for cid in ids:
            base = self._base(cid)
            pointer, _ = self._read_state(base + "/current.json")
            if pointer and pointer.get("revocation_in_progress"):
                issues.append({"collection_id": cid, "kind": "deletion_pending", "job_id": pointer.get("deletion_job")})
            elif pointer and pointer.get("revision"):
                try:
                    self._revision(cid, pointer["revision"], pointer.get("manifest_sha256"))
                except (FileNotFoundError, IntegrityError):
                    issues.append({"collection_id": cid, "kind": "current_pointer_integrity"})
            for writer in self._active_writers(cid):
                issues.append({"collection_id": cid, "kind": "active_writer", "writer": writer})
            for revision in self.revisions(cid):
                if revision.get("status") == "revoked":
                    continue
                release, _ = self._read_state(f"{base}/releases/{revision['revision']}.json")
                if release is None or release["manifest_sha256"] != _digest(revision):
                    issues.append({"collection_id": cid, "revision": revision["revision"], "kind": "manifest_integrity"})
                for asset in revision["assets"]:
                    for item in asset["files"]:
                        if self.backend.verify(self.backend.key_from_uri(item["uri"]), item["sha256"], item["size"], version_id=item.get("version_id")):
                            verified += 1
                        else:
                            issues.append({"collection_id": cid, "revision": revision["revision"], "asset_id": asset["asset_id"], "kind": "integrity"})
                if revision.get("manifest_uri") and self.backend.info(self.backend.key_from_uri(revision["manifest_uri"])) is None:
                    issues.append({"collection_id": cid, "revision": revision["revision"], "kind": "missing_reader_manifest"})
                elif revision.get("manifest_uri"):
                    manifest_bytes = self.backend.read(self.backend.key_from_uri(revision["manifest_uri"]))
                    if hashlib.sha256(manifest_bytes).hexdigest() != revision["reader_projection"]["manifest_sha256"]:
                        issues.append({"collection_id": cid, "revision": revision["revision"], "kind": "reader_manifest_integrity"})
                    manifest = yaml.safe_load(manifest_bytes)
                    for field in ("metadata", "sample_manifests", "content_hash_index"):
                        item = manifest.get(field, {})
                        key = self.backend.key_from_uri(item["uri"])
                        info = self.backend.info(key)
                        if info is None or not self.backend.verify(key, item["sha256"], info["size"], version_id=info.get("version_id")):
                            issues.append({"collection_id": cid, "revision": revision["revision"], "kind": "catalog_integrity", "catalog": field})
            for key in self.backend.keys(base + "/jobs/"):
                job, _ = self._read_state(key)
                if job.get("status") != "complete":
                    jobs.append({"collection_id": cid, **job})
        return {"ok": not issues and not jobs, "verified_files": verified, "issues": issues, "pending_jobs": jobs,
                "action": "Resume pending jobs with their original idempotency key; restore corrupt bytes from a verified backup, then rerun repair."}

    def register_cache(self, collection_id: str, cache_id: str, *, patient_ids: list[str],
                       object_keys: list[str] | None = None, local_paths: list[str] | None = None) -> dict:
        """Register a site cache for synchronous deletion (compute adapters call it)."""
        with self._writing(collection_id):
            self._assert_not_deleted(collection_id, [{"patient_id": p} for p in patient_ids])
            return self._register_cache(collection_id, cache_id, patient_ids=patient_ids,
                object_keys=object_keys, local_paths=local_paths)

    def _register_cache(self, collection_id, cache_id, *, patient_ids, object_keys, local_paths):
        base = self._base(collection_id)
        _identifier(cache_id, "cache_id")
        keys = object_keys or []
        for key in keys:
            if not safe_key(key).startswith(base + "/caches/"):
                raise ValueError("Cache object keys must be inside this collection's caches prefix")
        paths = []
        allowed = [Path(p).expanduser().resolve() for p in self.config.get("cache_roots", [])]
        for item in local_paths or []:
            path = Path(item).expanduser().resolve()
            if not any(path != root and path.is_relative_to(root) for root in allowed):
                raise ValueError("Local cache path is outside explicitly configured cache_roots")
            paths.append(str(path))
        value = {"cache_id": cache_id, "patient_tokens": [self._patient_token(collection_id, _patient(p)) for p in patient_ids],
                 "object_keys": keys, "local_paths": paths, "hostname": socket.gethostname(), "created_at": _now()}
        self._immutable(f"{base}/cache-registry/{cache_id}.json", _json(value))
        return value

    def delete_patient(self, collection_id: str, patient_id: str, *, _attempt: int = 0) -> dict:
        """Revoke affected history first, publish survivors, erase managed copies.

        The receipt deliberately does not certify external backups or active R
        process memory. A compute-side revocation/cache acknowledgment is needed.
        """
        _patient(patient_id)
        collection = self._collection(collection_id)
        base, token = self._base(collection_id), self._patient_token(collection_id, patient_id)
        journal_key = f"{base}/deletions/jobs/{token}.json"
        receipt_key = f"{base}/deletions/receipts/{token}.json"
        prior, _ = self._read_state(receipt_key)
        if prior and prior.get("storage_status") == "complete":
            self._finish_deletion_pointer(base, token, prior["current_revision"])
            self.backend.delete(journal_key)
            self._refresh_registry()
            return prior
        journal, journal_etag = self._read_state(journal_key)
        if journal is None:
            pointer, pointer_etag = self._read_state(base + "/current.json")
            if pointer and pointer.get("revocation_in_progress") and pointer.get("deletion_job") != token:
                raise ConflictError("Another deletion is in progress")
            history = [r for r in self.revisions(collection_id) if r.get("status") != "revoked"]
            assets = [a for r in history for a in r["assets"]]
            removed = {a["asset_id"] for a in assets if a["patient_id"] == patient_id}
            while True:
                expanded = removed | {a["asset_id"] for a in assets if set(a["derived_from"]) & removed}
                if expanded == removed:
                    break
                removed = expanded
            affected = [r["revision"] for r in history if any(a["patient_id"] == patient_id or a["asset_id"] in removed for a in r["assets"])]
            affected_jobs = []
            for key in self.backend.keys(base + "/jobs/"):
                pending, _ = self._read_state(key)
                if token in pending.get("patient_tokens", []) or set(pending.get("asset_ids", [])) & removed:
                    affected_jobs.append(key)
                    if pending["revision"] not in affected:
                        affected.append(pending["revision"])
            current = next((r for r in history if r["revision"] == (pointer or {}).get("revision")), None)
            survivors = [a for a in (current or {}).get("assets", []) if a["patient_id"] != patient_id and a["asset_id"] not in removed]
            journal = {"job_id": token, "created_at": _now(), "parent_revision": (pointer or {}).get("revision"),
                       "revision": "r-delete-" + token[:24], "affected_revisions": affected,
                       "affected_jobs": affected_jobs,
                       "removed_asset_ids": sorted(removed), "survivors": survivors,
                       "source": (current or {}).get("source", {}), "conversion": (current or {}).get("conversion", {}),
                       "metadata": (current or {}).get("metadata", {}), "status": "revoking"}
            # Remove removed sample metadata from the surviving projection.
            if isinstance(journal["metadata"].get("samples"), dict):
                journal["metadata"]["samples"] = {aid: values for aid, values in journal["metadata"]["samples"].items() if aid not in removed}
            self._write_json(journal_key, journal, if_absent=True)
            _, journal_etag = self._read_state(journal_key)
            if not self.backend.info(f"{base}/deletions/patients/{token}.json"):
                self._immutable(f"{base}/deletions/patients/{token}.json", _json({"job_id": token, "created_at": journal["created_at"]}))
            try:
                self._write_json(base + "/current.json", {**(pointer or {}), "revocation_in_progress": True, "deletion_job": token},
                                 if_absent=pointer is None, expected_etag=pointer_etag)
            except ConflictError:
                if _attempt >= 3:
                    raise
                self.backend.delete(journal_key)
                return self.delete_patient(collection_id, patient_id, _attempt=_attempt + 1)
        pointer, pointer_etag = self._read_state(base + "/current.json")
        if not pointer or not pointer.get("revocation_in_progress") and pointer.get("revision") != journal["revision"]:
            # Recover a crash before the initial compare-and-swap. No revision
            # was revoked yet, so a fresh inventory is safe and necessary.
            if _attempt < 3 and not any(self.backend.info(f"{base}/revoked/{r}.json") for r in journal["affected_revisions"]):
                self.backend.delete(journal_key)
                return self.delete_patient(collection_id, patient_id, _attempt=_attempt + 1)
            raise ConflictError("Current advanced during deletion; another writer must stop before retrying")
        if self._active_writers(collection_id):
            raise ConflictError("A finalize or cache writer is still active; let it finish, then resume this deletion")
        for revision in journal["affected_revisions"]:
            marker = {"revision": revision, "status": "revoked", "revoked_at": journal["created_at"], "deletion_job": token}
            self._immutable(f"{base}/revoked/{revision}.json", _json(marker))
            # Existing dsImaging checks the manifest again before accepting a
            # result; delete its marker before doing slower byte purges.
            self.backend.delete(f"{base}/revisions/{revision}/manifest.yaml")
            self.backend.delete(f"{base}/revisions/{revision}/resource.yaml")
        if (pointer or {}).get("revision") != journal["revision"]:
            released = self._publish_revision(collection, journal, journal["survivors"], source=journal["source"],
                conversion=journal["conversion"], metadata=journal["metadata"])
            self._write_json(base + "/current.json", {"contract_version": CONTRACT_VERSION, "collection_id": collection_id,
                "revision": journal["revision"], "manifest_sha256": _digest(released), "updated_at": _now(),
                "revocation_in_progress": True, "deletion_job": token}, expected_etag=pointer_etag)
        purged, aborted, local_transfers = 0, 0, 0
        for revision in journal["affected_revisions"]:
            aborted += self.backend.abort_transfers(f"{base}/revisions/{revision}/")
            local_transfers += self.backend.purge_local_transfers(f"{base}/revisions/{revision}/")
            for key in self.backend.all_keys(f"{base}/revisions/{revision}/"):
                purged += self.backend.delete(key)
        for key in journal.get("affected_jobs", []):
            purged += self.backend.delete(key)
        purged_caches = 0
        for key in self.backend.keys(base + "/cache-registry/"):
            cache, _ = self._read_state(key)
            if token not in cache["patient_tokens"]:
                continue
            if cache["local_paths"] and cache.get("hostname") != socket.gethostname():
                raise RuntimeError("A registered cache belongs to another host; its cache owner must acknowledge erasure before this job completes")
            for object_key in cache["object_keys"]:
                purged += self.backend.delete(object_key)
            for item in cache["local_paths"]:
                path = Path(item)
                # Revalidate at deletion time against symlink retargeting.
                roots = [Path(p).expanduser().resolve() for p in self.config.get("cache_roots", [])]
                resolved = path.resolve()
                if not any(resolved != root and resolved.is_relative_to(root) for root in roots):
                    raise ValueError("A registered cache moved outside its configured root")
                if path.is_symlink():
                    path.unlink()
                elif path.is_dir():
                    shutil.rmtree(path)
                else:
                    path.unlink(missing_ok=True)
            self.backend.delete(key)
            purged_caches += 1
        for key in self.backend.keys(base + "/imports/"):
            transfer, _ = self._read_state(key)
            if token not in transfer["patient_tokens"]:
                continue
            path = Path(transfer["staging_path"])
            imports_root = (self.backend.state_dir / "imports").resolve()
            if path.resolve() == imports_root or not path.resolve().is_relative_to(imports_root):
                raise ValueError("An import staging path escaped its managed state directory")
            shutil.rmtree(path, ignore_errors=False) if path.exists() else None
            self.backend.delete(key)
            purged_caches += 1
        receipt = {"collection_id": collection_id, "job_id": token, "storage_status": "complete",
                   "completed_at": _now(), "current_revision": journal["revision"],
                   "revoked_revision_count": len(journal["affected_revisions"]),
                   "removed_asset_count": len(journal["removed_asset_ids"]), "purged_objects_and_versions": purged,
                   "aborted_multipart_transfers": aborted,
                   "purged_local_transfer_files": local_transfers,
                   "purged_registered_caches": purged_caches, "compute_cache_coordination_required": True,
                   "external_backups_coordination_required": True,
                   "next_action": "Drain/revoke active compute sessions and remove unregistered compute caches and backup copies; record their acknowledgments before certifying complete erasure."}
        self._immutable(receipt_key, _json(receipt))
        self._finish_deletion_pointer(base, token, journal["revision"])
        # The durable planning journal contains survivors only. Keep the final
        # receipt and tombstone; remove the plan and all its S3 versions.
        self.backend.delete(journal_key)
        self._audit("patient_storage_erased", collection_id, deletion_job=token,
                    removed_asset_count=receipt["removed_asset_count"])
        self._refresh_registry()
        return receipt

    def _finish_deletion_pointer(self, base, token, revision):
        pointer, etag = self._read_state(base + "/current.json")
        if pointer and pointer.get("revocation_in_progress"):
            if pointer.get("deletion_job") != token or pointer.get("revision") != revision:
                raise ConflictError("A different deletion owns current")
            pointer.pop("revocation_in_progress", None)
            pointer.pop("deletion_job", None)
            self._write_json(base + "/current.json", pointer, expected_etag=etag)

    def import_s3(self, collection_id: str, source_config: dict, *, prefix: str = "",
                  idempotency_key: str, patient_map: dict | None = None,
                  deidentification_review: str | None = None, **kwargs) -> dict:
        """Stage any generic S3 prefix with version/ETag-pinned range resume.

        Map each object key (or top-level directory) to patient_id, or to an asset
        description. Directory mappings group slices into one DICOM series. A
        missing mapping is rejected instead of inventing a clinical patient ID.
        """
        with self._writing(collection_id):
            return self._import_s3(collection_id, source_config, prefix=prefix,
                idempotency_key=idempotency_key, patient_map=patient_map,
                deidentification_review=deidentification_review, **kwargs)

    def _import_s3(self, collection_id, source_config, *, prefix, idempotency_key,
                   patient_map, deidentification_review, **kwargs):
        if (deidentification_review or source_config.get("deidentification_review")) != "approved":
            raise ValueError("Import requires an approved de-identification review of source pixels, headers and filenames; stage and review identifying exports first")
        source = S3Backend({**source_config, "backend": "s3"})
        keys = source.keys(prefix)
        if not keys:
            raise ValueError("No source objects match the import prefix")
        mapping = patient_map or {}
        if not mapping:
            raise ValueError("An explicit patient mapping is required for every imported object")
        import_id = hashlib.sha256((collection_id + "\x00" + idempotency_key).encode()).hexdigest()
        staging = self.backend.state_dir / "imports" / import_id
        patient_ids = {_patient(value if isinstance(value, str) else value["patient_id"]) for value in mapping.values()}
        self._assert_not_deleted(collection_id, [{"patient_id": p} for p in patient_ids])
        import_key = self._base(collection_id) + "/imports/" + import_id + ".json"
        transfer = {"staging_path": str(staging), "patient_tokens": sorted(self._patient_token(collection_id, p) for p in patient_ids)}
        self._immutable(import_key, _json(transfer))
        groups, inventory = {}, []
        for key in keys:
            relative = key[len(prefix):].lstrip("/")
            if not relative:
                continue
            safe_key(relative)
            top = relative.split("/")[0]
            mapped = mapping.get(key, mapping.get(relative, mapping.get(top)))
            if mapped is None:
                raise ValueError(f"An explicit patient mapping is required for imported object: {key}")
            descriptor = {"patient_id": mapped} if isinstance(mapped, str) else dict(mapped)
            group = descriptor.get("asset_id") or (top if "/" in relative else re.sub(r"[^A-Za-z0-9._-]", "_", Path(relative).name))
            _identifier(group, "import asset_id")
            destination = staging / group / (relative.split("/", 1)[1] if "/" in relative else Path(relative).name)
            info = source.info(key)
            identity = source.download(key, destination, version_id=info.get("version_id"), expected_sha256=info.get("sha256"))
            record = {"uri": source.uri(key), "endpoint": source.endpoint, "region": source.region,
                      "version_id": identity.get("version_id"), "etag": identity["etag"],
                      "sha256": identity["sha256"], "size": identity["size"]}
            inventory.append(record)
            path = staging / group if "/" in relative or descriptor.get("source_kind") == "dicom_series" else destination
            item = groups.setdefault(group, {**descriptor, "asset_id": group, "path": str(path),
                "provenance": {**descriptor.get("provenance", {}), "source": "s3-import", "objects": [],
                               "deidentification_review": "approved"}})
            if item["patient_id"] != descriptor["patient_id"]:
                raise ValueError("An imported series maps to multiple patients")
            item["provenance"]["objects"].append(record)
        result = self.finalize(collection_id, list(groups.values()), idempotency_key,
            source={"kind": "s3-import", "inventory_sha256": _digest(inventory)}, **kwargs)
        shutil.rmtree(staging)
        self.backend.delete(import_key)
        return result

    def _audit(self, action, collection_id, **details):
        event = {"event_id": secrets.token_hex(16), "time": _now(), "action": action,
                 "collection_id": collection_id, **details}
        self._immutable("audit/" + event["event_id"] + ".json", _json(event))
