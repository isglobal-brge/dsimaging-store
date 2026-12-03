"""Read-only source discovery and private local staging.

Every connector freezes an expected inventory before staging. Staged bytes must
still pass ``ingest.preview_assets`` and ``prepare_assets`` before publication.
Credentials live only in a manager-owned requests Session or boto client, never
in a collection descriptor, analyst resource URL or serialized receipt.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
from email import policy
from email.parser import BytesParser
import hashlib
import io
import json
import os
from pathlib import Path
import re
from urllib.parse import quote, urljoin, urlsplit, urlunsplit

import pydicom
import requests

from .ingest import IntakeError, _atomic_json, _private_directory, _safe_destination, sha256_file


class ConnectorError(IntakeError):
    """The source inventory is incomplete, inconsistent or cannot be verified."""


def _url(value: str, *, allow_insecure: bool = False) -> str:
    parts = urlsplit(value)
    if parts.scheme not in {"http", "https"} or not parts.netloc or parts.username or parts.password or parts.fragment:
        raise ConnectorError("Use an HTTP(S) source URL without embedded credentials or fragments")
    if parts.query:
        raise ConnectorError("Pass authentication through the manager session, not URL query parameters")
    if parts.scheme != "https" and parts.hostname not in {"localhost", "127.0.0.1", "::1"} and not allow_insecure:
        raise ConnectorError("Use HTTPS, or explicitly allow an institution-controlled HTTP transport")
    return value.rstrip("/")


def _public_url(value: str) -> str:
    parts = urlsplit(value)
    if parts.username or parts.password or parts.query or parts.fragment:
        raise ConnectorError("Public source locations must not contain credentials or signed queries")
    return value


def _provenance(kind: str, endpoint: str, licence: str, source_doi: str = "", **extra) -> dict:
    if not licence:
        raise ConnectorError("Record the licence or institutional permission for every series")
    return {"connector": kind, "source": endpoint, "source_doi": source_doi,
            "licence": licence, "discovered_at": datetime.now(timezone.utc).isoformat(), **extra}


def _uid(value: str) -> str:
    if not re.fullmatch(r"[0-9]+(?:\.[0-9]+)*", str(value)) or len(str(value)) > 64:
        raise ConnectorError("DICOM identity must be a valid numeric UID")
    return str(value)


def _dvalue(item: dict, tag: str, default=""):
    value = item.get(tag, {}).get("Value", [])
    return value[0] if value else default


def _json(response):
    if 300 <= response.status_code < 400:
        raise ConnectorError("Source redirected; configure its final trusted endpoint explicitly")
    response.raise_for_status()
    return response.json()


def _receipt(root: Path, series: dict, paths: list[Path], *, inventory=None) -> None:
    # This file lives outside files/ so it cannot be accidentally ingested.
    _atomic_json(root / "staged.json", {
        "series_id": series["series_id"], "expected_instances": series["expected_instances"],
        "complete": True, "provenance": series["provenance"],
        "inventory": inventory or series.get("instances", []),
        "files": [{"name": str(p.relative_to(root)), "size": p.stat().st_size,
                   "sha256": sha256_file(p)} for p in paths],
    })


def _check_dicom(paths: list[Path], series: dict) -> None:
    if len(paths) != int(series["expected_instances"]):
        raise ConnectorError("Staged file count differs from the discovered expected inventory")
    seen = set()
    for path in paths:
        try:
            data = pydicom.dcmread(path, stop_before_pixels=True)
        except Exception as exc:
            raise ConnectorError("A staged instance is not a readable Part-10 DICOM file") from exc
        sop = str(getattr(data, "SOPInstanceUID", ""))
        if not sop or sop in seen:
            raise ConnectorError("Staged instances have missing or duplicate SOP Instance UIDs")
        seen.add(sop)
        expected_series = series.get("dicom_series_uid")
        if expected_series and str(getattr(data, "SeriesInstanceUID", "")) != expected_series:
            raise ConnectorError("Staged instance belongs to a different DICOM series")
        expected_study = series.get("study_uid")
        if expected_study and str(getattr(data, "StudyInstanceUID", "")) != expected_study:
            raise ConnectorError("Staged instance belongs to a different DICOM study")
    expected_uids = {i["sop_instance_uid"] for i in series.get("instances", []) if i.get("sop_instance_uid")}
    if expected_uids and seen != expected_uids:
        raise ConnectorError("Staged SOP inventory differs from discovery")


class _HTTPSource:
    def __init__(self, base_url: str, session=None, *, timeout: float = 30,
                 max_bytes: int = 1024 ** 3, allow_insecure: bool = False):
        self.base_url = _url(base_url, allow_insecure=allow_insecure)
        self.session = session or requests.Session()
        self.timeout = timeout
        self.max_bytes = max_bytes

    def _get_json(self, path: str, **kwargs):
        return _json(self.session.get(self.base_url + path, timeout=self.timeout,
                                      allow_redirects=False, **kwargs))

    def _same_origin(self, location: str) -> str:
        result = urljoin(self.base_url + "/", location)
        parsed, base = urlsplit(result), urlsplit(self.base_url)
        if (parsed.scheme, parsed.netloc) != (base.scheme, base.netloc):
            raise ConnectorError("Source inventory attempted to move an authenticated request to another origin")
        return _public_url(result)

    def _download(self, url: str, target: Path, *, size: int | None = None,
                  sha256: str | None = None, headers: dict | None = None) -> Path:
        """Resume only with a strong ETag and a checked Content-Range.

        Servers without validators restart the temporary file. Completed files
        are rehashed against the local receipt (and upstream hash when given).
        """
        _private_directory(target.parent)
        part = target.with_name(target.name + ".part")
        state_file = target.with_name(target.name + ".download.json")
        state = json.loads(state_file.read_text()) if state_file.exists() else {}
        if size is not None and (size < 0 or size > self.max_bytes):
            raise ConnectorError("A source object exceeds the configured byte limit")
        identity = {"url": url, "size": size, "sha256": sha256}
        if state and state.get("identity") != identity:
            raise ConnectorError("A resumed source object changed its declared identity")
        if target.exists() and state.get("complete"):
            digest = sha256_file(target)
            if digest == state.get("received_sha256") and (not sha256 or digest == sha256):
                return target
            raise ConnectorError("Staged bytes changed since the previous verified download")
        request_headers = {"Accept-Encoding": "identity", **(headers or {})}
        offset = part.stat().st_size if part.exists() else 0
        etag = state.get("etag", "")
        if offset and etag and not etag.startswith("W/"):
            request_headers.update({"Range": f"bytes={offset}-", "If-Range": etag})
        else:
            offset = 0
        response = self.session.get(url, headers=request_headers, timeout=self.timeout,
                                    stream=True, allow_redirects=False)
        try:
            if 300 <= response.status_code < 400:
                raise ConnectorError("Source redirected; configure the final trusted endpoint")
            response.raise_for_status()
            if response.status_code == 206:
                content_range = response.headers.get("Content-Range", "")
                match = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+)", content_range)
                if ("Range" not in request_headers or not match or int(match[1]) != offset
                        or int(match[2]) != int(match[3]) - 1 or response.headers.get("ETag") != etag):
                    raise ConnectorError("The source returned an invalid resume range or changed validator")
                if size is not None and int(match[3]) != size:
                    raise ConnectorError("Source length changed during resume")
                size = int(match[3])
            elif response.status_code == 200:
                offset = 0
            else:
                raise ConnectorError("Unexpected source download status")
            declared = int(response.headers.get("Content-Length", 0))
            if offset + declared > self.max_bytes:
                raise ConnectorError("Source response exceeds the configured byte limit")
            state = {"identity": identity, "etag": response.headers.get("ETag", ""), "complete": False}
            _atomic_json(state_file, state)
            received = offset
            with part.open("ab" if offset else "wb") as handle:
                for chunk in response.iter_content(chunk_size=1024 * 1024):
                    received += len(chunk)
                    if received > self.max_bytes or (size is not None and received > size):
                        raise ConnectorError("Source sent more bytes than the expected limit")
                    handle.write(chunk)
                handle.flush()
                os.fsync(handle.fileno())
            if size is not None and received != size:
                raise ConnectorError("Source download is incomplete")
            digest = sha256_file(part)
            if sha256 and digest != sha256:
                raise ConnectorError("Source SHA-256 verification failed")
            part.chmod(0o600)
            os.replace(part, target)
            state.update(complete=True, received_sha256=digest, received_bytes=received)
            _atomic_json(state_file, state)
            return target
        finally:
            response.close()


class DICOMwebConnector(_HTTPSource):
    """QIDO-RS discovery and WADO-RS staging (Orthanc, dcm4chee, generic PACS)."""

    def _qido(self, path: str, *, limit: int) -> list[dict]:
        if limit < 1 or limit > 100000:
            raise ConnectorError("QIDO inventory limit must be between 1 and 100000")
        result = []
        page_size = min(100, limit)
        seen = set()
        while True:
            page = self._get_json(path, params={"limit": page_size, "offset": len(result)},
                                  headers={"Accept": "application/dicom+json"})
            if not isinstance(page, list):
                raise ConnectorError("QIDO must return a DICOM JSON array")
            for item in page:
                digest = hashlib.sha256(json.dumps(item, sort_keys=True).encode()).hexdigest()
                if digest in seen:
                    raise ConnectorError("QIDO returned repeated inventory records; pagination is unreliable")
                seen.add(digest)
                result.append(item)
                if len(result) > limit:
                    raise ConnectorError("QIDO inventory exceeds the configured limit; narrow the study")
            if len(page) < page_size:
                return result
            if len(result) == limit:
                # Ask for one more item to distinguish complete-at-limit from truncation.
                extra = self._get_json(path, params={"limit": 1, "offset": len(result)},
                                       headers={"Accept": "application/dicom+json"})
                if extra:
                    raise ConnectorError("QIDO inventory is truncated by the configured limit")
                return result

    def discover(self, study_uid: str, *, licence: str, source_doi: str = "",
                 limit: int = 10000) -> list[dict]:
        study_uid = _uid(study_uid)
        provenance = _provenance("dicomweb", self.base_url, licence, source_doi)
        result = []
        for row in self._qido(f"/studies/{study_uid}/series", limit=limit):
            series_uid = _uid(_dvalue(row, "0020000E"))
            records = self._qido(f"/studies/{study_uid}/series/{series_uid}/instances", limit=limit)
            instances = []
            for record in records:
                sop = _uid(_dvalue(record, "00080018"))
                instances.append({"sop_instance_uid": sop,
                                  "url": self.base_url + f"/studies/{study_uid}/series/{series_uid}/instances/{sop}"})
            expected = int(_dvalue(row, "00201209", len(instances)))
            if len({i["sop_instance_uid"] for i in instances}) != len(instances):
                raise ConnectorError("QIDO repeated a SOP Instance UID")
            result.append({"series_id": series_uid, "dicom_series_uid": series_uid, "study_uid": study_uid,
                           "patient_id": str(_dvalue(row, "00100020")), "modality": _dvalue(row, "00080060"),
                           "expected_instances": expected, "instances": instances,
                           "complete": expected == len(instances) and expected > 0,
                           "provenance": dict(provenance, inventory_basis="QIDO SOP instance inventory")})
        return result

    def stage(self, series: dict, destination: str | Path) -> list[Path]:
        if not series.get("complete") or len(series["instances"]) != series["expected_instances"]:
            raise ConnectorError("DICOMweb discovery is incomplete; refresh the inventory")
        root = _private_directory(Path(destination))
        files = _private_directory(root / "files")
        transfers = _private_directory(root / "transfers")
        result = []
        total = 0
        for item in series["instances"]:
            sop = _uid(item["sop_instance_uid"])
            url = self._same_origin(item["url"])
            raw = self._download(url, transfers / (sop + ".wado"),
                                 headers={"Accept": 'multipart/related; type="application/dicom"; transfer-syntax=*'})
            payload = raw.read_bytes()
            total += len(payload)
            if total > self.max_bytes:
                raise ConnectorError("Series exceeds the configured total staging limit")
            # WADO-RS uses multipart. Some endpoints return a single Part-10 file.
            if len(payload) >= 132 and payload[128:132] == b"DICM":
                contents = [payload]
            elif payload.startswith(b"--"):
                boundary = payload.split(b"\r\n", 1)[0][2:]
                if not boundary or len(boundary) > 200 or b"\n" in boundary:
                    raise ConnectorError("Invalid WADO multipart boundary")
                message = BytesParser(policy=policy.default).parsebytes(
                    b'MIME-Version: 1.0\r\nContent-Type: multipart/related; boundary="' + boundary + b'"\r\n\r\n' + payload)
                contents = [part.get_payload(decode=True) for part in message.iter_parts()
                            if part.get_content_type() == "application/dicom"]
            else:
                raise ConnectorError("WADO did not return a Part-10 DICOM representation")
            if len(contents) != 1:
                raise ConnectorError("WADO instance request returned an unexpected number of DICOM parts")
            target = files / (sop + ".dcm")
            target.write_bytes(contents[0])
            target.chmod(0o600)
            result.append(target)
        _check_dicom(result, series)
        _receipt(root, series, result)
        return result


class XNATConnector(_HTTPSource):
    """Discover XNAT session scans and retrieve their DICOM resource inventory."""

    @staticmethod
    def _rows(response: dict) -> list[dict]:
        result_set = response.get("ResultSet", {})
        rows = result_set.get("Result", [])
        count = result_set.get("totalRecords", result_set.get("totalRecordsCount", len(rows)))
        if int(count) != len(rows):
            raise ConnectorError("XNAT inventory response is truncated; narrow the session or raise its server limit")
        return rows

    def discover(self, project: str, subject: str, experiment: str, *, licence: str,
                 source_doi: str = "", limit: int = 10000) -> list[dict]:
        provenance = _provenance("xnat", self.base_url, licence, source_doi)
        route = "/data/projects/{}/subjects/{}/experiments/{}".format(
            *(quote(str(value), safe="") for value in (project, subject, experiment)))
        scans = self._rows(self._get_json(route + "/scans", params={"format": "json"}))
        result = []
        for scan in scans:
            scan_id = str(scan.get("ID", scan.get("id", "")))
            if not scan_id:
                raise ConnectorError("XNAT scan has no ID")
            resource = route + "/scans/" + quote(scan_id, safe="") + "/resources/DICOM/files"
            records = self._rows(self._get_json(resource, params={"format": "json"}))
            if len(records) > limit:
                raise ConnectorError("XNAT scan exceeds the configured file limit")
            instances = []
            for row in records:
                name = str(row.get("Name", row.get("name", "")))
                uri = str(row.get("URI", row.get("uri", resource + "/" + quote(name, safe=""))))
                size = row.get("Size", row.get("size"))
                instances.append({"name": name, "url": self._same_origin(uri),
                                  "size": int(size) if size not in {None, ""} else None})
            if len({r["url"] for r in instances}) != len(instances):
                raise ConnectorError("XNAT inventory repeats a file location")
            result.append({"series_id": "xnat-" + hashlib.sha256((route + "/" + scan_id).encode()).hexdigest()[:24],
                           "patient_id": subject, "expected_instances": len(instances), "instances": instances,
                           "complete": bool(instances), "modality": scan.get("type", ""),
                           "provenance": dict(provenance, project=project, experiment=experiment, scan=scan_id,
                                              inventory_basis="XNAT DICOM resource files")})
        return result

    def stage(self, series: dict, destination: str | Path) -> list[Path]:
        if not series.get("complete"):
            raise ConnectorError("XNAT scan contains no complete DICOM inventory")
        root = _private_directory(Path(destination))
        result = []
        total = 0
        for index, item in enumerate(series["instances"]):
            target = _safe_destination(root / "files", f"{index:06d}.dcm")
            result.append(self._download(self._same_origin(item["url"]), target, size=item.get("size")))
            total += target.stat().st_size
            if total > self.max_bytes:
                raise ConnectorError("XNAT scan exceeds the configured total staging limit")
        _check_dicom(result, series)
        _receipt(root, series, result)
        return result


class IDCConnector:
    """Admit selected IDC series from an exported inventory or the bounded v3 API.

    Instance rows require ``SeriesInstanceUID``, ``url``/``aws_url``, ``licence``
    (or ``license_short_name``); optional SOPInstanceUID, size and sha256 tighten
    verification. Series-level rows may contain ``series_aws_url`` plus the
    expected ``instanceCount``: staging freezes an anonymous S3 listing first.
    """

    def __init__(self, session=None, s3_client=None, *, max_bytes: int = 1024 ** 3,
                 api_url: str = "https://api.imaging.datacommons.cancer.gov/v3"):
        self.session = session or requests.Session()
        self.s3_client = s3_client
        self.max_bytes = max_bytes
        self.api_url = _url(api_url)

    def discover(self, manifest_rows: list[dict], *, series_uids: list[str] | None = None) -> list[dict]:
        grouped = defaultdict(list)
        for row in manifest_rows:
            uid = _uid(row.get("SeriesInstanceUID", row.get("series_id", "")))
            if series_uids is None or uid in series_uids:
                grouped[uid].append(row)
        result = []
        for uid, rows in sorted(grouped.items()):
            first = rows[0]
            licences = {str(r.get("licence", r.get("license_short_name", ""))) for r in rows}
            if len(licences) != 1 or not next(iter(licences)):
                raise ConnectorError("IDC series must have one explicit, consistent source licence")
            dois = {str(r.get("source_doi", r.get("SourceDOI", ""))) for r in rows}
            if len(dois) != 1:
                raise ConnectorError("IDC series has inconsistent source DOI provenance")
            provenance = _provenance("idc", "https://imaging.datacommons.cancer.gov", next(iter(licences)),
                                     next(iter(dois)), source_is_public=True,
                                     collection_id=first.get("collection_id", ""),
                                     idc_version=first.get("idc_version", ""))
            instances = []
            prefix = first.get("series_aws_url")
            if prefix:
                _public_url(prefix)
                if len(rows) != 1 or urlsplit(prefix).scheme != "s3":
                    raise ConnectorError("An IDC series prefix must be one anonymous s3:// row")
            else:
                for row in rows:
                    location = row.get("url", row.get("aws_url", row.get("gcs_url", "")))
                    if not location:
                        raise ConnectorError("IDC manifest instance has no source URL")
                    _public_url(location)
                    instances.append({"url": location, "sop_instance_uid": row.get("SOPInstanceUID", ""),
                                      "size": int(row["size"]) if row.get("size") is not None else None,
                                      "sha256": row.get("sha256")})
                if len({i["url"] for i in instances}) != len(instances):
                    raise ConnectorError("IDC instance inventory repeats a source location")
            expected = int(first.get("instanceCount", first.get("expected_instances", len(instances))))
            if expected < 1 or expected > 100000:
                raise ConnectorError("IDC expected instance count is missing or outside the bounded limit")
            result.append({"series_id": uid, "dicom_series_uid": uid,
                           "study_uid": first.get("StudyInstanceUID", ""), "patient_id": first.get("PatientID", ""),
                           "expected_instances": expected, "instances": instances, "prefix": prefix,
                           "complete": bool(prefix) or len(instances) == expected, "provenance": provenance})
        return result

    def discover_remote(self, filters: dict, *, max_series: int = 20,
                        provenance_by_series: dict | None = None) -> list[dict]:
        """Query a bounded IDC v3 cohort; verify echoed filters before staging.

        Licence/DOI must be provided per series in ``provenance_by_series`` or
        fetched from the API's exact-series licence and citation endpoints.
        The API is beta: a changed contract fails closed, never widens a cohort.
        """
        if not filters.get("terms") and not filters.get("ranges"):
            raise ConnectorError("Select a bounded IDC cohort; unfiltered archive requests are not allowed")
        if max_series < 1 or max_series > 100:
            raise ConnectorError("Select between 1 and 100 series per discovery batch")

        def post(path, body):
            return _json(self.session.post(self.api_url + path, json=body, timeout=30, allow_redirects=False))

        response = post("/cohort/manifest", {"filters": filters, "page": 0, "page_size": max_series, "include_rows": True})
        applied = response.get("counts", {}).get("filters_applied", {})
        for name in ("terms", "ranges"):
            if filters.get(name, {}) != applied.get(name, {}):
                raise ConnectorError("IDC did not apply the requested cohort filter")
        if filters.get("analysis_results", "include") != applied.get("analysis_results", "include"):
            raise ConnectorError("IDC changed the requested derived-series filter")
        rows = response.get("series", [])
        if response.get("total_series") != len(rows) or len(rows) > max_series:
            raise ConnectorError("IDC cohort exceeds the configured batch; narrow the selection")
        for row in rows:
            uid = _uid(row.get("SeriesInstanceUID", ""))
            supplied = (provenance_by_series or {}).get(uid)
            if supplied:
                row.update(supplied)
                continue
            exact = {"terms": {"SeriesInstanceUID": [uid]}}
            licenses = post("/licenses", {"filters": exact})
            if licenses.get("filters_applied", {}).get("terms") != exact["terms"]:
                raise ConnectorError("IDC licence response did not retain the exact-series filter")
            values = licenses.get("licenses", [])
            if len(values) != 1 or int(values[0].get("series", 0)) != 1:
                raise ConnectorError("IDC licence response is not specific to one series")
            row["licence"] = values[0].get("license_short_name", "")
            citations = post("/citations", {"filters": exact, "citation_format": "csl-json"})
            if citations.get("filters_applied", {}).get("terms") != exact["terms"]:
                raise ConnectorError("IDC citation response did not retain the exact-series filter")
            dois = set()
            for citation in citations.get("citations", []):
                if isinstance(citation, dict):
                    doi = citation.get("doi", citation.get("DOI", citation.get("source_doi", "")))
                    if doi:
                        dois.add(str(doi))
            if not dois:
                raise ConnectorError("IDC citation schema has no DOI; supply reviewed provenance for this series")
            row["source_doi"] = "; ".join(sorted(dois))
        return self.discover(rows)

    def _s3(self):
        if self.s3_client is None:
            import boto3
            from botocore import UNSIGNED
            from botocore.config import Config
            self.s3_client = boto3.client("s3", config=Config(signature_version=UNSIGNED, retries={"max_attempts": 2}))
        return self.s3_client

    def stage(self, series: dict, destination: str | Path) -> list[Path]:
        if not series.get("complete"):
            raise ConnectorError("IDC discovery inventory is incomplete")
        root = _private_directory(Path(destination))
        inventory = list(series["instances"])
        if series.get("prefix"):
            uri = urlsplit(series["prefix"])
            prefix = uri.path.lstrip("/").rstrip("*")
            # Prefix listing is bounded and frozen before any image transfer.
            listing = []
            for page in self._s3().get_paginator("list_objects_v2").paginate(Bucket=uri.netloc, Prefix=prefix):
                for obj in page.get("Contents", []):
                    if not obj["Key"].endswith("/"):
                        listing.append({"url": f's3://{uri.netloc}/{obj["Key"]}', "size": obj["Size"],
                                        "etag": obj.get("ETag", "")})
                        if len(listing) > series["expected_instances"]:
                            raise ConnectorError("IDC prefix contains more files than the expected series inventory")
            inventory = listing
        if len(inventory) != series["expected_instances"]:
            raise ConnectorError("IDC staged inventory differs from the expected instance count")
        declared_total = sum(int(i.get("size") or 0) for i in inventory)
        if declared_total > self.max_bytes:
            raise ConnectorError("IDC series exceeds the configured byte budget")
        result = []
        total = 0
        for index, item in enumerate(inventory):
            target = _safe_destination(root / "files", f"{index:06d}.dcm")
            _private_directory(target.parent)
            uri = urlsplit(_public_url(item["url"]))
            if uri.scheme == "s3":
                receipt = target.with_name(target.name + ".download.json")
                state = json.loads(receipt.read_text()) if receipt.exists() else {}
                if (target.exists() and state.get("url") == item["url"]
                        and sha256_file(target) == state.get("sha256")
                        and (not item.get("sha256") or item["sha256"] == state.get("sha256"))
                        and (item.get("size") is None or item["size"] == state.get("size"))
                        and (not item.get("etag") or item["etag"] == state.get("etag"))):
                    result.append(target)
                    total += target.stat().st_size
                    continue
                request = {"Bucket": uri.netloc, "Key": uri.path.lstrip("/")}
                if item.get("etag"):
                    request["IfMatch"] = item["etag"]
                response = self._s3().get_object(**request)
                expected_size = item.get("size", response.get("ContentLength"))
                if expected_size is not None and int(expected_size) + total > self.max_bytes:
                    response["Body"].close()
                    raise ConnectorError("IDC object would exceed the configured total byte limit")
                temporary = target.with_name(target.name + ".part")
                digest = hashlib.sha256()
                received = 0
                try:
                    with temporary.open("wb") as output:
                        for chunk in response["Body"].iter_chunks(chunk_size=1024 * 1024):
                            received += len(chunk)
                            if total + received > self.max_bytes:
                                raise ConnectorError("IDC object exceeds the configured total byte limit")
                            digest.update(chunk)
                            output.write(chunk)
                    if expected_size is not None and received != int(expected_size):
                        raise ConnectorError("IDC object byte count differs from the expected inventory")
                    if item.get("sha256") and digest.hexdigest() != item["sha256"]:
                        raise ConnectorError("IDC source SHA-256 verification failed")
                    temporary.chmod(0o600)
                    os.replace(temporary, target)
                    _atomic_json(receipt, {"url": item["url"], "sha256": digest.hexdigest(), "size": received,
                                           "etag": item.get("etag", response.get("ETag", ""))})
                finally:
                    response["Body"].close()
            elif uri.scheme in {"https", "http"}:
                transport = _HTTPSource(urlunsplit((uri.scheme, uri.netloc, "", "", "")), self.session,
                                        max_bytes=self.max_bytes - total)
                transport._download(item["url"], target, size=item.get("size"), sha256=item.get("sha256"))
            else:
                raise ConnectorError("IDC instances must use anonymous s3:// or HTTPS URLs")
            total += target.stat().st_size
            if total > self.max_bytes:
                raise ConnectorError("IDC series exceeds the configured byte limit")
            result.append(target)
        _check_dicom(result, series)
        _receipt(root, series, result, inventory=inventory)
        return result
