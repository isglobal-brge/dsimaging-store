"""Local, bounded intake and review before any collection backend sees bytes.

This module intentionally has no storage credentials or network writes. The
``research-v1`` profile is a review aid, not a claim of DICOM PS3.15 conformance
or automatic anonymisation. Pixel/recognisable anatomy and free text still need
the manager's review. Original files are never modified.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from datetime import datetime, timedelta
import hashlib
import hmac
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import stat
import tempfile
from typing import Any, Iterable
import zipfile

from filelock import FileLock
import pydicom
from pydicom.dataset import FileMetaDataset
from pydicom.uid import PYDICOM_IMPLEMENTATION_UID


class IntakeError(ValueError):
    """An intake needs correction or explicit local review before publication."""


def _digest(value: str, secret: str | None = None) -> str:
    data = value.encode("utf-8")
    return (hmac.new(secret.encode("utf-8"), data, hashlib.sha256).hexdigest()
            if secret else hashlib.sha256(data).hexdigest())


def _identifier(value: str, prefix: str = "id") -> str:
    value = str(value)
    if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", value) and value not in {".", ".."}:
        return value
    return f"{prefix}-{_digest(value)[:24]}"


def _stem(path: Path) -> str:
    return path.name[:-7] if path.name.lower().endswith(".nii.gz") else path.stem


def _private_directory(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    if path.is_symlink():
        raise IntakeError("Intake directories must not be symbolic links")
    path.chmod(0o700)
    return path


def _atomic_json(path: Path, value: Any) -> None:
    _private_directory(path.parent)
    fd, temp = tempfile.mkstemp(prefix=".receipt-", dir=path.parent)
    try:
        with os.fdopen(fd, "w") as handle:
            json.dump(value, handle, sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp, path)
    finally:
        if os.path.exists(temp):
            os.unlink(temp)


def _relative(value: str) -> Path:
    if not value or "\\" in value or "\x00" in value:
        raise IntakeError("Use a relative folder/file name with no backslashes")
    pure = PurePosixPath(value)
    if not pure.parts or pure.is_absolute() or any(p in {".", ".."} for p in pure.parts) or ":" in pure.parts[0]:
        raise IntakeError("Intake paths must stay inside the upload directory")
    return Path(*pure.parts)


def _safe_destination(root: Path, relative: str) -> Path:
    child = root / _relative(relative)
    current = child
    while current != root:
        if current.is_symlink():
            raise IntakeError("Symbolic links are not allowed in an intake directory")
        current = current.parent
    if root.is_symlink():
        raise IntakeError("Symbolic links are not allowed in an intake directory")
    return child


def safe_extract_zip(archive: str | Path, destination: str | Path, *,
                     max_bytes: int = 1024 ** 3, max_files: int = 100000) -> list[Path]:
    """Extract a ZIP without traversal, symlinks, duplicate names or zip bombs.

    Extraction is bounded by the uncompressed byte count and streams each file.
    A retry accepts identical existing bytes and rejects conflicting contents.
    """
    root = _private_directory(Path(destination))
    result: list[Path] = []
    with zipfile.ZipFile(archive) as source:
        members = source.infolist()
        if len(members) > max_files or sum(m.file_size for m in members) > max_bytes:
            raise IntakeError("ZIP exceeds the configured file or expanded-byte limit")
        names: set[str] = set()
        for member in members:
            target = _safe_destination(root, member.filename.rstrip("/"))
            key = str(target.relative_to(root))
            if key in names:
                raise IntakeError("ZIP contains duplicate destination names")
            names.add(key)
            mode = (member.external_attr >> 16) & 0xFFFF
            if stat.S_ISLNK(mode) or (stat.S_IFMT(mode) not in {0, stat.S_IFREG, stat.S_IFDIR}):
                raise IntakeError("ZIP contains a symbolic link or special file")
            if member.flag_bits & 1:
                raise IntakeError("Encrypted ZIP files must be unpacked locally first")
        actual_bytes = 0
        for member in members:
            target = _safe_destination(root, member.filename.rstrip("/"))
            if member.is_dir():
                _private_directory(target)
                continue
            _private_directory(target.parent)
            fd, temp = tempfile.mkstemp(prefix=".extract-", dir=target.parent)
            try:
                with os.fdopen(fd, "wb") as handle, source.open(member) as content:
                    while chunk := content.read(1024 * 1024):
                        actual_bytes += len(chunk)
                        if actual_bytes > max_bytes:
                            raise IntakeError("ZIP exceeds the configured expanded-byte limit")
                        handle.write(chunk)
                if target.exists():
                    if sha256_file(target) != sha256_file(Path(temp)):
                        raise IntakeError("ZIP retry conflicts with an existing file")
                else:
                    os.replace(temp, target)
                result.append(target)
            finally:
                if os.path.exists(temp):
                    os.unlink(temp)
    return result


def sha256_file(path: Path) -> str:
    value = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            value.update(chunk)
    return value.hexdigest()


class SafeUpload:
    """Durable, offset-based upload sessions; retries cannot silently change data."""

    def __init__(self, root: str | Path, *, max_bytes: int = 1024 ** 3):
        self.root = _private_directory(Path(root))
        self.max_bytes = max_bytes

    def put_chunk(self, upload_id: str, relative_path: str, offset: int,
                  content: bytes, total_size: int, sha256: str | None = None) -> dict:
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", upload_id):
            raise IntakeError("Invalid upload session identifier")
        if offset < 0 or total_size < 0 or total_size > self.max_bytes or offset + len(content) > total_size:
            raise IntakeError("Upload offset or declared size is outside the configured limit")
        if sha256 and not re.fullmatch(r"[0-9a-f]{64}", sha256):
            raise IntakeError("Expected SHA-256 must contain 64 lowercase hexadecimal characters")
        session = _private_directory(self.root / upload_id)
        target = _safe_destination(session / "files", relative_path)
        _private_directory(target.parent)
        token = _digest(relative_path)
        receipt = session / (token + ".json")
        with FileLock(str(session / (token + ".lock"))):
            state = json.loads(receipt.read_text()) if receipt.exists() else {
                "relative_path": relative_path, "total_size": total_size, "sha256": sha256,
            }
            if state["total_size"] != total_size or state.get("sha256") != sha256:
                raise IntakeError("Upload retry changed the expected size or hash")
            size = target.stat().st_size if target.exists() else 0
            if offset > size:
                raise IntakeError(f"Resume this file at byte {size}")
            mode = "r+b" if target.exists() else "w+b"
            with target.open(mode) as handle:
                handle.seek(offset)
                overlap = min(len(content), size - offset)
                if overlap and handle.read(overlap) != content[:overlap]:
                    raise IntakeError("Retried bytes differ from bytes already received")
                handle.seek(offset + overlap)
                handle.write(content[overlap:])
                handle.flush()
                os.fsync(handle.fileno())
            target.chmod(0o600)
            size = target.stat().st_size
            complete = size == total_size
            digest = sha256_file(target) if complete else None
            if complete and sha256 and digest != sha256:
                # Preserve the failed receipt for inspection, never publish it.
                state.update(offset=size, complete=False, error="sha256_mismatch")
                _atomic_json(receipt, state)
                raise IntakeError("Completed upload does not match the expected SHA-256")
            state.update(offset=size, complete=complete, received_sha256=digest)
            _atomic_json(receipt, state)
            return dict(state, path=str(target))

    def status(self, upload_id: str) -> list[dict]:
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", upload_id):
            raise IntakeError("Invalid upload session identifier")
        return [json.loads(p.read_text()) for p in sorted((self.root / upload_id).glob("*.json"))]


def _files(paths: Iterable[str | Path] | str | Path) -> list[Path]:
    if isinstance(paths, (str, Path)):
        paths = [paths]
    result: set[Path] = set()
    for source in paths:
        path = Path(source)
        if path.is_symlink():
            raise IntakeError("Choose original files, not symbolic links")
        if not path.exists():
            raise IntakeError(f"Source does not exist: {path.name}")
        candidates = sorted(path.rglob("*")) if path.is_dir() else [path]
        for candidate in candidates:
            if candidate.is_symlink():
                raise IntakeError("Source folders must not contain symbolic links")
            if candidate.is_file() and candidate.name not in {".DS_Store", "DICOMDIR"}:
                if candidate.suffix.lower() == ".zip":
                    raise IntakeError("Unpack ZIP inputs with safe_extract_zip before preview")
                result.add(candidate.absolute())
    if not result:
        raise IntakeError("No imaging files were found")
    return sorted(result)


def _dicom(path: Path):
    try:
        data = pydicom.dcmread(path, stop_before_pixels=True)
    except pydicom.errors.InvalidDicomError:
        # A non-Part-10 DICOM can still be imported; unknown ordinary files stay
        # opaque and are never mistaken for a successful DICOM parse.
        if path.suffix.lower() not in {".dcm", ".dicom", ".ima"}:
            return None
        try:
            data = pydicom.dcmread(path, stop_before_pixels=True, force=True)
        except Exception as exc:
            raise IntakeError(f"Cannot parse DICOM file {path.name}") from exc
    if not getattr(data, "SOPClassUID", None) or not getattr(data, "SOPInstanceUID", None):
        return None
    return data


def _values(data, name: str) -> list[float] | None:
    value = getattr(data, name, None)
    if value is None:
        return None
    try:
        return [float(v) for v in value]
    except (ValueError, TypeError):
        return None


def _reference_uids(data) -> set[str]:
    return {str(element.value) for element in data.iterall()
            if element.keyword in {"ReferencedSOPInstanceUID", "ReferencedSeriesInstanceUID"}}


def _all_reference_series(data) -> set[str]:
    result = set()
    for element in data:
        if element.VR == "SQ":
            for item in element.value:
                if getattr(item, "SeriesInstanceUID", None):
                    result.add(str(item.SeriesInstanceUID))
                result.update(_all_reference_series(item))
    return result


def _patient(path: Path, raw: str, asset_id: str, mapping: dict) -> str:
    for key in (str(path), raw, path.name, _stem(path), path.parent.name, asset_id):
        if key and key in mapping:
            return _identifier(mapping[key], "patient")
    return _identifier(raw or path.parent.name or _stem(path), "patient")


def _series_source(source: dict, files: list[Path]) -> dict:
    """Consume manager-only connector file maps instead of publishing them."""
    root = {k: v for k, v in source.items() if k != "series_sources"}
    matches = []
    file_set = {str(p.absolute()) for p in files}
    for item in source.get("series_sources", []):
        declared_files = {str(Path(p).absolute()) for p in item["files"]}
        if declared_files & file_set:
            if not file_set <= declared_files:
                raise IntakeError("A DICOM series spans inconsistent connector source inventories")
            if item.get("expected_instances") is not None and len(declared_files) != int(item["expected_instances"]):
                raise IntakeError("Connector staged files differ from the expected instance inventory")
            matches.append(item)
    if len(matches) > 1:
        raise IntakeError("An asset belongs to overlapping connector source inventories")
    if source.get("series_sources") and not matches:
        raise IntakeError("An input file has no reviewed connector source provenance")
    if matches:
        root.update(matches[0]["provenance"])
        root["completeness"] = {"expected_instances": matches[0].get("expected_instances"),
                                "staged_instances": len(matches[0]["files"]), "reviewed": True}
    root.setdefault("source_doi", "")
    root.setdefault("licence", "")
    return root


def _private_provenance(value, secret: str, key: str = ""):
    """Pseudonymise known source identifiers and omit raw transport inventories."""
    if isinstance(value, dict):
        return {k: _private_provenance(v, secret, k) for k, v in value.items()
                if k not in {"files", "paths", "instances", "series_sources", "pseudonym_secret", "password", "token",
                             "secret_key", "access_key", "authorization"}}
    if isinstance(value, list):
        return [_private_provenance(v, secret, key) for v in value]
    if not value:
        return value
    if key in {"reference_uids", "StudyInstanceUID", "SeriesInstanceUID", "SOPInstanceUID", "study_uid",
               "series_uid", "sop_instance_uid", "frame_of_reference_uid"}:
        return _uid(str(value), secret)
    if key in {"PatientID", "patient_id", "subject", "experiment", "scan"}:
        return "source-" + _digest(str(value), secret)[:24]
    return value


def _dicom_kind(data) -> tuple[str, str]:
    modality = str(getattr(data, "Modality", ""))
    if modality == "RTSTRUCT":
        return "rtstruct", "annotation"
    if modality == "SEG":
        return "dicom-seg", "mask"
    if modality in {"RTDOSE", "RTPLAN", "RTIMAGE"}:
        return modality.lower(), "dose" if modality == "RTDOSE" else "annotation"
    if str(data.SOPClassUID) == "1.2.840.10008.5.1.4.1.1.77.1.6":
        return "dicom-wsi", "image"
    return "dicom", "image"


_IDENTIFYING = {
    "PatientName", "PatientID", "IssuerOfPatientID", "PatientBirthDate", "PatientBirthTime",
    "OtherPatientIDs", "OtherPatientNames", "OtherPatientIDsSequence", "PatientAddress",
    "PatientTelephoneNumbers", "PatientMotherBirthName", "EthnicGroup", "Occupation",
    "AdditionalPatientHistory", "PatientComments", "AccessionNumber", "StudyID",
    "InstitutionName", "InstitutionAddress", "InstitutionalDepartmentName", "StationName",
    "ReferringPhysicianName", "PerformingPhysicianName", "PhysiciansOfRecord",
    "NameOfPhysiciansReadingStudy", "OperatorsName", "RequestingPhysician",
    "DeviceSerialNumber", "ProtocolName", "StudyDescription", "SeriesDescription",
    "ImageComments", "RequestAttributesSequence", "OriginalAttributesSequence",
    "DigitalSignaturesSequence", "EncryptedAttributesSequence", "IconImageSequence",
    "ClinicalTrialSubjectID", "ClinicalTrialSubjectReadingID", "ClinicalTrialSiteID",
    "ClinicalTrialSiteName", "ClinicalTrialProtocolID", "ClinicalTrialProtocolName",
}
_SEMANTIC_TEXT = {
    "CodeValue", "LongCodeValue", "URNCodeValue", "CodingSchemeDesignator", "CodingSchemeVersion",
    "CodeMeaning", "PhotometricInterpretation", "ImageType", "Modality", "SpecificCharacterSet",
    "PatientPosition", "PatientOrientation", "BodyPartExamined", "Laterality", "ImageLaterality",
    "SeriesNumber", "InstanceNumber", "RescaleType", "Units", "DoseUnits", "DoseType",
    "DoseSummationType", "SegmentationType", "SegmentAlgorithmType", "SegmentLabel",
    "ROIName", "RTROIInterpretedType", "RTROIIdentificationCodeSequence", "ContentLabel",
}


def preview_assets(paths: Iterable[str | Path] | str | Path, *, patient_mapping: dict | None = None,
                   provenance: dict | None = None) -> dict:
    """Inspect local headers and relations without modifying or uploading files.

    ``patient_mapping`` keys may be full file paths, source PatientID, basename,
    stem, containing folder or generated asset ID, in that precedence order.
    Metadata values and source paths in this result are manager-only.
    """
    mapping = patient_mapping or {}
    source = dict(provenance or {})
    source.setdefault("source_doi", "")
    source.setdefault("licence", "")
    assets: list[dict] = []
    qc: list[dict] = []
    groups: dict[tuple, list] = defaultdict(list)
    identifying = Counter()
    review_fields = []
    private = 0
    burned_in = Counter()
    dicom_count = 0
    ordinary: list[Path] = []
    for path in _files(paths):
        data = _dicom(path)
        if data is None:
            ordinary.append(path)
            continue
        dicom_count += 1
        identifying.update(e.keyword or str(e.tag) for e in data.iterall()
                           if (e.keyword in _IDENTIFYING or e.VR == "PN") and e.value)
        for element in data.iterall():
            if len(review_fields) >= 30:
                break
            if element.value and (element.keyword in _IDENTIFYING or element.VR in {"PN", "DA", "DT", "LO", "LT", "SH", "ST", "UT"}):
                action = ("remove or replace" if element.keyword in _IDENTIFYING or element.VR == "PN"
                          else "remove or shift" if element.VR in {"DA", "DT"}
                          else "retain after metadata review" if element.keyword in _SEMANTIC_TEXT else "remove")
                entry = {"tag": element.keyword or str(element.tag), "value": str(element.value)[:120], "action": action}
                if entry not in review_fields:
                    review_fields.append(entry)
        private += sum(1 for e in data.iterall() if e.tag.is_private)
        burned_in[str(getattr(data, "BurnedInAnnotation", "UNKNOWN"))] += 1
        study = str(getattr(data, "StudyInstanceUID", ""))
        series = str(getattr(data, "SeriesInstanceUID", ""))
        patient = str(getattr(data, "PatientID", ""))
        if not study or not series:
            qc.append({"severity": "error", "code": "missing_dicom_identity",
                       "message": "DICOM requires StudyInstanceUID and SeriesInstanceUID", "file": path.name})
        groups[(patient, study, series, _dicom_kind(data))].append((path, data))
    sop_assets: dict[str, str] = {}
    series_assets: dict[str, str] = {}
    references: dict[str, set[str]] = {}
    for (patient, study, series, (kind, role)), members in sorted(groups.items()):
        asset_id = "series-" + _digest(series + "\n" + kind)[:24]
        case_id = "case-" + _digest(study or str(members[0][0].parent))[:24]
        mapped = {_patient(p, patient, asset_id, mapping) for p, _ in members}
        if len(mapped) != 1:
            raise IntakeError("All instances in a series must map to the same patient")
        first = members[0][1]
        sop_ids = [str(d.SOPInstanceUID) for _, d in members]
        if len(sop_ids) != len(set(sop_ids)):
            qc.append({"severity": "error", "code": "duplicate_instance", "asset_id": asset_id,
                       "message": "The series repeats a SOP Instance UID"})
        geometry: dict[str, Any] = {
            "coordinate_system": "DICOM-LPS", "instance_count": len(members),
            "rows": int(getattr(first, "Rows", 0)), "columns": int(getattr(first, "Columns", 0)),
            "frames": sum(int(getattr(d, "NumberOfFrames", 1)) for _, d in members),
            "pixel_spacing": _values(first, "PixelSpacing"),
            "orientation": _values(first, "ImageOrientationPatient"),
            "frame_of_reference_uid": str(getattr(first, "FrameOfReferenceUID", "")),
            "positions": [_values(d, "ImagePositionPatient") for _, d in members],
        }
        shapes = {(int(getattr(d, "Rows", 0)), int(getattr(d, "Columns", 0))) for _, d in members}
        if len(shapes) > 1:
            qc.append({"severity": "warning", "code": "inconsistent_dimensions", "asset_id": asset_id,
                       "message": "Dimensions vary; review multiframe/WSI or mixed-series geometry"})
        orientation = geometry["orientation"]
        positions = [p for p in geometry["positions"] if p is not None]
        if orientation and len(orientation) == 6 and len(positions) == len(members) and len(members) > 1:
            x, y = orientation[:3], orientation[3:]
            normal = [x[1] * y[2] - x[2] * y[1], x[2] * y[0] - x[0] * y[2], x[0] * y[1] - x[1] * y[0]]
            projections = sorted(sum(a * b for a, b in zip(position, normal)) for position in positions)
            gaps = [b - a for a, b in zip(projections, projections[1:])]
            positive = [g for g in gaps if g > 1e-4]
            if len(positive) != len(gaps):
                qc.append({"severity": "warning", "code": "duplicate_slice_position", "asset_id": asset_id,
                           "message": "Repeated slice positions: review duplicate slices or temporal/echo dimensions"})
            if positive and max(positive) > min(positive) * 1.5 + 1e-4:
                qc.append({"severity": "warning", "code": "possible_missing_slice", "asset_id": asset_id,
                           "message": "Unequal slice spacing: review missing slices or intended variable spacing"})
            geometry["slice_spacing"] = min(positive) if positive else None
        if kind in {"dicom-wsi", "dicom-seg"} or geometry["frames"] > len(members):
            geometry["functional_groups_present"] = bool(
                getattr(first, "PerFrameFunctionalGroupsSequence", None) or getattr(first, "SharedFunctionalGroupsSequence", None))
            qc.append({"severity": "warning", "code": "multiframe_review", "asset_id": asset_id,
                       "message": "Multiframe/WSI functional-group geometry needs modality-specific review; source retained"})
        ids = set(sop_ids)
        refs = set().union(*(_reference_uids(d) | _all_reference_series(d) for _, d in members)) - ids
        references[asset_id] = refs
        for uid in sop_ids:
            if uid in sop_assets and sop_assets[uid] != asset_id:
                qc.append({"severity": "error", "code": "duplicate_instance", "asset_id": asset_id,
                           "message": "A SOP Instance UID occurs in multiple series"})
            sop_assets[uid] = asset_id
        series_assets[series] = asset_id
        asset_source = dict(_series_source(source, [p for p, _ in members]), reference_uids=sorted(refs),
                            modality=str(getattr(first, "Modality", "")))
        assets.append({"path": str(members[0][0].parent), "files": [str(p) for p, _ in members],
                       "patient_id": next(iter(mapped)), "case_id": case_id,
                       "series_id": asset_id, "asset_id": asset_id, "kind": kind, "role": role,
                       "geometry": geometry, "provenance": asset_source, "derived_from": [],
                       "source_patient_id": patient})
    # MIRAX WSI stores pixels in a companion directory. Preserve that bundle's
    # relative names; a single-file rename would silently break its references.
    companions: set[Path] = set()
    wsi_bundles: dict[Path, list[Path]] = {}
    for path in ordinary:
        if path.suffix.lower() == ".mrxs":
            companion_dir = path.with_suffix("")
            entries = [p for p in ordinary if companion_dir in p.parents]
            if entries:
                wsi_bundles[path] = [path, *entries]
                companions.update(entries)
            else:
                qc.append({"severity": "error", "code": "missing_wsi_companions",
                           "message": "MIRAX WSI requires its companion pixel directory", "file": path.name})
    for path in ordinary:
        if path in companions:
            continue
        lower = path.name.lower()
        nifti = lower.endswith((".nii", ".nii.gz"))
        wsi = lower.endswith((".svs", ".ndpi", ".mrxs", ".scn", ".vms", ".vmu", ".bif", ".tif", ".tiff"))
        role = "mask" if re.search(r"(^|[_-])(mask|seg|labels?)([_-]|$)", _stem(path).lower()) or "labelstr" in lower else "image"
        patient = _patient(path, "", _stem(path), mapping)
        # Include parent folder so repeated image.nii.gz names remain distinct.
        asset_id = "asset-" + _digest(patient + "\n" + path.parent.name + "\n" + path.name)[:24]
        geometry = {}
        if nifti:
            try:
                import nibabel as nib
                volume = nib.load(str(path))
                geometry = {"coordinate_system": "NIfTI-RAS+", "shape": list(volume.shape),
                            "affine": volume.affine.tolist(), "spacing": list(map(float, volume.header.get_zooms())),
                            "qform_code": int(volume.header["qform_code"]), "sform_code": int(volume.header["sform_code"])}
            except ImportError as exc:
                raise IntakeError("Install nibabel to inspect NIfTI geometry") from exc
            except Exception as exc:
                raise IntakeError(f"Cannot read NIfTI header: {path.name}") from exc
        else:
            qc.append({"severity": "warning", "code": "opaque_format_review", "asset_id": asset_id,
                       "message": "Bytes retained; review format metadata, labels/associated images and geometry locally"})
        bundle = wsi_bundles.get(path, [path])
        assets.append({"path": str(path), "files": [str(p) for p in bundle], "patient_id": patient,
                       "case_id": "case-" + _digest(patient)[:24], "series_id": asset_id, "asset_id": asset_id,
                       "kind": "nifti" if nifti else "wsi" if wsi else "other", "role": role,
                       "geometry": geometry, "provenance": _series_source(source, bundle), "derived_from": [],
                       **({"bundle_root": str(path.parent), "primary_file": path.name} if len(bundle) > 1 else {})})
    by_id = {a["asset_id"]: a for a in assets}
    if len(by_id) != len(assets):
        raise IntakeError("Two source assets have the same identity; supply distinct patient/file mappings")
    for asset in assets:
        refs = references.get(asset["asset_id"], set())
        related = {sop_assets.get(uid) or series_assets.get(uid) for uid in refs}
        related.discard(None)
        related.discard(asset["asset_id"])
        asset["derived_from"] = sorted(related) if asset["role"] != "image" else []
        unresolved = refs - set(sop_assets) - set(series_assets)
        if unresolved:
            qc.append({"severity": "warning", "code": "unresolved_reference", "asset_id": asset["asset_id"],
                       "message": f"{len(unresolved)} DICOM references are outside the intake; confirm existing collection references"})
        for related_id in related:
            reference = by_id[related_id]
            if reference["patient_id"] != asset["patient_id"]:
                qc.append({"severity": "error", "code": "cross_patient_reference", "asset_id": asset["asset_id"],
                           "message": "A DICOM reference links different patients"})
            this_frame = asset["geometry"].get("frame_of_reference_uid")
            other_frame = reference["geometry"].get("frame_of_reference_uid")
            if this_frame and other_frame and this_frame != other_frame:
                qc.append({"severity": "error", "code": "mask_frame_mismatch", "asset_id": asset["asset_id"],
                           "message": "Referenced image and annotation have different Frames of Reference"})
    for mask in [a for a in assets if a["kind"] == "nifti" and a["role"] == "mask"]:
        images = [a for a in assets if a["kind"] == "nifti" and a["role"] == "image" and a["patient_id"] == mask["patient_id"]]
        matches = [a for a in images if _same_geometry(a["geometry"], mask["geometry"])]
        if len(matches) == 1:
            mask["derived_from"] = [matches[0]["asset_id"]]
            mask["case_id"] = matches[0]["case_id"]
        elif images and not matches:
            qc.append({"severity": "error", "code": "mask_geometry_mismatch", "asset_id": mask["asset_id"],
                       "message": "Mask shape or affine differs from all images for this patient"})
        else:
            qc.append({"severity": "warning", "code": "mask_reference_review", "asset_id": mask["asset_id"],
                       "message": "Select the reference image explicitly for this mask"})
    return {"assets": assets, "qc": qc, "ready": not any(q["severity"] == "error" for q in qc),
            "deidentification": {"files": dicom_count, "private_elements": private,
                                 "burned_in": dict(burned_in), "identifying_tags": dict(identifying),
                                 "local_preview": review_fields,
                                 "pixel_review_required": True, "metadata_review_required": True,
                                 "note": "Header review cannot establish absence of identifying pixels, faces, text or slide labels."}}


def _same_geometry(left: dict, right: dict) -> bool:
    return (left.get("shape", [])[:3] == right.get("shape", [])[:3]
            and all(math.isclose(a, b, rel_tol=1e-5, abs_tol=1e-4)
                    for row_a, row_b in zip(left.get("affine", []), right.get("affine", []))
                    for a, b in zip(row_a, row_b)))


def _uid(value: str, secret: str) -> str:
    return "2.25." + str(int(_digest("uid:" + value, secret)[:32], 16))


def _clean_dicom(data, patient: str, profile: dict):
    secret = profile["pseudonym_secret"]
    shift = profile.get("date_shift_days")

    def clean(dataset):
        for element in list(dataset):
            keyword = element.keyword
            if (element.tag.is_private or element.tag.group in {0x0004, 0x0400, 0xFFFA}
                    or 0x5000 <= element.tag.group <= 0x50FF or 0x6000 <= element.tag.group <= 0x60FF):
                del dataset[element.tag]
            elif keyword in _IDENTIFYING:
                if element.VR == "SQ":
                    del dataset[element.tag]
                else:
                    element.value = ""
            elif element.VR == "SQ":
                for item in element.value:
                    clean(item)
            elif element.VR == "UI" and not (keyword.endswith("ClassUID") or keyword in {
                "TransferSyntaxUID", "CodingSchemeUID", "ContextGroupExtensionCreatorUID"}):
                if element.VM > 1:
                    element.value = [_uid(str(v), secret) for v in element.value]
                elif element.value:
                    element.value = _uid(str(element.value), secret)
            elif element.VR in {"DA", "DT", "TM"}:
                if shift is not None and element.VR in {"DA", "DT"}:
                    try:
                        raw = str(element.value)
                        date = datetime.strptime(raw[:8], "%Y%m%d") + timedelta(days=int(shift))
                        element.value = date.strftime("%Y%m%d") + (raw[8:] if element.VR == "DT" else "")
                    except (ValueError, TypeError, OverflowError):
                        element.value = ""
                else:
                    element.value = ""
            elif element.VR == "PN" or (element.VR in {"LO", "LT", "SH", "ST", "UT", "UC", "UR"}
                                       and keyword not in _SEMANTIC_TEXT):
                element.value = ""

    clean(data)
    data.PatientID = patient
    data.PatientName = patient
    data.PatientIdentityRemoved = "YES"
    data.DeidentificationMethod = "dsimaging research-v1; local review; no PS3.15 conformance claim"
    data.preamble = b"\x00" * 128
    transfer_syntax = data.file_meta.TransferSyntaxUID if getattr(data, "file_meta", None) else "1.2.840.10008.1.2"
    data.file_meta = FileMetaDataset()
    data.file_meta.TransferSyntaxUID = transfer_syntax
    data.file_meta.MediaStorageSOPClassUID = data.SOPClassUID
    data.file_meta.MediaStorageSOPInstanceUID = data.SOPInstanceUID
    data.file_meta.ImplementationClassUID = PYDICOM_IMPLEMENTATION_UID
    return data


def prepare_assets(paths: Iterable[str | Path] | str | Path, *, staging_dir: str | Path,
                   patient_mapping: dict | None = None, profile: dict | None = None,
                   provenance: dict | None = None) -> list[dict]:
    """Create reviewed copies ready for ``CollectionStore.finalize(assets=...)``.

    A private source requires profile ``research-v1``, a local pseudonym secret,
    and explicit ``pixel_reviewed`` / ``metadata_reviewed`` attestations. Opaque
    formats additionally require ``external_deid_reviewed`` because their binary
    metadata cannot be cleaned generically. An already public source may be
    copied byte-for-byte only with ``source_is_public`` and ``licence`` provenance.
    This function never sends source files, mappings or secrets to a backend.
    """
    source = dict(provenance or {})
    series_sources = source.get("series_sources", [])
    public = (all(s.get("provenance", {}).get("source_is_public") for s in series_sources)
              if series_sources else bool(source.get("source_is_public")))
    if not source.get("licence") and not (series_sources and all(s.get("provenance", {}).get("licence") for s in series_sources)):
        raise IntakeError("Record the source licence or institutional permission before preparing assets")
    if not public and not profile:
        raise IntakeError("Private sources need a de-identification profile and local review")
    if profile:
        if profile.get("name", "research-v1") != "research-v1":
            raise IntakeError("Unknown de-identification profile")
        if not profile.get("pixel_reviewed") or not profile.get("metadata_reviewed"):
            raise IntakeError("Complete local pixel/recognisable anatomy and metadata review before preparation")
        if len(str(profile.get("pseudonym_secret", ""))) < 16:
            raise IntakeError("Use a stable local pseudonym secret of at least 16 characters")
    review = preview_assets(paths, patient_mapping=patient_mapping, provenance=source)
    if not review["ready"]:
        errors = [q["code"] for q in review["qc"] if q["severity"] == "error"]
        raise IntakeError("Resolve QC errors before preparation: " + ", ".join(sorted(set(errors))))
    stage = _private_directory(Path(staging_dir))
    result: list[dict] = []
    patient_mapping = patient_mapping or {}
    id_map: dict[str, str] = {}
    for item in review["assets"]:
        source_id = item["asset_id"]
        id_map[source_id] = ("asset-" + _digest(source_id, profile["pseudonym_secret"])[:24]) if profile else source_id
    for item in review["assets"]:
        asset = {k: v for k, v in item.items() if k not in {"files", "source_patient_id", "bundle_root"}}
        asset["asset_id"] = id_map[item["asset_id"]]
        asset["series_id"] = asset["asset_id"]
        explicitly_mapped = any(key in patient_mapping for key in (
            item.get("source_patient_id", ""), item["patient_id"], item["asset_id"],
            *[str(p) for p in item["files"]], *[Path(p).name for p in item["files"]],
            *[_stem(Path(p)) for p in item["files"]], *[Path(p).parent.name for p in item["files"]]))
        if profile and not explicitly_mapped:
            asset["patient_id"] = "p-" + _digest("patient:" + item["patient_id"], profile["pseudonym_secret"])[:24]
        if profile:
            asset["case_id"] = "case-" + _digest(item["case_id"], profile["pseudonym_secret"])[:24]
            asset["geometry"] = dict(asset["geometry"])
            frame = asset["geometry"].get("frame_of_reference_uid")
            if frame:
                asset["geometry"]["frame_of_reference_uid"] = _uid(frame, profile["pseudonym_secret"])
        asset["derived_from"] = [id_map[d] for d in item["derived_from"]]
        target_dir = _private_directory(stage / asset["asset_id"])
        is_dicom = item["kind"] not in {"nifti", "wsi", "other"}
        output_files: list[Path] = []
        for index, filename in enumerate(item["files"]):
            path = Path(filename)
            if is_dicom:
                target = target_dir / f"{index:06d}.dcm"
                if profile:
                    data = pydicom.dcmread(path, force=True)
                    _clean_dicom(data, asset["patient_id"], profile).save_as(target, enforce_file_format=True)
                else:
                    shutil.copyfile(path, target)
            elif item["kind"] == "nifti":
                target = target_dir / (asset["asset_id"] + (".nii.gz" if path.name.lower().endswith(".gz") else ".nii"))
                if profile:
                    import nibabel as nib
                    volume = nib.load(str(path))
                    volume.header["descrip"] = b""
                    volume.header["aux_file"] = b""
                    volume.header["intent_name"] = b""
                    volume.header.extensions.clear()
                    nib.save(volume, str(target))
                else:
                    shutil.copyfile(path, target)
            else:
                if profile and not profile.get("external_deid_reviewed"):
                    raise IntakeError("WSI/opaque format metadata and associated images need external de-identification review")
                if item.get("bundle_root"):
                    target = _safe_destination(target_dir, str(path.relative_to(item["bundle_root"])))
                    _private_directory(target.parent)
                else:
                    target = target_dir / (asset["asset_id"] + "".join(path.suffixes))
                shutil.copyfile(path, target)
            target.chmod(0o600)
            output_files.append(target)
        asset["path"] = str(target_dir if is_dicom or item.get("bundle_root") else output_files[0])
        asset["provenance"] = dict(asset["provenance"])
        # Reference UIDs are kept consistent without publishing original clinical UIDs.
        if profile:
            asset["provenance"] = _private_provenance(asset["provenance"], profile["pseudonym_secret"])
        asset["provenance"]["deidentification"] = {
            "profile": "research-v1" if profile else "public-source-reviewed",
            "private_tags_removed": bool(profile), "uid_references_remapped": bool(profile),
            "dates": "removed" if profile and profile.get("date_shift_days") is None else "shifted" if profile else "source",
            "metadata_reviewed": bool(public or profile.get("metadata_reviewed")),
            "pixel_reviewed": bool(public or profile.get("pixel_reviewed")),
            "conformance_claim": False,
        }
        result.append(asset)
    # This receipt contains only publication-safe metadata, never local secrets or raw patient mappings.
    _atomic_json(stage / "prepared.json", {"assets": result, "qc": review["qc"]})
    return result


def public_sample_sources(base: str | Path | None = None) -> dict:
    """Return packaged source pins and terms without downloading anything.

    ``base`` or ``DSIMAGING_SAMPLE_BASE`` selects an optional local mirror of
    the archive filenames. It never replaces the packaged hashes or licences.
    """
    from .samples import sample_manifest

    sources = sample_manifest()["samples"]
    mirror = base if base is not None else os.environ.get("DSIMAGING_SAMPLE_BASE")
    if mirror:
        for name, source in sources.items():
            source["paths"] = ([str(Path(mirror).expanduser() / "amos-0088")] if name == "amos" else
                               [str(Path(mirror).expanduser() / asset["filename"]) for asset in source["assets"]])
    return sources


def prepare_public_sample(staging_dir: str | Path, *, sample: str = "lctsc",
                          base: str | Path | None = None, cache_dir: str | Path | None = None,
                          progress=None) -> list[dict]:
    """Download, verify and prepare a pinned public sample in the manager cache.

    LCTSC CT + contours is the default (CC BY 3.0). Explicit ``lung1``,
    ``three-cases`` and ``amos`` selections remain available with their own
    recorded terms; AMOS has conflicting reuse notices. This administrator API
    preserves public bytes. Review source rights, metadata and pixels before
    releasing the returned assets to a collection.
    """
    from .manager import home_path
    from .samples import download_public_sample

    sources = public_sample_sources(base)
    names = ["lung1", "lctsc"] if sample == "three-cases" else [sample]
    if any(name not in sources for name in names):
        raise IntakeError("Choose lctsc, three-cases, lung1 or amos")
    cache = Path(cache_dir) if cache_dir is not None else home_path() / "cache" / "public-samples"
    output = _private_directory(Path(staging_dir))
    assets = []
    for index, name in enumerate(names):
        def advance(fraction, message):
            if progress:
                progress((index + fraction) / len(names), message)
        folder = download_public_sample(cache, sample=name, base=base, progress=advance)
        provenance = dict(sources[name]["provenance"], source_assets=sources[name]["assets"],
                          review="Pinned public research sample; review source terms, metadata and pixels before release")
        assets.extend(prepare_assets([folder], staging_dir=output / name, provenance=provenance))
    _atomic_json(output / "prepared.json", {"assets": assets, "public_sample": sample})
    return assets
