"""Bounded local intake, privacy transformations and relational QC."""

import hashlib
from pathlib import Path
import stat
import zipfile

import nibabel as nib
import numpy as np
import pydicom
from pydicom.dataset import Dataset, FileDataset, FileMetaDataset
from pydicom.sequence import Sequence
from pydicom.uid import ExplicitVRLittleEndian, CTImageStorage, RTStructureSetStorage
import pytest

from dsimaging_store.ingest import IntakeError, SafeUpload, prepare_assets, preview_assets, safe_extract_zip


PUBLIC = {"source_is_public": True, "source_doi": "10.1234/fixture", "licence": "CC0"}
PRIVATE = {"licence": "institutional research permission"}
PROFILE = {"name": "research-v1", "pseudonym_secret": "a-manager-only-stable-random-secret",
           "pixel_reviewed": True, "metadata_reviewed": True}


def make_dicom(path, *, sop="1.2.3.4.1", series="1.2.3.4", z=0,
               patient="PRIVATE-PATIENT", modality="CT", reference=None):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    meta = FileMetaDataset()
    meta.TransferSyntaxUID = ExplicitVRLittleEndian
    meta.MediaStorageSOPClassUID = RTStructureSetStorage if modality == "RTSTRUCT" else CTImageStorage
    meta.MediaStorageSOPInstanceUID = sop
    meta.ImplementationClassUID = "1.2.3.999"
    meta.SourceApplicationEntityTitle = "PRIVATE_HOSPITAL"
    data = FileDataset(str(path), {}, file_meta=meta, preamble=b"PRIVATE" + bytes(121))
    data.SOPClassUID = meta.MediaStorageSOPClassUID
    data.SOPInstanceUID = sop
    data.StudyInstanceUID = "1.2.3"
    data.SeriesInstanceUID = series
    data.FrameOfReferenceUID = "1.2.3.77"
    data.PatientID = patient
    data.PatientName = "Private^Person"
    data.PatientBirthDate = "19800101"
    data.StudyDate = "20200101"
    data.AcquisitionDateTime = "20200101120000"
    data.ReferringPhysicianName = "Private^Doctor"
    data.Modality = modality
    data.Rows = 2
    data.Columns = 2
    data.PixelSpacing = [1, 1]
    data.ImageOrientationPatient = [1, 0, 0, 0, 1, 0]
    data.ImagePositionPatient = [0, 0, z]
    data.SamplesPerPixel = 1
    data.PhotometricInterpretation = "MONOCHROME2"
    data.BitsAllocated = 16
    data.BitsStored = 16
    data.HighBit = 15
    data.PixelRepresentation = 0
    data.PixelData = bytes(8)
    data.BurnedInAnnotation = "NO"
    data.add_new((0x0011, 0x0010), "LO", "PRIVATE_VENDOR")
    data.add_new((0x0011, 0x1001), "LO", "PRIVATE VALUE")
    if reference:
        ref = Dataset()
        ref.ReferencedSOPClassUID = CTImageStorage
        ref.ReferencedSOPInstanceUID = reference
        ref.OperatorsName = "Private^Operator"
        data.ReferencedImageSequence = Sequence([ref])
    data.save_as(path, enforce_file_format=True)
    return data


def test_safe_zip_rejects_traversal_symlink_and_expansion(tmp_path):
    for name in ("../escape", "/absolute", "C:/drive", "folder\\escape"):
        archive = tmp_path / "bad.zip"
        with zipfile.ZipFile(archive, "w") as z:
            z.writestr(name, b"data")
        with pytest.raises(IntakeError):
            safe_extract_zip(archive, tmp_path / "out")
    archive = tmp_path / "link.zip"
    info = zipfile.ZipInfo("link")
    info.create_system = 3
    info.external_attr = (stat.S_IFLNK | 0o777) << 16
    with zipfile.ZipFile(archive, "w") as z:
        z.writestr(info, "../escape")
    with pytest.raises(IntakeError, match="symbolic link"):
        safe_extract_zip(archive, tmp_path / "out")
    with zipfile.ZipFile(archive, "w") as z:
        z.writestr("file", b"data")
    with pytest.raises(IntakeError, match="byte limit"):
        safe_extract_zip(archive, tmp_path / "out", max_bytes=3)


def test_safe_zip_resume_is_content_checked(tmp_path):
    archive = tmp_path / "good.zip"
    with zipfile.ZipFile(archive, "w") as z:
        z.writestr("folder/file.dcm", b"data")
    files = safe_extract_zip(archive, tmp_path / "out")
    assert safe_extract_zip(archive, tmp_path / "out") == files
    files[0].write_bytes(b"corrupt")
    with pytest.raises(IntakeError, match="conflicts"):
        safe_extract_zip(archive, tmp_path / "out")


def test_chunk_resume_after_new_process_checks_overlap_and_hash(tmp_path):
    value = b"abcdef"
    digest = hashlib.sha256(value).hexdigest()
    first = SafeUpload(tmp_path).put_chunk("session", "folder/image.nii", 0, value[:3], 6, digest)
    assert first["offset"] == 3 and not first["complete"]
    resumed = SafeUpload(tmp_path).put_chunk("session", "folder/image.nii", 0, value, 6, digest)
    assert resumed["complete"] and Path(resumed["path"]).read_bytes() == value
    with pytest.raises(IntakeError, match="Retried bytes"):
        SafeUpload(tmp_path).put_chunk("session", "folder/image.nii", 0, b"ABC", 6, digest)
    assert SafeUpload(tmp_path).status("session")[0]["complete"]
    with pytest.raises(IntakeError):
        SafeUpload(tmp_path).put_chunk("session", "../escape", 0, b"x", 1)


def test_chunk_bad_final_hash_never_marks_complete(tmp_path):
    with pytest.raises(IntakeError, match="SHA-256"):
        SafeUpload(tmp_path).put_chunk("bad", "file", 0, b"data", 4, "0" * 64)
    assert not SafeUpload(tmp_path).status("bad")[0]["complete"]


def test_private_deid_preserves_pixels_and_remaps_references_consistently(tmp_path):
    source = tmp_path / "source"
    original = make_dicom(source / "image.dcm")
    make_dicom(source / "rt.dcm", sop="1.2.3.5.1", series="1.2.3.5", modality="RTSTRUCT", reference="1.2.3.4.1")
    preview = preview_assets(source, provenance=PRIVATE)
    assert preview["deidentification"]["private_elements"] == 4
    assert preview["deidentification"]["identifying_tags"]["PatientName"] == 2
    assert preview["ready"]
    assets = prepare_assets(source, staging_dir=tmp_path / "prepared", profile=PROFILE, provenance=PRIVATE)
    image = next(a for a in assets if a["kind"] == "dicom")
    rt = next(a for a in assets if a["kind"] == "rtstruct")
    image_ds = pydicom.dcmread(next(Path(image["path"]).glob("*.dcm")))
    rt_ds = pydicom.dcmread(next(Path(rt["path"]).glob("*.dcm")))
    assert image_ds.PixelData == original.PixelData
    assert image_ds.PatientID.startswith("p-") and image_ds.PatientID != original.PatientID
    assert image_ds.PatientBirthDate == "" and image_ds.StudyDate == ""
    assert not any(e.tag.is_private for e in image_ds.iterall())
    assert image_ds.SOPClassUID == original.SOPClassUID
    assert rt_ds.ReferencedImageSequence[0].ReferencedSOPInstanceUID == image_ds.SOPInstanceUID
    assert rt_ds.ReferencedImageSequence[0].ReferencedSOPClassUID == CTImageStorage
    assert rt_ds.ReferencedImageSequence[0].OperatorsName == ""
    assert not hasattr(image_ds.file_meta, "SourceApplicationEntityTitle")
    assert image_ds.preamble == bytes(128)
    assert rt["derived_from"] == [image["asset_id"]]
    assert rt["patient_id"] == image["patient_id"]
    assert pydicom.dcmread(source / "image.dcm").PatientName == original.PatientName
    assert PROFILE["pseudonym_secret"] not in (tmp_path / "prepared/prepared.json").read_text()
    assert "PRIVATE-PATIENT" not in (tmp_path / "prepared/prepared.json").read_text()


def test_private_review_is_required_and_mapping_is_preserved(tmp_path):
    source = tmp_path / "source.dcm"
    make_dicom(source)
    with pytest.raises(IntakeError, match="profile"):
        prepare_assets(source, staging_dir=tmp_path / "stage", provenance=PRIVATE)
    with pytest.raises(IntakeError, match="local pixel"):
        prepare_assets(source, staging_dir=tmp_path / "stage", provenance=PRIVATE,
                       profile={**PROFILE, "pixel_reviewed": False})
    assets = prepare_assets(source, staging_dir=tmp_path / "stage", provenance=PRIVATE, profile=PROFILE,
                            patient_mapping={"PRIVATE-PATIENT": "opal-patient-01"})
    assert assets[0]["patient_id"] == "opal-patient-01"


def test_public_source_preserves_exact_bytes(tmp_path):
    source = tmp_path / "source.dcm"
    make_dicom(source)
    assets = prepare_assets(source, staging_dir=tmp_path / "stage", provenance=PUBLIC)
    assert next(Path(assets[0]["path"]).glob("*.dcm")).read_bytes() == source.read_bytes()
    assert assets[0]["provenance"]["source_doi"] == PUBLIC["source_doi"]


def test_duplicate_instances_and_cross_patient_references_block(tmp_path):
    root = tmp_path / "duplicate"
    make_dicom(root / "1.dcm")
    make_dicom(root / "2.dcm")
    review = preview_assets(root)
    assert not review["ready"]
    assert "duplicate_instance" in {q["code"] for q in review["qc"]}
    root = tmp_path / "cross"
    make_dicom(root / "1.dcm")
    make_dicom(root / "2.dcm", sop="1.2.3.5.1", series="1.2.3.5", patient="OTHER",
               modality="RTSTRUCT", reference="1.2.3.4.1")
    review = preview_assets(root)
    assert not review["ready"]
    assert "cross_patient_reference" in {q["code"] for q in review["qc"]}


def test_missing_slice_is_a_review_warning_not_a_filename_order_claim(tmp_path):
    for i, z in enumerate((0, 1, 3)):
        make_dicom(tmp_path / f"{3-i}.dcm", sop=f"1.2.3.4.{i+1}", z=z)
    review = preview_assets(tmp_path)
    assert review["ready"]
    assert "possible_missing_slice" in {q["code"] for q in review["qc"]}


def test_nifti_mask_affine_mismatch_blocks_then_links_after_correction(tmp_path):
    images = tmp_path / "patient-1"
    images.mkdir()
    data = np.zeros((2, 2, 2), dtype=np.int16)
    nib.save(nib.Nifti1Image(data, np.eye(4)), images / "image.nii.gz")
    shifted = np.eye(4)
    shifted[0, 3] = 4
    nib.save(nib.Nifti1Image(data, shifted), images / "mask.nii.gz")
    review = preview_assets(images)
    assert not review["ready"]
    assert "mask_geometry_mismatch" in {q["code"] for q in review["qc"]}
    nib.save(nib.Nifti1Image(data, np.eye(4)), images / "mask.nii.gz")
    review = preview_assets(images)
    assert review["ready"]
    image = next(a for a in review["assets"] if a["role"] == "image")
    mask = next(a for a in review["assets"] if a["role"] == "mask")
    assert mask["derived_from"] == [image["asset_id"]]


def test_nifti_deid_clears_extensions_and_text_without_changing_geometry(tmp_path):
    image = nib.Nifti1Image(np.arange(8, dtype=np.int16).reshape(2, 2, 2), np.eye(4))
    image.header["descrip"] = "PRIVATE PERSON"
    image.header.extensions.append(nib.nifti1.Nifti1Extension(6, b"PRIVATE PERSON"))
    source = tmp_path / "image.nii"
    nib.save(image, source)
    asset = prepare_assets(source, staging_dir=tmp_path / "stage", provenance=PRIVATE, profile=PROFILE)[0]
    output = nib.load(asset["path"])
    assert output.header["descrip"].item() == b""
    assert not output.header.extensions
    np.testing.assert_array_equal(output.get_fdata(), image.get_fdata())
    np.testing.assert_allclose(output.affine, image.affine)


def test_opaque_wsi_retained_only_after_external_privacy_review(tmp_path):
    source = tmp_path / "slide.svs"
    source.write_bytes(b"opaque WSI fixture")
    with pytest.raises(IntakeError, match="external de-identification review"):
        prepare_assets(source, staging_dir=tmp_path / "stage", provenance=PRIVATE, profile=PROFILE)
    asset = prepare_assets(source, staging_dir=tmp_path / "stage", provenance=PRIVATE,
                           profile={**PROFILE, "external_deid_reviewed": True})[0]
    assert asset["kind"] == "wsi"
    assert Path(asset["path"]).read_bytes() == source.read_bytes()


def test_explicit_date_shift_keeps_interval_and_removes_birth_date(tmp_path):
    source = tmp_path / "source.dcm"
    make_dicom(source)
    asset = prepare_assets(source, staging_dir=tmp_path / "stage", provenance=PRIVATE,
                           profile={**PROFILE, "date_shift_days": 10})[0]
    data = pydicom.dcmread(next(Path(asset["path"]).glob("*.dcm")))
    assert data.StudyDate == "20200111" and data.AcquisitionDateTime == "20200111120000"
    assert data.PatientBirthDate == ""


def test_per_series_connector_provenance_is_consumed_and_private_ids_remapped(tmp_path):
    source = tmp_path / "source.dcm"
    make_dicom(source)
    provenance = {"series_sources": [{"files": [str(source)], "expected_instances": 1,
                                      "provenance": {"licence": "permission", "source_doi": "10.1234/series",
                                                     "connector": "xnat", "experiment": "PRIVATE-SESSION"}}]}
    asset = prepare_assets(source, staging_dir=tmp_path / "stage", provenance=provenance, profile=PROFILE)[0]
    assert asset["provenance"]["source_doi"] == "10.1234/series"
    assert asset["provenance"]["completeness"]["staged_instances"] == 1
    assert "PRIVATE-SESSION" not in str(asset) and "series_sources" not in str(asset)
    provenance["series_sources"][0]["expected_instances"] = 2
    with pytest.raises(IntakeError, match="inventory"):
        prepare_assets(source, staging_dir=tmp_path / "stage", provenance=provenance, profile=PROFILE)


def test_mirax_bundle_keeps_relative_companion_names(tmp_path):
    source = tmp_path / "input"
    source.mkdir()
    (source / "pseudonymous.mrxs").write_bytes(b"WSI header")
    (source / "pseudonymous").mkdir()
    (source / "pseudonymous/Slidedat.ini").write_bytes(b"WSI metadata")
    (source / "pseudonymous/Data0000.dat").write_bytes(b"WSI pixels")
    assets = prepare_assets(source, staging_dir=tmp_path / "stage", provenance=PUBLIC)
    assert len(assets) == 1 and assets[0]["kind"] == "wsi"
    prepared = Path(assets[0]["path"])
    assert (prepared / "pseudonymous.mrxs").is_file()
    assert (prepared / "pseudonymous/Data0000.dat").read_bytes() == b"WSI pixels"
