# Local intake, review and admitted source connectors

The manager prepares a collection locally, reviews it, then releases it. Source
credentials belong to that manager's session; the collection and DataSHIELD
analyst never receive DICOMweb/XNAT login details. The separate DataSHIELD resource
holds only the compute node's scoped store credentials. Source connectors are
read-only and never write back to a clinical archive.

`ingest.prepare_assets()` returns the asset dictionaries consumed by
`CollectionStore.finalize()`. It groups DICOM instances by patient, study and
series, even when directory names differ. A patient may have multiple studies,
modalities, series, annotations and releases. It preserves source formats:

| Source | Preparation and relation support | Review boundary |
| --- | --- | --- |
| Conventional CT/MR/PT DICOM | Series grouping, SOP uniqueness, positions, spacing, dimensions, Frame of Reference, source byte preservation or reviewed header transformation | Unequal slice spacing is a warning: it can represent missing slices or intended variable spacing. Filename order does not establish missing data. |
| Enhanced/multiframe DICOM, DICOM WSI | Original instances retained; frame count and presence of functional groups recorded | Modality-specific per-frame/slide geometry and associated label images need review. The module does not claim complete enhanced-DICOM validation. |
| RTSTRUCT, SEG, RTDOSE, RTPLAN | Formats retained; referenced SOP/series UIDs resolve to `derived_from` asset IDs; cross-patient references and contradictory Frames of Reference block preparation | Unresolved external references are visible for review. Importing an RTSTRUCT does not establish contour validity or perform conversion. |
| NIfTI image + masks | Header shape, spacing, affine, qform/sform; one unique matching image links a mask; mismatch blocks preparation | Ambiguous multi-image/mask references must be explicitly assigned in the returned asset list before release; no guessed resampling. |
| WSI and other supplied files | Original bytes retained; MIRAX `.mrxs` plus its pixel directory is one asset with its original relative names | Private opaque formats require external de-identification review, including filenames, proprietary metadata and associated/label images. No generic WSI decoder or metadata scrubber is claimed. |

Only the selected assets enter a release. Sidecars should be deliberately
included and reviewed. ZIP extraction rejects traversal, symbolic/special files,
duplicate destinations, encrypted archives and configured file/expanded-byte
limits. Existing output may be retried only when its bytes match. Source folders
reject symbolic links. The dedicated public-sample loader selects the DICOM
members of the pinned TCIA ZIPs and omits non-image members from intake while
verifying and retaining the complete archive. Its default LCTSC case, cache,
offline mirror and source attribution are documented in the
[public sample walkthrough](flex-ui.md#try-the-public-sample).

## Manager API and review

```python
from dsimaging_store.ingest import preview_assets, prepare_assets

review = preview_assets(["/local/research-export"],
                        patient_mapping={"clinical-id": "opal-patient-001"})
# Render review['assets'], review['qc'], and review['deidentification'] locally.
# No backend has received the source bytes at this point.
assets = prepare_assets(
    ["/local/research-export"], staging_dir="/private/prepared",
    patient_mapping={"clinical-id": "opal-patient-001"},
    profile={"name": "research-v1", "pseudonym_secret": local_secret,
             "metadata_reviewed": True, "pixel_reviewed": True},
    provenance={"licence": "institutional research permission", "source_doi": ""},
)
```

`patient_mapping` accepts full source file paths, source DICOM PatientID,
basename, filename stem, containing folder or generated asset ID, in that
precedence order. The manager can map an entire DICOM series to the same
pseudonym used in the ordinary Opal table. With a private profile and no explicit
mapping, a local HMAC secret creates stable patient pseudonyms. Keep that secret
in the manager's private state to preserve identities across incremental
imports; it is not written into the collection, resource URL or preparation
receipt. A NIfTI cohort commonly uses one pseudonymous patient folder containing
its image and masks. Multiple images retain separate asset identities.

The `research-v1` implementation removes private DICOM elements, original
attribute/signature/encrypted-attribute sequences, person names, direct
identifiers, source institution/device text and most descriptive text; it
rebuilds file metadata and clears the preamble. It removes dates/times by default.
An explicitly reviewed `date_shift_days` shifts DA/DT values consistently while
birth dates remain removed. It replaces instance/study/series/Frame-of-Reference
UIDs and nested references using the same keyed mapping, retaining SOP class and
transfer syntax UIDs. It retains pixel bytes and semantic geometry. NIfTI
description/auxiliary/intent text and extensions are cleared. Originals remain
unchanged.

The preview displays bounded examples of local header text and planned actions.
Managers must review retained semantic labels, custom metadata, pixels, overlays,
recognisable anatomy, WSI labels and source permissions. `pixel_reviewed` means
the manager has done that review or completed an external cleaning process; the
software does not detect/remove burned-in text, deface MRI, or certify anonymity.
Opaque formats additionally require `external_deid_reviewed=True`. These are
specific image disclosure risks. Routine DataSHIELD analysts acquire no extra
study approval or per-analysis registration.

This is not a DICOM PS3.15 conformance claim. The DICOM standard itself
distinguishes attribute handling from a complete de-identification process and
requires consistency of UID references and attention to pixels and file
metadata. [DICOM PS3.15, Annex E](https://dicom.nema.org/medical/dicom/current/output/chtml/part15/chapter_E.html)

`SafeUpload(root).put_chunk(upload_id, relative_path, offset, content,
total_size, sha256)` persists a private receipt and returns the next offset,
completion flag and staged path. Restarts and replayed chunks verify already
received bytes; gaps, changed metadata and wrong final hashes fail. The UI can
resend a selected folder and skip/verify its previously received bytes. This
protocol is independent of the final filesystem or S3 backend.

## Source connectors

All three connectors freeze expected source inventories and stage to private
local files. The returned file list goes through the same de-identification and
geometry review as a local folder. Inventory receipts live outside that file
list. Do not pass an entire connector work directory as imaging input.

```python
import requests
from dsimaging_store.connectors import DICOMwebConnector, XNATConnector, IDCConnector

session = requests.Session()
session.auth = (manager_username, manager_password)  # memory-only manager session
source = DICOMwebConnector("https://pacs.example/dicom-web", session=session)
series = source.discover(study_uid, licence="institutional research permission")
# XNAT alternative:
# source = XNATConnector("https://xnat.example", session=session)
# series = source.discover(project, subject, experiment, licence="institutional permission")
inputs, sources = [], []
for index, record in enumerate(series):
    files = source.stage(record, f"/private/intake/{index}")
    inputs.extend(files)
    sources.append({"files": [str(p) for p in files],
                    "provenance": record["provenance"],
                    "expected_instances": record["expected_instances"]})
review = preview_assets(inputs, provenance={"series_sources": sources})
assets = prepare_assets(inputs, staging_dir="/private/prepared",
                        profile=reviewed_profile,
                        provenance={"series_sources": sources})
```

The transient `series_sources` file map is consumed locally. Each output asset
receives the appropriate licence, DOI, discovery time and completeness count.
Known clinical UIDs and XNAT subject/experiment identifiers are pseudonymised
when a private profile is applied. Full discovery records, patient IDs,
authenticated sessions and transport receipts must not be copied wholesale into
collection provenance. Stage all related series together to preserve RT/SEG
cross-series references.

| Connector | Implemented behavior | Tested here / remaining host test |
| --- | --- | --- |
| DICOMweb | QIDO series + paginated SOP inventory; expected count; WADO Part-10 and multipart single-instance retrieval; exact SOP/study/series validation; bounded downloads | Real requests to a local HTTP fixture, multipart and raw DICOM, incomplete and duplicate inventory failures. Orthanc/dcm4chee version/auth configurations still need site testing. |
| XNAT | Session scans, DICOM resource file inventory and sizes; individual file staging; same-origin requests; SHA-256 receipts and resumable HTTP with strong ETag/If-Range | Local HTTP fixture with manager Basic auth, no credentials in receipts, cross-origin rejection. Real XNAT permissions, proxies and pagination limits need site testing. |
| IDC | Exported per-instance or series-prefix manifests; selected series and per-series licence/DOI; anonymous S3 listing frozen before transfer; expected count, sizes, optional upstream SHA-256, ETag-conditioned GET; bounded v3 cohort discovery | Local HTTP/S3 fixtures, hash mismatch, missing licence and count failures. Live v3 OpenAPI inspected; real cloud image transfer not run. No full IDC index/download is needed. |

QIDO/WADO follow the DICOM Studies resource hierarchy, implemented by Orthanc
and dcm4chee. [DICOM PS3.18, Studies Service](https://dicom.nema.org/medical/dicom/current/output/chtml/part18/chapter_10.html)
XNAT's documented scan-resource file endpoint supports the inventory and
download path used here. [XNAT download API](https://wiki.xnat.org/xnat-api/how-to-download-files-via-the-xnat-rest-api)

For IDC, `IDCConnector().discover(rows)` accepts `SeriesInstanceUID`, per-series
`licence` or `license_short_name`, `source_doi`/`SourceDOI`, and either individual
`url`/`aws_url` entries or a `series_aws_url` prefix with `instanceCount`.
`discover_remote(filters, max_series=20)` queries the documented v3 cohort API,
checks that echoed filters match and fetches exact-series licence/citation data;
a beta schema change fails with a message asking for reviewed provenance.
Unknown, missing or ambiguous licences are never treated as unrestricted data.
IDC distributes public data through cloud storage and supplies a v3 discovery
API; source dataset terms still apply. [IDC data organisation](https://learn.canceridc.dev/data/organization-of-data),
[IDC v3 API](https://learn.canceridc.dev/rest-api/api),
[live OpenAPI](https://api.imaging.datacommons.cancer.gov/v3/openapi.json).

HTTPS is the default for institutional sources. Loopback HTTP is allowed for
local staging/tests; other HTTP needs the explicit `allow_insecure=True` option
and an institution-controlled transport. Redirects fail closed, preserving the
trusted endpoint boundary. Source request credentials must not be embedded in
URLs or signed query strings. HTTP resume requires an unchanged strong ETag and
checked Content-Range; otherwise the temporary object restarts. Completed
objects are rehashed before retry reuse. ETags are validators, never byte hashes.
