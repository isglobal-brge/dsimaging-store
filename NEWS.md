# 0.4.0: migration by role

- **dsImaging store 0.4.0:** the `dsimaging-store` distribution includes the
  interface (`dsimaging`), CLI (`dsimaging-store`), folder and S3 backends,
  packaged public-sample discovery and all deployment recipes. Releases build
  wheels and source archives before PyPI trusted publishing.

- **Data manager:** install the single `dsimaging-store` distribution and run
  `dsimaging start`. Filesystem is the default; institution and bundled S3 remain
  choices. Review patient mappings and source rights before immutable release.
  Use explicit finalize/repair jobs; watching is optional.
- **DataSHIELD administrator:** use the Resource screen's native pinned URL and
  reader credentials with dsImaging 0.7.0. Armadillo uses its protected descriptor.
  New filesystem collections need no registry mount. Regenerate Resource fields
  when adopting the new reader; do not rewrite existing release bytes.
- **Storage operator:** preserve configuration, keys, byte inventories, versions
  and patient mappings in backups. Import selected S3 inventories with verified
  bytes and retain rollback until the new release is admitted. Coordinate running
  compute, sessions and backups before completing a deletion receipt.
- **Integrator:** use the relational collection/revision API with idempotent
  finalize, explicit input/generation pins and source-to-patient mappings.
  Compose and Helm recipes are included in this repository alongside Docker,
  Apptainer and systemd routes; they require host acceptance before production.

# NEWS

## 0.4.0 (unreleased)

- The public-sample UI now loads LCTSC CT and contours under CC BY 3.0 from a
  packaged source manifest. On-demand downloads show progress, verify all member
  sizes and SHA-256 hashes, and reuse the private manager cache offline.
  `DSIMAGING_SAMPLE_BASE` optionally points to a flat local archive mirror.
  Source terms and attribution follow the assets into release. Explicit legacy
  sample API selections remain available; AMOS provenance now flags conflicting
  reuse notices instead of claiming unrestricted CC BY reuse.
- Resource fields, private downloads, CLI settings and direct Opal registration
  now use dsImaging 0.7.0's pinned `imaging+collection` contract. Armadillo gets a
  ready-to-upload protected descriptor and its rawfile Resource fields. No
  registry mounting, conversion or reader option is required for collections.
  Reader access keys, temporary tokens, compute-node profiles and IAM roles are
  supported; manager writer credentials are never reused automatically.
- The dsImaging store uses viewer mode, readable collection/asset tables,
  browser-local release times, technical-detail expanders, and editable or CSV
  patient mapping. Browser uploads default to 1024 MB per file and point large
  images to Folder on this machine. The first-run wizard is unchanged.
- Migration: collection settings downloads may now contain dedicated reader
  credentials. Treat them as private administration files. Regenerate resources
  from the Resource screen after upgrading; existing releases need no rewrite.

- One installed package provides the `dsimaging` wizard, filesystem collections,
  institution S3 and a pinned, hash-verified bundled Versity S3 Gateway. The UI
  is included in the default install. Explicit finalize and repair jobs require
  no always-on controller; pipeline watching is an optional mode of this package.
- Immutable relational revisions record bytes, geometry, source rights,
  conversion and derived lineage. Conditional publication, resumable transfer,
  deletion receipts and protected DataSHIELD resource settings share one API.
- Local ingestion adds review/de-identification, QC and public sample loading.
  DICOMweb, XNAT and IDC staging require completeness and per-series review.
- Store deployment recipes use the same local package/image in native,
  systemd, Compose, Apptainer and Helm modes. No image or package is published
  by this branch. See the installation and resource setup documents.

## Unreleased — store evaluation

- DICOM manifests now record each slice's SHA-256, byte size and immutable S3
  version. The series digest follows dsImaging 0.7's canonical path/size/hash
  contract, fixing admission of otherwise valid published DICOM collections.
  Upgrade both admin and the controller's admin dependency, then rescan and
  re-admit existing DICOM collections. Legacy catalogs remain verifiable.
- `store probe --write-checks` checks essential versioned S3 publication
  semantics in a random scratch prefix and removes its exact object versions.
  It does not configure the bucket or certify events, security or durability.
- CLI/UI doctor checks use the configured bucket instead of requiring an
  account-wide bucket listing. Disabled versioning is now a failed prerequisite;
  CLI JSON diagnostics survive initialization-marker access errors.
- See [external stores and migration](docs/external-stores.md). Published image
  pins are unchanged; these source changes require a coordinated release.

## 0.3.16

- New local stores pin the multi-architecture controller 0.3.14
  controller image, which enforces the same dataset identifier contract at
  every direct-upload and reconciliation boundary.

## 0.3.15

- Local scans reject multiple populated image or mask roots instead of silently
  selecting the first root and omitting assets from publication.
- Dataset identifiers now enforce the dsImaging resolver's 128-byte limit and
  reject consecutive dots, preventing publication of unresolvable collections.
- `dataset resource-plan DATASET_ID` emits read-only Opal or Armadillo handoff
  YAML after validating the stored manifest. It neither registers a Resource
  nor includes storage credentials.
- New local stores pin the multi-architecture controller 0.3.13
  controller image by digest.

## 0.3.14

- Publication and controller rescans reject MHD and detached NRRD/MHA
  containers for both images and masks, preventing incomplete sidecar-backed
  samples from being recorded as valid single-file assets.
- New local stores pin the multi-architecture controller 0.3.12
  controller image by digest.

## 0.3.13

- `store setup PATH` now provides the normal idempotent local workflow: it
  checks Docker Compose before writing files, starts and fully diagnoses the
  deployment, then stores only a private-project pointer in the active profile.
- Named non-secret profiles, pathless local lifecycle commands, path-free AWS
  provisioning, and positional `dataset publish DATASET_ID SOURCE` keep the
  common path short while retaining the advanced commands.
- Publication now verifies under the exact owned lock before commit, rejects
  source/metadata drift (including mid-upload changes), and cleans visible
  staging objects without requiring version-history permissions.
- Ordinary deletion requires versioning and preserves history; irreversible
  purge has a separate command and two explicit confirmations. Object-version
  batches are fully validated before their first deletion.
- UI credentials are scoped to the selected profile and endpoint, local-store
  secrets are resolved only server-side, AWS S3/SQS use the same credential
  source, and stale publication, modification, or destructive confirmation
  state cannot cross profile/endpoint/bucket boundaries.
- Endpoint and controller URLs reject embedded credentials; controller tokens
  never follow an endpoint override implicitly. Concurrent profile updates are
  serialized and all configuration output remains redacted.
- Mutating Compose operations are serialized per owned local project. AWS
  event queues use collision-resistant bucket identities and migrate the
  managed S3 notification from legacy queue names without disturbing unrelated
  notification routes.
- Store doctor checks versioning, initialization and the exact generated event
  route, while malformed/partial projects fail closed.

## 0.3.12

## 0.3.11

- JSON health and dataset-status commands now preserve machine-readable output
  while returning a failing process status for unhealthy stores or controller
  reconciliation errors.
- The operator UI can explicitly purge all stored object versions and delete
  markers when deleting a dataset; ordinary deletion continues to preserve
  version history by default.
- Version listing and batched deletion failures now propagate instead of being
  reported as an empty or partially successful purge.
- AWS store setup examples include the required destination directory.

## 0.3.10

- Single-file image and mask hashes are now bound to the exact immutable S3
  object versions recorded in collection indexes. Listings use one coherent
  HEAD snapshot, and publication fails if its source inventory changes before
  the manifest commit; DICOM series remain fully rehashed.
- Quick verification trusts a stored content hash only when it is explicitly
  attested to the same non-null S3 version; legacy indexes are fully rehashed.
- JPEG files using either `.jpg` or `.jpeg` are recognized consistently.

## 0.3.9

- Collection publication carries an explicit public label vocabulary through
  copy, reconciliation and verification, while rejecting vocabularies that
  expose sample or patient identifiers.
- Quick verification now uses immutable non-null S3 object versions and falls
  back to full verification whenever that guarantee is unavailable.
- Store configuration writes are atomic and private, the UI applies the same
  DICOM checks as the CLI, and generated stores use a dedicated authenticated
  webhook credential.
- Local store creation no longer inherits credentials from a connection
  profile; fresh unique credentials are generated unless explicit overrides
  are supplied to `store init`.

## 0.3.8

## 0.3.7

- Dataset manifests now require and preserve the patient-level privacy-unit
  contract used by dsImaging admission.
- Sample IDs are canonical and unique, patient IDs are stored using the shared
  `trim-utf8-v2` representation, and mask-to-sample mappings reject duplicates
  and orphans.
- Atomic publication uses an S3 conditional lock, stages replacements, writes
  the manifest last, and restores the previous dataset on failure.
- Publication locks carry a unique owner and are released conditionally; copy
  locks its source snapshot, and metadata must match the image roster exactly.
- Verification now checks the complete image, metadata and mask contract and
  fails closed for corrupt or incomplete publication artifacts.
- Generated stores keep a random controller operator token in a mode-`0600`
  `.env`; controller inventory and manual reconciliation clients send it as a
  bearer token while health remains a coarse liveness check.

## 0.3.6
