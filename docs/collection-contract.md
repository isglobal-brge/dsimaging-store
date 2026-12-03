# Collection contract 1.0

This document defines the store-side contract implemented by
`dsimaging_store.collection.CollectionStore` and
`dsimaging_store.backends`. The data manager creates a store, uploads and reviews
collections, releases a revision, and connects its resource to the prepared
DataSHIELD compute profile. There is no study/operation/analysis registry and no
controller requirement. The optional watcher calls the same explicit jobs.

## Layout and identities

All paths below are relative to the configured filesystem root or S3 prefix.
Collection IDs are lowercase letters, digits, dot, underscore or dash, with an
alphanumeric first character and at most 128 characters. Other structural IDs
allow uppercase as well. Patient IDs are canonical pseudonyms, never derived
automatically from a clinical identifier by this layer.

```text
collections/<collection>/collection.json           collection/project description
collections/<collection>/current.json              atomic mutable pointer
collections/<collection>/revisions/<revision>/
  collection.json                                 authoritative relational manifest
  data/<asset>/<relative-file>                     immutable source/derived bytes
  metadata/samples.csv|parquet                     schema-1 compatibility projection
  metadata/sample_manifests.csv|parquet
  indexes/content_hash_index.csv|parquet
  manifest.yaml                                   schema-1 S3 resource view
  resource.yaml                                   schema-1 registry view
collections/<collection>/releases/<revision>.json  manifest hash receipt
collections/<collection>/jobs/<idempotency-hash>.json
collections/<collection>/writers/<invocation>.json
collections/<collection>/cache-registry/<cache>.json
collections/<collection>/imports/<import-hash>.json
collections/<collection>/deletions/{patients,jobs,receipts}/<token>.json
collections/<collection>/revoked/<revision>.json
audit/<random-event>.json
registry.yaml                                     schema-1 compatibility config (unused by 0.7 collections)
```

`collection.json` inside a revision has `contract: "dsimaging-collection"` and
`contract_version: "1.0"`. A consumer must reject an unsupported major version;
minor revisions may add optional fields. Its required fields are:

| Field | Meaning |
| --- | --- |
| `collection_id`, `project`, `title` | Collection identity and manager grouping. A project label is not an authorization policy. |
| `revision`, `parent_revision`, `created_at` | Explicit release identity, preceding release or null, UTC timestamp. |
| `source` | Collection-level DOI, attribution, source dataset/connector and licence information. |
| `conversion` | Tool/version/container or model identity, effective parameters, input/reference identities and review information. |
| `metadata` | Reviewed manager metadata; `samples` optionally maps source asset IDs to extra tabular columns. |
| `cases` | `case_id`, `patient_id`; a case has exactly one privacy unit. |
| `series` | `series_id`, `case_id`, `patient_id`, `geometry`, `provenance`; a series belongs to one case. |
| `assets` | Source and derived assets described below. |
| `manifest_uri`, `collection_uri`, `reader_projection` | Relational manifest location and compatibility view, with projected/unprojected asset IDs explicit. |

An asset has `asset_id`, `patient_id`, `case_id`, `series_id`, `kind`, `role`,
`geometry`, `provenance`, `conversion`, `derived_from`, `source_kind`, `files`,
`size`, `sha256` and `uri`. Asset IDs must be unique within a revision. The
`derived_from` list contains known asset IDs and must form an acyclic graph.
Relations support multiple series/cases per patient and arbitrary image, WSI,
MRI, RT, SEG, mask, embedding, prediction and other derived kinds. New kinds do
not require inventing a new storage system.

Each `files` entry has a safe `relative_path`, immutable `uri`, exact `size`,
SHA-256 `sha256`, and a real S3 `version_id` where the service supplies one. A
locator is interpreted together with its hash/size and optional version; an ETag
is only a concurrency attribute. Filesystem paths and object keys are never
overwritten by this implementation. Filesystem copies of unchanged released
bytes use hard links; computation accounts must have read-only access. These
are application-enforced immutable releases, not a defense against a malicious
administrator who can rewrite both bytes and catalogs.

Geometry records contain available shape, spacing, affine/orientation, coordinate
system, frame of reference, acquisition/reconstruction and reference-image
identity. `status: unreviewed` is explicit when the importer has not approved it;
absence of geometry never means a match passed. Series provenance carries
source DOI, licence, source institution/connector and de-identification review.
The reference implementation records `source_doi: null` and
`licence: unspecified`/`licence_review: required` when information is unknown;
the UI/import workflow must show this gap. It never fabricates a licence or DOI.
Conversion parameters and reference lineage stay with derived assets and the
release. `derived_inputs` pins each exact input revision, bytes, geometry and
preceding derived generation; `generation_id` binds them to the output and
effective conversion. Do not put credentials in any of these fields.

For a single file, asset `sha256` is the byte SHA-256. For a multi-file asset it
is SHA-256 of canonical UTF-8 JSON describing ordered
`relative_path, sha256, size` triples. This relational identity is deliberately
distinct from the older DICOM reader digest, which includes the relative path
under the reader image root. Both bind the same byte hashes and sizes.

## Publication and repair

```python
store = CollectionStore({"backend": "filesystem", "root": "/site/images"})
store.create_collection("lung-study", project="research", title="Lung study")
release = store.finalize("lung-study", reviewed_assets, "upload-job-001")
settings = store.resource_settings("lung-study", target="opal")
```

The explicit caller supplies a durable idempotency key. The job hashes the
reviewed request and source bytes, freezes its parent revision and deterministic
revision ID, copies/uploads and verifies every file, writes immutable catalogs
and release receipt, and finally compare-and-swaps `current.json`. No event or
always-on reconciler is needed. A repeated key and identical input returns the
same release; changed input with a reused key fails. An interrupted transfer
resumes through the same job. A crash after updating current but before writing
the completion receipt is repaired on retry. Concurrent publishers use the
observed ETag/hash; a losing publisher cannot replace current. Explicit
`expected_revision=None` requires a collection with no release, while omission
accepts the current release observed by the job.

By default assets upsert by `asset_id`, preserving prior assets in the new
revision. `replace=True` supplies the complete next roster; it does not erase
history. `add_derived` requires lineage and publishes a new generation through
the same mechanism. Changed upstream inputs should use new asset identities or
replace/recompute their dependent outputs in the same reviewed release.
Carried derived outputs retain their original input pins and generation ID;
`lineage_status: stale` propagates when an input's bytes, geometry or generation
changes, including transitively stale inputs. A trusted consumer must refuse
to treat such an output as current.

Filesystem pointer replacement uses a process lock plus an atomic rename. S3
requires conditional `PutObject` and multipart-completion preconditions; the
adapter fails closed when those semantics are unsupported. S3 multipart
checkpoints contain upload IDs, part ETags and part byte hashes in a private
state directory. On resume the remote part list and checkpoint hashes must
agree. Source downloads pin a version where available, otherwise ETag, and use
HTTP ranges to continue the partial file. Uploaded bytes are streamed back and
verified, including multipart uploads. The adapter can use private CA bundles,
SDK profiles, path/virtual addressing, SSE-S3 or SSE-KMS.

`repair(collection_id=None)` performs bounded-on-demand inventory/byte/catalog
checks and reports incomplete jobs, active writers and deletion state. It does
not silently rewrite a release or guess missing provenance. Schedule this
command periodically; repeat the original finalize/import request to resume a
transfer. A direct-to-S3 pipeline should write its staging namespace, then call
the explicit reviewed importer/finalizer. Events only prompt this process.
This implementation rewrites full catalogs and lists a collection's history;
hospital-scale pagination/work budgets and incremental repair are future work.

## Generic S3 import and migration

```python
store.import_s3(
    "lung-study", source_s3_config,
    prefix="reviewed-export/", idempotency_key="migration-001",
    patient_map={"series-001": {"patient_id": "p001", "asset_id": "ct-001",
                              "provenance": {"licence": "CC-BY-4.0"}}},
    deidentification_review="approved",
)
```

Every object or top-level series directory requires an explicit patient mapping.
The source must have an approved review of headers, pixels and filenames before
the importer releases bytes (`source_config["deidentification_review"]` is an
equivalent configuration flag). Unreviewed exports go through the local
ingestion/de-identification workflow first. This assertion is not a DICOM pixel
de-identification algorithm. Exact source URI, endpoint, version, ETag, size and
SHA-256 are retained in provenance. Destination byte hashes are verified; new
destination versions become the new locators. The source remains untouched.
Local import staging is tracked for patient erasure even if transfer fails.

Quiesce old writers, inventory/back up the source, import a reviewed prefix,
release and verify the destination, update/test the resource, and only then
retire the old source under the institution's retention/deletion policy. An old
store is just another generic S3 endpoint; there are no vendor admin APIs.

## Patient deletion and caches

`delete_patient(collection_id, patient_id)` is a recoverable erasure job, not a
normal release update. It records a salted patient tombstone, blocks current
publication, waits for tracked writers to stop, and revokes every historical
revision containing the patient or any transitive descendant of their assets.
It removes both legacy reader manifests first so existing dsImaging references
fail their next revalidation, publishes the surviving current cohort, then
purges the affected revisions, including **all S3 versions/delete markers** and
incomplete multipart transfers. Unrelated patient bytes in an affected old
revision are also removed; surviving current bytes were copied into the new
release first. Old releases are deliberately no longer immutable/available
after a legally required revocation.

The job removes registered caches and tracked import staging, erases its
temporary plan, and retains a minimal salted receipt. It rejects reintroduction
of a tombstoned patient. A record correction/reintroduction after reviewed
authorization requires a separately designed workflow, not deleting a tombstone
by hand. `register_cache` accepts patient lists and store keys under the cache
prefix or local paths under explicitly configured `cache_roots`; paths are
revalidated at deletion time. Derived assets combining several patients are
deleted in full when any input patient is erased.

Writers register process identities. A deletion stays pending while one is
active; retry after it finishes. Dead writers on the same host are recognized by
PID plus process-start identity. A lost remote host needs the operator to prove
the process is stopped before removing its writer marker. No timed lock expiry
can allow a still-running writer to recreate erased objects.

The receipt says `storage_status: complete` only for this managed store and its
registered caches. It **always** sets
`compute_cache_coordination_required: true` and
`external_backups_coordination_required: true`. Current dsImaging cannot drain
active sessions, erase in-memory data, enumerate unregistered caches or contact
backup systems through this store API. Complete erasure must not be certified
until those owners acknowledge it. The dsImaging 0.7.0 resource setup and remaining coordination limits are in
[reader changes](reader-changes.md). A revoked manifest prevents re-admission and
later result acceptance; it does not make an already running process forget
bytes immediately.

## Privacy and authorization

The UI, manifests, provenance, roster and audit events are manager/server-plane
information. Analysts receive only ordinary DataSHIELD resources and gated
results; patient-level sources and derivations stay inside the compute boundary.
The collection API does not expose a public data endpoint. Keep manager access
separate from read-only compute identities, restrict network reachability to
those nodes, and store credentials only in the DataSHIELD resource or protected
node configuration. Never embed keys in a URL/catalog or analyst script.
Project labels need real filesystem groups or S3 prefix policies for access
separation. Audit events record actions/revision IDs/counts and salted erasure
job IDs, with no credential values. They are append-only for this application;
an external audit sink is needed for tamper resistance.

Use TLS/private CAs for remote S3 and UI access. The generic adapter accepts
server-side encryption settings and custom KMS keys; filesystem encryption is
provided by the operating system/volume. Back up catalogs and exact referenced
versions plus protected configuration, restore in isolation, fully verify, and
re-admit a fresh resource. Backup retention is not overridden by a successful
local deletion receipt.

## Verification

`tests/test_flexible_collections.py` exercises real filesystem operation and
mocked versioned S3, canonical DICOM catalogs, idempotency/conflicts, interrupted
jobs, crash recovery, lineage, corruption, erasure, cache propagation and import.
`tests/test_s3_runtime_integration.py` is an opt-in bounded loopback-service test
for real S3 conditional writes, range reads, interrupted multipart resume,
finalize/repair, erasure/cache propagation and import. It uses a random prefix
and removes its scratch objects and versions. Set
`DSIMAGING_S3_INTEGRATION_CONFIG` to the private service JSON; credentials are
never printed. Binary qualification is recorded by the installer,
not assumed from the mocked tests.
