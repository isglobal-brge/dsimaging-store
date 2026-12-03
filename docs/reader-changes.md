# DataSHIELD resources with dsImaging 0.7.0

The administrator creates the store, reviews and releases collections, then
connects each collection as a DataSHIELD resource on a prepared compute profile.
The manager emits the exact fields consumed by dsImaging 0.7.0. No conversion,
registry mount, registry option, study roster or operation registration is needed.

## Opal

Open **Resource**, choose **Opal**, and set the project and resource name under
**Resource destination and reader credentials**. Copy **Project**, **Name**,
**URL**, **Identity** and **Secret** into the resource form, or use **Register
with my Opal account**. The project must already exist and your account must
have permission to create resources. Existing resources are preserved.

The URL has this form (query values are URL-encoded):

```text
imaging+collection://<collection>?manifest=<absolute-path-or-s3-uri>/collection.json&revision=<release>&sha256=<manifest-hash>
```

S3 adds its nonsecret connection fields. Each URL pins the immutable relational
manifest and its SHA-256; it never follows `current.json`. Updating the admitted
cohort means changing the resource to a newly released version. Existing
collection releases require no rewrite when upgrading the manager.

**Download resource settings** and `dsimaging resource` contain the same URL,
identity and secret as the displayed fields and direct Opal registration. They
are private administration files and can include dedicated reader credentials.
Do not share them with analysts, commit them, or put them in public storage.
For CLI output, use `umask 077` before redirecting it to a file. An administrator
who is already logged into Opal can also use the printed R registration command:

```r
settings <- jsonlite::fromJSON("lung-study-opal-resource.json", simplifyVector = FALSE)
opalr::opal.resource_create(opal, project = settings$resource$project,
  name = settings$resource$name, url = settings$resource$url,
  identity = settings$resource$identity, secret = settings$resource$secret)
```

`dsImaging::imaging_collection_resource(settings)` is an equivalent administrator
helper, useful for integrations; it is not a required conversion step.

## Storage and credentials

Filesystem resources have empty identity and secret. The compute account must
read the data at the same absolute path named in the resource, typically through
a read-only shared mount. This is a data mount, with no extra reader configuration.

S3 profiles need the prepared dsImaging S3 capability using `paws.storage` and
`paws.common`. Core collection admission needs no Arrow; scientific/Parquet
capabilities may need it. The URL preserves endpoint, signing region,
path/virtual/automatic addressing and configured encryption fields. An empty
endpoint uses the SDK's AWS region/partition rules. Set an institution or FIPS
endpoint explicitly when needed. A manager's localhost address works only if
the compute server shares its network namespace. Install institution CA trust
on the compute profile; a manager-local CA file is not a portable resource field.

Use a dedicated reader with list/read/version-read permission for the collection:

| Authentication | Identity | Secret |
| --- | --- | --- |
| Static reader keys | Access key | Secret access key |
| Temporary reader keys | Access key | JSON containing `secret_access_key` and `session_token` |
| Renewing compute-node SDK profile | Empty | `{"profile":"reader"}` |
| Compute-node IAM credential chain | Empty | Empty |

Temporary keys expire; use an SDK profile or node role when renewal is needed.
The manager's writer/source credentials are never chosen as reader credentials.
Managed S3 supplies its separate reader keys automatically. For Python callers,
`resource_settings(..., identity=..., secret=...)` overrides dedicated reader
settings. The CLI accepts `DSIMAGING_RESOURCE_ACCESS_KEY` and
`DSIMAGING_RESOURCE_SECRET_KEY` (including credential JSON); no key goes in a URL.

## Armadillo

Choose **Armadillo** and enter its base URL and existing project under
**Resource destination and reader credentials**. The screen provides:

1. A **Download collection descriptor** JSON containing the same native
   collection URL, identity and secret as the Opal resource. Upload it unchanged
   to the indicated `resource_descriptors` folder in the Armadillo project
   explorer. The filename includes the release ID to keep older resources pinned.
2. The Armadillo resource form's project, name, raw-object URL and format
   `dsimaging-collection:1`. Its outer identity and secret are empty. Use these
   fields or the supplied `MolgenisArmadillo::armadillo.upload_resource()` command
   to register the resource in the `resources` folder.

Keep raw descriptor downloads administrator-only; analysts receive Resource-use
permission. Armadillo supplies a scoped internal JWT for fetching the descriptor;
dsImaging discards that JWT before accessing storage and uses only the reader
credentials inside the descriptor. No marker table or compute registry is needed.
See the official [Armadillo project explorer and resource URL documentation](https://molgenis.github.io/molgenis-service-armadillo/pages/basic_usage/armadillo_ui/).

## Reader coverage and boundaries

The relational reader preserves the complete patient roster and case/series/asset
relations, sparse masks, RT/SEG references, WSI bundles and derived input/generation
pins. It validates release receipts, scope and exact file bytes/sizes/versions;
unknown major contract versions, stale derived generations and revoked releases
are rejected where required. ETags are not content hashes. Scientific runners
still have their own supported-input requirements. No individual images, mappings,
credentials or patient-level derived results become analyst-visible.

A schema-1 projection remains in released stores for existing resource consumers.
The advanced `dsimaging-store dataset resource-plan` command still targets those
schema-1 datasets; its marker/registry plan is specific to that compatibility
contract, not the collection workflow above. Existing schema-1 resources remain
readable. New collections use the relational resource without that projection.

Revocation blocks later admission and access; it does not erase already assigned
tables, worker RAM, external caches or backups. The store's deletion receipt keeps
compute/backup coordination pending until those owners drain sessions/jobs and
clear affected data. Automatic reader cache registration/writeback/deletion
acknowledgments remain integration work. Statistical outputs keep dsBase-aligned
disclosure gates; no bespoke thresholds or per-analysis setup is added.
