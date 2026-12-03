# Existing and external stores

Use the wizard's institution S3 option for any compatible endpoint (cloud S3,
Ceph RGW, SeaweedFS, Versity or another institution-managed implementation).
Credentials use the standard boto3 adapter. No vendor-specific administrative
API is involved. Keep versioning where available; the new contract uses unique
revision keys and verified bytes, with conditional current-pointer publication.
A backend must honor conditional writes for concurrent publishers. If it does
not, use one writer with a site lock service or a supported endpoint; do not
silently weaken the revision contract.

`dsimaging-store doctor --probe-write` tests a unique temporary scratch prefix;
read its output and ensure exact cleanup. The probe is opt-in because it writes
and removes test objects. No account-wide bucket listing is required for an
ordinary connection. For schema-1 stores run a rescan followed by full verify to
regenerate DICOM per-slice hashes/sizes/version identities before admission.

For migration, save a private JSON source profile and run:

```sh
dsimaging --home ./destination import-s3 collection --source-config ./source.json --prefix source-prefix/ --idempotency-key migration-001 --reviewed-source
```

The source JSON supplies the generic S3 connection plus a required `patient_map`
mapping each selected series folder to its reviewed `patient_id`, `asset_id` and
provenance (including licence). Use `--reviewed-source` only after local
de-identification and pixel review; the importer rejects an unreviewed source.
See the collection API documentation for the descriptor format.

The importer snapshots source identities, streams/downloads the selected bytes,
checks SHA-256 and size, records source/version provenance and finalizes a new
release. For clinical data, first stage/review through ingestion and provide a
mapping/provenance descriptor; unreviewed archive pixels must not be presented
as de-identified merely because transfer succeeded. Use patient mappings rather
than source filename conventions when a source has identifying names.

Freeze old writers during final cutover, preserve their data read-only for
rollback, update the DataSHIELD resource and re-admit. Version IDs at the new
backend are different. Do not copy obsolete provider notification configuration
or pretend an event delivered successfully proves indexing is complete.
