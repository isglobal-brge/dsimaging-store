# The dsImaging store

Install the single package and open its manager workspace:

```bash
uv tool install .
dsimaging start
```

Install the `dsimaging-store` distribution; `dsimaging` opens the interface and `dsimaging-store` provides the CLI. The first run asks **Where do the images live?** A local folder is the default and needs no S3, controller or Docker. The other choices connect an institution's S3 or install and run the pinned Versity S3 Gateway. Its two identities separate management writes from DataSHIELD reads. Existing S3 deployments, AWS credentials from IAM roles or named profiles, custom endpoints, address styles, CA certificates and SSE options use the same generic adapter.

The UI binds to localhost by default. This is a trusted manager application with access to local paths and patient metadata. A remote deployment needs an authenticated HTTPS reverse proxy and network restrictions; it must not be exposed as an analyst portal. Put the manager home on encrypted storage. The container/Apptainer/Helm modes run this same application and can use a mounted folder, institution S3 or the bundled S3 profile. In the bundled-store wizard, **Network options** defaults to **This machine only**. **Private compute network (all interfaces)** enables access through the container/private network; restrict its port to compute nodes and use an HTTPS proxy for remote access. `DSIMAGING_BUNDLED_HOST=0.0.0.0` can set that initial container default. Existing services display and preserve their saved binding and port, which take precedence over the environment; the wizard does not pretend to reconfigure a running service.

## Four screens

1. **Collections:** create a collection and project; see title, project, patient and asset counts, release time in your browser timezone, and status. Assets show patient, type, role, file/series description, size and source images. Technical IDs, hashes, geometry and provenance sit in details expanders alongside release history and derived assets. Deleting a patient removes their assets and dependent generations across every collection in the connected store, revokes affected releases and clears owned local intake. The receipt explicitly records the additional compute-session/cache coordination that the current dsImaging reader needs. Original source folders and independent institutional backups are outside the manager's deletion ownership.
2. **Add images:** select a folder, files/ZIP, a local path, DICOMweb (Orthanc/dcm4chee), XNAT or IDC. Folder and ZIP uploads preserve DICOM grouping. Staging shows progress, verifies chunks and resumes identical retries. The local preview reports missing/duplicate instances, spacing and geometry, references, private/identifying DICOM elements and burned-in annotation flags. It can display one local image slice. A manager reviews pixels, metadata and usage terms, chooses date handling and optional patient mapping using an editable table or a UTF-8 CSV with `source,patient_id` columns, then prepares copies for a second local preview. Only **Release immutable version** sends these reviewed copies to the store. A changed source/prepared file requires a fresh review. Stable idempotency keys make publication retries safe. Derived outputs name their parents and conversion parameters.
3. **Resource:** copy the labelled Opal/Armadillo form fields using their copy buttons, or download the exact private settings for dsImaging 0.7.0. Under **Resource destination and reader credentials**, choose the project/name and, for S3, the compute-reachable endpoint and dedicated reader credentials (access keys, temporary keys, compute-node profile or IAM role). Managed stores supply their reader identity. Reader secrets are hidden until requested for copying; downloaded settings contain them. **Register with my Opal account** sends these same fields using the manager's personal access token. The project must exist and permit resource creation; existing resources are never overwritten and analyst permissions are not granted here. Armadillo gets a separate ready-to-upload collection descriptor plus its resource URL and `dsimaging-collection:1` format; upload the descriptor into the indicated project folder with administrator-only raw downloads. No registry or conversion is involved. See [resource setup](reader-changes.md).

4. **Store settings:** verify stored bytes/indexes, inspect pending work, start/stop managed S3, rotate its keys, replace institution credentials, clear unfinished intake and view deletion receipts. Institution keys are created/revoked with the provider; the UI validates and saves their replacements. Updating the separate reader credentials in existing resources remains necessary after rotation. The append-only manager audit records actions without credentials; collection operations also have store audit records.

Metadata preparation removes reviewed identifying fields, private tags, NIfTI free text and extensions, and consistently pseudonymizes patient and DICOM UIDs. It is not a DICOM PS3.15 certification or a pixel anonymizer. Slide labels, recognizable anatomy, burned-in text and opaque formats require local review or an appropriate external de-identification tool. Already public material can preserve reviewed source bytes with explicit licence provenance. The stable pseudonym key stays in the private manager home; retain it securely to keep later batches consistent. Supply the pseudonymous patient mapping when linking to an existing Opal table. When several images match a NIfTI mask's geometry, **Mask reference images** requires an explicit matching-image choice or an explicit decision to retain an unlinked mask; preparation preserves that choice through pseudonymization.

Connector discovery freezes an expected per-series inventory and provenance before staging. The UI offers exact-UID IDC discovery and an IDC JSON-manifest import. It retains licence/DOI/completeness per series. Source session credentials are kept in manager memory, never serialized into collections or resource plans. Network protocol checks are bounded fixture tests here; actual institutional DICOMweb/XNAT authentication and current IDC endpoints need site tests.

## Resume and publication limits

Streamlit receives each browser file before application staging. Reselecting the same files verifies/reuses staged chunks; after a browser disconnect it may need to resend the file. This is resumable server staging, not a custom browser chunk-upload protocol. Remote connector staging resumes when the source provides a strong validator; final S3 transfers use the backend's resumable multipart state. The launcher defaults to 1024 MB per browser file (`STREAMLIT_SERVER_MAX_UPLOAD_SIZE` can change it). ZIP contents have a 1 GB expanded-size bound. For very large files such as WSI, or larger expanded ZIPs, use **Folder on this machine**; unpack ZIPs locally first. This avoids the browser memory copy. The UI never declares an incomplete upload ready for release.

The folder backend works only where the compute node can read the same absolute path. dsImaging 0.7.0 reads the pinned collection manifest directly from the resource, with no registry mount or profile option. A prepared S3 profile uses Paws; Arrow is needed only by capabilities that read Parquet or otherwise require it. After deletion, terminate any active compute session that can hold the patient's cached data, and consume the invalidation receipt. The store cannot erase an independent machine's unregistered memory/cache by itself.

## Try the public sample

Run `dsimaging start` with a fresh private home. Create a collection, choose
**Try a public sample**, and load **LCTSC-Test-S1-101**, a CT series and its
RTSTRUCT contours (about 30 MB transferred). The source is
[TCIA LCTSC](https://www.cancerimagingarchive.net/collection/lctsc/), licensed
[CC BY 3.0](https://creativecommons.org/licenses/by/3.0/),
[DOI 10.7937/K9/TCIA.2017.3R3FVZ08](https://doi.org/10.7937/K9/TCIA.2017.3R3FVZ08).
The source panel displays attribution to Yang, Sharp, Veeraraghavan, Van Elmpt,
Dekker, Lustberg and Gooding (2017); that citation, licence and DOI accompany
prepared and released assets. Original source bytes are unchanged; privacy
preparation records subsequent changes. Review pixels, metadata and source terms,
prepare copies and release. This one-patient example teaches collection
management; DataSHIELD aggregate gates still apply.

No images ship in the package. `dsimaging_store/public-samples.json` ships the
source URLs, exact series, complete archive-member names, expanded sizes and
SHA-256 digests, transfer limits, licences, DOI and attribution. TCIA regenerates
ZIP timestamps, so the complete member inventory is pinned rather than the
changing ZIP envelope. Images become available only after all members pass.
Progress shows transfer, verification and readiness. Transfers have a ten-minute
budget plus at most one 30-second socket-read timeout. A failure leaves no
partially verified archive for reuse; retrying reuses completed verified archives.

The cache is `<manager-home>/cache/public-samples` (normally
`~/.dsimaging/cache/public-samples`). It is separate from unfinished private
intake and remains available offline. Every cache reuse rechecks the archives
and extracted images. Corrupt downloaded archives are fetched again; changed
extracted images are recreated from a verified archive. The cache contains only
these public source bytes, and may be deleted when no sample review is active.

For an offline mirror, copy these two files from a connected manager's
`cache/public-samples/lctsc/archives` directory into a local folder:

- `LCTSC-Test-S1-101-CT.zip`
- `LCTSC-Test-S1-101-RTSTRUCT.zip`

Then start the manager with that folder selected:

```bash
DSIMAGING_SAMPLE_BASE="$PWD/sample-mirror" dsimaging start
```

An override changes only the source location, never the trusted hashes or terms.
Mirror files are verified and copied into the private manager cache; originals
are retained. A missing or corrupt mirror fails clearly without a network
fallback. Without a mirror or a verified cache, offline acquisition reports how
to retry online or configure `DSIMAGING_SAMPLE_BASE`.

Administrator automation can call `prepare_public_sample(staging_dir,
sample="lctsc", cache_dir=..., base=..., progress=...)`; omitted `cache_dir`
uses the manager cache. `public_sample_sources()` reads the packaged metadata
without downloading. The explicit `lung1` and `three-cases` API selections remain
available under their recorded CC BY-NC 3.0 / CC BY 3.0 terms. The explicit `amos`
selection retains its small range downloader for compatibility, but its
[Zenodo record](https://zenodo.org/records/7262581) and
[upstream notices](https://github.com/JunMa11/AMOS) conflict on reuse terms.
It is not the default or the UI example, and its provenance flags those terms
for review. Its offline mirror uses `amos-0088/imagesTr.nii.gz` and
`amos-0088/labelsTr.nii.gz` with the same pinned hashes.

To measure the real Streamlit flow after installing the package:

```bash
python tests/measure_flex_ui.py --home ./ui-demo --output timing.json --download
# Or use local mirror archives, without contacting TCIA:
python tests/measure_flex_ui.py --home ./ui-offline --output timing-offline.json --mirror ./sample-mirror
```

Use a fresh home. Timing includes sample acquisition and verification, but
excludes human metadata/pixel review and does not register an Opal resource.
The pytest suite uses synthetic DICOM served by a local HTTP fixture; it does
not download public data.
