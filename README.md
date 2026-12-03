# dsImaging store 0.4.0 — for data managers

Install `dsimaging-store`, run `dsimaging start`, and release a reviewed imaging
collection. Give its resource fields to the DataSHIELD administrator. The default
store is a private folder; institution S3 and bundled S3 are also available.

## Install and start

For the published release, install with `pipx install dsimaging-store` or
`python -m pip install dsimaging-store` in a virtual environment.

From this source checkout, choose one installation route. Version 0.4.0 is a
development release; the commands below use the checked-out source.

| Route | Install | Start |
| --- | --- | --- |
| uv | `uv tool install .` | `dsimaging start` |
| pipx | `pipx install .` | `dsimaging start` |
| pip in a virtual environment | `python -m venv .venv`, then `.venv/bin/pip install .` | `.venv/bin/dsimaging start` |
| Docker Compose | `docker compose up --build -d` | Open `http://localhost:8501` |
| HPC / Apptainer | `apptainer build --fakeroot dsimaging.sif Apptainer.def` | `apptainer run --bind "$PWD/state:/state" dsimaging.sif start --no-browser` |
| Kubernetes / Helm | Build/load your approved image, then use `helm/dsimaging` | Port-forward the private manager service |

The UI is included. [Installation details](docs/install-modes.md) cover systemd,
mounts, networking, credentials and cluster configuration. Container, Apptainer
and Kubernetes files are deployment recipes requiring validation on your host.
The bundled S3 build supports Linux x86_64; filesystem and institution S3 do not
need that build. It can take ten minutes and 1300 MiB of temporary space.

## First collection

1. In the first-run wizard choose **A local folder**, **My institution's S3**,
   or **A bundled S3 managed for me**. A filesystem folder must also be readable
   at the same absolute path on the DataSHIELD compute nodes.
2. Create a project and collection in **Collections**.
3. In **Add images**, choose files/folders, a ZIP, a path on the manager machine,
   or a configured DICOMweb, XNAT or IDC source. **Try a public sample** loads the
   one pinned LCTSC CT scan and its contours for learning the manager workflow.
4. Review privacy, pixels, metadata, source rights and QC. Map source identities
   to the patient key in the clinical table with **Edit table** or a UTF-8 CSV
   containing `source,patient_id`. IDs are text, preserving leading zeros.
5. Prepare reviewed copies, inspect the second preview, then select **Release
   immutable version**. A new import creates a new revision. History and derived
   assets remain visible in the collection.

![First-run storage choices](docs/images/store-choices.png)

![Released collection and its image/mask relation](docs/images/collections.png)

![Patient mapping with text identifiers](docs/images/patient-mapping.png)

These screenshots illustrate the manager view; patient details are not part of
the analyst interface. The default [LCTSC sample](https://www.cancerimagingarchive.net/collection/lctsc/)
is licensed CC BY 3.0, with [dataset DOI](https://doi.org/10.7937/K9/TCIA.2017.3R3FVZ08).
The manager downloads about 30 MB on demand into its private cache, shows progress,
and checks every member's size and SHA-256 before preview. For offline use, set
`DSIMAGING_SAMPLE_BASE` to a folder holding the pinned archives; see the
[sample and mirror instructions](docs/flex-ui.md#try-the-public-sample).
Its single patient does not
meet ordinary DataSHIELD aggregate gates. Privacy preparation removes selected
identifiers but still requires review of burned-in pixels, faces and modality
metadata. It is not a blanket anonymisation certificate.

## Hand the Resource to the DataSHIELD administrator

In **Resource**, choose the released collection and platform. Share the generated
settings through your institution's private administration channel.

| Opal field | What to hand over |
| --- | --- |
| Project and Name | The destination project and Resource name |
| URL | Generated `imaging+collection` URL, pinned to revision and manifest hash |
| Identity | Empty for filesystem; dedicated S3 reader identity when required |
| Secret | Empty for filesystem; reader secret/token or prepared SDK profile |

For Armadillo, hand over the protected JSON collection descriptor plus the
project, name, raw-object URL and `dsimaging-collection:1` format. Its outer
identity/secret fields are empty. The descriptor contains the storage credentials
and must be downloadable only by administrators and the internal Resource service.

The administrator chooses a prepared dsImaging 0.7.0 Rock/Armadillo profile and
registers the Resource. Analysts receive its logical name and permission to use
it. Release a new revision and update the Resource deliberately to change the
cohort. There is no per-study registration or registry mount. See
[resource setup](docs/reader-changes.md).

## Routine operations

Use **Store settings** for health and credential changes. Patient deletion revokes
historical releases and purges affected source/derived bytes and registered
caches. Its receipt keeps running-compute and backup cleanup pending until those
systems acknowledge it. Do not treat revocation alone as complete erasure.

For automation, the same package supplies `dsimaging finalize`, `resource`,
`repair`, optional periodic `watch` and optional webhook/SQS `serve`. Normal
publication is an explicit, retryable job and needs no always-on watcher.
The advanced `dsimaging-store` CLI is included. Read the
[UI walkthrough](docs/flex-ui.md), [ingestion guide](docs/ingestion-and-connectors.md),
[collection contract](docs/collection-contract.md) and [NEWS](NEWS.md).
Keep the UI private; remote access requires authenticated TLS. Keep manager write
credentials separate from compute reader credentials.
