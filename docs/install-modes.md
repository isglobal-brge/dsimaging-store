# Install modes and site operations

All modes run the **same package**. This branch is unpublished; use local source
or a locally built wheel/image. No fictional remote commit or image is required.

| Mode | Installation and start | Storage |
| --- | --- | --- |
| User space | `uv tool install .` then `dsimaging start` | Folder by default, institution S3, or managed Versity |
| pip + systemd | `python -m venv ~/dsimaging-env`; install this checkout with that venv's pip; adapt ExecStart in `deployment/systemd/` to the venv | Folder/S3; optional S3 service and repair timer |
| Docker Compose | From this checkout, `docker compose up --build -d` | Default folder in named manager volume; `--profile s3` adds bundled S3 |
| Apptainer | `apptainer build --fakeroot dsimaging.sif Apptainer.def`; `apptainer run --bind "$PWD/state:/state" dsimaging.sif start --no-browser` | Private bound folder; institution S3, or managed binary |
| Kubernetes | Build/load image into cluster then `helm upgrade --install imaging helm/dsimaging` | Private PVC; optional profile Secret for institution S3 |

For a managed local S3 without containers: `dsimaging bundled start --root
./private-s3`; the tool prepares the security-qualified build on first use,
verifies source/toolchain/dependency inputs and its exact reproducible binary
SHA-256, then verifies every reuse. This build currently supports Linux x86_64.
It needs outbound HTTPS to GitHub, go.dev, Go's module proxy/checksum service,
up to 1300 MiB temporary space and at most ten minutes; compiler/cache files
are removed afterward. Other platforms retain filesystem/institution S3;
new bundled architecture pins need rebuilt binaries and qualification, because
the original upstream binaries contain a known Go advisory. Do not add a
second S3 for institutions that already operate one.

The packaged user systemd examples assume uv/pipx exposes `~/.local/bin/dsimaging`.
Copy the selected units into `~/.config/systemd/user`, run `systemctl --user
daemon-reload`, then enable the UI unit, optional S3 unit and optional repair
timer. A user service needs a functioning user systemd session/linger policy;
that is a host decision. Jobs do not need an always-on controller.

Compose's S3 service is optional. For this separate service, populate its manager
credentials in `.env` (mode 0600); if omitted, it creates random credentials in
its private state. Default filesystem startup needs no `.env`. Use Compose
2.24 or newer for optional environment files. In the UI select institution S3,
endpoint `http://s3:9000`, using
manager credentials; on the compute nodes use the actual reachable endpoint and
scoped reader credentials, never that container-local hostname unless they share
the network. For UI-managed S3, use its bundled choice in the manager container
and publish its chosen S3 port (default 19010) only to the private compute
network. The image defaults this service to the container's network interfaces;
the native wizard defaults to localhost. The optional watcher
profile needs separate operator/webhook tokens. Do not expose the S3 admin or UI
ports publicly. Compose YAML and Helm templates here are recipes, not executed
container/cluster deployments. Pin approved base/application image digests when
building the actual release; current local tags deliberately do not pretend to
be published images.

Helm uses one manager replica, a private PVC, a same-node repair CronJob, a
ClusterIP service and a NetworkPolicy allowing only the manager namespace to
reach port 8501. Port-forward from a trusted administrator machine for the
wizard. `profileSecret` is an externally managed Secret containing `profile.json`;
when mounted read-only, rotate it through the cluster secret manager, not the UI.
Existing institution S3/Ceph RGW is the recommended cluster backend. StorageClass,
backups, TLS/authenticated proxy, namespace labels and a CNI enforcing network
policies must be verified by the operator. Helm's namespace labels are not a
substitute for end-user authentication. No public Ingress is created.

For large institutions, **Ceph RGW** is an S3 endpoint owned by the institution's
storage team. Use per-project buckets or policies, versioning and compute-only
read identities; run the generic capability probe and byte-verification checks.
RGW can integrate TLS and encryption with the institution's key management;
operating Ceph's distributed storage is deliberately outside this manager's
installation. [Ceph S3 API](https://docs.ceph.com/en/latest/radosgw/s3/),
[encryption](https://docs.ceph.com/en/latest/radosgw/encryption/).

## Privacy and maintenance

The manager is trusted to see patient-level material. The analyst only opens a
named DataSHIELD resource through exported client functions. Images, masks,
embeddings, predictions and row-level indices stay server-side; dsImaging's
existing aggregate disclosure gates remain the output boundary. No extra
per-study operation registry is introduced.

* Profiles, upload state and identity mappings live in private directories with
  mode-0600 files. S3 access keys are separate from read-only resource keys. The
  resource settings do not put credentials in the URL or analyst scripts.
* Loopback is the default for manager and bundled S3. For remote compute use TLS
  and firewall/network policies allowing only compute nodes to S3 and managers
  to the UI. Place the UI behind authenticated TLS if used remotely.
* Local at-rest encryption is provided by an encrypted filesystem/volume (including
  private staging, swap and backups); institution S3 can use its approved SSE/KMS.
  The tool does not silently claim to encrypt a plaintext folder. Versity offers
  TLS and SSE-C, but the default manager uses encrypted host storage, avoiding
  encryption keys in image manifests. Use a TLS reverse proxy on the private
  compute network in front of the bundled loopback service, or connect an
  institution-managed HTTPS endpoint in the wizard. Native TLS configuration of
  a separately managed gateway belongs to that service's operator.
* Action audits and deletion receipts contain bounded manager-side events. Send
  them to institutional append-only audit storage for tamper resistance; local
  audit files are not proof against an administrator who can rewrite the store.
* Versioning is not backup. Back up referenced revisions, byte inventories,
  protected configuration/keys, IAM and backend version metadata. Restore into an
  isolated store, run repair/full hash checks and re-admit before cutover.
* Patient deletion revokes historical releases and registered caches, but running
  compute processes, independent backups and legal-retention copies require
  coordinated deletion. Receipts explicitly retain that outstanding state.

A few commands can be scheduled with a normal host timer: `dsimaging repair`,
explicit `finalize` batches and (optionally) `watch`. For a pipeline that writes
schema-1 sources directly to S3, run `serve` with generic S3/SQS configuration.
Do not treat event delivery as evidence of complete imaging-series ingestion.
