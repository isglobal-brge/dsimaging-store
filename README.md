# dsimaging-store deployment examples

The data manager now installs **one package**, `dsimaging-admin`, and runs
`dsimaging start`. Filesystem collections work without any storage service or
controller. The package also connects institution S3 or manages a hash-verified
Versity S3 Gateway binary. All indexing/finalization code lives in that package.
The current security-qualified binary is a reproducible Linux x86_64 build with
patched Go dependencies; container builds use that same pin. Other native
platforms can use folder collections or institution S3. See the manager's
backend-decision document for hashes, advisories and build requirements.
See the [sibling manager README](../dsimaging-admin/README.md) and its
[merge proposal](../dsimaging-admin/docs/repository-merge.md).

This repository remains an optional deployment/example repository. No GitHub
repository is renamed or archived. `controller/controller.py` only imports the
package's optional watcher; its old independent runtime dependency is removed.
No image in this branch has been published. Build the actual sibling source:

```sh
docker compose up --build -d
```

This starts the manager on `http://127.0.0.1:8501`. It uses a persistent private
folder by default. To run a separate S3 container, copy `.env.example` to `.env`,
set unique access/secret keys, protect the file with mode 0600, then run
`docker compose --profile s3 up --build -d`. In the manager connect to
`http://s3:9000` as institution S3. Compute nodes need their own reachable private
endpoint and read-only identity; keys never go to analysts. Alternatively the
UI's bundled choice runs the same managed S3 inside its own manager service.

Use a namespace/bucket per trust boundary and separate scoped resources per
project; a project label alone is not an access-control policy. TLS and restricted
compute networking remain required for a network deployment. The manager UI is
for trusted managers and needs an authenticated proxy if accessed remotely.

Native pip/systemd and Apptainer recipes are in the manager package. Kubernetes
uses `helm/dsimaging`: private manager PVC, optional institution S3 profile Secret,
repair CronJob, ClusterIP and manager-namespace NetworkPolicy. Load a locally
built image before testing; never treat `:local` as a remote release digest.

`dsimaging serve` optionally runs the authenticated `/webhook/s3` and SQS watcher
for existing schema-1 pipelines. Configure `DSIMAGING_S3_ENDPOINT`,
`DSIMAGING_ACCESS_KEY`, `DSIMAGING_SECRET_KEY`, `BUCKET_NAME`,
`DSIMAGING_CONTROLLER_TOKEN` and distinct `DSIMAGING_WEBHOOK_TOKEN`. Its own
HTTP bind defaults to loopback. `DSIMAGING_SQS_QUEUE_URL` enables SQS. New
collections use explicit `finalize`; ordinary writes do not need a watcher.
The Compose `watch` profile is opt-in. Events accelerate work and do not prove a
complete series. Schedule explicit repair independently.

Runtime tests on Docker/Kubernetes/Apptainer hosts are still required for these
recipes: image build, filesystem permissions, volume restore, private network
reachability, TLS/authenticated proxy, Secret rotation, repair scheduling and
real Opal/Armadillo admission. Static validation and native filesystem/S3 tests
are documented in the store-flex report.
