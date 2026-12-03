# Bundled S3 decision — 3 December 2026

Default to a filesystem collection. If the institution has approved S3, use that.
For the one optional owned S3, select **Versity S3 Gateway 1.11.0 with the
dsimaging security rebuild**: a single
Apache-2.0 binary, normal POSIX data directory, explicit versioning directory,
standard S3 multipart/range operations and no notification dependency. This is
an engineering choice for a small managed installation, not an HA benchmark.

| Candidate / observed release | Licence and operation | Features / management assessment | Security evidence and decision |
| --- | --- | --- | --- |
| Versity S3 Gateway 1.11.0, 6 Nov 2026 | Apache-2.0; one Go binary; POSIX data + metadata/versions; original Linux archive 34,047,989 B, executable 73,921,907 B | Native files simplify inspection/backups. Explicit `--versioning-dir`; multipart and range reads; conditional writes. Original binary idle/post-probe RSS about 36 MB; not a workload capacity estimate. | Ten upstream application advisories patched at or below 1.11.0. Original binary has dependency advisories; use the qualified rebuild described below. |
| SeaweedFS 4.56, 30 Nov 2026 | Apache-2.0; one binary can run master/volume/filer/S3; previous local binary about 161 MiB | Versioning/multipart/ranges; more internal services/ports and volume metadata. Good distributed feature set, higher operations surface for our smallest install. | Feed returned 57 advisories, including open-ended ranges and unset patched versions for S3 Tables/STS. Cannot establish the requested no-open-advisory condition for 4.56 from current upstream metadata. Do not bundle. |
| Garage 2.6.0, release announced 25 Nov 2026 | AGPL-3.0; one Rust binary; metadata DB, layout and replication configuration | Designed for modest distributed installations; new web admin. Versioning and safe concurrent conditional writes are missing. Read-after-write quorum reads are supported in the default consistency mode. No fresh footprint measurement here. | Maintainers say security fixes are on v2 and v1 is EOL. Did not establish a complete version-specific advisory inventory or private response times. Retain generic endpoint integration only after conditional-write conformance. |
| Zenko CloudServer 9.6.3, 2 Dec 2026 | Apache-2.0; Node >=24 application, 45 direct runtime dependencies and storage/metadata components; not one native binary | Rich S3/versioning/multipart deployment; more runtime parts than our owned single-site default. No fresh footprint measurement here. | GitHub shows no published repository advisories/security policy. Absence of entries is not a clean dependency scan. Not selected for the smallest installation. |

Primary sources: [Versity release](https://github.com/versity/versitygw/releases/tag/v1.11.0),
[Versity S3 matrix](https://github.com/versity/versitygw/wiki/S3-API-reference),
[Versity source/licence](https://github.com/versity/versitygw),
[SeaweedFS release](https://github.com/seaweedfs/seaweedfs/releases/tag/4.56),
[SeaweedFS advisories](https://github.com/seaweedfs/seaweedfs/security/advisories),
[Garage release/EOL/roadmap](https://garagehq.deuxfleurs.fr/blog/2026-11-webadmin-release/),
[Garage compatibility](https://garagehq.deuxfleurs.fr/documentation/reference-manual/s3-compatibility/),
[CloudServer release](https://github.com/scality/cloudserver/releases/tag/9.6.3),
[CloudServer security](https://github.com/scality/cloudserver/security).

GitHub's CloudServer `/releases/latest` points to a maintenance release
9.3.13-5 uploaded later on the same day. Inspecting the release list identifies
9.6.3 as the current highest stable line; do not silently treat the API's latest
pointer as semantic-version ordering.

## Footprint and consistency qualifications

The selected rebuilt executable is **52,953,248 bytes**; it requires no Go
runtime installation after preparation. Its first verified build took 269.33 s
and peaked at 1,117,704,373 bytes of temporary build files. Original-binary RSS
in the table is a small-host observation, not comparable load benchmarking.

Garage's default asynchronous block buffer budget is 256 MiB; upstream explicitly
says this is not a total RAM bound. Its recommended resilient cluster has at
least three nodes and three data copies, plus metadata storage. Its default
quorum mode provides read-after-write consistency, but it does not support safe
concurrent conditional writes needed for our current-pointer protocol.
[Garage memory configuration](https://garagehq.deuxfleurs.fr/documentation/reference-manual/configuration/),
[cluster deployment](https://garagehq.deuxfleurs.fr/documentation/cookbook/real-world/),
[conditional-write limitation](https://garagehq.deuxfleurs.fr/documentation/reference-manual/known-issues/).

CloudServer 9.6.3's exact package manifest requires Node >=24 and lists 45 direct
runtime dependencies. Its start script launches the data/metadata and S3
services in parallel. This is a larger runtime/dependency footprint than one
executable; no comparable fresh RSS or installed-size result is claimed.
The generic README's older Node requirement is stale; use the versioned
[package manifest](https://github.com/scality/cloudserver/blob/9.6.3/package.json).

## Exact pin and advisory audit

The original upstream binary was evaluated, then rejected as the final install
pin after a full dependency query:

* Release 1.11.0, commit `e42ae7ab8107201e64e52ee024824e8cab3683b3`.
* `versitygw_v1.11.0_Linux_x86_64.tar.gz` SHA-256
  `1f075c9dc92fef232f5b3c7465711ddc5e1b062b2b6df4a3bd246a4be5b35b52`.
* Release asset API digest matched the downloaded bytes. Executable records
  Go 1.27.3.
* Upstream repository advisory API returned ten entries (HTTP 200); exact-module
  OSV query for Go `github.com/versity/versitygw` v1.11.0 returned `{}` (HTTP 200).
  The application module alone had no known open match. A deeper query of its
  79 distinct dependency modules and Go runtime found the two items below;
  the application-only result was insufficient.

[GO-2026-6859 / CVE-2026-97054](https://pkg.go.dev/vuln/GO-2026-6859)
affects the Go HTTP/1 server's concurrent `MaxBytesReader`/header behavior and
is fixed in Go 1.27.4. The ordinary managed S3 listeners use Fiber/fasthttp;
source audit found no direct `MaxBytesReader` call, but an optional upstream
pprof listener uses net/http. The managed launcher now strips inherited
provider flags that could silently enable listeners or audit webhooks. This
reachability assessment does not turn the old binary into a clean pin.

[GO-2026-5932](https://pkg.go.dev/vuln/GO-2026-5932) concerns the unmaintained
OpenPGP package in x/crypto. The old binary had no OpenPGP symbols; nevertheless
the rebuilt dependency locks use x/crypto 0.59.0, which no longer produces that
module-version match.

The selected build is **`versity-1.11.0-dsimaging.1`**. It uses the same upstream
release commit, the official Go 1.27.4 toolchain, x/crypto 0.59.0 and complete
pinned Go module/checksum files. Source/toolchain archives and lockfiles are
SHA-256 verified; module downloads use Go's checksum service and `go mod verify`.
The deterministic build disables CGO, strips source paths and VCS discovery,
and fixes its version/build-time metadata. The installer accepts only the
recorded final executable SHA-256 and verifies it on reuse. Exact inputs and
output are in [secure-build.json](../src/dsimaging_store/_bundled/secure-build.json).
The upstream licence and notice accompany the installed binary.

This qualification currently covers Linux x86_64. Other architectures need
separate reproducible output pins and runtime checks; they retain filesystem
and institution S3 modes. The first preparation may use up to 1300 MiB of
temporary build space and ten minutes, with SDK/cache cleanup afterward. No
Go installation is required from the manager. A future approved release can
distribute this verified rebuilt artifact directly to reduce first-run cost;
the release must supply and verify the corresponding binary/image.

The upstream lockfiles include `github.com/minio/crc64nvme` for generic checksum
arithmetic. They do not install the removed provider's server, CLI, admin API or
notification integration. Keeping the exact lockfiles makes the rebuild auditable.

Keep binary dependency-query and reproducibility receipts with the deployment
inventory. A no-match result is bounded to the checked public databases/date;
it is never a guarantee that a deployment is vulnerability-free.

| Advisory | Patched version | Public disclosure / fix availability |
| --- | --- | --- |
| GHSA-v9pp-hj3j-ccf7, GHSA-mpq2-6jf2-x7m5 | 1.11.0 | 6 Nov 2026; release about 17 minutes before disclosure |
| GHSA-8m8m-xrwv-8mpq | 1.10.0 | 22 Oct 2026; release about 14 minutes before disclosure |
| GHSA-7qcr-88c3-f9p7, GHSA-5gjv-3vhq-4chv | 1.9.0 | 13 Oct 2026; release about 7 minutes after disclosure |
| GHSA-c7wx-9pfv-whxh, GHSA-7c8h-9q99-mm84 | 1.8.0 | 8 Sep 2026; release available since 4 Sep |
| CVE-2026-64854 / GHSA-h9jm-vfr6-ppcp, CVE-2026-64853 / GHSA-4j3m-92w4-89g3 | 1.7.0 | 15 Jul 2026; release about 42 minutes before disclosure |
| GHSA-v2ch-c8v8-fgr7 | 1.0.17 | 29 Aug 2025; release available since 26 Aug |

[Upstream advisory feed](https://github.com/versity/versitygw/security/advisories)
and [release history](https://github.com/versity/versitygw/releases) support these
public intervals. Private report/triage timestamps are not exposed (`created_at`
is null), so **actual report-to-fix response times are unknown**; the table must
not be interpreted as a response SLA. SeaweedFS history includes explicit fixes
for CVE-2026-72920/72921/73080 in 4.24 and later advisories with unset patch
metadata. Garage's report-to-fix timing is unestablished; CloudServer publishes
no corresponding repository timeline. Transparent security reporting is evidence
of process, not a vulnerability-count ranking.

The reason for rejecting the prior SeaweedFS recommendation is specific:
[GHSA-p983-2j86-34vj](https://github.com/seaweedfs/seaweedfs/security/advisories/GHSA-p983-2j86-34vj)
lists STS credential recovery with an open-ended range, and
[GHSA-25hp-4mw7-9c75](https://github.com/seaweedfs/seaweedfs/security/advisories/GHSA-25hp-4mw7-9c75)
lists unauthenticated table APIs from 4.34 with no patched version in the feed.
Disabling extra services reduces exposure but does not establish a clean pin.
No existing SeaweedFS endpoint is removed from the generic adapter.

For production, recheck advisories on the build date, scan the final image and
OS/runtime dependencies, test policy isolation, and schedule an upgrade owner.
The local test is one Linux host, not a long-term durability/HA/security audit.
