# 0.4.0 — proposed local consolidation

- Controller implementation and its HTTP/SQS/reconcile tests move into the
  dsimaging-admin package. This repository keeps optional deployment examples.
- Filesystem collections and explicit index/finalize jobs are the default.
- Bundled S3 uses the same package and pinned, verified Versity binary.
- Native/systemd, Docker, Apptainer and Helm use one codebase. Watch mode is optional.
- Generic S3 import and immutable collection contract are implemented in the manager.
- Old provider-specific services, tooling, notifications and defaults are removed.
- Builds are local source builds. No image, release or GitHub change is published.
