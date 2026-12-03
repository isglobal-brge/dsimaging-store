# NEWS

## Unreleased — store evaluation

- Add `/webhook/s3` as an alias for the existing authenticated S3 event handler,
  preserving durable dirty markers, response redaction and request-size limits.
- Allow `DSIMAGING_CONTROLLER_HOST=127.0.0.1` for a user-space local controller;
  retain `0.0.0.0` as the container default.
- Document external-backend checks and the coordinated admin/controller release
  required for dsImaging 0.7 DICOM slice identities. Existing published image and
  dependency pins remain unchanged; no new image is claimed by this branch.
