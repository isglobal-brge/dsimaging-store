# Manager UI

The primary workflow is now implemented in flex_ui.py: first-run store wizard,
Collections, Add images, Resource, Store settings. See docs/flex-ui.md for the
visual walkthrough and docs/collection-contract.md for resource and deletion boundaries.

Next validation: clinician/data-manager usability review on an authenticated
private deployment; real Orthanc/dcm4chee/XNAT authentication and large folder
transfers; real Opal/Armadillo registration and compute-cache deletion acknowledgments.
Direct filesystem and S3 collection resources are implemented for dsImaging 0.7.0;
see docs/reader-changes.md.
