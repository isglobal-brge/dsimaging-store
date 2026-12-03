"""Bounded, opt-in S3 semantics check in a private random scratch prefix."""

import uuid

from botocore.exceptions import ClientError


def probe_store(s3, bucket: str) -> dict:
    """Exercise the publication primitives, then remove only probe versions.

    This is an operator write operation, not a read-only health check. It never
    changes bucket configuration or touches datasets. Events, IAM, durability,
    concurrent writers and large multipart transfers require separate tests.
    """
    prefix = f"_controller/probes/{uuid.uuid4().hex}/"
    keys = [prefix + "object", prefix + "copy"]
    checks = []
    wrote = False

    def check(name, operation):
        operation()
        checks.append({"name": name, "status": "OK"})

    def require(condition, message):
        if not condition:
            raise RuntimeError(message)

    def version(response):
        value = response.get("VersionId")
        require(isinstance(value, str) and value not in ("", "null"),
                "response has no immutable version ID")
        return value

    def read(key, **kwargs):
        response = s3.get_object(Bucket=bucket, Key=key, **kwargs)
        try:
            return response["Body"].read()
        finally:
            response["Body"].close()

    def missing(operation):
        try:
            operation()
        except ClientError as exc:
            require(exc.response.get("ResponseMetadata", {}).get(
                "HTTPStatusCode") == 404, "expected a missing object/version")
        else:
            raise RuntimeError("deleted object/version is still readable")

    def listed():
        records = []
        for key in keys:
            for page in s3.get_paginator("list_object_versions").paginate(
                    Bucket=bucket, Prefix=key):
                records.extend(item for name in ("Versions", "DeleteMarkers")
                               for item in page.get(name, [])
                               if item.get("Key") == key)
        return records

    name = "Versioning"
    try:
        check(name, lambda: require(s3.get_bucket_versioning(
            Bucket=bucket).get("Status") == "Enabled",
            "bucket versioning must be enabled; no probe objects written"))
        name = "Conditional create"
        wrote = True  # A failed response may still have committed a write.
        first = version(s3.put_object(
            Bucket=bucket, Key=keys[0], Body=b"first-version", IfNoneMatch="*"))
        try:
            s3.put_object(Bucket=bucket, Key=keys[0], Body=b"must-not-win",
                          IfNoneMatch="*")
        except ClientError as exc:
            require(exc.response.get("ResponseMetadata", {}).get(
                "HTTPStatusCode") == 412, "conditional create must return 412")
        else:
            raise RuntimeError("backend ignored If-None-Match: *")
        check(name, lambda: require(read(keys[0]) == b"first-version",
                                   "conditional create changed existing bytes"))
        name = "Versioned GET and HEAD"
        second = version(s3.put_object(
            Bucket=bucket, Key=keys[0], Body=b"second-version"))
        require(second != first, "overwrite reused a version ID")
        check(name, lambda: require(
            read(keys[0], VersionId=first) == b"first-version"
            and read(keys[0]) == b"second-version"
            and s3.head_object(Bucket=bucket, Key=keys[0]).get("VersionId") == second,
            "versioned reads do not preserve old bytes"))
        name = "Range GET"
        check(name, lambda: require(read(
            keys[0], VersionId=first, Range="bytes=0-4") == b"first",
            "versioned range read returned unexpected bytes"))
        name = "Versioned copy"
        version(s3.copy_object(Bucket=bucket, Key=keys[1], CopySource={
            "Bucket": bucket, "Key": keys[0], "VersionId": first}))
        check(name, lambda: require(read(keys[1]) == b"first-version",
                                   "copy ignored source version"))
        name = "List versions"
        check(name, lambda: require({first, second}.issubset({
            item.get("VersionId") for item in listed() if item["Key"] == keys[0]}),
            "version inventory is incomplete"))
        name = "Delete exact version"
        s3.delete_object(Bucket=bucket, Key=keys[0], VersionId=first)
        missing(lambda: read(keys[0], VersionId=first))
        check(name, lambda: require(read(keys[0]) == b"second-version",
                                   "deleting an old version changed the current object"))
        name = "Delete marker and restore"
        marker = s3.delete_object(Bucket=bucket, Key=keys[0])
        marker_version = version(marker)
        require(marker.get("DeleteMarker") is True, "delete did not create a marker")
        missing(lambda: s3.head_object(Bucket=bucket, Key=keys[0]))
        s3.delete_object(Bucket=bucket, Key=keys[0], VersionId=marker_version)
        check(name, lambda: require(read(keys[0]) == b"second-version",
                                   "removing the marker did not restore the current version"))
    except Exception as exc:
        checks.append({"name": name, "status": "FAIL", "detail": str(exc)})
    finally:
        if wrote:
            try:
                records = listed()
                # Validate the entire inventory before issuing any deletion.
                for item in records:
                    version(item)
                for item in records:
                    s3.delete_object(Bucket=bucket, Key=item["Key"],
                                     VersionId=item["VersionId"])
                require(not listed(), "probe object versions remain")
                checks.append({"name": "Cleanup", "status": "OK"})
            except Exception as exc:
                checks.append({"name": "Cleanup", "status": "FAIL", "detail": str(exc)})
    return {"ok": all(item["status"] == "OK" for item in checks),
            "bucket": bucket, "scratch_prefix": prefix, "checks": checks}
