"""Administrator handoffs for dsImaging 0.7.0 released collections.

Only dedicated reader credentials enter these private handoffs. Manager/source
credentials are never inferred as reader credentials or placed in URLs.
"""

from __future__ import annotations

import json
import re
from urllib.parse import quote, urlencode

from .resources import _service_base_url


def reader_credentials(config: dict) -> tuple[str, str]:
    reader = config.get("reader", {})
    identity = config.get("read_access_key", config.get("reader_access_key", reader.get("access_key", "")))
    secret = config.get("read_secret_key", config.get("reader_secret_key", reader.get("secret_key", "")))
    token = config.get("read_session_token", config.get("reader_session_token", reader.get("session_token", "")))
    profile = config.get("reader_profile", reader.get("profile", ""))
    if profile:
        return "", json.dumps({"profile": profile})
    if token:
        secret = json.dumps({"secret_access_key": secret, "session_token": token})
    return identity, secret


def validate_reader_credentials(identity: str, secret: str) -> None:
    if not isinstance(identity, str) or not isinstance(secret, str):
        raise ValueError("Resource identity and secret must be text.")
    if secret.startswith("{"):
        try:
            value = json.loads(secret)
        except ValueError:
            raise ValueError("The resource secret must contain valid credential JSON.") from None
        if not isinstance(value, dict):
            raise ValueError("The resource secret must be a credential object.")
        if set(value) == {"profile"} and isinstance(value["profile"], str) and value["profile"].strip() and not identity:
            return
        if (set(value) == {"secret_access_key", "session_token"} and identity
                and all(isinstance(item, str) and item for item in value.values())):
            return
        raise ValueError("Use a reader profile, or an access key with a secret access key and session token.")
    if bool(identity) != bool(secret):
        raise ValueError("Enter both the reader access key and secret, or leave both empty for the compute node's IAM role.")


def build_collection_resource_plan(*, revision: dict, manifest_sha256: str,
                                   config: dict, backend, target: str,
                                   project: str, name: str, **kwargs) -> dict:
    uri = revision["collection_uri"]
    params = {"manifest": uri, "revision": revision["revision"], "sha256": manifest_sha256}
    s3 = {}
    identity, secret = "", ""
    notes = ["Use a prepared DataSHIELD profile with dsImaging 0.7.0 or later. This resource pins the released version; update it when you release a new cohort."]
    if backend.kind == "s3":
        endpoint = kwargs.get("resource_endpoint", backend.endpoint) or ""
        match = re.fullmatch(r"https?://[A-Za-z0-9][A-Za-z0-9.-]*(?::([0-9]{1,5}))?", endpoint)
        if endpoint and (not match or len(endpoint.encode()) > 512 or match.group(1) and not 1 <= int(match.group(1)) <= 65535):
            raise ValueError("resource_endpoint must be an HTTP(S) host with optional port and no credentials, path or query")
        region = kwargs.get("resource_region", config.get("resource_region", backend.region)) or ""
        if not isinstance(region, str) or len(region.encode()) > 64 or region and not re.fullmatch(r"[a-z0-9-]+", region):
            raise ValueError("resource_region must contain only lowercase letters, digits and dashes")
        style = kwargs.get("addressing_style", config.get("addressing_style", "path"))
        if style not in {"auto", "path", "virtual"}:
            raise ValueError("addressing_style must be auto, path or virtual")
        # Preserve the helper's parameter order and URL encoding exactly.
        s3 = {"endpoint": endpoint, "region": region, "addressing_style": style}
        encryption = config.get("server_side_encryption") or config.get("sse")
        if encryption:
            if encryption not in {"AES256", "aws:kms", "aws:kms:dsse"}:
                raise ValueError("Unsupported S3 encryption configuration")
            s3["sse"] = encryption
        kms = config.get("kms_key_id") or config.get("sse_kms_key_id")
        if kms:
            s3["kms_key_id"] = kms
        if "use_dual_stack" in config:
            s3["use_dual_stack"] = str(config["use_dual_stack"]).lower()
        params.update(s3)
        identity, secret = reader_credentials(config)
        identity, secret = kwargs.get("identity", identity), kwargs.get("secret", secret)
        validate_reader_credentials(identity, secret)
        notes.append("The compute profile needs the dsImaging S3 capability (Paws). Its reader needs list, read and version-read access to this collection. Empty identity and secret use the compute node's IAM credential chain.")
    else:
        notes.append("The compute server must read the collection folder at the same absolute path. Identity and secret are empty.")
    url = "imaging+collection://" + revision["collection_id"] + "?" + urlencode(params, quote_via=quote, safe="")
    resource = {"project": project, "name": name, "url": url, "identity": identity, "secret": secret}
    filename = f"{revision['collection_id']}-{target}-resource.json"
    commands = [f"settings <- jsonlite::fromJSON({json.dumps(filename)}, simplifyVector = FALSE)"]
    plan = {"target": target, "registered": False, "collection_id": revision["collection_id"],
            "revision": revision["revision"], "collection_uri": uri, "manifest_uri": uri,
            "manifest_sha256": manifest_sha256, "resource": resource,
            "credentials_required": backend.kind == "s3",
            "credential_location": "Reader credentials belong only in the DataSHIELD resource. Keep downloaded settings private; never share them with analysts.",
            "reader_notes": notes, "commands": commands}
    if s3:
        plan["s3"] = s3
    if target == "opal":
        commands.append("opalr::opal.resource_create(opal, project = settings$resource$project, name = settings$resource$name, url = settings$resource$url, identity = settings$resource$identity, secret = settings$resource$secret)")
    else:
        if not re.fullmatch(r"[A-Za-z0-9_]+", project) or not re.fullmatch(r"[A-Za-z0-9_]+", name):
            raise ValueError("Armadillo project and resource_name require letters, digits or underscores")
        service = _service_base_url(kwargs.get("armadillo_url", "https://armadillo.example.org"), "Armadillo URL")
        # Include the revision so a later descriptor cannot mutate an older Resource.
        descriptor_name = f"{name}-{revision['revision']}.json"
        descriptor_path = "resource_descriptors/" + descriptor_name
        plan["descriptor"] = {key: resource[key] for key in ("name", "url", "identity", "secret")}
        plan["armadillo"] = {"project": project, "folder": "resources", "name": name,
                             "url": f"{service}/storage/projects/{project}/objects/" + quote(descriptor_path, safe=""),
                             "format": "dsimaging-collection:1", "identity": "", "secret": "",
                             "descriptor_path": descriptor_path, "descriptor_filename": descriptor_name}
        notes.append("Upload the downloaded collection descriptor to the resource_descriptors folder in your Armadillo project, then use the resource form fields shown here. Keep raw descriptor downloads administrator-only; analysts receive Resource-use permission. Armadillo supplies its own JWT to fetch the descriptor.")
        commands.extend([
            "# Upload the downloaded descriptor in the Armadillo project explorer at settings$armadillo$descriptor_path.",
            "images <- resourcer::newResource(name = settings$armadillo$name, url = settings$armadillo$url, format = settings$armadillo$format)",
            "MolgenisArmadillo::armadillo.upload_resource(project = settings$armadillo$project, folder = settings$armadillo$folder, resource = images, name = settings$armadillo$name)",
        ])
    return plan
