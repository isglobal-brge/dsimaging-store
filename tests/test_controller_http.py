import http.client
import importlib.util
import json
from pathlib import Path
import threading
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location(
    "store_controller_http", ROOT / "controller" / "controller.py"
)
controller = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(controller)


class FakeMarkerPaginator:
    def __init__(self, objects):
        self.objects = objects

    def paginate(self, Bucket, Prefix):
        yield {
            "Contents": [
                {"Key": key} for key in sorted(self.objects)
                if key.startswith(Prefix)
            ],
        }


class FakeMarkerS3:
    def __init__(self):
        self.objects = {}

    def get_bucket_versioning(self, Bucket):
        return {"Status": "Enabled"}

    def put_object(self, Bucket, Key, Body, **kwargs):
        if kwargs.get("IfNoneMatch") == "*" and Key in self.objects:
            raise RuntimeError("precondition failed")
        self.objects[Key] = bytes(Body)
        return {"VersionId": f"version-{Key}"}

    def get_paginator(self, name):
        if name != "list_objects_v2":
            raise ValueError(name)
        return FakeMarkerPaginator(self.objects)

    def head_object(self, Bucket, Key):
        if Key not in self.objects:
            raise KeyError(Key)
        return {"VersionId": f"version-{Key}"}

    def delete_object(self, Bucket, Key, VersionId=None):
        if Key not in self.objects:
            raise KeyError(Key)
        if VersionId != f"version-{Key}":
            raise RuntimeError("wrong version")
        del self.objects[Key]


class ControllerHttpTests(unittest.TestCase):
    def setUp(self):
        self.old_token = controller.OPERATOR_TOKEN
        self.old_webhook_token = controller.WEBHOOK_TOKEN
        self.old_limit = controller.MAX_WEBHOOK_BODY_BYTES
        self.old_bucket = controller.BUCKET
        self.old_get_s3 = controller.get_s3
        controller.OPERATOR_TOKEN = ""
        controller.WEBHOOK_TOKEN = "webhook-token"
        controller.MAX_WEBHOOK_BODY_BYTES = 1024 * 1024
        controller.dirty_datasets.clear()
        controller.last_reconcile.clear()
        controller.last_errors.clear()
        self.s3 = FakeMarkerS3()
        controller.get_s3 = lambda: self.s3
        self.server = controller.HTTPServer(
            ("127.0.0.1", 0), controller.Handler)
        self.thread = threading.Thread(
            target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)
        controller.OPERATOR_TOKEN = self.old_token
        controller.WEBHOOK_TOKEN = self.old_webhook_token
        controller.MAX_WEBHOOK_BODY_BYTES = self.old_limit
        controller.BUCKET = self.old_bucket
        controller.get_s3 = self.old_get_s3
        controller.dirty_datasets.clear()
        controller.last_reconcile.clear()
        controller.last_errors.clear()

    def request(self, method, path, *, token=None, body=b""):
        connection = http.client.HTTPConnection(
            "127.0.0.1", self.server.server_port, timeout=2)
        headers = {}
        if token is not None:
            headers["Authorization"] = f"Bearer {token}"
        connection.request(method, path, body=body, headers=headers)
        response = connection.getresponse()
        payload = response.read()
        connection.close()
        return response.status, json.loads(payload) if payload else None

    def test_health_is_coarse_and_does_not_require_operator_token(self):
        controller.OPERATOR_TOKEN = "private-token"
        controller.BUCKET = "private-bucket"
        controller.dirty_datasets.add("private-dataset")

        status, payload = self.request("GET", "/health")

        self.assertEqual(status, 200)
        self.assertEqual(payload, {"status": "ok"})

    def test_s3_webhook_alias_keeps_auth_durability_and_body_limit(self):
        event = json.dumps({"Records": [{
            "eventName": "s3:ObjectCreated:Put",
            "s3": {"object": {"key": "datasets/study/source/images/a.nii"}},
        }]}).encode()
        status, _ = self.request("POST", "/webhook/s3", body=event)
        self.assertEqual(status, 403)
        self.assertFalse(self.s3.objects)
        status, payload = self.request(
            "POST", "/webhook/s3", token="webhook-token", body=event)
        self.assertEqual(status, 200)
        self.assertNotIn("study", json.dumps(payload))
        self.assertTrue(any(key.startswith("_controller/dirty/study/")
                            for key in self.s3.objects))
        controller.MAX_WEBHOOK_BODY_BYTES = 2
        status, _ = self.request(
            "POST", "/webhook/s3", token="webhook-token", body=event)
        self.assertEqual(status, 413)

    def test_main_honors_explicit_loopback_bind(self):
        with patch.dict(controller.os.environ, {
                "DSIMAGING_CONTROLLER_HOST": "127.0.0.1", "PORT": "18081"}), \
                patch.object(controller, "HTTPServer") as server, \
                patch.object(controller.threading, "Thread"):
            controller.main()
        server.assert_called_once_with(("127.0.0.1", 18081), controller.Handler)

    def test_operator_endpoints_are_disabled_without_a_token(self):
        get_status, get_payload = self.request("GET", "/datasets")
        post_status, post_payload = self.request(
            "POST", "/reconcile/private-dataset")

        self.assertEqual((get_status, post_status), (404, 404))
        self.assertEqual(get_payload, {"error": "not found"})
        self.assertEqual(post_payload, {"error": "not found"})

    def test_manual_reconcile_rejects_noncanonical_dataset_ids(self):
        controller.OPERATOR_TOKEN = "operator-token"
        for dataset_id in ("study..v1", "a" * 129):
            with self.subTest(dataset_id=dataset_id[:20]), patch.object(
                    controller, "persist_dirty_datasets") as persist:
                status, payload = self.request(
                    "POST", f"/reconcile/{dataset_id}", token="operator-token")

                self.assertEqual(status, 400)
                self.assertEqual(payload, {"error": "invalid request"})
                persist.assert_not_called()

    def test_inventory_requires_bearer_token(self):
        controller.OPERATOR_TOKEN = "operator-token"
        inventory = [{
            "dataset_id": "study",
            "status": "published",
            "dirty": False,
            "last_reconcile_at": None,
            "has_error": False,
        }]
        with patch.object(controller, "list_datasets", return_value=inventory):
            denied_status, denied = self.request("GET", "/datasets")
            allowed_status, allowed = self.request(
                "GET", "/datasets", token="operator-token")

        self.assertEqual(denied_status, 403)
        self.assertEqual(denied, {"error": "forbidden"})
        self.assertEqual(allowed_status, 200)
        self.assertEqual(allowed, {"datasets": inventory})

    def test_reconcile_response_omits_dataset_and_counts(self):
        controller.OPERATOR_TOKEN = "operator-token"
        with patch.object(
                controller, "reconcile_dataset", return_value=(123, 45)):
            status, payload = self.request(
                "POST", "/reconcile/study", token="operator-token")

        self.assertEqual(status, 200)
        self.assertEqual(payload, {"status": "ok"})

    def test_reconcile_failure_does_not_return_internal_error(self):
        controller.OPERATOR_TOKEN = "operator-token"
        with patch.object(
                controller, "reconcile_dataset",
                side_effect=RuntimeError("private bucket/path detail")):
            with self.assertLogs(controller.log, level="ERROR") as captured:
                status, payload = self.request(
                    "POST", "/reconcile/study", token="operator-token")

        self.assertEqual(status, 500)
        self.assertEqual(payload, {"error": "reconciliation failed"})
        self.assertNotIn("private", json.dumps(payload))
        self.assertNotIn("study", json.dumps(payload))
        self.assertNotIn("private bucket/path detail", "\n".join(captured.output))
        self.assertIn("study", controller.dirty_datasets)

    def test_source_validation_failure_is_recorded_without_background_retry(self):
        controller.OPERATOR_TOKEN = "operator-token"
        with patch.object(
                controller, "reconcile_dataset",
                side_effect=controller.InvalidSourceContent(
                    "invalid dataset content")):
            with self.assertLogs(controller.log, level="ERROR"):
                status, payload = self.request(
                    "POST", "/reconcile/study", token="operator-token")

        self.assertEqual(status, 500)
        self.assertEqual(payload, {"error": "reconciliation failed"})
        self.assertNotIn("study", controller.dirty_datasets)
        self.assertIn("study", controller.last_errors)

    def test_webhook_body_is_bounded_and_response_is_generic(self):
        controller.MAX_WEBHOOK_BODY_BYTES = 8
        status, payload = self.request(
            "POST", "/webhook/minio", token="webhook-token",
            body=b"0123456789")

        self.assertEqual(status, 413)
        self.assertEqual(payload, {"error": "request too large"})

    def test_valid_webhook_does_not_reflect_dataset_name(self):
        event = json.dumps({
            "Records": [{
                "eventName": "ObjectCreated:Put",
                "s3": {"object": {
                    "key": "datasets/study/source/images/case001.nii.gz",
                }},
            }],
        }).encode("utf-8")

        status, payload = self.request(
            "POST", "/webhook/minio", token="webhook-token", body=event)

        self.assertEqual(status, 200)
        self.assertEqual(payload, {"status": "ok"})
        self.assertNotIn("study", json.dumps(payload))
        self.assertIn("study", controller.dirty_datasets)
        self.assertEqual(len(self.s3.objects), 1)
        marker_key = next(iter(self.s3.objects))
        self.assertEqual(
            controller.dataset_id_from_dirty_marker_key(marker_key), "study")

    def test_malformed_record_does_not_discard_valid_webhook_record(self):
        event = json.dumps({
            "Records": [{
                "eventName": "ObjectCreated:Put",
                "s3": {"object": {
                    "key": "datasets/study/source/images/case001.nii.gz",
                }},
            }, {"s3": "malformed"}],
        }).encode("utf-8")

        status, payload = self.request(
            "POST", "/webhook/minio", token="webhook-token", body=event)

        self.assertEqual(status, 200)
        self.assertEqual(payload, {"status": "ok"})
        self.assertIn("study", controller.dirty_datasets)
        self.assertEqual(len(self.s3.objects), 1)

    def test_webhook_storage_failure_is_not_acknowledged(self):
        event = json.dumps({
            "Records": [{
                "eventName": "ObjectCreated:Put",
                "s3": {"object": {
                    "key": "datasets/study/source/images/case001.nii.gz",
                }},
            }],
        }).encode("utf-8")

        with patch.object(
                controller, "persist_dirty_datasets",
                side_effect=RuntimeError("storage unavailable")):
            with self.assertLogs(controller.log, level="ERROR"):
                status, payload = self.request(
                    "POST", "/webhook/minio", token="webhook-token", body=event)

        self.assertEqual(status, 503)
        self.assertEqual(payload, {"error": "temporarily unavailable"})
        self.assertNotIn("study", controller.dirty_datasets)

    def test_webhook_requires_its_dedicated_bearer(self):
        event = json.dumps({"Records": []}).encode("utf-8")

        missing_status, missing = self.request(
            "POST", "/webhook/minio", body=event)
        wrong_status, wrong = self.request(
            "POST", "/webhook/minio", token="wrong", body=event)
        non_ascii_status, non_ascii = self.request(
            "POST", "/webhook/minio", token="é", body=event)
        allowed_status, allowed = self.request(
            "POST", "/webhook/minio", token="webhook-token", body=event)

        self.assertEqual(
            (missing_status, wrong_status, non_ascii_status, allowed_status),
            (403, 403, 403, 200),
        )
        self.assertEqual(missing, {"error": "forbidden"})
        self.assertEqual(wrong, {"error": "forbidden"})
        self.assertEqual(non_ascii, {"error": "forbidden"})
        self.assertEqual(allowed, {"status": "ok"})


if __name__ == "__main__":
    unittest.main()
