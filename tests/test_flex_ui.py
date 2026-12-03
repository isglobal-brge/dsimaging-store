"""Bounded acceptance for the manager's real filesystem workflow and privacy boundary."""

import io
import json
import os
from pathlib import Path
import stat
import tempfile
import unittest
from unittest.mock import Mock, patch
import zipfile

import nibabel as nib
import numpy as np
import requests
import streamlit as st
from streamlit.testing.v1 import AppTest

from dsimaging_store.collection import CollectionStore
from dsimaging_store.manager import (
    audit, clear_intake, load_profile, pseudonym_secret, register_opal, save_profile, stage_uploads,
    mapping_from_rows, read_mapping_csv,
)


APP = Path(__file__).resolve().parents[1] / "src/dsimaging_store/flex_ui.py"


def sample_app(home, monkeypatch):
    monkeypatch.setenv("DSIMAGING_HOME", str(home))
    app = AppTest.from_file(str(APP), default_timeout=15).run()
    app.button(key="connect_submit").click().run()
    app.text_input(key="new_collection").set_value("public-lctsc")
    app.text_input(key="new_project").set_value("samples")
    app.button(key="FormSubmitter:create_collection-Create collection").click().run()
    app.radio(key="page").set_value("Add images").run()
    return app.radio(key="intake_source").set_value("Try a public sample").run()


def test_public_sample_http_review_release_and_cached_retry(tmp_path, monkeypatch, public_sample_server):
    home = tmp_path / "manager"
    app = sample_app(home, monkeypatch)
    assert app.button(key="intake_preview").disabled
    app.button(key="intake_sample").click().run()
    assert not app.exception and not app.error
    assert app.get("progress")[0].proto.value == 100
    assert public_sample_server.requests == 1
    app.button(key="intake_sample").click().run()
    assert public_sample_server.requests == 1
    app.button(key="intake_preview").click().run()
    assert not app.exception and not app.error
    assert app.button(key="intake_prepare").disabled
    app.selectbox(key="deid_profile").set_value("Public source — preserve reviewed bytes")
    app.checkbox(key="deid_metadata").check()
    app.checkbox(key="deid_pixels").check().run()
    app.button(key="intake_prepare").click().run()
    app.button(key="intake_release").click().run()
    assert not app.exception and not app.error
    assert app.radio(key="page").value == "Resource"
    assets = CollectionStore(load_profile(home)).current("public-lctsc")["assets"]
    assert len(assets) == 2
    assert all(a["provenance"]["source_doi"] == "10.7937/K9/TCIA.2017.3R3FVZ08" for a in assets)
    assert all(a["provenance"]["attribution"] for a in assets)
    assert (home / "cache/public-samples/lctsc/files").is_dir()


def test_public_sample_offline_message_and_retry(tmp_path, monkeypatch, public_sample_server):
    app = sample_app(tmp_path / "manager", monkeypatch)
    public_sample_server.status = 503
    app.button(key="intake_sample").click().run()
    assert not app.exception
    assert any("offline" in item.value and "DSIMAGING_SAMPLE_BASE" in item.value for item in app.error)
    assert app.button(key="intake_preview").disabled
    public_sample_server.status = 200
    app.button(key="intake_sample").click().run()
    assert not app.exception and not app.error
    assert not app.button(key="intake_preview").disabled


class Uploaded(io.BytesIO):
    def __init__(self, name, data):
        super().__init__(data)
        self.name = name


class ManagerTests(unittest.TestCase):
    def test_csv_mapping_preserves_ids_and_rejects_ambiguous_or_incomplete_rows(self):
        rows = read_mapping_csv(b'\xef\xbb\xbfsource,patient_id\n"scan,one.nii.gz",0012\n')
        self.assertEqual(mapping_from_rows(rows), {"scan,one.nii.gz": "0012"})
        for invalid in (b"source,patient_id\na,1\na,2\n", b"source,patient_id\na,\n",
                        b"source,patient_id\na,1,extra\n", b"source,patient\na,1\n", b"source,patient_id\na, 1\n"):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                read_mapping_csv(invalid)

    def test_profile_and_stable_pseudonym_secret_are_private(self):
        with tempfile.TemporaryDirectory() as home:
            config = {"backend": "s3", "bucket": "research", "access_key": "writer", "secret_key": "private-secret"}
            save_profile(home, config)
            self.assertEqual(load_profile(home), config)
            self.assertEqual(stat.S_IMODE((Path(home) / "profile.json").stat().st_mode), 0o600)
            key = pseudonym_secret(home)
            self.assertEqual(pseudonym_secret(home), key)
            self.assertEqual(stat.S_IMODE((Path(home) / ".pseudonym-key").stat().st_mode), 0o600)
            audit(home, "connected", backend="s3", secret="private-secret", token="private-token")
            log = (Path(home) / "manager-audit.jsonl").read_text()
            self.assertNotIn("private-secret", log)
            self.assertNotIn("private-token", log)

    def test_staging_retries_and_zip_paths_are_checked(self):
        with tempfile.TemporaryDirectory() as home:
            content = b"reviewed-pixels" * 100000
            uploaded = Uploaded("series/image.dcm", content)
            progress = []
            first = stage_uploads(home, [uploaded], lambda *args: progress.append(args))
            second = stage_uploads(home, [uploaded])
            self.assertEqual(first, second)
            self.assertEqual(Path(first[0]).read_bytes(), content)
            self.assertEqual(progress[-1][0], 1.0)
            archive = io.BytesIO()
            with zipfile.ZipFile(archive, "w") as handle:
                handle.writestr("../../escape.dcm", b"bad")
            with self.assertRaisesRegex(ValueError, "inside|relative"):
                stage_uploads(home, [Uploaded("unsafe.zip", archive.getvalue())])
            original = Path(home) / "original.nii"
            original.write_bytes(b"source")
            clear_intake(home)
            self.assertFalse((Path(home) / "uploads").exists())
            self.assertTrue(original.exists())

    def test_opal_uses_private_credentials_without_overwriting(self):
        session = Mock()
        session.cookies = requests.cookies.RequestsCookieJar()
        session.cookies.set("XSRF-TOKEN", "csrf")
        session.get.side_effect = [Mock(status_code=200), Mock(status_code=404)]
        session.post.return_value = Mock(status_code=201)
        resource = {"project": "research", "name": "images-r1", "url": "imaging+collection://research?manifest=%2Fsite%2Fcollection.json"}
        result = register_opal(base_url="https://opal.example.test", token="manager-token", resource=resource,
                               identity="reader", secret="reader-secret", session=session)
        self.assertTrue(result["registered"])
        self.assertNotIn("reader-secret", json.dumps(result))
        self.assertTrue(session.get.call_args_list[0].args[0].endswith("/ws/system/subject-profile/_current"))
        request = session.post.call_args
        self.assertFalse(request.kwargs["allow_redirects"])
        self.assertEqual(request.kwargs["headers"]["X-Opal-Auth"], "manager-token")
        self.assertEqual(request.kwargs["headers"]["X-XSRF-TOKEN"], "csrf")
        self.assertEqual(json.loads(request.kwargs["json"]["credentials"])["secret"], "reader-secret")
        self.assertEqual(json.loads(request.kwargs["json"]["parameters"])["_package"], "dsImaging")
        session.reset_mock()
        session.get.side_effect = [Mock(status_code=200), Mock(status_code=200)]
        with self.assertRaisesRegex(ValueError, "already exists"):
            register_opal(base_url="https://opal.example.test", token="manager-token", resource=resource, session=session)
        session.post.assert_not_called()
        with self.assertRaisesRegex(ValueError, "HTTPS"):
            register_opal(base_url="http://remote.example.test", token="secret", resource=resource, session=session)


class FlexUIAcceptance(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.home = Path(self.temp.name) / "manager"
        self.source = Path(self.temp.name) / "case001.nii.gz"
        image = nib.Nifti1Image(np.arange(64, dtype=np.int16).reshape(4, 4, 4), np.eye(4))
        image.header["descrip"] = b"original clinical free text"
        nib.save(image, self.source)
        self.environment = patch.dict(os.environ, {"DSIMAGING_HOME": str(self.home)})
        self.environment.start()
        self.app = AppTest.from_file(str(APP), default_timeout=15).run()
        self.original_run = self.app._run
        self.editor_patch = patch.object(self.app, "_run", side_effect=self.run_with_editors)
        self.editor_patch.start()

    def run_with_editors(self, widget_state=None, timeout=None):
        # AppTest 1.51 has no editor interaction API and omits editor state on
        # reruns. Send the actual widget protocol that a browser preserves.
        if widget_state is not None:
            for frame in self.app.dataframe:
                if frame.proto.id:
                    widget_state.widgets.add(id=frame.proto.id,
                        string_value=json.dumps(self.app.session_state[frame.proto.id]))
        return self.original_run(widget_state, timeout)

    def tearDown(self):
        self.editor_patch.stop()
        self.environment.stop()
        self.temp.cleanup()

    def assert_clean(self):
        self.assertFalse(self.app.exception, [item.value for item in self.app.exception])
        self.assertFalse(self.app.error, [item.value for item in self.app.error])

    def create_collection(self):
        self.assertEqual(self.app.radio(key="connect_kind").value, "A local folder")
        self.app.button(key="connect_submit").click().run()
        self.app.text_input(key="new_collection").set_value("demo")
        self.app.text_input(key="new_project").set_value("research")
        self.app.button(key="FormSubmitter:create_collection-Create collection").click().run()
        self.assert_clean()

    def preview(self):
        self.app.radio(key="page").set_value("Add images").run()
        self.app.radio(key="intake_source").set_value("Folder on this machine").run()
        self.app.text_input(key="intake_local").set_value(str(self.source))
        self.app.text_input(key="intake_licence").set_value("Institution research permission")
        self.app.session_state["intake_mapping_table"] = {
            "edited_rows": {}, "added_rows": [{"source": "case001.nii.gz", "patient_id": "P001"}], "deleted_rows": []}
        self.app.run()
        self.app.button(key="intake_preview").click().run()
        self.assert_clean()

    def prepare(self):
        self.app.checkbox(key="deid_metadata").check()
        self.app.checkbox(key="deid_pixels").check().run()
        self.app.button(key="intake_prepare").click().run()
        self.assert_clean()

    def test_folder_to_reviewed_release_resource_and_patient_deletion(self):
        self.create_collection()
        self.preview()
        store = CollectionStore(load_profile(self.home))
        self.assertIsNone(store.current("demo"))
        self.assertTrue(self.app.button(key="intake_prepare").disabled)
        self.assertTrue(self.app.button(key="intake_release").disabled)
        self.prepare()
        prepared = self.app.session_state["review_prepared"]
        self.assertEqual(prepared[0]["patient_id"], "P001")
        self.assertEqual(nib.load(prepared[0]["path"]).header["descrip"].item(), b"")
        self.app.button(key="intake_release").click().run()
        self.assert_clean()
        self.assertEqual(self.app.radio(key="page").value, "Resource")
        self.assertEqual(len(store.current("demo")["assets"]), 1)
        self.assertFalse((self.home / "prepared").exists())
        plan = store.resource_settings("demo", target="opal")
        self.assertFalse(plan["registered"])
        self.assertIn("resource", plan)
        self.app.radio(key="page").set_value("Collections").run()
        self.assertTrue(self.app.button(key="delete_submit").disabled)
        self.app.text_input(key="delete_confirmation").set_value("P001").run()
        self.app.button(key="delete_submit").click().run()
        self.assert_clean()
        self.assertFalse(store.current("demo")["assets"])
        self.assertTrue(self.source.exists())
        self.assertTrue(self.app.session_state["deletion_receipt"][0]["compute_cache_coordination_required"])

    def test_csv_upload_preview_and_readable_tables(self):
        self.create_collection()
        self.app.radio(key="page").set_value("Add images").run()
        self.app.button(key="intake_use_folder").click().run()
        self.assertEqual(self.app.radio(key="intake_source").value, "Folder on this machine")
        self.app.text_input(key="intake_local").set_value(str(self.source))
        self.app.text_input(key="intake_licence").set_value("Reviewed institution source")
        self.app.radio(key="intake_mapping_mode").set_value("Upload CSV")
        uploader = st.file_uploader
        def upload(*args, **kwargs):
            return Uploaded("patients.csv", b"source,patient_id\ncase001.nii.gz,0012\n") if kwargs.get("key") == "intake_mapping_csv" else uploader(*args, **kwargs)
        with patch("streamlit.file_uploader", side_effect=upload):
            self.app.run()
            self.app.button(key="intake_preview").click().run()
            self.prepare()
            self.assertEqual(self.app.session_state["review_prepared"][0]["patient_id"], "0012")
            self.app.button(key="intake_release").click().run()
        self.assert_clean()
        self.app.radio(key="page").set_value("Collections").run()
        self.assertEqual(list(self.app.dataframe[0].value.columns), ["Title", "Project", "Patients", "Assets", "Last release", "Status"])
        self.assertEqual(list(self.app.dataframe[1].value.columns), ["Patient", "Type", "Role", "File / series", "Size", "Derived from"])
        self.assertEqual(self.app.dataframe[0].value.iloc[0]["Status"], "Released")
        self.assertRegex(self.app.dataframe[1].value.iloc[0]["Size"], r"^[0-9.,]+ (B|KB|MB|GB|TB)$")

    def test_resource_fields_downloads_and_opal_registration_agree(self):
        self.create_collection()
        self.preview()
        self.prepare()
        downloads = {}
        download = st.download_button
        def capture(label, data, **kwargs):
            downloads[kwargs["key"]] = json.loads(data)
            return download(label, data, **kwargs)
        with patch("streamlit.download_button", side_effect=capture):
            self.app.button(key="intake_release").click().run()
            self.assert_clean()
            opal = downloads["resource_download"]
            self.assertIn(opal["resource"]["url"], [element.value for element in self.app.code])
            self.app.text_input(key="opal_url").set_value("https://opal.example.test")
            self.app.text_input(key="opal_token").set_value("my-personal-token").run()
            with patch("dsimaging_store.manager.register_opal", return_value={"registered": True, "project": "imaging", "name": "demo"}) as register:
                self.app.button(key="opal_register").click().run()
            self.assertEqual(register.call_args.kwargs["resource"], opal["resource"])
            self.assertEqual(self.app.text_input(key="opal_token").value, "")
            self.app.radio(key="resource_target").set_value("Armadillo").run()
            self.assert_clean()
            armadillo = downloads["resource_download"]
            self.assertEqual(armadillo["descriptor"], downloads["resource_descriptor_download"])
            self.assertEqual(armadillo["resource"], opal["resource"])
            self.assertIn(armadillo["armadillo"]["url"], [element.value for element in self.app.code])
            self.assertNotIn("registry", json.dumps(armadillo))

    def test_s3_reader_modes_share_the_download_and_registration_fields(self):
        import boto3
        from moto import mock_aws

        downloads = {}
        download = st.download_button
        def capture(label, data, **kwargs):
            downloads[kwargs["key"]] = json.loads(data)
            return download(label, data, **kwargs)
        with mock_aws(), patch("streamlit.download_button", side_effect=capture):
            boto3.client("s3", region_name="us-east-1").create_bucket(Bucket="ui-research")
            profile = {"backend": "s3", "bucket": "ui-research", "region": "us-east-1",
                       "access_key": "manager-writer", "secret_key": "manager-private",
                       "read_access_key": "dedicated-reader", "read_secret_key": "reader-private",
                       "state_dir": str(self.home / "transfers")}
            store = CollectionStore(profile)
            store.create_collection("demo")
            store.finalize("demo", [{"path": str(self.source), "patient_id": "P001", "asset_id": "scan"}], "one")
            save_profile(self.home, profile)
            self.app.run()
            self.app.radio(key="page").set_value("Resource").run()
            self.assert_clean()
            resource = downloads["resource_download"]["resource"]
            self.assertEqual(resource["identity"], "dedicated-reader")
            self.assertEqual(resource["secret"], "reader-private")
            self.assertNotIn("manager-private", json.dumps(downloads))
            self.assertNotIn("reader-private", str([item.value for item in self.app.code]))
            self.app.checkbox(key="resource_show_credentials").check().run()
            self.assertIn("reader-private", [item.value for item in self.app.code])
            self.app.selectbox(key="resource_auth").set_value("Temporary access keys").run()
            self.app.text_input(key="resource_reader_token").set_value("temporary-reader-token").run()
            self.assert_clean()
            temporary = downloads["resource_download"]["resource"]
            self.assertEqual(json.loads(temporary["secret"]), {"secret_access_key": "reader-private", "session_token": "temporary-reader-token"})
            self.app.text_input(key="opal_url").set_value("https://opal.example.test")
            self.app.text_input(key="opal_token").set_value("personal-token").run()
            with patch("dsimaging_store.manager.register_opal", return_value={"registered": True, "project": "imaging", "name": "demo"}) as register:
                self.app.button(key="opal_register").click().run()
            self.assertEqual(register.call_args.kwargs["resource"], temporary)
            self.app.selectbox(key="resource_auth").set_value("Compute-node profile").run()
            self.app.text_input(key="resource_reader_profile").set_value("renewing-reader").run()
            self.assert_clean()
            resource = downloads["resource_download"]["resource"]
            self.assertEqual(resource["identity"], "")
            self.assertEqual(json.loads(resource["secret"]), {"profile": "renewing-reader"})
            self.app.radio(key="resource_target").set_value("Armadillo").run()
            self.assertEqual(downloads["resource_descriptor_download"]["secret"], resource["secret"])
            self.app.selectbox(key="resource_auth").set_value("Compute-node IAM role").run()
            self.assert_clean()
            self.assertEqual(downloads["resource_descriptor_download"]["secret"], "")

    def test_source_change_after_review_requires_fresh_preview(self):
        self.create_collection()
        self.preview()
        nib.save(nib.Nifti1Image(np.zeros((4, 4, 4), dtype=np.int16), np.eye(4)), self.source)
        self.app.checkbox(key="deid_metadata").check()
        self.app.checkbox(key="deid_pixels").check().run()
        self.app.button(key="intake_prepare").click().run()
        self.assertFalse(self.app.exception)
        self.assertTrue(any("changed after the preview" in message.value for message in self.app.error))
        self.assertIsNone(CollectionStore(load_profile(self.home)).current("demo"))

    def test_connector_preview_keeps_series_provenance_and_drops_transport_inventory(self):
        self.create_collection()
        connector = Mock()
        connector.discover.return_value = [{"series_id": "1.2.3", "expected_instances": 1,
                                            "provenance": {"connector": "dicomweb", "source": "https://source.example.test",
                                                           "licence": "Institution research permission", "source_doi": "10.example/source"}}]
        connector.stage.return_value = [self.source]
        with patch("dsimaging_store.connectors.DICOMwebConnector", return_value=connector):
            self.app.radio(key="page").set_value("Add images").run()
            self.app.radio(key="intake_source").set_value("DICOMweb, XNAT or IDC").run()
            self.app.text_input(key="source_endpoint").set_value("https://source.example.test")
            self.app.text_input(key="source_study").set_value("1.2.3")
            self.app.text_input(key="source_licence").set_value("Institution research permission")
            self.app.button(key="source_discover").click().run()
            self.app.multiselect(key="source_selected").set_value([0]).run()
            self.app.button(key="source_stage").click().run()
            self.app.button(key="intake_preview").click().run()
            self.prepare()
            self.app.button(key="intake_release").click().run()
        self.assert_clean()
        revision = CollectionStore(load_profile(self.home)).current("demo")
        self.assertEqual(revision["assets"][0]["provenance"]["source_doi"], "10.example/source")
        self.assertNotIn("series_sources", json.dumps(revision))
        self.assertNotIn(str(self.source), json.dumps(revision))

    def test_mask_with_multiple_matching_images_requires_reference_review(self):
        self.create_collection()
        folder = Path(self.temp.name) / "multi-series"
        folder.mkdir()
        for name in ("t1.nii.gz", "t2.nii.gz", "mask.nii.gz"):
            nib.save(nib.Nifti1Image(np.zeros((4, 4, 4), dtype=np.int16), np.eye(4)), folder / name)
        self.app.radio(key="page").set_value("Add images").run()
        self.app.radio(key="intake_source").set_value("Folder on this machine").run()
        self.app.text_input(key="intake_local").set_value(str(folder))
        self.app.text_input(key="intake_licence").set_value("Institution research permission").run()
        self.app.button(key="intake_preview").click().run()
        self.app.checkbox(key="deid_metadata").check()
        self.app.checkbox(key="deid_pixels").check().run()
        self.assertTrue(self.app.button(key="intake_prepare").disabled)
        preview = self.app.session_state["review_result"]
        mask = next(asset for asset in preview["assets"] if asset["role"] == "mask")
        reference = next(asset for asset in preview["assets"] if Path(asset["path"]).name == "t2.nii.gz")
        self.app.selectbox(key="deid_ref_" + mask["asset_id"]).set_value(reference["asset_id"]).run()
        self.app.button(key="intake_prepare").click().run()
        self.assert_clean()
        prepared = self.app.session_state["review_prepared"]
        prepared_mask = next(asset for asset in prepared if asset["role"] == "mask")
        expected = prepared[[asset["asset_id"] for asset in preview["assets"]].index(reference["asset_id"])]["asset_id"]
        self.assertEqual(prepared_mask["derived_from"], [expected])

    def test_bundled_network_default_and_explicit_private_binding(self):
        with patch.dict(os.environ, {"DSIMAGING_BUNDLED_HOST": "127.0.0.1"}):
            self.app.radio(key="connect_kind").set_value("A bundled S3 managed for me").run()
            self.assertEqual(self.app.radio(key="connect_bind").value, "This machine only")
            self.app.radio(key="connect_bind").set_value("Private compute network (all interfaces)").run()
            actual = {"backend": "s3", "provider": "bundled", "endpoint": "http://127.0.0.1:19010",
                      "bucket": "imaging-data", "host": "0.0.0.0", "port": 19010}
            with patch("dsimaging_store.bundled.start", return_value=actual) as start, \
                    patch("dsimaging_store.collection.CollectionStore") as store:
                store.return_value.list_collections.return_value = []
                self.app.button(key="connect_submit").click().run()
        self.assert_clean()
        self.assertEqual(start.call_args.kwargs["host"], "0.0.0.0")
        self.assertEqual(load_profile(self.home)["host"], "0.0.0.0")

    def test_existing_bundled_binding_overrides_environment_and_is_not_editable(self):
        service_root = self.home / "bundled-s3"
        service_root.mkdir(parents=True)
        (service_root / "service.json").write_text(json.dumps({"host": "0.0.0.0", "port": 19011}))
        with patch.dict(os.environ, {"DSIMAGING_BUNDLED_HOST": "127.0.0.1"}):
            self.app.radio(key="connect_kind").set_value("A bundled S3 managed for me").run()
        self.assert_clean()
        binding = next(widget for widget in self.app.radio if widget.label == "S3 connections from")
        port = next(widget for widget in self.app.number_input if widget.label == "Local S3 port")
        self.assertTrue(binding.disabled)
        self.assertEqual(binding.value, "Private compute network (all interfaces)")
        self.assertTrue(port.disabled)
        self.assertEqual(port.value, 19011)


if __name__ == "__main__":
    unittest.main()
