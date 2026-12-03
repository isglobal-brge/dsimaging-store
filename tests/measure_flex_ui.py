"""Bounded UI acceptance and timing with the pinned public LCTSC sample.

This is administrator setup automation, not an analyst script. It registers no
resource. Sample acquisition uses TCIA unless an offline mirror is selected.
Run after installing the package:

  python tests/measure_flex_ui.py --home ./ui-demo --output timing.json
"""

import argparse
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import time

from streamlit.testing.v1 import AppTest
from dsimaging_store.collection import CollectionStore
from dsimaging_store.ingest import public_sample_sources
from dsimaging_store.manager import load_profile
import dsimaging_store.flex_ui


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--home", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    acquisition = parser.add_mutually_exclusive_group()
    acquisition.add_argument("--download", action="store_true", help="Ignore the mirror environment override and measure a fresh verified download")
    acquisition.add_argument("--mirror", type=Path, help="Use pinned archives in this local folder; never contact TCIA")
    args = parser.parse_args()
    if (args.home / "profile.json").exists():
        parser.error("Choose a new manager home to measure first run.")
    if args.download:
        if (args.home / "cache" / "public-samples").exists():
            parser.error("Choose a home without a sample cache for a fresh download.")
        os.environ.pop("DSIMAGING_SAMPLE_BASE", None)
    if args.mirror:
        os.environ["DSIMAGING_SAMPLE_BASE"] = str(args.mirror.resolve())
    sample = public_sample_sources()["lctsc"]
    acquisition_mode = "offline mirror" if os.environ.get("DSIMAGING_SAMPLE_BASE") else "on-demand download/cache"
    os.environ["DSIMAGING_HOME"] = str(args.home.resolve())
    start = time.perf_counter()
    app = AppTest.from_file(dsimaging_store.flex_ui.__file__, default_timeout=660).run()
    app.button(key="connect_submit").click().run()
    app.text_input(key="new_collection").set_value("public-lctsc")
    app.text_input(key="new_title").set_value("LCTSC public sample")
    app.text_input(key="new_project").set_value("public_samples")
    app.button(key="FormSubmitter:create_collection-Create collection").click().run()
    app.radio(key="page").set_value("Add images").run()
    app.radio(key="intake_source").set_value("Try a public sample").run()
    app.button(key="intake_sample").click().run()
    assert not app.error, [item.value for item in app.error]
    actual_source = Path(app.session_state["review_sample_paths"][0])
    source_bytes = sum(path.stat().st_size for path in actual_source.rglob("*") if path.is_file())
    app.button(key="intake_preview").click().run()
    app.selectbox(key="deid_profile").set_value("Public source — preserve reviewed bytes")
    app.checkbox(key="deid_metadata").check()
    app.checkbox(key="deid_pixels").check().run()
    app.button(key="intake_prepare").click().run()
    app.button(key="intake_release").click().run()
    elapsed = time.perf_counter() - start
    assert not app.exception, [item.value for item in app.exception]
    assert not app.error, [item.value for item in app.error]
    assert app.radio(key="page").value == "Resource"
    store = CollectionStore(load_profile(args.home))
    revision = store.current("public-lctsc")
    settings = store.resource_settings("public-lctsc", target="opal")
    record = {"mode": "real filesystem + Streamlit AppTest", "ui_seconds": elapsed,
              "source": sample["provenance"]["source"], "acquisition": acquisition_mode, "source_bytes": source_bytes,
              "source_doi": sample["provenance"]["source_doi"], "licence": sample["provenance"]["licence"],
              "source_acquisition_included": True, "human_review_time_included": False,
              "home": str(args.home.resolve()), "ui_module": dsimaging_store.flex_ui.__file__,
              "ui_source_sha256": hashlib.sha256(Path(dsimaging_store.flex_ui.__file__).read_bytes()).hexdigest(),
              "package_version": importlib.metadata.version("dsimaging-store"),
              "streamlit_version": importlib.metadata.version("streamlit"),
              "assets": len(revision["assets"]), "patient_count": len({asset["patient_id"] for asset in revision["assets"]}),
              "revision": revision["revision"], "resource_settings": settings,
              "registered": False, "commands_for_manager": ["uv tool install .", "dsimaging start"],
              "limits": "Sample acquisition and hash verification included. " +
                        "Timing automates the UI and excludes human metadata/pixel review. No Opal server contacted."}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(record, indent=2) + "\n")
    print(json.dumps({"ui_seconds": elapsed, "assets": record["assets"], "patient_count": record["patient_count"],
                      "home": record["home"], "output": str(args.output)}, indent=2))


if __name__ == "__main__":
    main()
