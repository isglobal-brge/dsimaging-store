import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from dsimaging_store.store import (
    compose_down,
    compose_up,
    init_store,
    load_store_config,
    store_doctor,
)


class StoreConfigContractTests(unittest.TestCase):
    def test_mutating_compose_operations_are_serialized_per_project(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            barrier = threading.Barrier(2)
            entered = threading.Event()
            release = threading.Event()
            state_lock = threading.Lock()
            active = 0
            max_active = 0

            def run(*_args, **_kwargs):
                nonlocal active, max_active
                with state_lock:
                    active += 1
                    max_active = max(max_active, active)
                entered.set()
                release.wait(timeout=5)
                with state_lock:
                    active -= 1
                return "ok"

            def operation(function):
                barrier.wait(timeout=5)
                function(tmpdir)

            with patch("dsimaging_store.store.shutil.which", return_value="docker"), \
                    patch("dsimaging_store.store._run", side_effect=run):
                threads = [
                    threading.Thread(target=operation, args=(compose_up,)),
                    threading.Thread(target=operation, args=(compose_down,)),
                ]
                for thread in threads:
                    thread.start()
                self.assertTrue(entered.wait(timeout=5))
                release.set()
                for thread in threads:
                    thread.join(timeout=5)

            self.assertFalse(any(thread.is_alive() for thread in threads))
            self.assertEqual(max_active, 1)

    def test_concurrent_initialization_has_one_consistent_winner(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            project = str(Path(tmpdir) / "store")
            barrier = threading.Barrier(2)
            successes = []
            failures = []

            def initialize(name):
                barrier.wait(timeout=5)
                try:
                    successes.append(init_store(
                        project,
                        access_key=f"{name}-access",
                        secret_key=f"{name}-secret-value",
                    ))
                except Exception as exc:
                    failures.append(exc)

            threads = [
                threading.Thread(target=initialize, args=(name,))
                for name in ("alpha", "beta")
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=5)

            self.assertEqual(len(successes), 1)
            self.assertEqual(len(failures), 1)
            self.assertIsInstance(failures[0], FileExistsError)
            loaded = load_store_config(project)
            self.assertEqual(loaded.access_key, successes[0].access_key)
            self.assertEqual(loaded.secret_key, successes[0].secret_key)

    def test_load_rejects_empty_and_partial_projects(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            with self.assertRaisesRegex(ValueError, "complete generated"):
                load_store_config(tmpdir)

            (Path(tmpdir) / ".env").write_text("DSIMAGING_ACCESS_KEY=user\n")
            with self.assertRaisesRegex(ValueError, "docker-compose.yml"):
                load_store_config(tmpdir)

    def test_load_rejects_symlinked_project_artifact(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            init_store(tmpdir)
            env_path = Path(tmpdir) / ".env"
            target = Path(tmpdir) / "real.env"
            env_path.replace(target)
            env_path.symlink_to(target)

            with self.assertRaisesRegex(ValueError, "symbolic link"):
                load_store_config(tmpdir)

    def test_load_rejects_missing_required_env_values(self):
        required = (
            "DSIMAGING_ACCESS_KEY",
            "DSIMAGING_SECRET_KEY",
            "S3_PORT",
            "UI_PORT",
            "CONTROLLER_PORT",
            "BUCKET_NAME",
            "DSIMAGING_CONTROLLER_TOKEN",
            "DSIMAGING_WEBHOOK_TOKEN",
        )
        for key in required:
            with self.subTest(key=key), tempfile.TemporaryDirectory() as tmpdir:
                init_store(tmpdir)
                env_path = Path(tmpdir) / ".env"
                lines = [
                    line for line in env_path.read_text().splitlines()
                    if not line.startswith(f"{key}=")
                ]
                env_path.write_text("\n".join(lines) + "\n")

                with self.assertRaisesRegex(ValueError, key):
                    load_store_config(tmpdir)

    def test_load_rejects_invalid_port_instead_of_defaulting(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            init_store(tmpdir)
            env_path = Path(tmpdir) / ".env"
            env_path.write_text(
                env_path.read_text().replace("S3_PORT=9000", "S3_PORT=invalid")
            )

            with self.assertRaisesRegex(ValueError, "S3_PORT"):
                load_store_config(tmpdir)
