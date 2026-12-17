"""Refuse incomplete packages before a manifest or native launch is admitted."""

import importlib.util
from pathlib import Path
import shutil
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("guest_admission", ROOT / "guest/admit.py")
admission = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(admission)


class AdmissionTests(unittest.TestCase):
    """Exercise every required package file through the actual inventory owner."""

    def test_each_missing_required_file_and_empty_package_refuses(self) -> None:
        """A missing file fails even when a caller tries to build a new manifest."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            original = admission.ROOT
            admission.ROOT = root
            try:
                with self.assertRaisesRegex(ValueError, "required package files are absent"):
                    admission.inventory()
                shutil.copytree(ROOT / "guest", root / "bin")
                shutil.copytree(ROOT.parent / "support/native_runtime_support", root / "bin/native_runtime_support", ignore=shutil.ignore_patterns("__pycache__"))
                shutil.copytree(ROOT / "plugin", root / "plugin", ignore=shutil.ignore_patterns("__pycache__"))
                self.assertTrue(admission.REQUIRED <= admission.inventory()["files"].keys())
                for name in sorted(admission.REQUIRED):
                    with self.subTest(file=name):
                        path = root / name
                        raw = path.read_bytes()
                        path.unlink()
                        with self.assertRaisesRegex(ValueError, name):
                            admission.inventory()
                        path.write_bytes(raw)
            finally:
                admission.ROOT = original
