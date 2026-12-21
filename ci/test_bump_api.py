import io
import json
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from bump_api import PYTHON, RUST, check_alignment, crate_versions, newest, pypi_versions, update_pins

ROOT = Path(__file__).resolve().parents[1]


class GeneratedApiTests(unittest.TestCase):
    def test_repository_alignment(self) -> None:
        """Fail SDK checks if a single-language bump lands in either manifest or lock."""
        check_alignment(ROOT)

    def test_newest_shared_release(self) -> None:
        """Wait for every package, ignore prereleases and compare versions numerically."""
        releases = [{"0.9.0", "0.10.0", "0.11.0", "0.12.0-rc.1"} for _ in PYTHON + RUST]
        for index in range(len(releases)):
            with self.subTest(index=index):
                releases[index].remove("0.11.0")
                self.assertEqual(newest("0.9.0", releases), "0.10.0")
                releases[index].add("0.11.0")
        self.assertEqual(newest("0.11.0", releases), "0.11.0")
        self.assertEqual(newest("0.13.0", releases), "0.13.0")

    def test_registry_releases(self) -> None:
        """Do not select a yanked crate, a yanked wheel or a source-only Python package."""
        releases = {
            "0.1.0": [{"packagetype": "bdist_wheel", "yanked": False}],
            "0.2.0": [{"packagetype": "bdist_wheel", "yanked": True}],
            "0.3.0": [{"packagetype": "sdist", "yanked": False}],
        }
        with patch("bump_api.urlopen", return_value=io.StringIO(json.dumps({"releases": releases}))):
            self.assertEqual(pypi_versions("nominal-api"), {"0.1.0"})
        index = '{"vers":"0.1.0","yanked":false}\n{"vers":"0.2.0","yanked":true}\n'
        with patch("bump_api.urlopen", return_value=io.StringIO(index)):
            self.assertEqual(crate_versions("nominal-api"), {"0.1.0"})

    def test_pin_update_and_stale_locks(self) -> None:
        """Keep platform markers intact and reject a stale lock in either ecosystem."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ("pyproject.toml", "Cargo.toml", "uv.lock", "Cargo.lock"):
                shutil.copyfile(ROOT / name, root / name)
            old = check_alignment(root)
            new = "0.99999.0"
            python = root / "pyproject.toml"
            before = python.read_text()
            update_pins(root, old, new)
            self.assertEqual(python.read_text().replace(new, old), before)
            for name in ("uv.lock", "Cargo.lock"):
                with self.assertRaisesRegex(ValueError, name):
                    check_alignment(root)
                lock = root / name
                lock.write_text(lock.read_text().replace(old, new))
            self.assertEqual(check_alignment(root), new)
