import hashlib
import tempfile
import unittest
from pathlib import Path

from release_artifacts import changes, check_jobs, inventory, packages, verify

SDK = {".": "1.2.3"}
COMBINED = {**SDK, "streaming": "0.12.2", "video": "0.2.4", "rust/client": "0.8.3"}
COMMIT = "a" * 40


class ReleaseArtifactTests(unittest.TestCase):
    def test_selection(self) -> None:
        """Build only the committed version increases and reject rollbacks or missing entries."""
        before = {"streaming": "0.9.0", ".": "1.2.3"}
        self.assertEqual(changes(before, {**before, "streaming": "0.10.0"}), {"streaming": "0.10.0"})
        for invalid in (before, SDK, {**before, ".": "1.2.2"}, {**before, ".": "1.2.4rc1"}):
            with self.assertRaises(ValueError):
                changes(before, invalid)

    def test_required_producers(self) -> None:
        """Missing checks, unexpected builds and any unsuccessful selected job fail the build."""
        results = dict.fromkeys(("batch", "python", "crates", "cli", "streaming", "video", "conda"), "success")
        check_jobs(COMBINED, results)
        for status in ("failure", "cancelled", "skipped"):
            with self.assertRaises(ValueError):
                check_jobs(COMBINED, {**results, "video": status})
        with self.assertRaises(ValueError):
            check_jobs(COMBINED, {key: value for key, value in results.items() if key != "batch"})
        with self.assertRaises(ValueError):
            check_jobs(SDK, results)
        check_jobs(SDK, {**results, **dict.fromkeys(("crates", "cli", "streaming", "video"), "skipped")})

    def test_inventory(self) -> None:
        """Reject the wrong source, a changed file or an incomplete bundle before installation."""
        batch = {"rust/client": "0.8.3"}
        with tempfile.TemporaryDirectory() as temp:
            source = Path(temp) / "dist"
            source.mkdir()
            for name in packages(batch):
                (source / name).write_bytes(b"original")
            manifest = inventory(source, COMMIT, batch)
            (source.parent / "manifest.json").write_bytes(manifest)
            expected = hashlib.sha256(manifest).hexdigest()
            verify(source, COMMIT, batch, expected)
            with self.assertRaisesRegex(ValueError, "inventory digest"):
                verify(source, COMMIT, batch, "0" * 64)
            with self.assertRaisesRegex(ValueError, "Wrong source"):
                verify(source, "b" * 40, batch, expected)
            archive = next(source.glob("*.zip"))
            archive.write_bytes(b"changed")
            with self.assertRaisesRegex(ValueError, "artifact bytes"):
                verify(source, COMMIT, batch, expected)
            archive.unlink()
            with self.assertRaisesRegex(ValueError, "Expected exactly"):
                verify(source, COMMIT, batch, expected)
