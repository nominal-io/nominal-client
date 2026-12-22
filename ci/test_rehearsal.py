import hashlib
import io
import tarfile
import tempfile
import unittest
from pathlib import Path
from zipfile import ZipFile

from rehearsal import check_jobs, inventory, packages, replay

SDK = {".": "1.2.3"}
COMBINED = {**SDK, "streaming": "0.12.2", "video": "0.2.4", "rust/client": "0.8.3"}
COMMIT = "a" * 40


class RehearsalTests(unittest.TestCase):
    def test_selection(self) -> None:
        """Stage providers first, keep extensions independent and limit Conda to SDK releases."""
        files = packages(COMBINED)
        self.assertEqual(len(files), 25)
        self.assertEqual(sum(name.endswith(".whl") for name in files), 13)
        self.assertLess(files.index("nominal-streaming-0.12.2.crate"), files.index("nominal-0.8.3.crate"))
        self.assertLess(files.index("nominal-0.8.3.crate"), files.index("nominal-cli-0.8.3.crate"))
        self.assertEqual(files[-4:], packages(SDK))
        self.assertEqual(
            packages({"python/packages/nominal-tdms": "2.0.0"}),
            ["nominal_tdms-2.0.0-py3-none-any.whl", "nominal_tdms-2.0.0.tar.gz"],
        )

    def test_required_producers(self) -> None:
        """Missing checks, unexpected builds and any unsuccessful selected job fail the rehearsal."""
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

    def test_retry(self) -> None:
        """Resume a partial release using only the original bytes, then stop on conflicting registry files."""
        with tempfile.TemporaryDirectory() as temp:
            batch = {"python/packages/nominal-ibis": "1.0.0"}
            source = Path(temp) / "source"
            registry = Path(temp) / "registry"
            source.mkdir()
            registry.mkdir()
            wheel, sdist = packages(batch)
            with ZipFile(source / wheel, "w") as archive:
                archive.writestr("nominal_ibis-1.0.0.dist-info/METADATA", "Name: nominal-ibis\nVersion: 1.0.0\n")
            with tarfile.open(source / sdist, "w:gz") as archive:
                metadata = b"Name: nominal-ibis\nVersion: 1.0.0\n"
                member = tarfile.TarInfo("nominal_ibis-1.0.0/PKG-INFO")
                member.size = len(metadata)
                archive.addfile(member, io.BytesIO(metadata))
            expected = hashlib.sha256(inventory(source, COMMIT, batch)).hexdigest()
            with self.assertRaises(ValueError):
                replay(source, "b" * 40, batch, expected, registry)
            (registry / sdist).write_bytes(b"other")
            with self.assertRaisesRegex(ValueError, "Conflicting"):
                replay(source, COMMIT, batch, expected, registry)
            self.assertFalse((registry / wheel).exists())
            (registry / sdist).write_bytes((source / sdist).read_bytes())
            self.assertEqual(replay(source, COMMIT, batch, expected, registry), [wheel])
            self.assertEqual((registry / wheel).read_bytes(), (source / wheel).read_bytes())
            self.assertEqual(replay(source, COMMIT, batch, expected, registry), [])
            with (source / sdist).open("ab") as stream:
                stream.write(b"changed")
            with self.assertRaisesRegex(ValueError, "artifact bytes"):
                replay(source, COMMIT, batch, expected, registry)
            (source / sdist).unlink()
            with self.assertRaisesRegex(ValueError, "Expected exactly"):
                inventory(source, COMMIT, batch)
