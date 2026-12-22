"""Test the video staging boundary without native builds or registry access."""

import hashlib
import io
import json
import tarfile
import tempfile
import tomllib
import unittest
from pathlib import Path
from zipfile import ZipFile

from video_package import MANIFEST, PLATFORMS, check_version, receipt, stage, verify_bundle

COMMIT = "a" * 40
VERSION = "1.2.3"
STEM = f"nominal_video-{VERSION}"


class VideoPackageTests(unittest.TestCase):
    def setUp(self) -> None:
        """Construct five separate producer artifacts with real archive metadata."""
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.source = Path(tmp.name) / "incoming"
        self.output = Path(tmp.name) / "bundle"
        self.crate = self.source / "video-input-crate" / f"{STEM}.crate"
        self.crate.parent.mkdir(parents=True)
        self.write_crate(f'[package]\nname = "nominal_video"\nversion = "{VERSION}"\nreadme = false')
        self.packages = [self.crate]
        for platform in PLATFORMS:
            self.packages.append(self.write_wheel(platform))

    def write_wheel(self, platform: str, extra_headers: str = "") -> Path:
        """Create a candidate and record its actual digest even when metadata is invalid."""
        tag = f"cp311-abi3-{platform}"
        wheel = self.source / f"video-input-{platform}" / f"{STEM}-{tag}.whl"
        wheel.parent.mkdir(exist_ok=True)
        with ZipFile(wheel, "w") as archive:
            archive.writestr(f"{STEM}.dist-info/METADATA", f"Name: nominal-video\nVersion: {VERSION}\n{extra_headers}")
            archive.writestr(f"{STEM}.dist-info/WHEEL", f"Tag: {tag}\n")
        wheel.with_name("source.json").write_text(json.dumps(receipt(wheel, COMMIT)))
        return wheel

    def write_crate(self, manifest: str | None) -> None:
        """Produce a matching VCS stamp and digest even for a mislabeled package."""
        files = {".cargo_vcs_info.json": json.dumps({"git": {"sha1": COMMIT}, "path_in_vcs": "video"})}
        files["Cargo.lock"] = f'[[package]]\nname = "nominal_video"\nversion = "{VERSION}"'
        if manifest is not None:
            files["Cargo.toml"] = manifest
        with tarfile.open(self.crate, "w:gz") as archive:
            for name, content in files.items():
                info = tarfile.TarInfo(f"{STEM}/{name}")
                data = content.encode()
                info.size = len(data)
                archive.addfile(info, io.BytesIO(data))
        self.crate.with_name("source.json").write_text(json.dumps(receipt(self.crate, COMMIT)))

    def test_crate_identity(self) -> None:
        """An expected filename, receipt and commit cannot substitute for the packaged identity."""
        for manifest in (
            None,
            f'[package]\nname = "other"\nversion = "{VERSION}"',
            '[package]\nname = "nominal_video"\nversion = "0.0.1"',
        ):
            with self.subTest(manifest=manifest):
                self.write_crate(manifest)
                with self.assertRaises(ValueError):
                    stage(self.source, self.output, COMMIT, VERSION)
                self.assertFalse(self.output.exists())

    def test_planned_version(self) -> None:
        """Preflight rejects a release plan for a different manifest."""
        check_version(MANIFEST.read_bytes(), tomllib.loads(MANIFEST.read_text())["package"]["version"])
        with self.assertRaises(ValueError):
            check_version(MANIFEST.read_bytes(), "999.0.0")
        with self.assertRaises(ValueError):
            check_version(b'[package]\nname = "nominal_video"\nversion = "1.0.0-preview"', "1.0.0-preview")

    def test_bundle(self) -> None:
        """The manifest covers the exact bytes handed to the coordinator."""
        stage(self.source, self.output, COMMIT, VERSION)
        raw = (self.output / "manifest.json").read_bytes()
        # The inline workflow output must hash to the downloaded manifest's digest.
        self.assertEqual(raw, raw.rstrip(b"\r\n"))
        data = json.loads(raw)
        self.assertEqual(data["commit"], COMMIT)
        self.assertEqual(data["version"], VERSION)
        self.assertEqual(len(data["files"]), 5)
        for item, original in zip(data["files"], sorted(self.packages), strict=True):
            content = (self.output / item["name"]).read_bytes()
            self.assertEqual(content, original.read_bytes())
            self.assertEqual(item["sha256"], hashlib.sha256(content).hexdigest())
            self.assertEqual(item["size"], len(content))

    def test_replay(self) -> None:
        """A retry needs the exact original commit, manifest and payloads even for the same version."""
        stage(self.source, self.output, COMMIT, VERSION)
        manifest = self.output / "manifest.json"
        digest = hashlib.sha256(manifest.read_bytes()).hexdigest()
        verify_bundle(self.output, COMMIT, VERSION, digest)
        with self.assertRaisesRegex(ValueError, "manifest digest"):
            verify_bundle(self.output, COMMIT, VERSION, "0" * 64)
        with self.assertRaisesRegex(ValueError, "approved manifest"):
            verify_bundle(self.output, "b" * 40, VERSION, digest)
        for original in self.packages:
            path = self.output / original.name
            data = path.read_bytes()
            path.write_bytes(b"!" + data[1:])
            with self.subTest(file=path.name), self.assertRaisesRegex(ValueError, "approved manifest"):
                verify_bundle(self.output, COMMIT, VERSION, digest)
            path.write_bytes(data)

    def test_replay_inventory(self) -> None:
        """Refuse an extra, missing or substituted target before opening any archives."""
        stage(self.source, self.output, COMMIT, VERSION)
        manifest = self.output / "manifest.json"
        digest = hashlib.sha256(manifest.read_bytes()).hexdigest()
        with self.assertRaisesRegex(ValueError, "four platform"):
            verify_bundle(self.output, COMMIT, "1.2.4", digest)
        extra = self.output / "old.whl"
        extra.touch()
        with self.assertRaisesRegex(ValueError, "four platform"):
            verify_bundle(self.output, COMMIT, VERSION, digest)
        extra.unlink()
        wheel = self.output / self.packages[-1].name
        wheel.unlink()
        with self.assertRaisesRegex(ValueError, "four platform"):
            verify_bundle(self.output, COMMIT, VERSION, digest)

    def test_missing_or_extra(self) -> None:
        """A stale file cannot silently replace a missing platform."""
        wheel = self.packages[-1]
        wheel.rename(wheel.with_suffix(".old"))
        with self.assertRaisesRegex(ValueError, "Missing .*unexpected"):
            stage(self.source, self.output, COMMIT, VERSION)
        self.assertFalse(self.output.exists())

    def test_stale_or_corrupt_wheel(self) -> None:
        """Reject same-version wheels from another revision or damaged in transfer."""
        wheel = self.packages[-1]
        record = wheel.with_name("source.json")
        record.write_text(json.dumps(receipt(wheel, "b" * 40)))
        with self.assertRaisesRegex(ValueError, "commit or digest"):
            stage(self.source, self.output, COMMIT, VERSION)
        record.write_text(json.dumps(receipt(wheel, COMMIT)))
        wheel.write_bytes(b"damaged")
        with self.assertRaisesRegex(ValueError, "commit or digest"):
            stage(self.source, self.output, COMMIT, VERSION)

    def test_mislabeled_crate(self) -> None:
        """Even matching receipts cannot override the commit embedded by Cargo."""
        other = "b" * 40
        for path in self.packages:
            path.with_name("source.json").write_text(json.dumps(receipt(path, other)))
        with self.assertRaisesRegex(ValueError, "Wrong source"):
            stage(self.source, self.output, other, VERSION)

    def test_conflicting_version(self) -> None:
        """A second version header invalidates an otherwise matching distribution."""
        self.write_wheel(PLATFORMS[0], "Version: 9.0.0\n")
        with self.assertRaisesRegex(ValueError, "wheel metadata"):
            stage(self.source, self.output, COMMIT, VERSION)

    def test_extra_distribution(self) -> None:
        """Reject a second distribution even when the first has the expected identity."""
        wheel = self.packages[1]
        with ZipFile(wheel, "a") as archive:
            archive.writestr("other-9.0.0.dist-info/METADATA", "Name: other\nVersion: 9.0.0\n")
        wheel.with_name("source.json").write_text(json.dumps(receipt(wheel, COMMIT)))
        with self.assertRaisesRegex(ValueError, "wheel metadata"):
            stage(self.source, self.output, COMMIT, VERSION)

    def test_mislabeled_wheel(self) -> None:
        """The tag in the archive must agree with the advertised platform."""
        wheel = self.packages[-1]
        wheel.write_bytes(self.packages[-2].read_bytes())
        wheel.with_name("source.json").write_text(json.dumps(receipt(wheel, COMMIT)))
        with self.assertRaisesRegex(ValueError, "wheel metadata"):
            stage(self.source, self.output, COMMIT, VERSION)
