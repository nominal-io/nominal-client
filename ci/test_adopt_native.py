"""Test native release adoption without contacting a registry or updating the checkout."""

import io
import json
import subprocess
import tempfile
import unittest
from contextlib import chdir
from unittest.mock import patch

from release.adopt_native import BINDINGS, LOCK, PROJECT, adopt, published

SDK = """[project]
dependencies = ["nominal-streaming==0.12.1; sys_platform == 'linux'"]
[project.optional-dependencies]
video = ["nominal-video==0.2.2; platform_machine == 'arm64'"]
"""


def lockfile(streaming: str, video: str) -> str:
    """Model a public lock with one supported target per package."""
    return "".join(
        f'''[[package]]
name = "nominal-{key}"
version = "{version}"
source = {{registry = "https://pypi.org/simple"}}
wheels = [{{url = "https://example.org/nominal_{key}-{version}-cp311-abi3-{platform}.whl", hash = "sha256:abc"}}]
'''
        for key, version, platform in (("streaming", streaming, "linux_x86_64"), ("video", video, "macosx_15_0_arm64"))
    )


class AdoptionTests(unittest.TestCase):
    def setUp(self) -> None:
        """Start with two released pins and newer binding versions."""
        self.enterContext(chdir(self.enterContext(tempfile.TemporaryDirectory())))
        PROJECT.write_text(SDK)
        LOCK.write_text(lockfile("0.12.1", "0.2.2"))
        for key, version in (("streaming", "0.12.3"), ("video", "0.2.3")):
            BINDINGS[key].mkdir(parents=True)
            (BINDINGS[key] / "Cargo.toml").write_text(f'[package]\nversion = "{version}"\n')

    def test_batch(self) -> None:
        """Multiple native patches take one lock update, preserving markers and optional extras."""
        stream = {"nominal_streaming-0.12.3-cp311-abi3-linux_x86_64.whl": "sha256:abc"}
        video = {"nominal_video-0.2.3-cp311-abi3-macosx_15_0_arm64.whl": "sha256:abc"}
        with (
            patch("release.adopt_native.published", side_effect=[stream, video]),
            patch("subprocess.run", side_effect=lambda *a, **kw: LOCK.write_text(lockfile("0.12.3", "0.2.3"))) as run,
        ):
            adopt(None)
            adopt(None)
        self.assertEqual(PROJECT.read_text(), SDK.replace("0.12.1", "0.12.3").replace("0.2.2", "0.2.3"))
        run.assert_called_once()

    def test_explicit_minor(self) -> None:
        """Defer a minor bump until a maintainer selects that binding, leaving the other pin alone."""
        (BINDINGS["video"] / "Cargo.toml").write_text('[package]\nversion = "0.3.0"\n')
        video = {"nominal_video-0.3.0-cp311-abi3-macosx_15_0_arm64.whl": "sha256:abc"}
        with (
            patch("release.adopt_native.published", side_effect=[{}, video]),
            patch("subprocess.run", side_effect=lambda *a, **kw: LOCK.write_text(lockfile("0.12.1", "0.3.0"))),
        ):
            adopt(None)
            self.assertEqual(PROJECT.read_text(), SDK)
            adopt("video")
        self.assertEqual(PROJECT.read_text(), SDK.replace("0.2.2", "0.3.0"))

    def test_partial_release(self) -> None:
        """A yanked wheel or missing streaming crate prevents adoption."""
        wheel = {"filename": "nominal_streaming-0.12.3-cp311-abi3-win_amd64.whl", "yanked": True}
        with patch(
            "release.adopt_native.urlopen",
            side_effect=[
                io.BytesIO(b'{"vers":"0.12.3","yanked":true}'),
                io.BytesIO(b'{"vers":"0.12.3","yanked":false}'),
                io.BytesIO(json.dumps({"urls": [wheel]}).encode()),
            ],
        ):
            for _ in range(2):
                self.assertFalse(published("nominal-streaming", "0.12.3", {"win_amd64"}))

    def test_no_downgrade(self) -> None:
        """Refuse an explicit request from an older checkout."""
        (BINDINGS["video"] / "Cargo.toml").write_text('[package]\nversion = "0.2.1"\n')
        with self.assertRaisesRegex(ValueError, "downgrade"):
            adopt("video")

    def test_rollback(self) -> None:
        """A failed lock or digest mismatch must restore both files."""
        wheels = {"nominal_video-0.2.3-cp311-abi3-macosx_15_0_arm64.whl": "sha256:other"}
        with patch("release.adopt_native.published", return_value=wheels):
            with patch("subprocess.run", side_effect=subprocess.CalledProcessError(1, "uv")):
                with self.assertRaises(subprocess.CalledProcessError):
                    adopt("video")
            self.assertEqual(PROJECT.read_text(), SDK)
            with patch("subprocess.run", side_effect=lambda *a, **kw: LOCK.write_text(lockfile("0.12.1", "0.2.3"))):
                with self.assertRaisesRegex(ValueError, "disagree"):
                    adopt("video")
        self.assertEqual(PROJECT.read_text(), SDK)
        self.assertEqual(LOCK.read_text(), lockfile("0.12.1", "0.2.2"))
