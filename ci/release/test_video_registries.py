"""Exercise partial publication and retry decisions without contacting a registry."""

import json
import tempfile
import unittest
from email.message import Message
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError

from release.video_registries import compare, lookup


class RegistryTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.manifest = Path(tmp.name) / "manifest.json"
        self.manifest.write_text(
            json.dumps(
                {
                    "version": "1.2.3",
                    "files": [
                        {"name": "nominal_video-1.2.3.crate", "sha256": "a" * 64},
                        {"name": "linux.whl", "sha256": "b" * 64},
                        {"name": "macos.whl", "sha256": "c" * 64},
                    ],
                }
            )
        )
        self.crate = {"crate": "nominal_video", "num": "1.2.3", "checksum": "a" * 64, "yanked": False}
        self.wheel = {"filename": "linux.whl", "digests": {"sha256": "b" * 64}, "yanked": False}
        self.info = {"name": "nominal-video", "version": "1.2.3"}

    def test_partial_retry(self) -> None:
        """Matching published files survive a partial retry while missing wheels stay pending."""
        cargo = json.dumps({"version": self.crate}).encode()
        pypi = json.dumps({"info": self.info, "urls": [self.wheel]}).encode()
        with patch("release.video_registries.lookup", side_effect=[cargo, pypi]):
            self.assertEqual(
                compare(self.manifest), {"nominal_video-1.2.3.crate": True, "linux.whl": True, "macos.whl": False}
            )

    def test_registry_conflicts(self) -> None:
        """Refuse a mismatched checksum, yanked release or unexpected platform on either side."""
        for changes in ({"checksum": "0" * 64}, {"yanked": True}, {"crate": "other"}):
            cargo = json.dumps({"version": self.crate | changes}).encode()
            with (
                self.subTest(crate=changes),
                patch("release.video_registries.lookup", side_effect=[cargo, None]),
                self.assertRaises(ValueError),
            ):
                compare(self.manifest)
        for wheel_change in ({"digests": {"sha256": "0" * 64}}, {"yanked": True}, {"filename": "extra.whl"}):
            pypi = json.dumps({"info": self.info, "urls": [self.wheel | wheel_change]}).encode()
            with (
                self.subTest(wheel=wheel_change),
                patch("release.video_registries.lookup", side_effect=[None, pypi]),
                self.assertRaises(ValueError),
            ):
                compare(self.manifest)

    def test_registry_unavailable(self) -> None:
        """Only a 404 can mean an unpublished version."""
        url = "https://pypi.org/pypi/nominal-video/1.2.3/json"
        with patch("release.video_registries.urlopen", side_effect=HTTPError(url, 404, "missing", Message(), None)):
            self.assertIsNone(lookup(url))
        with (
            patch("release.video_registries.urlopen", side_effect=HTTPError(url, 503, "unavailable", Message(), None)),
            self.assertRaises(HTTPError),
        ):
            lookup(url)
