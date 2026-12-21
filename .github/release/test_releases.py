import json
import os
import subprocess
import tarfile
import tempfile
import tomllib
import unittest
from pathlib import Path

from groups import release_config
from python_package import python_package
from streaming import check_lock, check_wheels, update_pin

ROOT = Path(__file__).resolve().parents[2]


class ReleaseTests(unittest.TestCase):
    def test_groups_can_move_independently(self) -> None:
        """The owner and its companion move together and leave the other repository in control."""
        template = (ROOT / "release-plz.toml").read_text()
        for enabled, expected in [
            (set(), set()),
            ({"streaming"}, {"nominal-streaming", "py-nominal-streaming"}),
            ({"client"}, {"nominal", "nominal-cli"}),
            ({"client", "streaming"}, {"nominal", "nominal-cli", "nominal-streaming", "py-nominal-streaming"}),
        ]:
            config = tomllib.loads(release_config(template, enabled))
            self.assertFalse(config["workspace"]["release"])
            self.assertEqual({p["name"] for p in config["package"] if p.get("release")}, expected)

    def test_video_keeps_its_existing_publisher(self) -> None:
        """Neither a Rust rehearsal nor an SDK version bump should pick up video-only changes."""
        preview = tomllib.loads((ROOT / "release-plz.toml").read_text())
        video = next(package for package in preview["package"] if package["name"] == "nominal_video")
        self.assertFalse(video["release"])
        self.assertFalse(video["publish"])
        python = json.loads((ROOT / "release-please-config.json").read_text())
        self.assertIn("video", python["packages"]["."]["exclude-paths"])

    def test_python_release_owner(self) -> None:
        """Every release-please package can publish precisely its manifest version."""
        for directory, version in json.loads((ROOT / ".release-please-manifest.json").read_text()).items():
            extension = Path(directory).name
            tag = f"{extension}-v{version}" if extension else f"v{version}"
            self.assertEqual(python_package(tag, verify_version=True), extension or "nominal")
        with self.assertRaises(ValueError):
            python_package("v999.999.999", verify_version=True)

    def test_foreign_tags(self) -> None:
        """Rust tags, unknown extensions and malformed release numbers cannot route to PyPI."""
        for tag in ("nominal-v0.8.0", "streaming-v0.12.0", "other-v1.2.3", "v1.2.3-surprise"):
            with self.subTest(tag=tag), self.assertRaises(ValueError):
                python_package(tag, verify_version=False)

    def test_missing_platform_prevents_adoption(self) -> None:
        """A partial registry response cannot pass the all-platform gate."""
        with self.assertRaisesRegex(ValueError, "musllinux_1_2_armv7l"):
            check_wheels("1.2.3", {"nominal_streaming-1.2.3-cp311-abi3-win_amd64.whl"})

    def test_pin_preserves_marker_and_cannot_regress(self) -> None:
        """A pin update keeps platform restrictions and an older workflow retry cannot undo it."""
        with tempfile.TemporaryDirectory() as directory:
            project = Path(directory, "pyproject.toml")
            line = """    "nominal-streaming==0.9.3; sys_platform=='win32'","""
            project.write_text(line)
            self.assertTrue(update_pin(project, "0.11.0"))
            self.assertFalse(update_pin(project, "0.9.4"))
            self.assertEqual(project.read_text(), line.replace("0.9.3", "0.11.0"))

    def test_installer_follows_rust_releases_across_pages(self) -> None:
        """Install the first available Rust asset even when newer Python releases fill the first page."""
        name = "nomctl-v0.8.1-x86_64-unknown-linux-gnu"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            tool = root / "nomctl"
            tool.write_text("fixture binary")
            with tarfile.open(root / "archive.tar.gz", "w:gz") as archive:
                archive.add(tool, arcname=f"{name}/nomctl")
            newer = {"tag_name": "v2.0.0", "draft": False, "prerelease": False, "assets": []}
            (root / "page1").write_text(json.dumps([newer] * 100))
            released = {**newer, "tag_name": "nominal-v0.8.1", "assets": [{"name": f"{name}.tar.gz"}]}
            (root / "page2").write_text(json.dumps([{**released, "prerelease": True}, released]))
            curl = root / "curl"
            curl.write_text(
                "#!/bin/sh\n"
                'case "$*" in\n'
                '  *"nominal-client/releases?per_page=100&page=1") cat "$FIXTURES/page1";;\n'
                '  *"nominal-client/releases?per_page=100&page=2") cat "$FIXTURES/page2";;\n'
                f'  *"nominal-client/releases/download/nominal-v0.8.1/{name}.tar.gz -o "*) '
                'for destination do :; done; cp "$FIXTURES/archive.tar.gz" "$destination";;\n'
                "  *) exit 1;;\nesac\n"
            )
            curl.chmod(0o755)
            uname = root / "uname"
            uname.write_text('#!/bin/sh\nif [ "$1" = -s ]; then echo Linux; else echo x86_64; fi\n')
            uname.chmod(0o755)
            destination = root / "bin"
            env = {**os.environ, "PATH": f"{root}:{os.environ['PATH']}", "FIXTURES": directory}
            subprocess.run(
                ["sh", ROOT / "rust/client/scripts/install.sh"],
                env={**env, "NOMCTL_INSTALL_DIR": str(destination)},
                check=True,
                capture_output=True,
            )
            self.assertEqual((destination / "nomctl").read_text(), "fixture binary")

    def test_public_lock_matches_complete_distribution(self) -> None:
        """Check the SDK's real external binding entry and supported wheel inventory."""
        packages = tomllib.loads((ROOT / "uv.lock").read_text())["package"]
        version = next(p["version"] for p in packages if p["name"] == "nominal-streaming")
        check_lock(ROOT / "uv.lock", version)
