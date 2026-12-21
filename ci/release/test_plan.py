import json
import subprocess
import tempfile
import unittest
from contextlib import chdir
from pathlib import Path
from unittest.mock import patch

from plan import GROUPS, Package, accepts, plan, proposals, python_requirements


class ReleasePlanTests(unittest.TestCase):
    def setUp(self) -> None:
        self.packages = {
            "crates.io/nominal-streaming": Package("0.12.1", set()),
            "crates.io/nominal": Package("0.8.2", {("crates.io/nominal-streaming", "^0.12.1")}),
            "crates.io/nominal-cli": Package("0.8.2", {("crates.io/nominal", "^0.8.2")}),
            "crates.io/nominal_video": Package("0.2.3", set()),
            "pypi/nominal-streaming": Package("0.12.1", {("crates.io/nominal-streaming", "^0.12.1")}, "0.12.1"),
            "pypi/nominal-video": Package("0.2.3", set(), "0.2.2"),
            "pypi/nominal": Package(
                "1.192.1",
                {
                    ("pypi/nominal-streaming", "==0.12.1"),
                    ("pypi/nominal-video", "==0.2.2"),
                    ("pypi/nominal-ibis", ">=0.1"),
                },
            ),
            "pypi/nominal-ibis": Package("0.1.4", {("pypi/nominal", ">=1.168")}),
        }

    def test_combined_adoption(self) -> None:
        """Order each SDK after its own providers and surface unresolved adoption work."""
        selected = {
            "pypi/nominal": "1.193.0",
            "crates.io/nominal": "0.8.3",
            "crates.io/nominal-cli": "0.8.3",
            "crates.io/nominal-streaming": "0.12.2",
            "pypi/nominal-streaming": "0.12.2",
            "crates.io/nominal_video": "0.2.4",
            "pypi/nominal-video": "0.2.4",
        }
        lines = plan(self.packages, selected)
        self.assertEqual(lines, plan(self.packages, dict(reversed(selected.items()))))
        builds = [line.split()[1] for line in lines if line.startswith("BUILD")]
        self.assertEqual(len(builds), 7)
        self.assertLess(builds.index("crates.io/nominal-streaming"), builds.index("crates.io/nominal"))
        self.assertLess(builds.index("crates.io/nominal"), builds.index("crates.io/nominal-cli"))
        self.assertIn("BUILD pypi/nominal 1.193.0 (after pypi/nominal-streaming, pypi/nominal-video)", lines)
        self.assertIn("PENDING pypi/nominal needs pypi/nominal-video ==0.2.2 -> ==0.2.4 and uv.lock", lines)
        self.assertIn("TEST ONLY pypi/nominal-ibis", lines)

    def test_streaming_only(self) -> None:
        """Both SDKs and the CLI exercise a streaming fix without shipping unrelated releases."""
        lines = plan(self.packages, {"pypi/nominal-streaming": "0.12.2", "crates.io/nominal-streaming": "0.12.2"})
        self.assertEqual(
            lines,
            [
                "BUILD crates.io/nominal-streaming 0.12.2",
                "BUILD pypi/nominal-streaming 0.12.2",
                "TEST ONLY crates.io/nominal",
                "TEST ONLY crates.io/nominal-cli",
                "TEST ONLY pypi/nominal",
                "TEST ONLY pypi/nominal-ibis",
            ],
        )

    def test_independent_python_releases(self) -> None:
        """Use the locked video wheel and allow reciprocal ranges that already resolve."""
        sdk = {"pypi/nominal": "1.193.0"}
        ibis = {"pypi/nominal-ibis": "0.1.5"}
        self.assertEqual(plan(self.packages, sdk), ["BUILD pypi/nominal 1.193.0", "TEST ONLY pypi/nominal-ibis"])
        self.assertEqual(plan(self.packages, ibis), ["BUILD pypi/nominal-ibis 0.1.5", "TEST ONLY pypi/nominal"])
        self.assertEqual(len(plan(self.packages, sdk | ibis)), 2)

    def test_new_extension(self) -> None:
        """Include a new extension and its consumer even when the extra is for another platform."""
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            (path / "pyproject.toml").write_text(
                '[project]\nname = "nominal"\n[project.optional-dependencies]\n'
                """parquet = ["nominal_parquet>=0.1.0; sys_platform == 'win32'"]"""
            )
            name, requires = python_requirements(path)
        self.packages[name] = Package("1.192.1", requires)
        self.packages["pypi/nominal-parquet"] = Package("0.1.0", {("pypi/nominal", ">=1.190")})
        lines = plan(self.packages, {"pypi/nominal-parquet": "0.1.1"})
        self.assertIn("BUILD pypi/nominal-parquet 0.1.1", lines)
        self.assertIn("TEST ONLY pypi/nominal", lines)

    def test_release_cycle(self) -> None:
        """Block two packages that each require the other's unpublished version."""
        self.packages["pypi/nominal"] = Package("1.192.1", {("pypi/nominal-ibis", ">=0.1.5")})
        self.packages["pypi/nominal-ibis"] = Package("0.1.4", {("pypi/nominal", ">=1.193")})
        sdk = {"pypi/nominal": "1.193.0"}
        with self.assertRaisesRegex(ValueError, "needs pypi/nominal-ibis"):
            plan(self.packages, sdk)
        with self.assertRaisesRegex(ValueError, "Release cycle"):
            plan(self.packages, sdk | {"pypi/nominal-ibis": "0.1.5"})

    def test_cargo_caret_ranges(self) -> None:
        """Keep the first nonzero component fixed and honor the full lower bound."""
        for requirement, allowed, excluded in (
            ("^1.2.3", "1.9.0", "2.0.0"),
            ("^0.2.3", "0.2.4", "0.3.0"),
            ("^0.0.3", "0.0.3", "0.0.4"),
            ("^0.0.0", "0.0.0", "0.0.1"),
            ("^0.12.1", "0.12.2", "0.12.0"),
        ):
            with self.subTest(requirement=requirement):
                self.assertTrue(accepts("crates.io/example", requirement, allowed))
                self.assertFalse(accepts("crates.io/example", requirement, excluded))
        for requirement in ("^0.12", "~1.0.1", "^0.12.2-rc.1"):
            with self.subTest(requirement=requirement), self.assertRaises(ValueError):
                accepts("crates.io/example", requirement, "0.12.2")

    def test_incompatible_crate(self) -> None:
        """A new minor streaming version is outside the Rust SDK's current caret range."""
        with self.assertRaisesRegex(ValueError, "needs crates.io/nominal-streaming"):
            plan(self.packages, {"crates.io/nominal": "0.8.3", "crates.io/nominal-streaming": "0.13.0"})

    def test_wheel_build_requirement(self) -> None:
        """The binding must build against the proposed local crate even without a Rust SDK release."""
        with self.assertRaisesRegex(ValueError, r"pypi/nominal-streaming needs crates.io/nominal-streaming"):
            plan(self.packages, {"crates.io/nominal-streaming": "0.13.0", "pypi/nominal-streaming": "0.13.0"})

    def test_release_please_history(self) -> None:
        """Let Release Please choose versions from real tags, including mixed and maintenance commits."""

        def git(*args: str) -> str:
            return subprocess.check_output(["git", *args], text=True).strip()

        def commit(message: str, *files: str) -> None:
            for file in files:
                path = Path(file)
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(message)
            git("add", ".")
            git(
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.com",
                "commit",
                "--no-gpg-sign",
                "-qm",
                message,
                "--allow-empty",
            )

        with tempfile.TemporaryDirectory() as directory, chdir(directory):
            git("init", "-q")
            config = {
                ".": {"release-type": "python"},
                "python/packages/nominal-ibis": {"component": "nominal-ibis", "release-type": "python"},
            }
            Path("release-please-config.json").write_text(json.dumps({"packages": config}))
            Path(".release-please-manifest.json").write_text(
                json.dumps({".": "1.192.1", "python/packages/nominal-ibis": "0.1.4"})
            )
            commit("chore: import packages")
            git("tag", "v1.192.1")
            git("tag", "nominal-ibis-v0.1.4")
            base = git("rev-parse", "HEAD")
            commit("fix: lock maintenance", "uv.lock")
            commit("fix: empty")
            with patch.dict(GROUPS, {name: {**entry, "sha": base} for name, entry in GROUPS.items()}):
                self.assertEqual(proposals(self.packages), {})
                commit("fix: writer retries", "streaming/lib.rs", "Cargo.lock")
                commit("feat: select fields", "python/packages/nominal-ibis/adapter.py")
                commit("fix: sender", "video/tests/café.json", "rust/client/nominal/src/lib.rs")
                selected = proposals(self.packages)
            self.assertEqual(
                selected,
                {
                    "pypi/nominal-streaming": "0.12.2",
                    "crates.io/nominal-streaming": "0.12.2",
                    "pypi/nominal-video": "0.2.4",
                    "crates.io/nominal_video": "0.2.4",
                    "crates.io/nominal": "0.8.3",
                    "crates.io/nominal-cli": "0.8.3",
                    "pypi/nominal-ibis": "0.2.0",
                },
            )
