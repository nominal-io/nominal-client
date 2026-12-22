"""Check the coordinator's Rust artifact boundary with in-memory Cargo packages."""

import hashlib
import io
import json
import tarfile
import unittest
from dataclasses import replace
from unittest.mock import patch

from release.crates_io import Crate, _accepts, verify_crates

COMMIT = "a" * 40
VIDEO = "crates.io/nominal_video"
STREAM = "crates.io/nominal-streaming"
SDK = "crates.io/nominal"
CLI = "crates.io/nominal-cli"
VERSION = "0.2.4"
INDEX = "registry+https://github.com/rust-lang/crates.io-index"


def package(
    key: str,
    path: str,
    requires: tuple[str, ...] = (),
    locked: str = "",
    *,
    dependency_version: str = VERSION,
    files: dict[str, str] | None = None,
    extra: tarfile.TarInfo | None = None,
) -> tuple[Crate, bytes]:
    """Record a fresh digest even when a test replaces an archive member."""
    name = key.removeprefix("crates.io/")
    manifest = f'[package]\nname = "{name}"\nversion = "{VERSION}"\nreadme = false\n'
    deps = [dep.removeprefix("crates.io/") for dep in requires]
    for dep in deps:
        manifest += f'[dependencies.{dep}]\nversion = "{dependency_version}"\n'
    members = {
        "Cargo.toml": manifest,
        "Cargo.lock": (
            f'[[package]]\nname = "{name}"\nversion = "{VERSION}"\ndependencies = {json.dumps(deps)}\n{locked}'
        ),
        ".cargo_vcs_info.json": json.dumps({"git": {"sha1": COMMIT}, "path_in_vcs": path}),
        **(files or {}),
    }
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
        for filename, text in members.items():
            data = text.encode()
            entry = tarfile.TarInfo(f"{name}-{VERSION}/{filename}")
            entry.size = len(data)
            archive.addfile(entry, io.BytesIO(data))
        if extra:
            archive.addfile(extra)
    blob = buffer.getvalue()
    requirement = dependency_version if dependency_version.startswith("=") else f"^{dependency_version}"
    requirements = frozenset((dep, requirement) for dep in requires)
    return Crate(VERSION, path, len(blob), hashlib.sha256(blob).hexdigest(), requirements), blob


def locked(name: str, checksum: str, *dependencies: str) -> str:
    return f"""
[[package]]
name = "{name}"
version = "{VERSION}"
source = "{INDEX}"
checksum = "{checksum}"
dependencies = {json.dumps(dependencies)}
"""


class CrateTests(unittest.TestCase):
    def test_video_metadata(self) -> None:
        """Keep the approved bytes together with the exact UTF-8 README."""
        files = {
            "Cargo.toml": f'[package]\nname = "nominal_video"\nversion = "{VERSION}"\nreadme = "README.md"',
            "README.md": "Vidéo\n",
        }
        crate, data = package(VIDEO, "video", files=files)
        verified = verify_crates(COMMIT, {VIDEO: crate}, {VIDEO: data})[VIDEO]
        self.assertIs(verified.archive, data)
        self.assertEqual(
            verified.metadata,
            {"name": "nominal_video", "vers": VERSION, "readme": "Vidéo\n", "readme_file": "README.md"},
        )

    def test_coordinated_release(self) -> None:
        """Check actual transitive edges even when the CLI arrives first."""
        stream, raw = package(STREAM, "streaming")
        upstream = locked("nominal-streaming", stream.sha256)
        sdk, lib = package(SDK, "sdk", (STREAM,), upstream)
        direct = locked("nominal", sdk.sha256, "nominal-streaming")
        cli, binary = package(CLI, "cli", (SDK,), direct + upstream)
        expected = {CLI: cli, STREAM: stream, SDK: sdk}
        archives = {STREAM: raw, SDK: lib, CLI: binary}
        result = verify_crates(COMMIT, expected, archives)
        self.assertIsNone(result[SDK].metadata["readme"])
        self.assertIsNone(result[SDK].metadata["readme_file"])

        for stale in ("", locked("nominal-streaming", "0" * 64)):
            cli, binary = package(CLI, "cli", (SDK,), direct + stale)
            with self.subTest(stale=stale), self.assertRaisesRegex(ValueError, "nominal-streaming"):
                verify_crates(COMMIT, expected | {CLI: cli}, archives | {CLI: binary})

    def test_sdk_only(self) -> None:
        """A released upstream can stay out of a batch that only ships the SDK."""
        sdk, lib = package(SDK, "sdk", (STREAM,), locked("nominal-streaming", "1" * 64))
        self.assertEqual(list(verify_crates(COMMIT, {SDK: sdk}, {SDK: lib})), [SDK])

    def test_released_dependency(self) -> None:
        """An SDK-only release still needs the exact published streaming pin from crates.io."""
        upstream = locked("nominal-streaming", "1" * 64)
        for invalid in (
            "",
            upstream.replace(VERSION, "0.2.5"),
            upstream.replace(INDEX, "other"),
            upstream.replace("1" * 64, ""),
        ):
            sdk, lib = package(SDK, "sdk", (STREAM,), invalid, dependency_version="=" + VERSION)
            with self.subTest(lock=invalid), self.assertRaisesRegex(ValueError, "nominal-streaming"):
                verify_crates(COMMIT, {SDK: sdk}, {SDK: lib})

    def test_wheel_only_binding(self) -> None:
        """A valid Cargo archive for the streaming binding must never enter the crate batch."""
        key = "crates.io/py-nominal-streaming"
        crate, data = package(key, "streaming/py-nominal-streaming")
        with self.assertRaisesRegex(ValueError, "Unexpected crate"):
            verify_crates(COMMIT, {key: crate}, {key: data})

    def test_cargo_caret_ranges(self) -> None:
        """Honor the lower bound and the first nonzero component, including zero-major versions."""
        for requirement, allowed, excluded in (
            ("^1.2.3", "1.9.0", "2.0.0"),
            ("^0.2.3", "0.2.4", "0.3.0"),
            ("^0.0.3", "0.0.3", "0.0.4"),
            ("^0.0.0", "0.0.0", "0.0.1"),
            ("^0.12.1", "0.12.2", "0.12.0"),
        ):
            with self.subTest(requirement=requirement):
                self.assertTrue(_accepts(requirement, allowed))
                self.assertFalse(_accepts(requirement, excluded))
        for requirement in ("^0.12", "~1.0.1", "^0.12.2-rc.1", "^0.01.2", "^-1.0.0"):
            with self.subTest(requirement=requirement), self.assertRaises(ValueError):
                _accepts(requirement, "0.12.2")

    def test_incompatible_staged_version(self) -> None:
        """A correct lock checksum cannot override the SDK's declared streaming range."""
        stream, raw = package(STREAM, "streaming")
        upstream = locked("nominal-streaming", stream.sha256)
        sdk, lib = package(SDK, "sdk", (STREAM,), upstream, dependency_version="0.1.0")
        with self.assertRaisesRegex(ValueError, "cannot resolve"):
            verify_crates(COMMIT, {STREAM: stream, SDK: sdk}, {STREAM: raw, SDK: lib})

    def test_exact_workspace_pin(self) -> None:
        """A coordinated release must lock the exact version written by Release Please."""
        stream, raw = package(STREAM, "streaming")
        upstream = locked("nominal-streaming", stream.sha256)
        sdk, lib = package(SDK, "sdk", (STREAM,), upstream, dependency_version="=" + VERSION)
        verify_crates(COMMIT, {STREAM: stream, SDK: sdk}, {STREAM: raw, SDK: lib})
        sdk, lib = package(SDK, "sdk", (STREAM,), upstream, dependency_version="=0.2.3")
        with self.assertRaisesRegex(ValueError, "cannot resolve"):
            verify_crates(COMMIT, {STREAM: stream, SDK: sdk}, {STREAM: raw, SDK: lib})

    def test_wrong_inventory(self) -> None:
        """Reject a missing, extra, truncated or same-size substituted archive."""
        crate, data = package(VIDEO, "video")
        for files in ({}, {VIDEO: data, CLI: data}, {VIDEO: data[:-1]}, {VIDEO: data[:-1] + b"x"}):
            with self.subTest(keys=list(files)), self.assertRaises(ValueError):
                verify_crates(COMMIT, {VIDEO: crate}, files)

    def test_wrong_approval(self) -> None:
        """Check the revision, workspace path, version and registry against independent inputs."""
        crate, data = package(VIDEO, "video")
        for key, expected in (
            (VIDEO, replace(crate, version="0.2.5")),
            (VIDEO, replace(crate, path_in_vcs="elsewhere")),
            (STREAM, crate),
            ("pypi/nominal-video", crate),
        ):
            with self.subTest(key=key), self.assertRaises(ValueError):
                verify_crates(COMMIT, {key: expected}, {key: data})

    def test_untrusted_contents(self) -> None:
        """A fresh digest cannot excuse a dirty checkout, wrong package, missing README or private crate."""
        manifest = f'[package]\nname = "nominal_video"\nversion = "{VERSION}"\n'
        for files in (
            {".cargo_vcs_info.json": json.dumps({"git": {"sha1": COMMIT, "dirty": True}, "path_in_vcs": "video"})},
            {".cargo_vcs_info.json": json.dumps({"git": {"sha1": "b" * 40}, "path_in_vcs": "video"})},
            {"Cargo.toml": manifest.replace("nominal_video", "other") + "readme = false"},
            {"Cargo.toml": manifest + "readme = false\npublish = false"},
            {"Cargo.toml": manifest + 'readme = "absent.md"'},
        ):
            crate, data = package(VIDEO, "video", files=files)
            with self.subTest(files=files), self.assertRaises(ValueError):
                verify_crates(COMMIT, {VIDEO: crate}, {VIDEO: data})

    def test_invalid_members(self) -> None:
        """Reject duplicate metadata, links and paths outside the crate."""
        prefix = f"nominal_video-{VERSION}/"
        link = tarfile.TarInfo(prefix + "redirect")
        link.type = tarfile.SYMTYPE
        link.linkname = "Cargo.toml"
        for entry in (link, tarfile.TarInfo(prefix + "Cargo.toml"), tarfile.TarInfo(prefix + "../outside")):
            crate, data = package(VIDEO, "video", extra=entry)
            with self.subTest(entry=entry), self.assertRaises(ValueError):
                verify_crates(COMMIT, {VIDEO: crate}, {VIDEO: data})

    def test_expansion_limit(self) -> None:
        """Bound decompression before tar metadata is parsed."""
        crate, data = package(VIDEO, "video")
        with patch("release.crates_io.MAX_EXPANDED", 1024), self.assertRaisesRegex(ValueError, "expanded"):
            verify_crates(COMMIT, {VIDEO: crate}, {VIDEO: data})

    def test_normalized_dependency(self) -> None:
        """Reject changed requirements, residual paths and missing or inconsistent locks."""
        stream, raw = package(STREAM, "streaming")
        upstream = locked("nominal-streaming", stream.sha256)
        manifest = (
            f'[package]\nname = "nominal"\nversion = "{VERSION}"\nreadme = false\n[dependencies.nominal-streaming]\n'
        )
        for requirement in ('version = "0.1.0"', f'version = "{VERSION}"\npath = "../streaming"'):
            sdk, lib = package(SDK, "sdk", (STREAM,), upstream, files={"Cargo.toml": manifest + requirement})
            with self.subTest(requirement=requirement), self.assertRaises(ValueError):
                verify_crates(COMMIT, {STREAM: stream, SDK: sdk}, {STREAM: raw, SDK: lib})
        for bad_lock in ("", upstream + upstream, upstream.replace(INDEX, "other"), upstream.replace(VERSION, "0.2.3")):
            sdk, lib = package(SDK, "sdk", (STREAM,), bad_lock)
            with self.subTest(lock=bad_lock), self.assertRaises(ValueError):
                verify_crates(COMMIT, {STREAM: stream, SDK: sdk}, {STREAM: raw, SDK: lib})
