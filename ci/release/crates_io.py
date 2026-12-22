"""Verify a complete batch of staged Cargo archives without a checkout or registry access."""

import gzip
import hashlib
import io
import json
import re
import tarfile
import tomllib
import zlib
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import TypedDict

# Release groups also contain wheel-only bindings. Recognize public crates even
# when a consumer ships without its upstream in this batch.
PUBLIC_CRATES = frozenset(
    {"crates.io/nominal", "crates.io/nominal-cli", "crates.io/nominal-streaming", "crates.io/nominal_video"}
)

INDEX = "registry+https://github.com/rust-lang/crates.io-index"
# Local resource limits for the release verifier, including tar headers and padding.
MAX_EXPANDED = 32 * 1024 * 1024
MAX_MEMBERS = 4096


@dataclass(frozen=True)
class Crate:
    """Trusted inventory entry. Requirements use crates.io/<name> keys."""

    version: str
    path_in_vcs: str
    size: int
    sha256: str
    requires: frozenset[tuple[str, str]]


class PublishMetadata(TypedDict):
    """The four fields read by crates.io alongside the original archive."""

    name: str
    vers: str
    readme: str | None
    readme_file: str | None


@dataclass(frozen=True)
class VerifiedCrate:
    archive: bytes = field(repr=False)
    metadata: PublishMetadata


def _stable_version(text: str) -> tuple[int, int, int]:
    major, minor, patch = map(int, text.split("."))
    if text != f"{major}.{minor}.{patch}" or min(major, minor, patch) < 0:
        raise ValueError(f"Expected a stable X.Y.Z version, got {text!r}")
    return major, minor, patch


def _accepts(requirement: str, version: str) -> bool:
    """The planner writes exact pins. Earlier workspace versions imply caret ranges."""
    if requirement.startswith("="):
        return _stable_version(version) == _stable_version(requirement[1:])
    if not requirement.startswith("^"):
        raise ValueError(f"Unsupported Cargo requirement {requirement!r}")
    minimum = _stable_version(requirement[1:])
    candidate = _stable_version(version)
    # Cargo keeps the first nonzero component fixed. ^0.0.Z admits only 0.0.Z.
    major, minor, _ = minimum
    if major:
        return candidate >= minimum and candidate[0] == major
    if minor:
        return candidate >= minimum and candidate[:2] == minimum[:2]
    return candidate == minimum


def _members(data: bytes, root: str) -> dict[str, bytes]:
    """Bound decompression before tar parsing. Never extract files to disk."""
    with gzip.GzipFile(fileobj=io.BytesIO(data)) as compressed:
        raw = compressed.read(MAX_EXPANDED + 1)
    if len(raw) > MAX_EXPANDED:
        raise ValueError(f"{root} exceeds the expanded archive limit")

    files: dict[str, bytes] = {}
    with tarfile.open(fileobj=io.BytesIO(raw), mode="r:", ignore_zeros=True) as tar:
        for member in tar:
            prefix, _, path = member.name.partition("/")
            if (
                prefix != root
                or "\\" in path
                or any(part in ("", ".", "..") for part in path.split("/"))
                or path in files
                or not member.isfile()
                or member.issparse()
                or member.size < 0
                or len(files) >= MAX_MEMBERS
            ):
                raise ValueError(f"Invalid or duplicate member {member.name!r} in {root}")
            files[path] = raw[member.offset_data : member.offset_data + member.size]
            if len(files[path]) != member.size:
                raise ValueError(f"Truncated member {member.name!r}")
    return files


def _check_manifest(key: str, data: bytes, crate: Crate) -> str | None:
    """Check identity and normalized workspace requirements, then return the declared README path."""
    manifest = tomllib.loads(data.decode())
    package = manifest["package"]
    if "crates.io/" + package["name"] != key or package["version"] != crate.version or "publish" in package:
        raise ValueError(f"Unexpected package identity or publication restriction for {key}")

    # Match the approved workspace dependencies, including renamed and target-specific dependencies.
    requirements = set()
    for section in (manifest, *manifest.get("target", {}).values()):
        for kind in ("dependencies", "build-dependencies"):
            for alias, dep in section.get(kind, {}).items():
                if {"path", "git", "registry", "registry-index"}.intersection(dep):
                    raise ValueError(f"Expected a registry dependency for {alias}")
                name = "crates.io/" + dep.get("package", alias)
                if name in PUBLIC_CRATES:
                    version = dep["version"]
                    if not version.startswith(("^", "=")):
                        version = "^" + version
                    requirements.add((name, version))
    if requirements != crate.requires:
        raise ValueError(f"Packaged dependencies disagree with the workspace for {key}")

    readme = package["readme"]
    if readme is False:
        return None
    if not isinstance(readme, str):
        raise ValueError(f"Invalid README path for {key}")
    return readme


def _check_lock(key: str, data: bytes, batch: Mapping[str, Crate]) -> None:
    """Check every workspace pin, including dependencies already on crates.io."""
    versions: dict[str, str] = {}
    dependencies: dict[str, set[str]] = {}
    for entry in tomllib.loads(data.decode())["package"]:
        name = "crates.io/" + entry["name"]
        if name not in PUBLIC_CRATES:
            continue
        if name in versions:
            raise ValueError(f"{key} has multiple locked versions of {name}")
        versions[name] = entry["version"]
        if name == key:
            if "source" in entry:
                raise ValueError(f"Expected {key} as the lockfile root")
        elif entry.get("source") != INDEX or not re.fullmatch("[0-9a-f]{64}", entry.get("checksum", "")):
            raise ValueError(f"{key} needs a crates.io checksum for {name}")

        if name in batch:
            expected = batch[name]
            if versions[name] != expected.version or (name != key and entry["checksum"] != expected.sha256):
                raise ValueError(f"{key} did not lock the staged bytes of {name}")
            dependencies[name] = {"crates.io/" + dep for dep in entry.get("dependencies", [])}

    if key not in dependencies:
        raise ValueError(f"Missing {key} lockfile root")
    # The CLI lock must also capture the SDK's edge to streaming, even though the CLI never declares it.
    for consumer, direct in dependencies.items():
        for name, requirement in batch[consumer].requires:
            if name not in direct or name not in versions or not _accepts(requirement, versions[name]):
                raise ValueError(f"{key} cannot resolve {consumer}'s dependency {name}")


def _verify(key: str, commit: str, batch: Mapping[str, Crate], archive: bytes) -> VerifiedCrate:
    crate = batch[key]
    if key not in PUBLIC_CRATES:
        raise ValueError(f"Unexpected crate {key}")
    name = key.removeprefix("crates.io/")
    _stable_version(crate.version)
    if (
        not isinstance(archive, bytes)
        or len(archive) != crate.size
        or hashlib.sha256(archive).hexdigest() != crate.sha256
    ):
        raise ValueError(f"Wrong size or digest for {key}")

    files = _members(archive, f"{name}-{crate.version}")
    source = json.loads(files[".cargo_vcs_info.json"])
    if source["git"]["sha1"] != commit or source["git"].get("dirty") or source["path_in_vcs"] != crate.path_in_vcs:
        raise ValueError(f"Wrong source for {key}")

    readme = _check_manifest(key, files["Cargo.toml"], crate)
    _check_lock(key, files["Cargo.lock"], batch)
    return VerifiedCrate(
        archive,
        {
            "name": name,
            "vers": crate.version,
            "readme_file": readme,
            "readme": files[readme].decode() if readme is not None else None,
        },
    )


def verify_crates(
    commit: str, expected: Mapping[str, Crate], archives: Mapping[str, bytes]
) -> dict[str, VerifiedCrate]:
    """Check the entire approved batch before returning any upload metadata.

    Both maps use crates.io/<name> keys. The coordinator must authenticate the
    inventory separately and reject duplicate artifacts before constructing these maps.
    """
    if not re.fullmatch("[0-9a-f]{40}", commit) or not expected or expected.keys() != archives.keys():
        raise ValueError("Expected a full commit and exactly the selected Cargo archives")
    results = {}
    for key in expected:
        try:
            results[key] = _verify(key, commit, expected, archives[key])
        except (KeyError, OSError, tarfile.TarError, zlib.error, EOFError, TypeError, AttributeError) as error:
            raise ValueError(f"Invalid Cargo archive for {key}: {error}") from error
    return results
