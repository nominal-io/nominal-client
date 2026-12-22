"""Validate and collect one main-commit video build for the release coordinator."""

import argparse
import hashlib
import json
import re
import shutil
import subprocess
import tomllib
from email import message_from_bytes
from pathlib import Path
from zipfile import ZipFile

from release.crates_io import Crate, verify_crates

PLATFORMS = ("manylinux_2_35_x86_64", "manylinux_2_35_aarch64", "macosx_15_0_arm64", "win_amd64")
MANIFEST = Path(__file__).resolve().parents[1] / "video/Cargo.toml"


def check_version(manifest: bytes, version: str) -> None:
    """Apply the same identity check to the checkout and the normalized Cargo archive."""
    package = tomllib.loads(manifest.decode())["package"]
    if (
        package["name"] != "nominal_video"
        or package["version"] != version
        or not re.fullmatch(r"\d+\.\d+\.\d+", version)
    ):
        raise ValueError(f"Expected nominal_video {version}, found {package['name']} {package['version']}")


def check_wheel(path: Path, version: str, platform: str) -> None:
    """Check the distribution identity and tag independently of the artifact filename."""
    metadata = f"nominal_video-{version}.dist-info"
    with ZipFile(path) as wheel:
        identity = sorted(
            name for name in wheel.namelist() if name.endswith((".dist-info/METADATA", ".dist-info/WHEEL"))
        )
        if identity != [f"{metadata}/METADATA", f"{metadata}/WHEEL"]:
            raise ValueError(f"Ambiguous or missing wheel metadata in {path}")
        project = message_from_bytes(wheel.read(f"{metadata}/METADATA"))
        tags = message_from_bytes(wheel.read(f"{metadata}/WHEEL")).get_all("Tag")
    if (
        project.get_all("Name") != ["nominal-video"]
        or project.get_all("Version") != [version]
        or tags != [f"cp311-abi3-{platform}"]
    ):
        raise ValueError(f"Unexpected wheel metadata in {path}")


def receipt(path: Path, commit: str) -> dict[str, str]:
    """Bind the producer's bytes to its checkout before artifact transfer."""
    with path.open("rb") as stream:
        return {"commit": commit, "sha256": hashlib.file_digest(stream, "sha256").hexdigest()}


def verify_receipt(path: Path, commit: str) -> str:
    """Check the same producer receipt before Linux installation and final collection."""
    record = receipt(path, commit)
    if json.loads(path.with_name("source.json").read_text()) != record:
        raise ValueError(f"Wrong commit or digest for {path}")
    return record["sha256"]


def package_names(version: str) -> dict[str, str]:
    """Preserve the manifest order of the original producer directories."""
    stem = f"nominal_video-{version}"
    return {"crate": f"{stem}.crate", **{tag: f"{stem}-cp311-abi3-{tag}.whl" for tag in sorted(PLATFORMS)}}


def check_packages(packages: dict[str, Path], commit: str, version: str, digests: dict[str, str]) -> None:
    crate = packages["crate"]
    key = "crates.io/nominal_video"
    approved = Crate(version, "video", crate.stat().st_size, digests["crate"], frozenset())
    verify_crates(commit, {key: approved}, {key: crate.read_bytes()})
    for tag in PLATFORMS:
        check_wheel(packages[tag], version, tag)


def manifest_bytes(packages: dict[str, Path], commit: str, version: str, digests: dict[str, str]) -> bytes:
    files = [{"name": path.name, "sha256": digests[tag], "size": path.stat().st_size} for tag, path in packages.items()]
    return json.dumps({"commit": commit, "version": version, "files": files}, separators=(",", ":")).encode()


def verify_bundle(directory: Path, commit: str, version: str, digest: str) -> None:
    """Reconstruct the exact inventory without trusting filenames from the downloaded manifest."""
    packages = {tag: directory / name for tag, name in package_names(version).items()}
    manifest = directory / "manifest.json"
    expected = {*packages.values(), manifest}
    if set(directory.iterdir()) != expected or any(p.is_symlink() or not p.is_file() for p in expected):
        raise ValueError("Expected one manifest, one video crate and four platform wheels")
    raw = manifest.read_bytes()
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError("Unexpected manifest digest")
    digests = {tag: receipt(path, commit)["sha256"] for tag, path in packages.items()}
    if raw != manifest_bytes(packages, commit, version, digests):
        raise ValueError("Bundle does not match the approved manifest")
    check_packages(packages, commit, version, digests)


def stage(source: Path, output: Path, commit: str, version: str) -> None:
    """Require exactly one package in each run artifact and emit a deterministic manifest."""
    packages = {tag: source / f"video-input-{tag}" / name for tag, name in package_names(version).items()}
    expected = {*packages.values(), *(path.with_name("source.json") for path in packages.values())}
    actual = {path for path in source.rglob("*") if not path.is_dir()}
    if actual != expected:
        raise ValueError(f"Missing {expected - actual}, unexpected {actual - expected}")
    digests = {tag: verify_receipt(path, commit) for tag, path in packages.items()}
    check_packages(packages, commit, version, digests)
    output.mkdir()
    for path in packages.values():
        shutil.copyfile(path, output / path.name)
    (output / "manifest.json").write_bytes(manifest_bytes(packages, commit, version, digests))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    check = commands.add_parser("check")
    check.add_argument("--version", required=True)
    for command in ("record", "verify"):
        commands.add_parser(command).add_argument("package", type=Path)
    collect = commands.add_parser("collect")
    collect.add_argument("commit")
    collect.add_argument("--version", required=True)
    replay = commands.add_parser("verify-bundle")
    replay.add_argument("commit")
    replay.add_argument("--version", required=True)
    replay.add_argument("--sha256", required=True)
    replay.add_argument("directory", type=Path)
    args = parser.parse_args()
    if args.command in {"record", "verify"}:
        # Stamp the actual producer checkout independently of the coordinator's expected revision.
        head = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
        if args.command == "record":
            args.package.with_name("source.json").write_text(json.dumps(receipt(args.package, head)))
        else:
            verify_receipt(args.package, head)
    else:
        check_version(MANIFEST.read_bytes(), args.version)
        if args.command == "verify-bundle":
            verify_bundle(args.directory, args.commit, args.version, args.sha256)
        elif args.command == "collect":
            stage(Path("incoming"), Path("bundle"), args.commit, args.version)
