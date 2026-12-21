"""Validate and collect one main-commit video build for the release coordinator."""

import argparse
import hashlib
import json
import re
import shutil
import subprocess
import tarfile
import tomllib
from email import message_from_bytes
from pathlib import Path
from zipfile import ZipFile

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


def read_crate_file(archive: tarfile.TarFile, name: str) -> bytes:
    """Reject missing, duplicate and non-file entries before reading package metadata."""
    matches = [member for member in archive if member.name == name]
    if len(matches) != 1 or not matches[0].isfile():
        raise ValueError(f"Expected one regular {name}")
    stream = archive.extractfile(matches[0])
    if stream is None:
        raise ValueError(f"Cannot read {name}")
    return stream.read()


def check_crate(path: Path, commit: str, version: str) -> None:
    """Require both the approved package identity and the clean source commit."""
    with tarfile.open(path, "r:gz") as archive:
        check_version(read_crate_file(archive, f"{path.stem}/Cargo.toml"), version)
        source = json.loads(read_crate_file(archive, f"{path.stem}/.cargo_vcs_info.json"))
    if source["git"]["sha1"] != commit or source["git"].get("dirty") or source["path_in_vcs"] != "video":
        raise ValueError(f"Unexpected crate source: {source}")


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


def stage(source: Path, output: Path, commit: str, version: str) -> None:
    """Require exactly one package in each run artifact and emit a deterministic manifest."""
    stem = f"nominal_video-{version}"
    crate = source / "video-input-crate" / f"{stem}.crate"
    wheels = {source / f"video-input-{tag}" / f"{stem}-cp311-abi3-{tag}.whl": tag for tag in PLATFORMS}
    packages = {crate, *wheels}
    expected = packages | {path.with_name("source.json") for path in packages}
    actual = {path for path in source.rglob("*") if not path.is_dir()}
    if actual != expected:
        raise ValueError(f"Missing {expected - actual}, unexpected {actual - expected}")
    files = [
        {"name": path.name, "sha256": verify_receipt(path, commit), "size": path.stat().st_size}
        for path in sorted(packages)
    ]
    check_crate(crate, commit, version)
    for wheel, platform in wheels.items():
        check_wheel(wheel, version, platform)

    output.mkdir()
    for path in packages:
        shutil.copyfile(path, output / path.name)
    manifest = {"commit": commit, "version": version, "files": files}
    (output / "manifest.json").write_bytes(json.dumps(manifest, separators=(",", ":")).encode())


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
        if args.command == "collect":
            stage(Path("incoming"), Path("bundle"), args.commit, args.version)
