"""Check release artifacts and replay them against a local, file-backed registry."""

import hashlib
import json
import os
import shutil
import sys
import tarfile
import tomllib
from email import message_from_bytes
from pathlib import Path
from zipfile import ZipFile

from video_package import PLATFORMS

PYTHON = {
    ".": "nominal",
    "python/packages/nominal-ibis": "nominal-ibis",
    "python/packages/nominal-tdms": "nominal-tdms",
}
STREAMING = (
    "macosx_11_0_arm64",
    "win_amd64",
    *(f"manylinux_2_17_{arch}.manylinux2014_{arch}" for arch in ("aarch64", "armv7l", "x86_64")),
    *(f"musllinux_1_2_{arch}" for arch in ("aarch64", "armv7l", "x86_64")),
)
CLI = (
    "x86_64-unknown-linux-gnu.tar.gz",
    "aarch64-unknown-linux-gnu.tar.gz",
    "x86_64-apple-darwin.tar.gz",
    "aarch64-apple-darwin.tar.gz",
    "x86_64-pc-windows-msvc.zip",
)


def packages(batch: dict[str, str]) -> list[str]:
    """Require complete groups and order providers before consumers."""
    files = []
    if version := batch.get("streaming"):
        files.append(f"nominal-streaming-{version}.crate")
        files.extend(f"nominal_streaming-{version}-cp311-abi3-{tag}.whl" for tag in STREAMING)
    if version := batch.get("video"):
        files.append(f"nominal_video-{version}.crate")
        files.extend(f"nominal_video-{version}-cp311-abi3-{tag}.whl" for tag in PLATFORMS)
    if version := batch.get("rust/client"):
        files.extend([f"nominal-{version}.crate", f"nominal-cli-{version}.crate"])
        files.extend(f"nomctl-v{version}-{target}" for target in CLI)
    for path, name in PYTHON.items():
        if version := batch.get(path):
            stem = f"{name.replace('-', '_')}-{version}"
            files.extend([f"{stem}-py3-none-any.whl", f"{stem}.tar.gz"])
    if version := batch.get("."):
        bundle = f"nominal-{version}-win-64-py3.12.tar.gz"
        files.extend([bundle, bundle + ".sha256"])
    if not files or batch.keys() - PYTHON.keys() - {"streaming", "video", "rust/client"}:
        raise ValueError("Empty or unsupported batch")
    return files


def check_jobs(batch: dict[str, str], results: dict[str, str]) -> None:
    """A skipped producer is valid only when its group is absent."""
    required = {
        "batch": True,
        "python": bool(PYTHON.keys() & batch.keys()),
        "crates": "streaming" in batch or "rust/client" in batch,
        "cli": "rust/client" in batch,
        "streaming": "streaming" in batch,
        "video": "video" in batch,
        "conda": "." in batch,
    }
    expected = {name: "success" if selected else "skipped" for name, selected in required.items()}
    if results != expected:
        raise ValueError(f"Expected {expected}, got {results}")


def selection(batch: dict[str, str]) -> None:
    """Check the source versions before spending runners on platform builds."""
    if ("streaming" in batch and "rust/client" not in batch) or (
        batch.keys() & {"streaming", "video"} and "." not in batch
    ):
        raise ValueError("Missing SDK adoption of a native release")
    native = json.loads(Path("ci/release/native.json").read_text())
    for path, version in batch.items():
        if path in PYTHON:
            project = tomllib.loads((Path(path) / "pyproject.toml").read_text())["project"]
            if (project["name"], project["version"]) != (PYTHON[path], version):
                raise ValueError(f"Unexpected project in {path}")
        else:
            for manifest in native[path]["manifests"]:
                if tomllib.loads((Path(path) / manifest).read_text())["package"]["version"] != version:
                    raise ValueError(f"Unexpected version in {path}/{manifest}")
    print("python=" + " ".join(name for path, name in PYTHON.items() if path in batch))
    lock = tomllib.loads(Path("uv.lock").read_text())
    (maturin,) = [p["version"] for p in lock["package"] if p["name"] == "maturin"]
    print("maturin=v" + maturin)


def check_crates(directory: Path, commit: str, batch: dict[str, str]) -> None:
    """Verify co-released siblings against the hashes in the packaged lockfiles."""
    from release.crates_io import Crate, verify_crates

    dependencies = tomllib.loads(Path("Cargo.toml").read_text())["workspace"]["dependencies"]
    crates = {}
    archives = {}
    for group, name, dependency in (
        ("streaming", "nominal-streaming", None),
        ("rust/client", "nominal", "nominal-streaming"),
        ("rust/client", "nominal-cli", "nominal"),
    ):
        if group not in batch:
            continue
        version = batch[group]
        path = directory / f"{name}-{version}.crate"
        requires = set()
        if dependency:
            pin = dependencies[dependency]["version"]
            requires.add(("crates.io/" + dependency, pin if pin.startswith("=") else "^" + pin.lstrip("^")))
        key = "crates.io/" + name
        archives[key] = path.read_bytes()
        crates[key] = Crate(version, f"{group}/{name}", path.stat().st_size, digest(path), frozenset(requires))
    verify_crates(commit, crates, archives)


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def inventory(directory: Path, commit: str, batch: dict[str, str]) -> bytes:
    """Reconstruct the inventory on both sides of the artifact transfer."""
    names = packages(batch)
    if {p.name for p in directory.iterdir()} != set(names):
        raise ValueError(f"Expected exactly {names} in {directory}")
    files: dict[str, str] = {}
    for name in names:
        path = directory / name
        if path.is_symlink() or not path.is_file():
            raise ValueError(f"Expected a regular file: {name}")
        if name.endswith(".whl"):
            project, version, *_ = name.split("-")
            with ZipFile(path) as wheel:
                metadata = [p for p in wheel.namelist() if p.endswith(".dist-info/METADATA")]
                if metadata != [f"{project}-{version}.dist-info/METADATA"]:
                    raise ValueError(f"Unexpected wheel metadata in {name}")
                info = message_from_bytes(wheel.read(metadata[0]))
                if info.get_all("Name") != [project.replace("_", "-")] or info.get_all("Version") != [version]:
                    raise ValueError(f"Wrong distribution in {name}")
        elif name.endswith(".tar.gz") and name.startswith("nominal") and "-win-64-" not in name:
            stem = name.removesuffix(".tar.gz")
            with tarfile.open(path, "r:gz") as archive:
                stream = archive.extractfile(f"{stem}/PKG-INFO")
                if stream is None:
                    raise ValueError(f"Missing package metadata in {name}")
                info = message_from_bytes(stream.read())
                project, version = stem.split("-")
                if info.get_all("Name") != [project.replace("_", "-")] or info.get_all("Version") != [version]:
                    raise ValueError(f"Wrong distribution in {name}")
        elif name.endswith(".sha256"):
            bundle = name.removesuffix(".sha256")
            if path.read_text().split() != [files[bundle], bundle]:
                raise ValueError("Conda bundle checksum mismatch")
        files[name] = digest(path)
    return json.dumps({"commit": commit, "versions": batch, "files": files}, sort_keys=True).encode()


def replay(directory: Path, commit: str, batch: dict[str, str], expected: str, registry: Path) -> list[str]:
    """Only a local directory can receive bytes. Check every conflict before copying anything."""
    if hashlib.sha256(inventory(directory, commit, batch)).hexdigest() != expected:
        raise ValueError("Wrong source, versions or artifact bytes")
    registry.mkdir(exist_ok=True)
    missing = []
    for name in packages(batch):
        target = registry / name
        if not target.exists():
            missing.append(name)
        elif digest(target) != digest(directory / name):
            raise ValueError(f"Conflicting registry file: {name}")
    for name in missing:
        with (directory / name).open("rb") as source, (registry / name).open("xb") as destination:
            shutil.copyfileobj(source, destination)
    return missing


if __name__ == "__main__":
    batch = json.loads(os.environ["BATCH"])
    commit = os.environ["GITHUB_SHA"]
    directory = Path("bundle/dist")
    command = sys.argv[1]
    if command == "select":
        selection(batch)
    elif command == "collect":
        check_jobs(batch, {job: data["result"] for job, data in json.loads(os.environ["NEEDS"]).items()})
        directory.mkdir(parents=True)
        for path in Path("incoming").glob("*/*"):
            if path.parent.name == "video" and path.name == "manifest.json":
                continue  # Already verified by video_package.py.
            if (directory / path.name).exists():
                raise ValueError(f"Duplicate package: {path.name}")
            path.rename(directory / path.name)
        manifest = inventory(directory, commit, batch)
        if "streaming" in batch or "rust/client" in batch:
            check_crates(directory, commit, batch)
        Path("bundle/manifest.json").write_bytes(manifest)
        with Path(os.environ["GITHUB_OUTPUT"]).open("a") as output:
            print("sha256=" + hashlib.sha256(manifest).hexdigest(), file=output)
    elif command in {"verify", "replay"}:
        expected = os.environ["SHA256"]
        if digest(Path("bundle/manifest.json")) != expected:
            raise ValueError("Wrong inventory digest")
        if command == "verify":
            if hashlib.sha256(inventory(directory, commit, batch)).hexdigest() != expected:
                raise ValueError("Wrong source, versions or artifact bytes")
            sys.exit(0)
        registry = Path(os.environ["RUNNER_TEMP"]) / "mock-registry"
        registry.mkdir()
        # Model an earlier attempt that completed the first file before disconnecting.
        shutil.copyfile(directory / packages(batch)[0], registry / packages(batch)[0])
        copied = replay(directory, commit, batch, expected, registry)
        if len(copied) != len(packages(batch)) - 1 or replay(directory, commit, batch, expected, registry):
            raise ValueError("Expected a missing-only retry and then a no-op")
        print(f"Recovered {len(copied)} missing files. All {len(packages(batch))} now match.")
    else:
        raise ValueError(command)
