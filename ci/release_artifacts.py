"""Collect and verify the release artifacts for one commit."""

import hashlib
import json
import os
import subprocess
import sys
import tarfile
import tomllib
from email import message_from_bytes
from pathlib import Path
from zipfile import ZipFile

import video_package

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
        files.extend(video_package.package_names(version).values())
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


def changes(before: dict[str, str], after: dict[str, str]) -> dict[str, str]:
    """Reject removed packages, empty releases and version rollbacks."""
    if before.keys() != after.keys() or before == after:
        raise ValueError("Expected version changes for existing packages")
    batch = {path: version for path, version in after.items() if before[path] != version}
    for path, version in batch.items():
        major, minor, patch = map(int, version.split("."))
        if version != f"{major}.{minor}.{patch}" or min(major, minor, patch) < 0:
            raise ValueError(f"Expected a stable release for {path}")
        if (major, minor, patch) <= tuple(map(int, before[path].split("."))):
            raise ValueError(f"Expected a version increase for {path}")
    return batch


def select(commit: str) -> None:
    """The merged manifest owns selection. PR text can change after review."""
    pr = json.load(sys.stdin)
    repo = "nominal-io/nominal-client"
    if (
        not pr["merged_at"]
        or pr["merge_commit_sha"] != commit
        or pr["base"]["repo"]["full_name"] != repo
        or pr["base"]["ref"] != "main"
        or pr["head"]["repo"]["full_name"] != repo
        or pr["head"]["ref"] != "release-please--branches--main"
        or "autorelease: pending" not in {label["name"] for label in pr["labels"]}
        or subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip() != commit
    ):
        raise ValueError("Expected the merged pending release PR at this main commit")

    native = json.loads(Path("ci/release/native.json").read_text())
    manifest = ".release-please-manifest.json"
    before = json.loads(subprocess.check_output(["git", "show", f"HEAD^:{manifest}"]))
    after = json.loads(Path(manifest).read_text())
    # Until the first native release, the imported version is the baseline.
    for path, group in native.items():
        if path not in before:
            before[path] = group["version"]
            after.setdefault(path, group["version"])
    batch = changes(before, after)
    if ("streaming" in batch and "rust/client" not in batch) or (
        batch.keys() & {"streaming", "video"} and "." not in batch
    ):
        raise ValueError("Missing SDK adoption of a native release")
    for path, version in after.items():
        if path in PYTHON:
            project = tomllib.loads((Path(path) / "pyproject.toml").read_text())["project"]
            if (project["name"], project["version"]) != (PYTHON[path], version):
                raise ValueError(f"Unexpected project in {path}")
        else:
            for manifest in native[path]["manifests"]:
                if tomllib.loads((Path(path) / manifest).read_text())["package"]["version"] != version:
                    raise ValueError(f"Unexpected version in {path}/{manifest}")
    print("batch=" + json.dumps(batch))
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


def verify(directory: Path, commit: str, batch: dict[str, str], expected: str) -> None:
    """Require the approved manifest and its exact contents before installing any package."""
    manifest = (directory.parent / "manifest.json").read_bytes()
    if hashlib.sha256(manifest).hexdigest() != expected:
        raise ValueError("Wrong inventory digest")
    if inventory(directory, commit, batch) != manifest:
        raise ValueError("Wrong source, versions or artifact bytes")


if __name__ == "__main__":
    commit = os.environ["GITHUB_SHA"]
    directory = Path("bundle/dist")
    command = sys.argv[1]
    if command == "select":
        select(commit)
        sys.exit(0)
    batch = json.loads(os.environ["BATCH"])
    if command == "collect":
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
    elif command == "verify":
        verify(directory, commit, batch, os.environ["SHA256"])
    else:
        raise ValueError(command)
