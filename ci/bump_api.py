"""Move the Python and Rust SDKs to the newest shared generated API release."""

import json
import re
import subprocess
import sys
import tomllib
from collections.abc import Iterable
from pathlib import Path
from urllib.request import urlopen

PYTHON = ("nominal-api", "nominal-api-protos", "nominal-compute")
RUST = ("nominal-api", "nominal-api-conjure", "nominal-api-proto")


def pypi_versions(name: str) -> set[str]:
    with urlopen(f"https://pypi.org/pypi/{name}/json", timeout=30) as response:
        releases = json.load(response)["releases"]
    return {
        version
        for version, files in releases.items()
        if any(file["packagetype"] == "bdist_wheel" and not file["yanked"] for file in files)
    }


def crate_versions(name: str) -> set[str]:
    with urlopen(f"https://index.crates.io/{name[:2]}/{name[2:4]}/{name}", timeout=30) as response:
        return {release["vers"] for release in map(json.loads, response) if not release["yanked"]}


def newest(current: str, releases: Iterable[set[str]]) -> str:
    """Ignore incomplete publications and never downgrade, even if the current release was yanked."""
    common = set.intersection(*releases)
    stable = {version for version in common if re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version)}
    return max(stable | {current}, key=lambda version: tuple(map(int, version.split("."))))


def check_alignment(root: Path) -> str:
    """Check both manifests and every resolution of the generated packages in both locks."""
    version = tomllib.loads((root / "Cargo.toml").read_text())["workspace"]["dependencies"]["nominal-api"]
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version):
        raise ValueError(f"Expected a generated API release in Cargo.toml, got {version!r}")

    project = tomllib.loads((root / "pyproject.toml").read_text())["project"]
    for name in PYTHON:
        deps = project["optional-dependencies"]["compute"] if name == "nominal-compute" else project["dependencies"]
        pins = [dep.partition(";")[0].strip() for dep in deps if dep.startswith(f"{name}==")]
        if pins != [f"{name}=={version}"]:
            raise ValueError(f"pyproject.toml must pin {name} to {version}, found {pins}")

    for lock, names in (("uv.lock", PYTHON), ("Cargo.lock", RUST)):
        packages = tomllib.loads((root / lock).read_text())["package"]
        for name in names:
            versions = {pkg["version"] for pkg in packages if pkg["name"] == name}
            if versions != {version}:
                raise ValueError(f"{lock} must resolve {name} to {version}, found {versions}")
    return version


def update_pins(root: Path, old: str, new: str) -> None:
    """Keep the compute platform marker and the extension packages' lower bounds intact."""
    for filename, prefixes in (
        ("pyproject.toml", [f'"{name}==' for name in PYTHON]),
        ("Cargo.toml", ['nominal-api = "']),
    ):
        path = root / filename
        text = path.read_text()
        for prefix in prefixes:
            if text.count(prefix + old) != 1:
                raise ValueError(f"Expected one {prefix}{old} in {filename}")
            text = text.replace(prefix + old, prefix + new)
        path.write_text(text)


def main() -> None:
    root = Path.cwd()
    old = check_alignment(root)
    new = newest(old, [*map(pypi_versions, PYTHON), *map(crate_versions, RUST)])
    if new == old:
        return

    update_pins(root, old, new)
    subprocess.run(["uv", "lock"], check=True, stdout=sys.stderr)
    # Re-resolve changed workspace requirements while keeping unrelated third-party crates locked.
    subprocess.run(["cargo", "update", "--workspace"], check=True, stdout=sys.stderr)
    check_alignment(root)
    print(f"old={old}")
    print(f"new={new}")


if __name__ == "__main__":
    main()
