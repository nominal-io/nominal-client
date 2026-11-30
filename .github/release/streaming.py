"""Verify streaming wheels and prepare a marker-preserving Python SDK pin update."""

import argparse
import json
import re
import subprocess
import time
import tomllib
from pathlib import Path
from urllib.error import URLError
from urllib.parse import urlsplit
from urllib.request import urlopen

PLATFORMS = {
    "macosx_11_0_arm64",
    "win_amd64",
    *(f"manylinux_2_17_{arch}.manylinux2014_{arch}" for arch in ("aarch64", "armv7l", "x86_64")),
    *(f"musllinux_1_2_{arch}" for arch in ("aarch64", "armv7l", "x86_64")),
}


def check_wheels(version: str, filenames: set[str]) -> None:
    expected = {f"nominal_streaming-{version}-cp311-abi3-{platform}.whl" for platform in PLATFORMS}
    if filenames != expected:
        raise ValueError(f"Missing wheels: {sorted(expected - filenames)}. Unexpected: {sorted(filenames - expected)}")


def check_published_wheels(version: str) -> None:
    # PyPI can take a few seconds to expose the last upload on its release API.
    for attempt in range(6):
        try:
            with urlopen(f"https://pypi.org/pypi/nominal-streaming/{version}/json", timeout=20) as response:
                files = json.load(response)["urls"]
            check_wheels(version, {file["filename"] for file in files if not file["yanked"]})
            return
        except (URLError, ValueError):
            if attempt == 5:
                raise
            time.sleep(10)


def update_pin(project: Path, version: str) -> bool:
    """Return false if a rerun targets a version older than the SDK already uses."""
    content = project.read_text()
    pattern = r'("nominal-streaming==)([0-9]+\.[0-9]+\.[0-9]+)(?=;)'
    (old_version,) = [match[1] for match in re.findall(pattern, content)]
    if tuple(map(int, old_version.split("."))) > tuple(map(int, version.split("."))):
        return False
    project.write_text(re.sub(pattern, lambda m: m[1] + version, content))
    return True


def check_lock(lock: Path, version: str) -> None:
    packages = tomllib.loads(lock.read_text())["package"]
    (binding,) = [p for p in packages if p["name"] == "nominal-streaming"]
    if binding["version"] != version or binding["source"] != {"registry": "https://pypi.org/simple"}:
        raise ValueError(f"The SDK must resolve nominal-streaming=={version} from PyPI")
    check_wheels(version, {Path(urlsplit(w["url"]).path).name for w in binding["wheels"]})


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["stage", "adopt"])
    parser.add_argument("version")
    args = parser.parse_args()
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", args.version):
        parser.error("Expected a stable release version")
    if args.command == "stage":
        check_wheels(args.version, {p.name for p in Path("dist").iterdir()})
    else:
        check_published_wheels(args.version)
        if not update_pin(Path("pyproject.toml"), args.version):
            return
        subprocess.run(["uv", "lock", "--refresh-package", "nominal-streaming"], check=True)
        check_lock(Path("uv.lock"), args.version)


if __name__ == "__main__":
    main()
