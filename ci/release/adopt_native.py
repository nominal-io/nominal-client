"""Fold published native patches into an SDK release, or prepare one explicit pin update."""

import argparse
import json
import re
import subprocess
import sys
import tomllib
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

BINDINGS = {"streaming": Path("streaming/py-nominal-streaming"), "video": Path("video")}
PROJECT = Path("pyproject.toml")
LOCK = Path("uv.lock")


def published(name: str, version: str, platforms: set[str]) -> dict[str, str]:
    """Require an available wheel for every locked platform and the matching streaming crate."""
    if name == "nominal-streaming":
        with urlopen("https://index.crates.io/no/mi/nominal-streaming", timeout=15) as response:
            if not any(row["vers"] == version and not row["yanked"] for row in map(json.loads, response)):
                return {}
    with urlopen(f"https://pypi.org/pypi/{name}/{version}/json", timeout=15) as response:
        files = json.load(response)["urls"]
    expected = {f"{name.replace('-', '_')}-{version}-cp311-abi3-{platform}.whl" for platform in platforms}
    wheels = {f["filename"]: "sha256:" + f["digests"]["sha256"] for f in files if not f["yanked"]}
    return {key: wheels[key] for key in expected} if expected <= wheels.keys() else {}


def locked_wheels(name: str, version: str) -> dict[str, str]:
    """Read wheel filenames and digests for a single public PyPI pin."""
    packages = tomllib.loads(LOCK.read_text())["package"]
    (package,) = (p for p in packages if p["name"] == name)
    if package["version"] != version or package["source"] != {"registry": "https://pypi.org/simple"}:
        raise ValueError(f"Expected {name}=={version} from PyPI in uv.lock")
    return {w["url"].rsplit("/", 1)[1]: w["hash"] for w in package["wheels"]}


def candidate(key: str, current: str, *, explicit: bool) -> str | None:
    """Use the checked-in binding version. Only patch updates can ride the next SDK release."""
    version: str = tomllib.loads((BINDINGS[key] / "Cargo.toml").read_text())["package"]["version"]
    if version == current:
        return None
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version):
        raise ValueError(f"Expected a stable version for {key}")
    previous = tuple(map(int, current.split(".")))
    target = tuple(map(int, version.split(".")))
    if target < previous:
        raise ValueError(f"Refusing to downgrade {key} from {current} to {version}")
    if not explicit and target[:2] != previous[:2]:
        print(f"Review {key} {version} explicitly with 'just adopt-native {key}'")
        return None
    return version


def adopt(binding: str | None) -> None:
    """Apply eligible pins together. Restore the original files if resolution or verification fails."""
    original = PROJECT.read_bytes()
    old_lock = LOCK.read_bytes()
    content = original.decode()
    updates = {}
    for key in [binding] if binding else BINDINGS:
        name = f"nominal-{key}"
        (current,) = re.findall(rf'"{re.escape(name)}==([0-9]+\.[0-9]+\.[0-9]+);', content)
        version = candidate(key, current, explicit=binding is not None)
        if version is None:
            continue
        platforms = {file.rsplit("-", 1)[1].removesuffix(".whl") for file in locked_wheels(name, current)}
        try:
            wheels = published(name, version, platforms)
        except (URLError, TimeoutError) as error:
            print(f"Could not verify {name} {version} ({error})", file=sys.stderr)
            wheels = {}
        if not wheels:
            if binding:
                raise ValueError(f"Cannot verify a complete release of {name} {version}")
            print(f"Deferring {name} {version} until all artifacts are available")
            continue
        print(f"Updating {name} from {current} to {version}")
        content = content.replace(f'"{name}=={current};', f'"{name}=={version};')
        updates[name] = version, wheels

    if not updates:
        return
    try:
        PROJECT.write_bytes(content.encode())
        subprocess.run(["uv", "lock", *(f"--refresh-package={name}" for name in updates)], check=True)
        for name, (version, wheels) in updates.items():
            if not wheels.items() <= locked_wheels(name, version).items():
                raise ValueError(f"Locked wheels disagree with PyPI for {name} {version}")
    except BaseException:
        PROJECT.write_bytes(original)
        LOCK.write_bytes(old_lock)
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binding", nargs="?", choices=BINDINGS)
    args = parser.parse_args()
    try:
        adopt(args.binding)
    except (ValueError, subprocess.CalledProcessError) as error:
        sys.exit(str(error))
