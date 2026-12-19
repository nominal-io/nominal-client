"""Resolve a release-please tag to its owning Python distribution."""

import os
import re
import tomllib
from pathlib import Path


def python_package(tag: str, *, verify_version: bool) -> str:
    match = re.fullmatch(r"(?:(nominal-tdms|nominal-ibis)-)?v([0-9]+\.[0-9]+\.[0-9]+)", tag)
    if not match:
        raise ValueError(f"Unknown Python release tag: {tag}")
    extension, version = match.groups()
    package = extension or "nominal"
    if verify_version:
        root = Path("python", "packages", extension) if extension else Path(".")
        project = tomllib.loads((root / "pyproject.toml").read_text())["project"]
        if (project["name"], project["version"]) != (package, version):
            raise ValueError(f"{tag} disagrees with {root}/pyproject.toml")
    return package


if __name__ == "__main__":
    name = python_package(os.environ["TAG"], verify_version=os.environ["GITHUB_EVENT_NAME"] == "push")
    with Path(os.environ["GITHUB_OUTPUT"]).open("a") as output:
        print(f"name={name}", file=output)
