"""Preview proposed versions against the checkout. Never build or publish packages."""

import json
import re
import shutil
import subprocess
import sys
import tomllib
from dataclasses import dataclass
from graphlib import CycleError, TopologicalSorter
from itertools import chain
from pathlib import Path

from packaging.requirements import Requirement
from packaging.specifiers import SpecifierSet
from packaging.utils import canonicalize_name
from packaging.version import Version

# Native versions and import commits are frozen until publishing moves here.
GROUPS = json.loads(Path(__file__).with_name("native.json").read_text())
NATIVE = {name for group in GROUPS.values() for name in group["packages"]}


@dataclass(frozen=True)
class Package:
    version: str
    requires: set[tuple[str, str]]
    locked: str | None = None  # The installed wheel can lag the binding source.


def python_requirements(path: Path) -> tuple[str, set[tuple[str, str]]]:
    project = tomllib.loads((path / "pyproject.toml").read_text())["project"]
    extras = project.get("optional-dependencies", {}).values()
    requires = set()
    # Include all supported targets and extras, independent of the planning host.
    for raw in chain(project.get("dependencies", []), *extras):
        requirement = Requirement(raw)
        name = "pypi/" + canonicalize_name(requirement.name)
        requires.add((name, str(requirement.specifier)))
    return "pypi/" + canonicalize_name(project["name"]), requires


def workspace() -> dict[str, Package]:
    config = json.loads(Path("release-please-config.json").read_text())["packages"]
    manifest = json.loads(Path(".release-please-manifest.json").read_text())
    subprocess.run(["uv", "lock", "--check", "--offline", "--quiet"], check=True)
    lock = tomllib.loads(Path("uv.lock").read_text())
    packages = {}
    for member in lock["package"]:
        if member["name"] not in lock["manifest"]["members"]:
            continue
        path = member["source"].get("editable")
        entry = config.get(path, {})
        if (
            entry.get("release-type") != "python"
            or (path != "." and entry.get("component") != member["name"])
            or manifest.get(path) != member["version"]
        ):
            raise ValueError(f"Review Release Please registration and baseline for {member['name']}")
        name, requires = python_requirements(Path(path))
        if name in NATIVE or name.removeprefix("pypi/") in GROUPS:
            raise ValueError(f"Review conflicting release group for {name}")
        packages[name] = Package(member["version"], requires)

    cargo = json.loads(subprocess.check_output(["cargo", "metadata", "--frozen", "--no-deps", "--format-version", "1"]))
    for crate in cargo["packages"]:
        path = Path(crate["manifest_path"]).parent
        name = "crates.io/" + crate["name"]
        cargo_requires = {
            ("crates.io/" + dep["name"], dep["req"])
            for dep in crate["dependencies"]
            if dep.get("path") and dep["kind"] != "dev"
        }
        if crate["name"] != "py-nominal-streaming":
            if name not in NATIVE or crate["publish"] is not None:
                raise ValueError(f"Review unclassified or restricted crate {name}")
            packages[name] = Package(crate["version"], cargo_requires)
        if (path / "pyproject.toml").exists():
            wheel, requires = python_requirements(path)
            versions = [p["version"] for p in lock["package"] if "pypi/" + p["name"] == wheel]
            if wheel in packages or wheel not in NATIVE or len(versions) != 1:
                raise ValueError(f"Review binding and locked versions for {wheel}")
            packages[wheel] = Package(crate["version"], requires | cargo_requires, versions[0])

    for group, baseline in GROUPS.items():
        for name in baseline["packages"]:
            if name not in packages or packages[name].version != baseline["version"]:
                raise ValueError(f"Review {group} import baseline for {name}")
    return packages


def stable_version(text: str) -> Version:
    version = Version(text)
    if text != f"{version.major}.{version.minor}.{version.micro}":
        raise ValueError(f"Expected a stable X.Y.Z version, got {text!r}")
    return version


def accepts(name: str, requirement: str, version: str) -> bool:
    if name.startswith("pypi/"):
        return version in SpecifierSet(requirement)
    # Cargo normalizes the workspace's plain X.Y.Z dependencies to caret requirements.
    if not requirement.startswith("^"):
        raise ValueError(f"Review unsupported Cargo requirement {name} {requirement}")
    # For ^X.Y.Z, Cargo preserves the first nonzero component, including for 0.0.Z.
    minimum = stable_version(requirement[1:])
    candidate = stable_version(version)
    if minimum.major:
        return minimum <= candidate and candidate.major == minimum.major
    if minimum.minor:
        return minimum <= candidate and candidate.release[:2] == minimum.release[:2]
    return candidate == minimum


def proposals(packages: dict[str, Package]) -> dict[str, str]:
    npx = shutil.which("npx")
    if not npx:
        raise ValueError("Release planning requires Node.js with npx on PATH")
    output = subprocess.check_output(
        [
            npx,
            "--yes",
            "--ignore-scripts",
            "--prefer-offline",
            "--package=release-please@17.13.1",
            "--",
            "node",
            Path(__file__).with_name("propose.cjs"),
        ],
        input=json.dumps(GROUPS),
        encoding="utf-8",
    )
    selected = {}
    for group, version, notes in json.loads(output):
        print(f"\n{group} {version}")
        # Strip Markdown links for terminal display only. Version decisions use structured data.
        for line in notes.splitlines():
            if line.startswith("* "):
                print(re.sub(r"\[([^]]+)\]\([^)]+\)", r"\1", line).replace("**", ""))
        targets = GROUPS[group]["packages"] if group in GROUPS else (f"pypi/{group}",)
        for name in targets:
            if (
                name not in packages
                or name in selected
                or stable_version(version) <= stable_version(packages[name].version)
            ):
                raise ValueError(f"Review unexpected Release Please proposal for {name} {version}")
            selected[name] = version
    return selected


def test_only(packages: dict[str, Package], selected: set[str]) -> list[str]:
    """Walk consumers once, including optional extensions that point back to the SDK."""
    affected = set(selected)
    pending_tests = list(selected)
    while pending_tests:
        provider = pending_tests.pop()
        for consumer, package in packages.items():
            if consumer not in affected and any(dep == provider for dep, _ in package.requires):
                affected.add(consumer)
                pending_tests.append(consumer)
    return sorted(affected - selected)


def plan(packages: dict[str, Package], selected: dict[str, str]) -> list[str]:
    if not selected:
        return ["No releases proposed."]

    pending = []
    needs = {}
    for name in sorted(selected):
        providers = set()
        for provider, requirement in sorted(packages[name].requires):
            if provider not in packages:
                continue
            package = packages[provider]
            baseline = package.locked or package.version
            version = selected.get(provider, baseline)
            if not accepts(provider, requirement, version):
                if provider in selected and package.locked and requirement == f"=={baseline}":
                    pending.append(f"PENDING {name} needs {provider} {requirement} -> =={version} and uv.lock")
                else:
                    raise ValueError(f"{name} needs {provider} {requirement}, found {version}")
            # A wheel compiles its local Rust dependencies but installs without crates.io.
            if name.startswith("pypi/") and provider.startswith("crates.io/"):
                continue
            # Joint native releases request adoption even if today's Cargo range also accepts the old crate.
            if provider in selected and (provider in NATIVE or not accepts(provider, requirement, baseline)):
                providers.add(provider)
                if provider.startswith("crates.io/") and accepts(provider, requirement, baseline):
                    pending.append(
                        f"PENDING {name} still allows {provider} {baseline}. Review the minimum for {version}."
                    )
        needs[name] = sorted(providers)

    try:
        order = list(TopologicalSorter(needs).static_order())
    except CycleError as error:
        raise ValueError("Release cycle: " + " -> ".join(error.args[1])) from error

    lines = []
    for name in order:
        after = f" (after {', '.join(needs[name])})" if needs[name] else ""
        lines.append(f"BUILD {name} {selected[name]}{after}")
    return [*lines, *(f"TEST ONLY {name}" for name in test_only(packages, set(selected))), *pending]


if __name__ == "__main__":
    try:
        revision = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
        print(f"Release Please preview at {revision}. Publishing disabled.", flush=True)
        packages = workspace()
        print("", *plan(packages, proposals(packages)), sep="\n")
    except (ValueError, OSError, subprocess.CalledProcessError) as error:
        sys.exit(str(error))
