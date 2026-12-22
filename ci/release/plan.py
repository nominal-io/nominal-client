"""Expand Release Please proposals through the SDK dependencies, once per batch."""

import argparse
import json
import re
import subprocess
from dataclasses import dataclass
from graphlib import TopologicalSorter
from pathlib import Path
from typing import NamedTuple, NotRequired, TypedDict

import tomlkit
from history import MANIFEST, boundary, commits_since
from packaging.requirements import Requirement
from packaging.utils import canonicalize_name
from tomlkit.items import Table

NATIVE = Path("ci/release/native.json")


class Native(TypedDict):
    version: str
    sha: str
    members: list[str]
    requires: NotRequired[list[str]]
    changelog: NotRequired[str]


class Release(NamedTuple):
    version: str
    notes: str


@dataclass(frozen=True)
class Group:
    path: str
    manifests: tuple[Path, ...]
    changelog: Path
    requires: tuple[str, ...]
    excludes: tuple[str, ...] = ()


def groups(imports: dict[str, Native]) -> dict[str, Group]:
    result = {}
    for name, native in imports.items():
        result[name] = Group(
            name,
            tuple(Path(member) / "Cargo.toml" for member in native["members"]),
            Path(native.get("changelog", f"{name}/CHANGELOG.md")),
            tuple(native.get("requires", ())),
        )
    # Only exact native pins flow into the SDK. Its compatible extension extras
    # must not create reverse edges back to Ibis and TDMS.
    for path, config in json.loads(Path("release-please-config.json").read_text())["packages"].items():
        name = config.get("component", "nominal")
        directory = Path(path)
        requires: tuple[str, ...]
        if path == ".":
            requires = ("streaming", "video")
        else:
            project = tomlkit.parse((directory / "pyproject.toml").read_text())["project"]
            uses_sdk = any(canonicalize_name(Requirement(dep).name) == "nominal" for dep in project["dependencies"])
            requires = ("nominal",) if uses_sdk else ()
        result[name] = Group(
            path,
            (directory / "pyproject.toml",),
            directory / "CHANGELOG.md",
            requires,
            tuple(config.get("exclude-paths", ())),
        )
    return result


def expand(
    graph: dict[str, tuple[str, ...]], current: dict[str, str], proposals: dict[str, Release]
) -> dict[str, Release]:
    if unknown := proposals.keys() - graph.keys():
        raise ValueError(f"Unconfigured release groups: {unknown}")
    batch: dict[str, Release] = {}
    for name in TopologicalSorter(graph).static_order():
        updated = [f"{dep} {batch[dep].version}" for dep in graph[name] if dep in batch]
        if name not in proposals and not updated:
            continue
        major, minor, patch = map(int, current[name].split("."))
        version, notes = proposals.get(name, Release(f"{major}.{minor}.{patch + 1}", ""))
        if not re.fullmatch(r"\d+\.\d+\.\d+", version) or tuple(map(int, version.split("."))) <= (major, minor, patch):
            raise ValueError(f"{name} must advance from {current[name]}")
        # Drop the generated heading. Imported packages have no local comparison tags.
        notes = notes.partition("\n")[2].strip()
        if updated:
            notes += "\n\n* Update " + ", ".join(updated) + "."
        batch[name] = Release(version, notes.strip())
    return batch


def update_requirement(project: Table, provider: str, version: str) -> None:
    """Change only the declared dependency, preserving platform markers and comments."""
    name, operator = ("nominal", ">=") if provider == "nominal" else (f"nominal-{provider}", "==")
    matches = 0
    for dependencies in [project["dependencies"], *project.get("optional-dependencies", {}).values()]:
        for index, value in enumerate(dependencies):
            requirement = Requirement(value)
            if canonicalize_name(requirement.name) != name:
                continue
            specifiers = list(requirement.specifier)
            if len(specifiers) != 1 or specifiers[0].operator != operator:
                raise ValueError(f"Expected {name}{operator} with one version, got {value}")
            dependencies[index] = value.replace(specifiers[0].version, version, 1)
            matches += 1
    if matches != 1:
        raise ValueError(f"Expected one requirement for {name}, got {matches}")


def changelog_entry(path: Path, release: Release) -> str:
    text = path.read_text()
    start = re.search(r"^## \[\d", text, re.MULTILINE)
    if not start:
        raise ValueError(f"No release heading in {path}")
    return text[: start.start()] + f"## [{release.version}]\n\n{release.notes}\n\n" + text[start.start() :]


def render_batch(packages: dict[str, Group], batch: dict[str, Release], versions: dict[str, str]) -> dict[Path, str]:
    # Validate and render the complete change before touching the checkout.
    versions = versions.copy()
    changes: dict[Path, str] = {}
    workspace = Path("Cargo.toml")
    cargo = tomlkit.parse(workspace.read_text())
    dependencies = cargo["workspace"]["dependencies"]
    for name, release in batch.items():
        group = packages[name]
        versions[group.path] = release.version
        changes[group.changelog] = changelog_entry(group.changelog, release)
        for file in group.manifests:
            document = tomlkit.parse(file.read_text())
            if "project" in document:
                project = document["project"]
                project["version"] = release.version
                for dep in group.requires:
                    if dep in batch:
                        update_requirement(project, dep, batch[dep].version)
            else:
                crate = document["package"]
                crate["version"] = release.version
                if crate["name"] in dependencies:
                    dependencies[crate["name"]]["version"] = release.version
            changes[file] = tomlkit.dumps(document)
    changes[MANIFEST] = json.dumps(versions, indent=2) + "\n"
    if any(p.name == "Cargo.toml" for p in changes):
        changes[workspace] = tomlkit.dumps(cargo)
    return changes


def write_batch(changes: dict[Path, str]) -> None:
    for path, text in changes.items():
        path.write_text(text)
    if Path("Cargo.toml") in changes:
        subprocess.run(["cargo", "update", "--workspace"], check=True)
    subprocess.run(["uv", "lock"], check=True)


def propose(packages: dict[str, Group], native: dict[str, Native], current: dict[str, str]) -> dict[str, Release]:
    inputs = []
    for name, package in packages.items():
        component = "" if package.path == "." else name
        tag = f"{component}-v{current[name]}" if component else f"v{current[name]}"
        if name in native and current[name] == native[name]["version"]:
            sha = native[name]["sha"]
        else:
            sha = boundary(package.path, current[name], tag)
        paths = [package.path, *(f":(exclude){item}" for item in package.excludes)]
        if package.path == ".":
            paths.extend([":(exclude)Cargo.toml", ":(exclude)Cargo.lock", ":(exclude)uv.lock"])
        members = native[name]["members"] if name in native else []
        if members:
            paths.append("Cargo.toml")
        commits = commits_since(sha, paths, members)
        inputs.append(dict(name=name, component=component, tag=tag, sha=sha, commits=commits))
    proposals = subprocess.check_output(
        [
            "npx",
            "--yes",
            "--ignore-scripts",
            "--package=release-please@17.13.1",
            "--",
            "node",
            str(Path(__file__).with_name("propose.cjs")),
        ],
        input=json.dumps(inputs),
        text=True,
    )
    return {name: Release(**release) for name, release in json.loads(proposals).items()}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true", help="Update release files in a clean checkout")
    args = parser.parse_args()
    versions = json.loads(MANIFEST.read_text())
    native = json.loads(NATIVE.read_text())
    packages = groups(native)
    current = {}
    for name, group in packages.items():
        version = versions[group.path] if group.path in versions else native[name]["version"]
        for file in group.manifests:
            data = tomlkit.parse(file.read_text())
            if (data.get("package") or data["project"])["version"] != version:
                raise ValueError(f"{file} does not match release baseline {version}")
        current[name] = version
    if args.write and subprocess.check_output(["git", "status", "--porcelain", "--untracked-files=no"]):
        raise ValueError("Refusing to change a dirty checkout")
    graph = {name: group.requires for name, group in packages.items()}
    batch = expand(graph, current, propose(packages, native, current))
    if args.write and batch:
        write_batch(render_batch(packages, batch, versions))
    for name, (version, notes) in batch.items():
        print(f"## {name} {version}\n\n{notes}\n")


if __name__ == "__main__":
    main()
