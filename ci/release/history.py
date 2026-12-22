"""Select unreleased changes by Git ancestry, including shared Cargo dependencies."""

import json
import subprocess
import tomllib
from functools import cache
from pathlib import Path

MANIFEST = Path(".release-please-manifest.json")


def git(*args: str) -> str:
    return subprocess.check_output(["git", *args], text=True).strip()


def boundary(path: str, version: str, tag: str) -> str:
    """An untagged batch starts when the manifest value changed, even across formatting changes."""
    if git("tag", "--list", tag):
        return git("rev-parse", f"refs/tags/{tag}^{{commit}}")
    revision = ""
    for sha in git("log", "--first-parent", "--format=%H", "--", str(MANIFEST)).splitlines():
        if json.loads(git("show", f"{sha}:{MANIFEST}")).get(path) != version:
            break
        revision = sha
    if not revision:
        raise ValueError(f"No release history for {tag}. Fetch full history and tags.")
    return revision


@cache
def workspace_changes(sha: str) -> set[str]:
    def dependencies(ref: str) -> dict[str, object]:
        if not git("ls-tree", "--name-only", ref, "Cargo.toml"):
            return {}
        manifest = tomllib.loads(git("show", f"{ref}:Cargo.toml"))
        dependencies: dict[str, object] = manifest.get("workspace", {}).get("dependencies", {})
        return dependencies

    before, after = dependencies(f"{sha}^"), dependencies(sha)
    return {name for name in before.keys() | after.keys() if before.get(name) != after.get(name)}


def inherited_dependencies(members: list[str]) -> set[str]:
    inherited = set()
    for member in members:
        manifest = tomllib.loads((Path(member) / "Cargo.toml").read_text())
        for section in [manifest, *manifest.get("target", {}).values()]:
            for table in ("dependencies", "build-dependencies"):
                for name, dep in section.get(table, {}).items():
                    if isinstance(dep, dict) and dep.get("workspace"):
                        inherited.add(name)
    return inherited


def commits_since(base: str, paths: list[str], members: list[str]) -> list[dict[str, str]]:
    """Count each squash once, including fixes brought in via a merge's second parent."""
    if git("merge-base", base, "HEAD") != base:
        raise ValueError(f"Release {base} is not an ancestor of HEAD. Check the branch and fetch full history.")
    inherited = inherited_dependencies(members)
    # Commits with only a root Cargo change must match an inherited dependency.
    log = git(
        "log",
        "--full-history",
        "--no-merges",
        "--no-renames",
        "--name-only",
        "-z",
        "--format=%x00%H%x00%B%n",
        f"{base}..HEAD",
        "--",
        *paths,
    )
    result = []
    for record in log[1:].split("\0\0") if log else ():
        sha, message, files = record.split("\0", 2)
        if files.strip("\n\0") == "Cargo.toml" and not inherited.intersection(workspace_changes(sha)):
            continue
        result.append({"sha": sha, "message": message})
    return result
