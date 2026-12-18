"""Lint changed packages and their consumers from the repository root."""

import argparse
import json
import os
import subprocess
import sys
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from pathlib import Path

from changes import changed_paths

ALL = {"lint-python", "lint-rust", "lint-config"}


@dataclass
class Checks:
    crates: list[str]
    python: bool = False
    binding: bool = False
    toml: bool = False
    workflows: bool = False
    video: bool = False

    @property
    def machete(self) -> bool:
        return bool({"nominal-streaming", "py-nominal-streaming"}.intersection(self.crates))

    def lint_jobs(self) -> set[str]:
        jobs = set()
        if self.python:
            jobs.add("lint-python")
        if self.crates:
            jobs.add("lint-rust")
        if self.toml or self.workflows or self.machete:
            jobs.add("lint-config")
        return jobs


def affected_crates(paths: set[Path] | None) -> set[str]:
    """Follow local dependencies backwards, including optional, build and target-specific edges."""
    if paths is not None and not paths:
        return set()
    metadata = json.loads(
        subprocess.check_output(["cargo", "metadata", "--locked", "--no-deps", "--format-version", "1"])
    )
    root = Path(metadata["workspace_root"])
    crates = {Path(p["manifest_path"]).parent.relative_to(root): p["name"] for p in metadata["packages"]}
    if paths is None:
        return set(crates.values())

    selected = set()
    for path in paths:
        owner = next((crates[parent] for parent in path.parents if parent in crates), None)
        if owner is None:
            # Workspace manifests, shared build inputs and deleted members affect the whole graph.
            return set(crates.values())
        selected.add(owner)

    consumers: dict[str, set[str]] = {name: set() for name in crates.values()}
    for package in metadata["packages"]:
        for dep in package["dependencies"]:
            if dep.get("path") and dep["name"] in consumers:
                consumers[dep["name"]].add(package["name"])
    pending = list(selected)
    while pending:
        new = consumers[pending.pop()] - selected
        selected.update(new)
        pending.extend(new)
    return selected


def select(paths: set[str] | None) -> Checks:
    """Ruff uses separate configurations for the SDK and bindings with one shared uv lock."""
    if paths is None:
        return Checks(sorted(affected_crates(None)), python=True, binding=True, toml=True, workflows=True, video=True)

    rust = set()
    python = binding = video = toml = workflows = False
    for path in paths:
        file = Path(path)
        if path.startswith("streaming/") and file.suffix == ".toml":
            toml = True
        if path.startswith(("streaming/docs/", "rust/client/docs/")) or file.suffix in {".md", ".rst"}:
            continue
        if path in {"pyproject.toml", "uv.lock", ".python-version"}:
            binding = video = True
        elif path.startswith("video/") and (
            file.suffix in {".py", ".pyi"} or file.name in {"pyproject.toml", "py.typed"}
        ):
            video = True
        elif path.startswith("python/"):
            python = True
        elif path.startswith("streaming/") and (
            file.suffix in {".py", ".pyi"}
            or file.name in {"pyproject.toml", ".python-version", "python.just", "py.typed"}
        ):
            binding = True
        elif path == "streaming/taplo.toml":
            continue
        elif path.startswith(("rust/", "streaming/", "video/", ".cargo/", "rust-toolchain")) or path in {
            "Cargo.toml",
            "Cargo.lock",
        }:
            rust.add(file)
        elif path.startswith(".github/") and path != ".github/workflows/build-check-test.yml":
            workflows = True
        else:
            return select(None)

    crates = affected_crates(rust)
    # The SDK consumes both bindings as published wheels.
    binding = binding or "py-nominal-streaming" in crates
    video = video or "nominal_video" in crates
    return Checks(
        sorted(crates), python=python or binding or video, binding=binding, toml=toml, workflows=workflows, video=video
    )


def gate_errors(selected: set[str], needs: Mapping[str, Mapping[str, object]]) -> list[str]:
    """Require a success for every selected job and an explicit skip for every other job."""
    errors = []
    required = {"fork-check", "select"}
    if not selected <= ALL or set(needs) != ALL | required:
        errors.append("Selector and required-job inventory disagree")
    for job in sorted(ALL | required):
        expected = "success" if job in selected or job in required else "skipped"
        result = needs.get(job, {}).get("result")
        if result != expected:
            errors.append(f"{job}: expected {expected}, got {result}")
    return errors


def run(*args: str) -> None:
    subprocess.run(args, check=True)


def lint(checks: Checks, *, install_tools: bool) -> None:
    """Use the same recipes locally as the parallel Actions jobs."""
    if checks.workflows:
        if install_tools:
            run("just", "_actionlint")
        else:
            run("actionlint")
    if checks.python:
        run("just", "_lint-python")
    if checks.binding:
        run("just", "_lint-binding")
    if checks.video:
        run("just", "_lint-video")
    if checks.toml:
        if install_tools:
            run("just", "--justfile", "streaming/justfile", "install-toml")
        run("just", "_lint-toml")
    if checks.machete:
        if install_tools:
            run("just", "--justfile", "streaming/justfile", "rust::install-machete")
        run("just", "_lint-dependencies")
    if checks.crates:
        if install_tools:
            run("just", "_install-rust-lint")
        run("just", "_lint-rust", *checks.crates)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", default="origin/main")
    parser.add_argument("--head")
    parser.add_argument("--direct", action="store_true", help="Compare push endpoints directly.")
    parser.add_argument("--all", action="store_true", help="Check the entire repository.")
    parser.add_argument("--explain", action="store_true", help="Print the selection without running linters.")
    parser.add_argument("--install-tools", action="store_true", help="Set up the linters used locally.")
    parser.add_argument("--gate", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.gate:
        errors = gate_errors(set(json.loads(os.environ["SELECTED"])), json.loads(os.environ["NEEDS"]))
        if errors:
            sys.exit("\n".join(errors))
        return

    paths = None if args.all else changed_paths(args.base, args.head, direct=args.direct)
    checks = select(paths)
    print("Lint:", checks)
    if output := os.environ.get("GITHUB_OUTPUT"):
        with Path(output).open("a") as stream:
            print("lint=" + json.dumps(asdict(checks) | {"machete": checks.machete}), file=stream)
            print("jobs=" + json.dumps(sorted(checks.lint_jobs())), file=stream)
    if not args.explain:
        lint(checks, install_tools=args.install_tools)


if __name__ == "__main__":
    main()
