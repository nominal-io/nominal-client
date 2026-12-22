"""Select CI checks and lint changed packages and their consumers from the repository root."""

import argparse
import json
import os
import subprocess
import sys
import tomllib
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from pathlib import Path

from changes import changed_paths

LINT_JOBS = {"lint-python", "lint-rust", "lint-config"}
NATIVE_JOBS = {
    "rust",
    "rust-compat",
    "rust-docs",
    "streaming",
    "bindings",
    "wheel",
    "wheel-tests",
    "streaming-docs",
    "video",
    "video-rust",
}
SHARED_CI_INPUTS = {
    ".github/workflows/build-check-test.yml",
    ".github/workflows/sdk-wheels.yml",
    ".github/actions/install-sdk/action.yml",
}
VIDEO_WHEEL_WORKFLOW = ".github/workflows/video-wheels.yml"
VIDEO_RELEASE_WORKFLOW = ".github/workflows/video-release.yml"
VIDEO_PACKAGE_WORKFLOW = ".github/workflows/video-package.yml"
VIDEO_PACKAGE_TOOLS = {"ci/video_package.py", "ci/test_video_package.py"}
VIDEO_CI_INPUTS = VIDEO_PACKAGE_TOOLS | {VIDEO_PACKAGE_WORKFLOW, VIDEO_WHEEL_WORKFLOW, "video/justfile"}
VIDEO_WHEEL_INPUTS = {
    VIDEO_WHEEL_WORKFLOW,
    VIDEO_RELEASE_WORKFLOW,
    "video/CHANGELOG.md",
    "python/nominal/core/video.py",
    "python/nominal/exceptions/__init__.py",
    "python/tests/experimental/test_video_stream.py",
    "python/tests/__init__.py",
    "python/tests/conftest.py",
}
NATIVE_DOC_INPUTS = {"native-docs.just", ".github/workflows/rust-docs.yml"}
STREAMING_DOC_INPUTS = NATIVE_DOC_INPUTS | {"streaming/README.md", ".github/workflows/streaming-site.yml"}
RUST_DOC_INPUTS = NATIVE_DOC_INPUTS | {
    "rust/client/README.md",
    "rust/client/nominal-cli/README.md",
    ".github/workflows/rust-client-site.yml",
}
WORKFLOW_JOBS = {
    ".github/actions/setup-release-please/action.yml": {"validate-release-config"},
    ".github/workflows/e2e-tests.yml": {"staging"},
    ".github/workflows/publish-pypi.yml": {"build-packages", "validate-release-config"},
    ".github/workflows/release-please.yml": {"validate-release-config"},
    VIDEO_RELEASE_WORKFLOW: {"validate-release-config"},
}
# These files have no native or lint consumers. Unrecognized root files still select everything.
ROOT_METADATA_JOBS = {
    "README.md": {"build-packages", "docs"},
    "CHANGELOG.md": {"build-packages", "docs"},
    "LICENSE": {"build-packages", "docs"},
    "NOTICE": {"build-packages", "docs"},
    ".release-please-manifest.json": {"validate-release-config"},
    "release-please-config.json": {"validate-release-config"},
    "skills-lock.json": set(),
}
VERIFICATION = {"python", "docs", "staging", "build-packages", "validate-release-config"}
ALL_CHECKS = LINT_JOBS | NATIVE_JOBS | VERIFICATION
MATRIX_TARGETS = {
    "rust-docs": ("native-docs", "client"),
    "streaming-docs": ("native-docs", "streaming"),
    "streaming": ("streaming-linux", "core"),
    "bindings": ("streaming-linux", "binding"),
}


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
    if paths is None or paths & SHARED_CI_INPUTS:
        return Checks(sorted(affected_crates(None)), python=True, binding=True, toml=True, workflows=True, video=True)

    rust = set()
    python = binding = video = toml = workflows = False
    for path in paths:
        file = Path(path)
        if path.startswith("streaming/") and file.suffix == ".toml":
            toml = True
        if (
            path in ROOT_METADATA_JOBS
            or (path.startswith("ci/release/") and file.suffix in {".cjs", ".json"})
            or path == "native-docs.just"
            or path.startswith(("streaming/docs/", "rust/client/docs/"))
            or file.suffix in {".md", ".rst"}
        ):
            continue
        if path in {"pyproject.toml", "uv.lock", ".python-version"}:
            binding = video = True
        elif path.startswith("video/") and (
            file.suffix in {".py", ".pyi", ".sh"} or file.name in {"pyproject.toml", "py.typed"}
        ):
            video = True
        elif (
            path.startswith("python/")
            or path in VIDEO_PACKAGE_TOOLS
            or (path.startswith("ci/release/") and file.suffix == ".py")
        ):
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
        elif path.startswith(".github/"):
            workflows = True
        else:
            return select(None)

    crates = affected_crates(rust)
    # The SDK consumes both bindings from this checkout.
    binding = binding or "py-nominal-streaming" in crates
    video = video or "nominal_video" in crates
    return Checks(
        sorted(crates), python=python or binding or video, binding=binding, toml=toml, workflows=workflows, video=video
    )


def _python_jobs(path: str) -> set[str]:
    """The SDK and all extensions share the same type checks and unit tests."""
    if path.startswith("python/docs/"):
        return {"docs"}
    if path.startswith("python/tests/"):
        # Unit tests import staging helpers, so keep the matrix for all test changes.
        if path.startswith("python/tests/e2e/") or path in {"python/tests/__init__.py", "python/tests/conftest.py"}:
            return {"python", "staging"}
        return {"python"}
    if path.startswith("python/nominal/"):
        return {"python", "build-packages", "docs", "staging"}
    # Staging installs the whole workspace but does not exercise extension code.
    if path.startswith("python/packages/") and not path.endswith("/pyproject.toml"):
        return {"python", "build-packages", "docs"}
    return VERIFICATION


def verification_jobs(paths: set[str] | None) -> set[str]:
    """Shared configuration, the caller workflow and unknown inputs run everything."""
    if paths is None or paths & SHARED_CI_INPUTS:
        return VERIFICATION

    jobs: set[str] = set()
    for path in paths:
        # Check release inputs even when the language-specific jobs below skip the path.
        if Path(path).name in {"Cargo.toml", "CHANGELOG.md"}:
            jobs.add("validate-release-config")
        if path.startswith("python/"):
            jobs.update(_python_jobs(path))
        elif path in ROOT_METADATA_JOBS:
            jobs.update(ROOT_METADATA_JOBS[path])
        elif path in {
            "CONTRIBUTING.md",
            ".github/workflows/python-docs.yml",
            ".github/workflows/build-deploy-docs.yml",
        }:
            jobs.add("docs")
        elif path in WORKFLOW_JOBS:
            jobs.update(WORKFLOW_JOBS[path])
        elif path.startswith("ci/release/"):
            jobs.add("validate-release-config")
        elif path in VIDEO_CI_INPUTS or path in RUST_DOC_INPUTS or path in STREAMING_DOC_INPUTS:
            continue
        elif path.endswith(("/justfile", ".just")):
            # The root justfile imports the native modules too.
            return VERIFICATION
        elif path.startswith(("rust/", "streaming/", "video/", ".cargo/", ".agents/", ".claude/")) or path in {
            "Cargo.lock",
            "Cargo.toml",
            "AGENTS.md",
            "CLAUDE.md",
        }:
            # Add candidate wheel consumers below, after walking Cargo dependencies.
            continue
        else:
            return VERIFICATION
    return jobs


def video_jobs(paths: set[str], checks: Checks) -> set[str]:
    """Native changes need both suites. SDK adapter edits need only the installed wheel."""
    if "nominal_video" in checks.crates or VIDEO_PACKAGE_WORKFLOW in paths:
        return {"video-rust", "video"}
    if (
        checks.video
        or paths & VIDEO_WHEEL_INPUTS
        or any(path.startswith("python/nominal/experimental/video/") for path in paths)
    ):
        return {"video"}
    return set()


def selected_jobs(paths: set[str] | None, checks: Checks, *, main_push: bool, skip_staging: bool) -> set[str]:
    # Every merge runs the Python baseline. The Pages workflow owns docs on main.
    verification = VERIFICATION - {"docs"} if main_push else verification_jobs(paths)
    paths = paths or set()
    jobs = checks.lint_jobs() | verification
    if {"nominal", "nominal-cli"}.intersection(checks.crates):
        jobs.update({"rust", "rust-compat"})
    if "nominal-streaming" in checks.crates:
        jobs.add("streaming")
    if "py-nominal-streaming" in checks.crates:
        jobs.add("bindings")
    if checks.binding or "streaming/py-nominal-streaming/README.md" in paths:
        jobs.add("wheel-tests")
    if checks.binding or any(path.startswith("video/python/") for path in paths):
        jobs.add("python")

    jobs.update(video_jobs(paths, checks))

    # The docs hub builds its own artifacts on main.
    shared_docs = paths & {"pyproject.toml", "uv.lock"}
    if not main_push and (
        shared_docs
        or "streaming" in jobs
        or paths & STREAMING_DOC_INPUTS
        or any(path.startswith(("streaming/docs/", "streaming/py-nominal-streaming/python/")) for path in paths)
    ):
        jobs.add("streaming-docs")
    if not main_push and (
        shared_docs
        or "rust" in jobs
        or paths & RUST_DOC_INPUTS
        or any(path.startswith("rust/client/docs/") for path in paths)
    ):
        jobs.add("rust-docs")
    if skip_staging:
        jobs.discard("staging")
    if jobs & {"python", "docs", "staging", "video", "wheel-tests"}:
        jobs.add("wheel")
    return jobs


def workflow_jobs(checks: set[str]) -> dict[str, list[str]]:
    """Group selected checks by Actions job ID. A matrix reports one result to the gate."""
    jobs: dict[str, list[str]] = {}
    for check in sorted(checks):
        if check in MATRIX_TARGETS:
            job, target = MATRIX_TARGETS[check]
            jobs.setdefault(job, []).append(target)
        else:
            jobs[check] = []
    return jobs


def gate_errors(selected: set[str], needs: Mapping[str, Mapping[str, object]]) -> list[str]:
    """Require a success for every selected job and an explicit skip for every other job."""
    errors = []
    required = {"fork-check", "select"}
    jobs = set(workflow_jobs(ALL_CHECKS)) | required
    expected_jobs = set(workflow_jobs(selected)) | required
    if not selected <= ALL_CHECKS or set(needs) != jobs:
        errors.append("Selector and required-job inventory disagree")
    for job in sorted(jobs):
        expected = "success" if job in expected_jobs else "skipped"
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
        selected = json.loads(os.environ["SELECTED"])
        if not isinstance(selected, list):
            sys.exit("Expected a list of selected jobs")
        errors = gate_errors(set(selected), json.loads(os.environ["NEEDS"]))
        if errors:
            sys.exit("\n".join(errors))
        return

    release_build = os.environ.get("GITHUB_EVENT_NAME") == "workflow_dispatch"
    paths = None if args.all or release_build else changed_paths(args.base, args.head, direct=args.direct)
    checks = select(paths)
    print("Lint:", checks)
    main_push = os.environ.get("GITHUB_EVENT_NAME") == "push"
    skip_staging = os.environ.get("SKIP_STAGING") == "true"
    # No live credentials. The release workflow owns the selected video matrix.
    jobs = (
        ALL_CHECKS - {"video", "staging"}
        if release_build
        else selected_jobs(paths, checks, main_push=main_push, skip_staging=skip_staging)
    )
    if args.explain:
        print("Selected jobs:", ", ".join(sorted(jobs)) or "none")
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        scope = "all packages" if paths is None else f"files changed: {len(paths)}"
        with Path(summary).open("a") as stream:
            print(f"### CI plan ({scope})", file=stream)
            for label, names in (("Run", jobs), ("Skip", ALL_CHECKS - jobs), ("Affected crates", checks.crates)):
                print(f"- **{label}**", " ".join(f"`{name}`" for name in sorted(names)) or "None", file=stream)
            if main_push:
                print("- Main runs the Python baseline. The docs hub builds the sites.", file=stream)
            if skip_staging:
                print("- Dependabot skips staging because it needs secrets.", file=stream)
    if output := os.environ.get("GITHUB_OUTPUT"):
        with Path(output).open("a") as stream:
            print("lint=" + json.dumps(asdict(checks) | {"machete": checks.machete}), file=stream)
            print("jobs=" + json.dumps(sorted(jobs)), file=stream)
            matrices = {job: targets for job, targets in workflow_jobs(jobs).items() if targets}
            if "rust-compat" in jobs:
                minimum = tomllib.loads(Path("Cargo.toml").read_text())["workspace"]["package"]["rust-version"]
                # A two-part version asks rustup for the latest patch, not the first supported one.
                matrices["rust-compat"] = [f"{minimum}.0" if minimum.count(".") == 1 else minimum]
            print("matrices=" + json.dumps(matrices), file=stream)
    if not args.explain:
        lint(checks, install_tools=args.install_tools)


if __name__ == "__main__":
    main()
