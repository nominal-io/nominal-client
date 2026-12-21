"""Select SDK checks from a Git diff. Used by the CI gate and just verify-changed."""

import argparse
import json
import os
import subprocess
import sys
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from fnmatch import fnmatchcase
from pathlib import Path
from tempfile import TemporaryDirectory

from changes import changed_paths

PYTHON = {"python", "packages", "e2e", "python-docs"}
CONSUMER = {"wheel", "consumer"}
BINDINGS = {"bindings", "wheel-tests", "streaming-docs"} | CONSUMER
CLIENT = {"client", "client-docs"}
# Each crate owns only its direct checks. Cargo supplies the consumer edges.
CRATE_JOBS = {
    "nominal_video": {"video"},
    "nominal": CLIENT,
    "nominal-cli": CLIENT,
    "nominal-streaming": {"streaming"},
    "py-nominal-streaming": BINDINGS,
}
NATIVE: set[str] = set().union(*CRATE_JOBS.values())
TEST_JOBS = PYTHON | NATIVE | {"release"}
LINT_JOBS = {"lint-python", "lint-rust", "lint-config"}
ALL = TEST_JOBS | LINT_JOBS

# First match wins. A Git rename is classified twice, once for each path.
ROUTES: tuple[tuple[tuple[str, ...], set[str]], ...] = (
    (("rust/client/README.md", "rust/client/nominal-cli/README.md"), {"client-docs", "release"}),
    (("rust/client/justfile",), {"client-docs"}),
    (("streaming/README.md",), {"streaming-docs", "release", "wheel", "wheel-tests", "consumer"}),
    ((".github/rust.json",), {"client"}),
    (("streaming/taplo.toml",), set()),
    ((".github/workflows/e2e-tests.yml",), {"e2e"}),
    ((".github/workflows/rust-client-checks.yml",), {"client", "streaming"}),
    (("ci/test_affected.py",), set()),
    (("ci/wheel.py",), {"wheel-tests", "release"} | CONSUMER),
    (
        (
            "AGENTS.md",
            "*/AGENTS.md",
            "CLAUDE.md",
            "*/CLAUDE.md",
            ".agents/conventions/*.md",
            ".agents/skills/*/SKILL.md",
            ".claude/skills/*",
            ".claude/settings.json",
            "skills-lock.json",
            ".github/workflows/claude-review.yml",
            ".github/workflows/lint-pr-title.yml",
            ".github/dependabot.yml",
            ".github/pull_request_template.md",
            ".github/commitlint.config.js",
            ".github/actionlint.yaml",
            "ci/verification.md",
            "streaming/CONTRIBUTING.md",
            "video/CONTRIBUTING.md",
            "video/README.md",
        ),
        set(),
    ),
    (
        (".github/workflows/python-docs.yml", ".github/workflows/build-deploy-docs.yml"),
        {"python-docs"},
    ),
    ((".github/workflows/rust-docs.yml", "native-docs.just"), {"client-docs", "streaming-docs"}),
    ((".github/workflows/rust-client-site.yml",), {"client-docs"}),
    ((".github/workflows/streaming-site.yml",), {"streaming-docs"}),
    (("integration/test_streaming_close.py", "ci/test-streaming-integration.py"), CONSUMER),
    (("python/tests/core/test_write_stream*", "python/tests/test_write_stream.py"), {"python"} | CONSUMER),
    (
        (
            "python/nominal/core/_stream/*",
            "python/nominal/core/dataset.py",
            "python/nominal/core/client.py",
            "python/nominal/core/_clientsbunch.py",
            "python/nominal/experimental/rust_streaming/*",
        ),
        PYTHON | CONSUMER,
    ),
    (
        (
            "video/python/*",
            "video/tests/*.py",
            "video/pyproject.toml",
            "video/justfile",
            "video/CHANGELOG.md",
            "video/packaging/*",
        ),
        {"video"},
    ),
    (("python/nominal/experimental/video/*", "python/nominal/core/video.py"), PYTHON | {"video"}),
    (("python/tests/experimental/test_video_stream.py",), {"python", "video"}),
    # The shared lock pins Ruff, Maturin, installed-wheel tests and all three documentation sites.
    (("pyproject.toml", "uv.lock"), PYTHON | BINDINGS | {"client-docs", "release", "video"}),
    # Neither extension is exercised by staging. Keep dependency changes on the full Python route.
    (("python/packages/nominal-ibis/nominal/*", "python/packages/nominal-tdms/nominal/*"), PYTHON - {"e2e"}),
    (("python/nominal/*", "python/packages/*"), PYTHON),
    # Unit tests import both helpers, and the root fixtures apply to both suites.
    (("python/tests/e2e/credentials.py", "python/tests/e2e/test_workspace_resolution.py"), {"e2e", "python"}),
    (("python/tests/conftest.py",), {"python", "e2e", "video"} | CONSUMER),
    (("python/tests/e2e/*",), {"e2e"}),
    (("python/tests/*",), {"python"}),
    (("python/docs/*", "CONTRIBUTING.md"), {"python-docs"}),
    (("LICENSE", "CHANGELOG.md", "README.md", "NOTICE"), {"python-docs", "packages"}),
    (("rust/client/docs/*",), {"client-docs"}),
    (("streaming/docs/*",), {"streaming-docs"}),
    (
        ("streaming/py-nominal-streaming/pyproject.toml",),
        BINDINGS | {"release"},
    ),
    (
        ("streaming/py-nominal-streaming/tests/*.py", "streaming/py-nominal-streaming/tests/*.pyi"),
        {"bindings", "wheel", "wheel-tests"},
    ),
    (
        (
            "streaming/py-nominal-streaming/*.py",
            "streaming/py-nominal-streaming/*.pyi",
            "streaming/py-nominal-streaming/*/py.typed",
            "streaming/python.just",
            "streaming/py-nominal-streaming/README.md",
        ),
        BINDINGS,
    ),
    (
        (
            ".release-please-manifest.json",
            "release-please-config.json",
            "release-plz.toml",
            ".github/release/*",
            "rust/client/scripts/install.*",
            ".github/workflows/release-please.yml",
            ".github/workflows/release-plz.yml",
            ".github/workflows/release-cli.yml",
            ".github/workflows/wheels.yml",
            ".github/workflows/publish-pypi.yml",
            ".github/workflows/conda-bundle.yml",
        ),
        {"release"},
    ),
)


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


def affected_crates(paths: set[Path]) -> set[str] | None:
    """Follow local dependencies backwards, including optional, build and target-specific edges."""
    if not paths:
        return set()
    metadata = json.loads(
        subprocess.check_output(["cargo", "metadata", "--locked", "--no-deps", "--format-version", "1"])
    )
    root = Path(metadata["workspace_root"])
    crates = {Path(p["manifest_path"]).parent.relative_to(root): p["name"] for p in metadata["packages"]}
    selected = set()
    for path in paths:
        owner = next((crates[parent] for parent in path.parents if parent in crates), None)
        if owner is None:
            return None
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


def select(paths: set[str] | None) -> tuple[set[str], Checks]:
    """Plan lint and verification together. Defer crate ownership to Cargo."""
    if paths is None:
        return TEST_JOBS.copy(), Checks(
            sorted(CRATE_JOBS), python=True, binding=True, toml=True, workflows=True, video=True
        )

    jobs: set[str] = set()
    rust: set[Path] = set()
    crates: set[str] = set()
    checks = Checks([])
    for path in sorted(paths):
        file = Path(path)
        checks.workflows |= path.startswith(".github/") and file.suffix != ".md"
        checks.toml |= path.startswith("streaming/") and file.suffix == ".toml"
        checks.python |= path.startswith(("ci/", "integration/", "python/")) and file.suffix in {".py", ".pyi", ".toml"}
        # Shared native inputs have no owning crate.
        if path in {"Cargo.toml", "Cargo.lock"}:
            print(f"  {ascii(path)} -> all crates and release checks")
            crates.update(CRATE_JOBS)
            jobs.add("release")
            continue
        if path in {"streaming/justfile", "streaming/rust.just"}:
            print(f"  {ascii(path)} -> streaming and consumers")
            crates.update(CRATE_JOBS.keys() - {"nominal_video"})
            continue
        for patterns, selected in ROUTES:
            if any(fnmatchcase(path, pattern) for pattern in patterns):
                print(f"  {ascii(path)} -> {', '.join(sorted(selected)) or 'no package tests'}")
                jobs.update(selected)
                break
        else:
            if not path.startswith(("rust/", "streaming/", "video/")):
                print(f"  {ascii(path)} -> all checks")
                return select(None)
            print(f"  {ascii(path)} -> Cargo workspace")
            rust.add(file)
            if file.name == "Cargo.toml" and not path.startswith("video/"):
                jobs.add("release")

    affected = affected_crates(rust)
    if affected is None:
        print("Unowned workspace path. Checking all packages.")
        return select(None)
    crates.update(affected)
    if "client" in jobs:
        crates.update({"nominal", "nominal-cli"})
    for crate in crates:
        jobs.update(CRATE_JOBS[crate])
    checks.crates = sorted(crates)
    checks.binding = "bindings" in jobs
    checks.video = "video" in jobs
    checks.python |= checks.binding or checks.video or "python" in jobs
    return jobs, checks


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


def run_local(jobs: set[str], *, sdk: bool) -> None:
    """Run the selected checks on this platform. Staging E2E tests require CI credentials."""
    run(sys.executable, "-m", "unittest", "discover", "-b", "-s", "ci")
    if "python" in jobs:
        run("just", "install", "test", "check-types")
    for job, command in [
        ("packages", ("build",)),
        ("video", ("video::test",)),
        ("python-docs", ("build-docs", "python")),
        ("client-docs", ("build-docs", "rust")),
        ("streaming-docs", ("build-docs", "streaming")),
    ]:
        if job in jobs:
            run("just", *command)
    if "client" in jobs:
        client_packages = ["-p", "nominal", "-p", "nominal-cli"] if sdk else ["-p", "nominal-cli"]
        run("cargo", "test", "--locked", *client_packages, "--all-targets")
        if sdk:
            run("cargo", "test", "--locked", "-p", "nominal", "--doc")
    if "streaming" in jobs:
        run("cargo", "test", "--locked", "-p", "nominal-streaming")
    if "bindings" in jobs:
        run("cargo", "test", "--locked", "-p", "py-nominal-streaming")
    if "release" in jobs:
        for manifest in ("release-please-config.json", ".release-please-manifest.json"):
            json.loads(Path(manifest).read_text())
        if Path(".github/release").is_dir():
            run(sys.executable, "-m", "unittest", "discover", "-s", ".github/release", "-p", "test_*.py")
    if "wheel" in jobs:
        check_wheel_locally(jobs)
    if "e2e" in jobs:
        print("Staging E2E runs on trusted CI refs.")


def check_wheel_locally(jobs: set[str]) -> None:
    with TemporaryDirectory() as tmp:
        subprocess.run([sys.executable, "ci/wheel.py", "build", tmp], check=True)
        if "wheel-tests" in jobs:
            subprocess.run([sys.executable, "ci/wheel.py", "test", tmp, "--python", "3.11"], check=True)
        if "consumer" in jobs:
            (wheel,) = Path(tmp).glob("*.whl")
            subprocess.run(["just", "test-streaming-integration", str(wheel)], check=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", default="origin/main")
    parser.add_argument("--head", help="Commit to test. Defaults to local changes including untracked files.")
    parser.add_argument("--direct", action="store_true", help="Compare endpoints directly (push event).")
    parser.add_argument("--full", "--all", action="store_true", help="Select all checks.")
    parser.add_argument("--skip-e2e", action="store_true", help="Exclude secret-dependent jobs for untrusted PRs.")
    parser.add_argument("--install-tools", action="store_true", help="Install the selected lint tools.")
    parser.add_argument("--lint", action="store_true", help="Run only the selected linters.")
    parser.add_argument("--run", action="store_true", help="Execute selected checks locally.")
    parser.add_argument("--explain", action="store_true", help="Print the plan without executing checks.")
    parser.add_argument(
        "--docs-producers", action="store_true", help="Delegate main push docs builds to hub workflows."
    )
    parser.add_argument("--gate", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.gate:
        errors = gate_errors(set(json.loads(os.environ["SELECTED"])), json.loads(os.environ["NEEDS"]))
        if errors:
            sys.exit("\n".join(errors))
        return

    paths = None if args.full else changed_paths(args.base, args.head, direct=args.direct)
    jobs, checks = select(paths)
    jobs.update(checks.lint_jobs())
    sdk = "nominal" in checks.crates
    if args.docs_producers:
        jobs.difference_update({"client-docs", "streaming-docs", "python-docs"})
        print("Main push: each docs hub producer owns its site build.")
    if args.skip_e2e:
        jobs.discard("e2e")
        print("Staging E2E excluded for this untrusted author or fork.")
    print("Lint:", checks)
    if not args.lint:
        print("Selected:", ", ".join(sorted(jobs)) or "(none)")
    if output := os.environ.get("GITHUB_OUTPUT"):
        with Path(output).open("a") as stream:
            print("lint=" + json.dumps(asdict(checks) | {"machete": checks.machete}), file=stream)
            print("jobs=" + json.dumps(sorted(jobs)), file=stream)
            print("test-sdk=" + str(sdk).lower(), file=stream)
    if args.explain:
        return
    if args.run or args.lint:
        lint(checks, install_tools=args.install_tools)
    if args.run:
        run_local(jobs, sdk=sdk)


if __name__ == "__main__":
    main()
