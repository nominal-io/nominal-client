"""Select SDK checks from a Git diff. Used by the CI gate and just verify-changed."""

import argparse
import json
import os
import subprocess
import sys
from fnmatch import fnmatchcase
from pathlib import Path
from tempfile import TemporaryDirectory

PYTHON = {"python", "packages", "e2e", "python-docs"}
CONSUMER = {"wheel", "consumer"}
BINDINGS = {"bindings", "wheel-tests", "streaming-docs"} | CONSUMER
CLIENT = {"client", "client-docs"}
STREAMING = {"streaming"} | CLIENT | BINDINGS
ALL = PYTHON | STREAMING | {"release", "workflow-lint"}

# First match wins. A Git rename is classified twice, once for each path.
ROUTES = (
    (
        (
            "rust/client/.github/workflows/*",
            "rust/streaming/.github/workflows/*",
            "rust/client/.github/dependabot.yml",
            "rust/streaming/.github/dependabot.yml",
            "rust/client/.github/commitlint.config.js",
            "rust/streaming/.github/commitlint.config.js",
            "rust/streaming/.github/rust.json",
        ),
        {"workflow-lint"},
    ),
    (("rust/client/release-plz.toml", "rust/streaming/release-plz.toml"), {"release", "workflow-lint"}),
    (("rust/client/README.md", "rust/client/justfile"), {"client-docs"}),
    (("rust/client/nominal-cli/README.md",), {"client-docs", "release"}),
    (("rust/streaming/README.md", "rust/streaming/justfile", "rust/streaming/rust.just"), STREAMING),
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
            "ci/README.md",
        ),
        {"workflow-lint"},
    ),
    (
        (".github/workflows/python-docs.yml", ".github/workflows/build-deploy-docs.yml"),
        {"python-docs", "workflow-lint"},
    ),
    ((".github/workflows/rust-docs.yml",), {"client-docs", "streaming-docs", "workflow-lint"}),
    ((".github/workflows/rust-client-site.yml",), {"client-docs", "workflow-lint"}),
    ((".github/workflows/streaming-site.yml",), {"streaming-docs", "workflow-lint"}),
    (("integration/test_streaming_close.py", "ci/test-streaming-integration.py"), CONSUMER),
    (("python/tests/core/test_write_stream*", "python/tests/test_write_stream.py"), {"python"} | CONSUMER),
    (
        (
            "python/nominal/core/_stream/*",
            "python/nominal/core/dataset.py",
            "python/nominal/core/connection.py",
            "python/nominal/core/streaming.py",
            "python/nominal/experimental/rust_streaming/*",
            "pyproject.toml",
            "uv.lock",
        ),
        PYTHON | CONSUMER,
    ),
    (("python/nominal/*", "python/packages/*"), PYTHON),
    (("python/tests/e2e/*",), {"e2e"}),
    (("python/tests/*",), {"python"}),
    (("python/docs/*", "CONTRIBUTING.md"), {"python-docs"}),
    (("LICENSE", "CHANGELOG.md", "README.md", "NOTICE"), {"python-docs", "packages"}),
    (("rust/client/docs/*", "rust/client/pyproject.toml", "rust/client/uv.lock"), {"client-docs"}),
    (("rust/streaming/docs/*",), {"streaming-docs"}),
    (("rust/client/nominal/*", "rust/client/nominal-cli/*"), CLIENT),
    (
        (
            "rust/streaming/py-nominal-streaming/*",
            "rust/streaming/pyproject.toml",
            "rust/streaming/uv.lock",
            "rust/streaming/python.just",
        ),
        BINDINGS,
    ),
    (("rust/streaming/nominal-streaming/*", "Cargo.toml", "Cargo.lock"), STREAMING),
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
        {"release", "workflow-lint"},
    ),
)


def affected(path: str) -> set[str]:
    """Return checks owned by this path and its downstream consumers."""
    for patterns, jobs in ROUTES:
        if any(fnmatchcase(path, pattern) for pattern in patterns):
            return jobs
    return ALL


def changed_paths(base: str, head: str | None, *, cwd: Path = Path(".")) -> set[str]:
    """Get both sides of renames. With no head, also include the index, worktree and new files."""

    def git_paths(*args: str) -> set[str]:
        output = subprocess.check_output(["git", *args], cwd=cwd)
        return {os.fsdecode(path) for path in output.split(b"\x00") if path}

    diff = ("diff", "--no-renames", "--name-only", "-z")
    if head is not None:
        return git_paths(*diff, base, head, "--")
    return (
        git_paths(*diff, base, "HEAD", "--")
        | git_paths(*diff, "--cached", "HEAD", "--")
        | git_paths(*diff, "--")
        | git_paths("ls-files", "--others", "--exclude-standard", "-z")
    )


def gate_errors(selected: set[str], needs: dict[str, dict[str, object]]) -> list[str]:
    """Require a success for every selected job and an explicit skip for every other job."""
    errors = []
    if not selected <= ALL or set(needs) != ALL | {"select"}:
        errors.append("Selector and required-job inventory disagree")
    for job in sorted(ALL | {"select"}):
        expected = "success" if job in selected or job == "select" else "skipped"
        result = needs.get(job, {}).get("result")
        if result != expected:
            errors.append(f"{job}: expected {expected}, got {result}")
    return errors


def run_local(jobs: set[str], client_packages: list[str]) -> None:
    """Run the selected checks on this platform. Staging E2E tests require CI credentials."""

    def run(*args: str, cwd: str = ".") -> None:
        print("+", *args, flush=True)
        subprocess.run(args, cwd=cwd, check=True)

    run(sys.executable, "-m", "unittest", "discover", "-s", "ci")
    for job, recipe in [
        ("python", "verify-python"),
        ("packages", "build"),
        ("python-docs", "build-docs"),
        ("client-docs", "build-rust-docs"),
        ("streaming-docs", "build-streaming-docs"),
    ]:
        if job in jobs:
            run("just", recipe)
    if "workflow-lint" in jobs:
        run("actionlint")
    if "client" in jobs:
        run("cargo", "clippy", "--locked", *client_packages, "--all-targets", "--", "-D", "warnings")
        run("cargo", "test", "--locked", *client_packages, "--all-targets")
    if "streaming" in jobs:
        run("cargo", "test", "--locked", "-p", "nominal-streaming", "--all-targets")
    if "bindings" in jobs:
        run("just", "rust::check", "rust::lint", "python::check-format", "python::check-imports", cwd="rust/streaming")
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


def select(base: str, head: str | None, *, direct: bool, full: bool) -> tuple[set[str], bool]:
    jobs: set[str] = set()
    sdk = False
    if full:
        print("All jobs selected by full CI.")
        jobs.update(ALL)
        sdk = True
    else:
        try:
            if not direct:
                base = subprocess.check_output(["git", "merge-base", base, head or "HEAD"], text=True).strip()
            paths = changed_paths(base, head)
        except subprocess.CalledProcessError:
            print("Git comparison unavailable. Selecting all jobs.")
            jobs.update(ALL)
            sdk = True
        else:
            for path in sorted(paths):
                selected = affected(path)
                jobs.update(selected)
                if "client" in selected and not path.startswith("rust/client/nominal-cli/"):
                    sdk = True
                print(f"  {ascii(path)} -> {', '.join(sorted(selected))}")
    return jobs, sdk


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", default="origin/main")
    parser.add_argument("--head", help="Commit to test. Defaults to local changes including untracked files.")
    parser.add_argument("--direct", action="store_true", help="Compare endpoints directly (push event).")
    parser.add_argument("--full", action="store_true", help="Select all checks.")
    parser.add_argument("--skip-e2e", action="store_true", help="Exclude secret-dependent jobs for untrusted PRs.")
    parser.add_argument("--run", action="store_true", help="Execute selected checks locally.")
    parser.add_argument("--explain", action="store_true", help="Print the plan without executing checks.")
    parser.add_argument(
        "--docs-producers", action="store_true", help="Delegate main push docs builds to hub workflows."
    )
    parser.add_argument("--shadow", action="store_true", help="Run the legacy required Python matrix during rollout.")
    parser.add_argument("--gate", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.gate:
        errors = gate_errors(set(json.loads(os.environ["SELECTED"])), json.loads(os.environ["NEEDS"]))
        if errors:
            sys.exit("\n".join(errors))
        return

    jobs, sdk = select(args.base, args.head, direct=args.direct, full=args.full)
    recommended = sorted(jobs)
    if args.docs_producers:
        jobs.difference_update({"client-docs", "streaming-docs", "python-docs"})
        print("Main push: each docs hub producer owns its site build.")
    if args.shadow and "python" not in jobs:
        print("Shadow mode: the selector would skip Python. Running the legacy required Python matrix.")
        jobs.add("python")
    if args.skip_e2e:
        jobs.discard("e2e")
        print("Staging E2E excluded for this untrusted author or fork.")
    client_packages = ["-p", "nominal", "-p", "nominal-cli"] if sdk else ["-p", "nominal-cli"]
    print("Selected:", ", ".join(sorted(jobs)) or "(none)")
    if output := os.environ.get("GITHUB_OUTPUT"):
        with Path(output).open("a") as stream:
            print("recommended=" + json.dumps(recommended), file=stream)
            print("jobs=" + json.dumps(sorted(jobs)), file=stream)
            print("test-sdk=" + str(sdk).lower(), file=stream)
    if args.run and not args.explain:
        run_local(jobs, client_packages)


if __name__ == "__main__":
    main()
