import json
import os
import subprocess
import sys
import tempfile
import tomllib
import unittest
from pathlib import Path

from affected import ALL, CRATE_JOBS, LINT_JOBS, TEST_JOBS, Checks, gate_errors, select
from changes import changed_paths


def affected(path: str) -> set[str]:
    jobs, _ = select({path})
    return jobs


def ci_plan(repo: Path, *args: str) -> tuple[set[str], bool]:
    """Read the same job selection and Rust matrix input as GitHub Actions."""
    output = repo / "github-output"
    output.write_text("")
    subprocess.run(
        [sys.executable, str(Path(__file__).with_name("affected.py")), *args],
        cwd=repo,
        env={**os.environ, "GITHUB_OUTPUT": str(output)},
        capture_output=True,
        check=True,
    )
    values = dict(entry.split("=", 1) for entry in output.read_text().splitlines())
    return set(json.loads(values["jobs"])), values["test-sdk"] == "true"


class SelectionTests(unittest.TestCase):
    def test_workspace_coverage(self) -> None:
        """Every Cargo member has a test job and every uv member gets workspace verification."""
        metadata = json.loads(
            subprocess.check_output(["cargo", "metadata", "--locked", "--no-deps", "--format-version", "1"])
        )
        self.assertEqual(set(CRATE_JOBS), {package["name"] for package in metadata["packages"]})
        members = tomllib.loads(Path("pyproject.toml").read_text())["tool"]["uv"]["workspace"]["members"]
        for pattern in members:
            for manifest in Path().glob(f"{pattern}/pyproject.toml"):
                jobs, checks = select({str(manifest)})
                self.assertEqual(jobs, {"python", "packages", "python-docs", "e2e"}, manifest)
                self.assertEqual(checks, Checks([], python=True))

    def test_downstream_consumers(self) -> None:
        """The same Cargo closure selects both the lint targets and their test suites."""
        binding = {"bindings", "wheel", "wheel-tests", "consumer", "streaming-docs"}
        client = {"client", "client-docs"}
        streaming = binding | client | {"streaming"}
        cli = ["nominal-cli"]
        sdk = ["nominal", "nominal-cli"]
        crates = sorted(CRATE_JOBS.keys() - {"nominal_video"})
        self.assertEqual(select({"rust/client/nominal-cli/src/main.rs"}), (client, Checks(cli)))
        self.assertEqual(select({"rust/client/nominal/src/lib.rs"}), (client, Checks(sdk)))
        self.assertEqual(
            select({"streaming/py-nominal-streaming/src/lib.rs"}),
            (binding, Checks(["py-nominal-streaming"], python=True, binding=True)),
        )
        self.assertEqual(
            select({"streaming/nominal-streaming/src/stream.rs"}),
            (streaming, Checks(crates, python=True, binding=True)),
        )
        self.assertEqual(select({"rust/client/nominal-cli/Cargo.toml"}), (client | {"release"}, Checks(cli)))
        self.assertEqual(select({"streaming/rust.just"}), (streaming, Checks(crates, python=True, binding=True)))
        for path in ["Cargo.lock", "Cargo.toml"]:
            self.assertEqual(
                select({path}),
                (streaming | {"release", "video"}, Checks(sorted(CRATE_JOBS), python=True, binding=True, video=True)),
            )
        self.assertEqual(
            select({"streaming/nominal-streaming/Cargo.toml"}),
            (streaming | {"release"}, Checks(crates, python=True, binding=True, toml=True)),
        )

    def test_video(self) -> None:
        """Video builds its own local extension. Its SDK adapter also needs the ordinary Python checks."""
        for path in ["video/src/lib.rs", "video/Cargo.toml"]:
            self.assertEqual(select({path}), ({"video"}, Checks(["nominal_video"], python=True, video=True)))
        for path in [
            "video/python/nominal/video/_video.pyi",
            "video/tests/test_options.py",
            "video/packaging/build-linux-wheel.sh",
            "video/pyproject.toml",
        ]:
            self.assertEqual(select({path}), ({"video"}, Checks([], python=True, video=True)))
        for path in ["python/nominal/experimental/video/_video_stream.py", "python/nominal/core/video.py"]:
            self.assertEqual(affected(path), {"python", "packages", "e2e", "python-docs", "video"})
        self.assertEqual(affected("python/tests/experimental/test_video_stream.py"), {"python", "video"})
        self.assertEqual(
            select({"video/src/lib.rs", "rust/client/nominal-cli/src/main.rs"}),
            ({"client", "client-docs", "video"}, Checks(["nominal-cli", "nominal_video"], python=True, video=True)),
        )

    def test_extension_source(self) -> None:
        """Extension code needs the Python workspace, while dependency or SDK edits also need staging."""
        extension = "python/packages/nominal-ibis/nominal/ibis/_backend.py"
        jobs = {"python", "packages", "python-docs"}
        for path in [extension, "python/packages/nominal-tdms/nominal/tdms/_tdms.py"]:
            self.assertEqual(select({path}), (jobs, Checks([], python=True)))
        self.assertEqual(affected("python/packages/nominal-ibis/pyproject.toml"), jobs | {"e2e"})
        self.assertEqual(select({extension, "python/nominal/core/run.py"})[0], jobs | {"e2e"})

    def test_shared_uv_inputs(self) -> None:
        """The root lock and groups also drive Maturin, the wheel tests and both Rust sites."""
        for path in ["uv.lock", "pyproject.toml"]:
            self.assertEqual(affected(path), TEST_JOBS - {"client", "streaming"})

    def test_docs_and_python_consumer(self) -> None:
        """Docs-only edits avoid builds while the Python wrapper consumes the candidate wheel."""
        self.assertEqual(affected("native-docs.just"), {"client-docs", "streaming-docs"})
        self.assertEqual(affected("rust/client/docs/ref/cli.md"), {"client-docs"})
        self.assertEqual(select({"python/docs/conf.py"}), ({"python-docs"}, Checks([], python=True)))
        self.assertEqual(select({"python/docs/guide.md"}), ({"python-docs"}, Checks([])))
        self.assertEqual(select({"streaming/taplo.toml"}), (set(), Checks([], toml=True)))
        self.assertTrue({"consumer", "python", "wheel"} <= affected("python/nominal/core/_stream/factory.py"))
        self.assertNotIn("wheel-tests", affected("python/nominal/core/_stream/factory.py"))
        self.assertEqual(affected("integration/test_streaming_close.py"), {"wheel", "consumer"})
        for module in ("_clientsbunch.py", "client.py"):
            self.assertIn("consumer", affected(f"python/nominal/core/{module}"))
        self.assertNotIn("wheel", affected("python/nominal/core/run.py"))

    def test_shared_fixtures_and_wheel_tooling(self) -> None:
        """Select both users of shared helpers without running unrelated platform builds."""
        for helper in ("credentials.py", "test_workspace_resolution.py"):
            self.assertEqual(affected(f"python/tests/e2e/{helper}"), {"python", "e2e"})
        self.assertEqual(affected("python/tests/e2e/test_spatial.py"), {"e2e"})
        self.assertEqual(affected("python/tests/conftest.py"), {"python", "e2e", "wheel", "consumer", "video"})
        self.assertEqual(affected("ci/wheel.py"), {"wheel", "wheel-tests", "consumer", "release"})
        self.assertEqual(select({".github/workflows/e2e-tests.yml"}), ({"e2e"}, Checks([], workflows=True)))

    def test_wheel_inputs(self) -> None:
        """Test edits exercise the installed wheel. Changes to the builder also verify release routing."""
        self.assertEqual(
            affected("streaming/py-nominal-streaming/tests/check_wheel.py"), {"bindings", "wheel", "wheel-tests"}
        )
        for path in ["uv.lock", "pyproject.toml", "streaming/py-nominal-streaming/pyproject.toml"]:
            jobs, checks = select({path})
            self.assertTrue({"wheel", "wheel-tests", "consumer", "release"} <= jobs)
            self.assertEqual(
                checks,
                Checks(
                    [],
                    python=True,
                    binding=True,
                    toml=path.startswith("streaming/"),
                    video=not path.startswith("streaming/"),
                ),
            )
        stub = "streaming/py-nominal-streaming/python/nominal_streaming/_nominal_streaming.pyi"
        self.assertEqual(select({stub})[1], Checks([], python=True, binding=True))

    def test_release_routing(self) -> None:
        """Changing release configuration or installers does not compile any crates."""
        paths = {
            "release-plz.toml",
            "release-please-config.json",
            "rust/client/scripts/install.sh",
            ".github/workflows/wheels.yml",
        }
        self.assertEqual(select(paths), ({"release"}, Checks([], workflows=True)))

    def test_guidance_changes(self) -> None:
        """Guidance needs no package tests."""
        for path in [
            "AGENTS.md",
            ".agents/conventions/python.md",
            ".github/dependabot.yml",
            "ci/verification.md",
            "streaming/CONTRIBUTING.md",
        ]:
            self.assertEqual(affected(path), set())

    def test_shared_and_unknown_files(self) -> None:
        """Shared CI and unclassified paths require the entire suite."""
        for path in ["justfile", "ci/affected.py", ".github/workflows/sdk-ci.yml", "new/sdk/manifest"]:
            with self.subTest(path=path):
                self.assertEqual(select({path}), select(None))

    def test_rename_and_local_edits(self) -> None:
        """A cross-package rename selects both owners. Only local plans include uncommitted edits."""
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)

            def git(*args: str) -> None:
                subprocess.run(
                    ["git", "-c", "user.name=T", "-c", "user.email=t@example.org", *args], cwd=repo, check=True
                )

            git("init", "-q")
            old = "rust/client/nominal-cli/main.rs"
            new = "python/tests/new name.py"
            for path in (old, new):
                (repo / path).parent.mkdir(parents=True)
            (repo / old).write_text("source")
            git("add", ".")
            git("commit", "-qm", "base")
            git("mv", old, new)
            git("commit", "-qm", "rename")
            (repo / new).unlink()
            (repo / "Cargo.lock").touch()
            paths = changed_paths("HEAD^", "HEAD", cwd=repo)
            self.assertEqual(paths, {old, new})
            self.assertEqual(select(paths), ({"python", "client", "client-docs"}, Checks(["nominal-cli"], python=True)))
            self.assertEqual(changed_paths("HEAD", None, cwd=repo), {new, "Cargo.lock"})

    def test_missing_comparison_runs_everything(self) -> None:
        """An unavailable push base must include the SDK and every downstream consumer."""
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            subprocess.run(["git", "init", "-q", tmp], check=True)
            self.assertEqual(ci_plan(repo, "--base", "0" * 40, "--head", "HEAD", "--direct"), (ALL, True))

    def test_full_run_respects_trust_and_docs_ownership(self) -> None:
        """A full run still respects the credential and site deployment boundaries."""
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            self.assertEqual(ci_plan(repo, "--full"), (ALL, True))
            self.assertEqual(ci_plan(repo, "--full", "--skip-e2e"), (ALL - {"e2e"}, True))
            docs = {"client-docs", "streaming-docs", "python-docs"}
            self.assertEqual(ci_plan(repo, "--full", "--docs-producers"), (ALL - docs, True))

    def test_parallel_jobs(self) -> None:
        """The selector emits only the necessary lint jobs together with the test jobs."""
        self.assertEqual(select({"python/docs/guide.md"})[1].lint_jobs(), set())
        self.assertEqual(select({"python/nominal/core/run.py"})[1].lint_jobs(), {"lint-python"})
        self.assertEqual(select({"rust/client/nominal-cli/src/main.rs"})[1].lint_jobs(), {"lint-rust"})
        self.assertEqual(select({".github/workflows/e2e-tests.yml"})[1].lint_jobs(), {"lint-config"})
        self.assertEqual(select({"streaming/nominal-streaming/src/lib.rs"})[1].lint_jobs(), LINT_JOBS)
        mixed = select({"python/tests/test_write_stream.py", "rust/client/nominal/src/lib.rs"})[1]
        self.assertEqual(mixed.lint_jobs(), {"lint-python", "lint-rust"})

    def test_required_check(self) -> None:
        """The gate accepts intentional skips only and rejects missing, failed or cancelled results."""
        selected = {"lint-rust"}
        results = {job: {"result": "skipped"} for job in ALL}
        results["fork-check"] = {"result": "success"}
        results["select"] = {"result": "success"}
        self.assertEqual(gate_errors(set(), results), [])
        results["lint-rust"] = {"result": "success"}
        self.assertEqual(gate_errors(selected, results), [])
        for job in ["lint-rust", "select", "fork-check"]:
            for result in ["failure", "cancelled", "skipped"]:
                with self.subTest(job=job, result=result):
                    self.assertTrue(gate_errors(selected, {**results, job: {"result": result}}))
        self.assertTrue(gate_errors(selected, {k: v for k, v in results.items() if k != "lint-rust"}))
        self.assertTrue(gate_errors(selected, {**results, "other": {"result": "failure"}}))
