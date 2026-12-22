import subprocess
import tempfile
import unittest
from pathlib import Path

from affected import (
    LINT_JOBS,
    NATIVE_JOBS,
    VERIFICATION,
    Checks,
    gate_errors,
    select,
    selected_jobs,
    verification_jobs,
    workflow_jobs,
)
from changes import changed_paths


class VerificationTests(unittest.TestCase):
    def test_python_inputs(self) -> None:
        """Run the full matrix for SDK and extension code and shared test helpers."""
        self.assertEqual(
            verification_jobs({"python/nominal/core/run.py"}), {"python", "build-packages", "docs", "staging"}
        )
        self.assertEqual(
            verification_jobs({"python/packages/new/nominal/new/api.py"}), {"python", "build-packages", "docs"}
        )
        self.assertEqual(verification_jobs({"python/tests/core/test_run.py"}), {"python"})
        self.assertEqual(verification_jobs({"python/tests/conftest.py"}), {"python", "staging"})
        self.assertEqual(verification_jobs({"python/docs/src/guide.md"}), {"docs"})
        self.assertEqual(verification_jobs({"README.md"}), {"build-packages", "docs"})
        self.assertEqual(verification_jobs({"release-please-config.json"}), {"validate-release-config"})

    def test_mixed_changes(self) -> None:
        """Native consumers are selected separately from direct Python inputs."""
        native = {"rust/client/nominal/src/lib.rs", "streaming/nominal-streaming/src/lib.rs", "video/src/lib.rs"}
        self.assertEqual(verification_jobs(native), set())
        self.assertEqual(verification_jobs(native | {"python/docs/conf.py"}), {"docs"})
        self.assertEqual(
            verification_jobs(native | {"python/tests/e2e/test_core.py", "CONTRIBUTING.md"}),
            {"python", "staging", "docs"},
        )
        self.assertEqual(verification_jobs({".github/workflows/e2e-tests.yml"}), {"staging"})
        self.assertEqual(verification_jobs({".github/workflows/python-docs.yml"}), {"docs"})

    def test_native_release_inputs(self) -> None:
        """Native version files and release notes need release validation without the full SDK suite."""
        for path in (
            "Cargo.toml",
            "streaming/nominal-streaming/Cargo.toml",
            "rust/client/CHANGELOG.md",
            "video/Cargo.toml",
        ):
            with self.subTest(path=path):
                self.assertEqual(verification_jobs({path}), {"validate-release-config"})
        self.assertEqual(
            verification_jobs({"video/CHANGELOG.md", "python/tests/test_x.py"}), {"python", "validate-release-config"}
        )

    def test_shared_or_unknown_inputs(self) -> None:
        """New manifests, missing comparisons and unrecognized inputs fall back to full coverage."""
        self.assertEqual(verification_jobs(None), VERIFICATION)
        for path in (
            "uv.lock",
            "pyproject.toml",
            "python/packages/new/pyproject.toml",
            "justfile",
            "streaming/python.just",
            "new/input",
            ".github/workflows/build-check-test.yml",
            ".github/workflows/sdk-wheels.yml",
            ".github/actions/install-sdk/action.yml",
        ):
            with self.subTest(path=path):
                self.assertEqual(verification_jobs({"python/docs/guide.md", path}), VERIFICATION)

    def test_rust_jobs(self) -> None:
        """SDK and CLI tests follow Cargo consumers. PR docs run independently of the push producer."""

        def jobs(path: str, *, push: bool = False) -> set[str]:
            return selected_jobs({path}, select({path}), main_push=push, skip_staging=False)

        self.assertEqual(jobs("rust/client/nominal-cli/src/main.rs"), {"lint-rust", "rust", "rust-compat", "rust-docs"})
        self.assertEqual(jobs("rust/client/nominal/src/lib.rs"), {"lint-rust", "rust", "rust-compat", "rust-docs"})
        self.assertEqual(
            jobs("streaming/nominal-streaming/src/lib.rs"),
            LINT_JOBS | {"python"} | (NATIVE_JOBS - {"video", "video-rust"}),
        )
        binding_checks = {"wheel", "wheel-tests", "python"}
        self.assertEqual(jobs("streaming/py-nominal-streaming/src/lib.rs"), LINT_JOBS | binding_checks | {"bindings"})
        self.assertEqual(jobs("streaming/py-nominal-streaming/tests/test.py"), {"lint-python"} | binding_checks)
        self.assertEqual(jobs("streaming/README.md"), {"streaming-docs"})
        self.assertEqual(jobs("streaming/py-nominal-streaming/README.md"), {"wheel", "wheel-tests"})
        self.assertEqual(
            jobs("streaming/py-nominal-streaming/python/nominal_streaming/__init__.py"),
            binding_checks | {"lint-python", "streaming-docs"},
        )
        self.assertEqual(jobs("streaming/docs/index.md"), {"streaming-docs"})
        self.assertEqual(
            jobs("streaming/nominal-streaming/src/lib.rs", push=True) & NATIVE_JOBS,
            NATIVE_JOBS - {"rust-docs", "streaming-docs", "video", "video-rust"},
        )
        self.assertEqual(jobs("rust/client/docs/index.md"), {"rust-docs"})
        self.assertEqual(jobs(".github/workflows/rust-docs.yml"), {"lint-config", "rust-docs", "streaming-docs"})
        self.assertIn("rust-docs", jobs("uv.lock"))
        self.assertNotIn("rust", jobs("uv.lock"))
        self.assertNotIn("rust-docs", jobs("rust/client/nominal/src/lib.rs", push=True))
        self.assertIn("rust", jobs("rust/client/nominal/src/lib.rs", push=True))

    def test_root_metadata(self) -> None:
        """Known metadata adds its own checks without masking video or unknown inputs."""
        for paths, expected in (
            ({"ci/release/plan.cjs"}, {"validate-release-config"}),
            ({"ci/release/crates_io.py"}, {"lint-python", "validate-release-config"}),
            ({".github/actions/setup-release-please/action.yml"}, {"lint-config", "validate-release-config"}),
            ({".github/workflows/publish-pypi.yml"}, {"lint-config", "build-packages", "validate-release-config"}),
            ({".github/workflows/video-release.yml"}, {"lint-config", "validate-release-config", "video", "wheel"}),
            ({"ci/release/native.json"}, {"validate-release-config"}),
            ({"release-please-config.json"}, {"validate-release-config"}),
            ({".release-please-manifest.json"}, {"validate-release-config"}),
            ({"LICENSE"}, {"build-packages", "docs", "wheel"}),
            ({"NOTICE"}, {"build-packages", "docs", "wheel"}),
            ({"skills-lock.json"}, set()),
            (
                {"release-please-config.json", "video/tests/check_wheel.py"},
                {"validate-release-config", "lint-python", "video", "wheel"},
            ),
            ({"skills-lock.json", "new/build-input"}, LINT_JOBS | VERIFICATION | NATIVE_JOBS),
        ):
            with self.subTest(paths=paths):
                self.assertEqual(selected_jobs(paths, select(paths), main_push=False, skip_staging=False), expected)
        paths = {"skills-lock.json", "NOTICE", ".release-please-manifest.json"}
        self.assertEqual(
            selected_jobs(paths, select(paths), main_push=True, skip_staging=False),
            (VERIFICATION - {"docs"}) | {"wheel"},
        )

    def test_video_selection(self) -> None:
        """Only native changes require Rust. The adapter always tests an installed candidate."""
        native = {"video", "video-rust"}
        for push in (False, True):
            for paths, expected in (
                ({"video/src/lib.rs"}, native),
                ({"video/tests/sender_recovery.rs"}, native),
                ({"video/Cargo.toml"}, native),
                ({"video/justfile"}, native),
                ({"Cargo.lock"}, native),
                ({"new/shared-input"}, native),
                ({"video/python/nominal/video/__init__.py"}, {"video"}),
                ({"video/pyproject.toml"}, {"video"}),
                ({"video/packaging/build-linux-wheel.sh"}, {"video"}),
                ({"video/tests/check_wheel.py"}, {"video"}),
                ({"video/CHANGELOG.md"}, {"video"}),
                ({"video/tests/test_imports.py", "rust/client/nominal/src/lib.rs"}, {"video"}),
                ({"python/nominal/experimental/video/_video_stream.py"}, {"video"}),
                ({"python/tests/experimental/test_video_stream.py"}, {"video"}),
                ({"python/tests/conftest.py"}, {"video"}),
                ({"python/tests/__init__.py"}, {"video"}),
                ({"python/nominal/core/video.py"}, {"video"}),
                ({"python/nominal/exceptions/__init__.py"}, {"video"}),
                ({"uv.lock"}, {"video"}),
                ({"pyproject.toml"}, {"video"}),
                ({".github/workflows/video-wheels.yml"}, {"video"}),
                ({"video/README.md", "video/CONTRIBUTING.md", "python/docs/video.md"}, set()),
                ({"python/nominal/core/run.py", "streaming/docs/index.md"}, set()),
            ):
                with self.subTest(paths=paths, push=push):
                    jobs = selected_jobs(paths, select(paths), main_push=push, skip_staging=False)
                    self.assertEqual(jobs & native, expected)

    def test_video_sdk_types(self) -> None:
        """Changes to the shipped video package also run SDK type checks."""
        for path in (
            "video/python/nominal/video/__init__.py",
            "video/python/nominal/video/_video.pyi",
            "video/python/nominal/video/py.typed",
        ):
            with self.subTest(path=path):
                jobs = selected_jobs({path}, select({path}), main_push=False, skip_staging=False)
                self.assertEqual(jobs, {"lint-python", "python", "video", "wheel"})

    def test_video_ci_scope(self) -> None:
        """Shared recipes retain full coverage, but the video module only tests its own consumers."""
        paths = {"video/justfile", ".github/workflows/video-wheels.yml"}
        jobs = selected_jobs(paths, select(paths), main_push=False, skip_staging=False)
        self.assertEqual(jobs, LINT_JOBS | {"video", "video-rust", "wheel"})
        self.assertEqual(verification_jobs(paths | {"python/tests/conftest.py"}), {"python", "staging"})

    def test_video_packaging_scope(self) -> None:
        """The selector already runs the collector unit tests. Reserve native builds for workflow changes."""
        for path in ("ci/video_package.py", "ci/test_video_package.py"):
            jobs = selected_jobs({path}, select({path}), main_push=False, skip_staging=False)
            self.assertEqual(jobs, {"lint-python"})
        paths = {"ci/video_package.py", "python/tests/test_client.py"}
        jobs = selected_jobs(paths, select(paths), main_push=False, skip_staging=False)
        self.assertEqual(jobs, {"lint-python", "python", "wheel"})
        paths = {".github/workflows/video-package.yml"}
        jobs = selected_jobs(paths, select(paths), main_push=False, skip_staging=False)
        self.assertEqual(jobs, {"lint-config", "video", "video-rust", "wheel"})

    def test_event_plan(self) -> None:
        """Pushes retain baseline checks and Dependabot PRs skip only secret-dependent staging."""
        paths = {"python/docs/guide.md"}
        self.assertEqual(
            selected_jobs(paths, select(paths), main_push=True, skip_staging=False),
            {"python", "build-packages", "validate-release-config", "staging", "wheel"},
        )
        full = selected_jobs(None, select(None), main_push=False, skip_staging=False)
        self.assertEqual(full, LINT_JOBS | VERIFICATION | NATIVE_JOBS)
        self.assertEqual(selected_jobs(None, select(None), main_push=False, skip_staging=True), full - {"staging"})


class LintTests(unittest.TestCase):
    def test_cargo_consumers(self) -> None:
        """Use the checked-in manifests to verify the graph in both directions."""
        cli = select({"rust/client/nominal-cli/build.rs"})
        self.assertIn("nominal-cli", cli.crates)
        self.assertNotIn("nominal", cli.crates)
        sdk = select({"rust/client/nominal/src/lib.rs"})
        self.assertIn("nominal", sdk.crates)
        self.assertIn("nominal-cli", sdk.crates)
        self.assertNotIn("nominal-streaming", sdk.crates)
        binding = select({"streaming/py-nominal-streaming/src/lib.rs"})
        self.assertIn("py-nominal-streaming", binding.crates)
        self.assertTrue(binding.binding and binding.python)
        self.assertNotIn("nominal-streaming", binding.crates)

        streaming = select({"streaming/nominal-streaming/src/lib.rs"})
        self.assertTrue(
            {"nominal-streaming", "py-nominal-streaming", "nominal", "nominal-cli"} <= set(streaming.crates)
        )
        self.assertNotIn("nominal_video", streaming.crates)
        self.assertTrue(streaming.binding and streaming.python)
        self.assertTrue(select({"streaming/nominal-streaming/Cargo.toml"}).toml)
        self.assertEqual(select({"Cargo.lock"}), Checks(select(None).crates, python=True, binding=True, video=True))
        video = select({"video/src/lib.rs"})
        self.assertIn("nominal_video", video.crates)
        self.assertTrue(video.python and video.video)
        self.assertNotIn("nominal-streaming", video.crates)

    def test_python_checks(self) -> None:
        """The SDK consumes the binding, and Python-only edits require no Rust build."""
        for path in ("python/nominal/core/run.py", "python/packages/nominal-ibis/pyproject.toml"):
            self.assertEqual(select({path}), Checks([], True, False, False))
        self.assertEqual(
            select({"streaming/py-nominal-streaming/python/nominal_streaming/_nominal_streaming.pyi"}),
            Checks([], True, True, False),
        )
        self.assertEqual(select({"video/tests/test_imports.py"}), Checks([], python=True, video=True))
        for path in ("uv.lock", "pyproject.toml"):
            self.assertEqual(select({path}), Checks([], python=True, binding=True, video=True))
        self.assertEqual(select({"streaming/py-nominal-streaming/pyproject.toml"}), Checks([], True, True, True))

    def test_shared_and_unrelated_inputs(self) -> None:
        """Unknown inputs run everything while prose and standalone formatter settings stay narrow."""
        self.assertEqual(select({"new/build-input"}), select(None))
        self.assertEqual(select({".github/workflows/build-check-test.yml"}), select(None))
        self.assertEqual(select({".github/workflows/e2e-tests.yml"}), Checks([], False, False, False, workflows=True))
        self.assertEqual(select({"README.md", "python/docs/guide.md"}), Checks([], False, False, False))
        self.assertEqual(select({"streaming/taplo.toml"}), Checks([], False, False, True))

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
            new = "python/tests/e2e/new name.py"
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
            self.assertEqual(verification_jobs(paths), {"python", "staging"})
            self.assertEqual(select(paths).lint_jobs(), {"lint-python", "lint-rust"})
            self.assertEqual(changed_paths("HEAD", None, cwd=repo), {new, "Cargo.lock"})

    def test_parallel_jobs(self) -> None:
        """Pay for only the runners needed by each diff, including mixed changes."""
        self.assertEqual(select({"python/docs/guide.md"}).lint_jobs(), set())
        self.assertEqual(select({"python/nominal/core/run.py"}).lint_jobs(), {"lint-python"})
        self.assertEqual(select({"rust/client/nominal-cli/src/main.rs"}).lint_jobs(), {"lint-rust"})
        self.assertEqual(select({".github/workflows/e2e-tests.yml"}).lint_jobs(), {"lint-config"})
        self.assertEqual(select({"streaming/nominal-streaming/src/lib.rs"}).lint_jobs(), LINT_JOBS)
        mixed = select({"python/tests/test_write_stream.py", "rust/client/nominal/src/lib.rs"})
        self.assertEqual(mixed.lint_jobs(), {"lint-python", "lint-rust"})


class ApprovalTests(unittest.TestCase):
    def test_matrix_targets(self) -> None:
        """A narrow change starts just its own leg. Shared inputs keep both legs in parallel."""
        self.assertEqual(workflow_jobs({"rust-docs"}), {"native-docs": ["client"]})
        self.assertEqual(workflow_jobs({"bindings"}), {"streaming-linux": ["binding"]})
        self.assertEqual(
            workflow_jobs({"rust-docs", "streaming-docs", "streaming", "bindings"}),
            {"native-docs": ["client", "streaming"], "streaming-linux": ["binding", "core"]},
        )

    def test_required_check(self) -> None:
        """Only planned skips pass. Missing, failed or cancelled jobs block approval."""
        selected = {
            "lint-python",
            "python",
            "docs",
            "staging",
            "rust",
            "rust-compat",
            "rust-docs",
            "bindings",
            "video",
            "video-rust",
        }
        results = {job: {"result": "skipped"} for job in workflow_jobs(LINT_JOBS | VERIFICATION | NATIVE_JOBS)}
        results["fork-check"] = {"result": "success"}
        results["select"] = {"result": "success"}
        self.assertEqual(gate_errors(set(), results), [])
        required = {
            "lint-python",
            "python",
            "docs",
            "staging",
            "rust",
            "rust-compat",
            "native-docs",
            "streaming-linux",
            "video",
            "video-rust",
        }
        for job in required:
            results[job] = {"result": "success"}
        self.assertEqual(gate_errors(selected, results), [])
        for job in required | {"select", "fork-check"}:
            for result in ["failure", "cancelled", "skipped"]:
                with self.subTest(job=job, result=result):
                    self.assertTrue(gate_errors(selected, {**results, job: {"result": result}}))
            self.assertTrue(gate_errors(selected, {k: v for k, v in results.items() if k != job}))
        self.assertTrue(gate_errors(selected | {"unknown"}, results))
        self.assertTrue(gate_errors(selected, {**results, "lint-rust": {"result": "success"}}))
        self.assertTrue(gate_errors(selected, {**results, "other": {"result": "failure"}}))
