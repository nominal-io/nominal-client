import subprocess
import tempfile
import unittest
from pathlib import Path

from affected import ALL, Checks, gate_errors, select
from changes import changed_paths


class LintTests(unittest.TestCase):
    def test_cargo_consumers(self) -> None:
        """Use the checked-in manifests to verify the graph in both directions."""
        cli = {"nominal-cli"}
        client = cli | {"nominal"}
        binding = {"py-nominal-streaming"}
        streaming = client | binding | {"nominal-streaming"}
        all_crates = streaming | {"nominal_video"}
        self.assertEqual(select({"rust/client/nominal-cli/build.rs"}), Checks(sorted(cli), False, False, False))
        self.assertEqual(select({"rust/client/nominal/src/lib.rs"}), Checks(sorted(client), False, False, False))
        self.assertEqual(
            select({"streaming/py-nominal-streaming/src/lib.rs"}), Checks(sorted(binding), True, True, False)
        )
        self.assertEqual(
            select({"streaming/nominal-streaming/src/lib.rs"}), Checks(sorted(streaming), True, True, False)
        )
        self.assertEqual(select({"Cargo.lock"}), Checks(sorted(all_crates), python=True, binding=True, video=True))
        self.assertEqual(
            select({"streaming/nominal-streaming/Cargo.toml"}), Checks(sorted(streaming), True, True, True)
        )

    def test_video_checks(self) -> None:
        """Only native video changes need GStreamer. Both bindings share the SDK consumer."""
        native = Checks(["nominal_video"], python=True, video=True)
        self.assertEqual(select({"video/src/py.rs"}), native)
        self.assertEqual(select({"video/Cargo.toml"}), native)
        self.assertEqual(select({"video/python/nominal/video/_video.pyi"}), Checks([], python=True, video=True))
        self.assertEqual(select({"video/tests/test_options.py"}).lint_jobs(), {"lint-python"})
        self.assertEqual(
            select({"video/src/lib.rs", "streaming/py-nominal-streaming/src/lib.rs"}),
            Checks(["nominal_video", "py-nominal-streaming"], python=True, binding=True, video=True),
        )

    def test_python_checks(self) -> None:
        """The SDK consumes the binding, and Python-only edits require no Rust build."""
        for path in ("python/nominal/core/run.py", "python/packages/nominal-ibis/pyproject.toml"):
            self.assertEqual(select({path}), Checks([], True, False, False))
        self.assertEqual(
            select({"streaming/py-nominal-streaming/python/nominal_streaming/_nominal_streaming.pyi"}),
            Checks([], True, True, False),
        )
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
            self.assertEqual(select(paths), Checks(["nominal-cli"], True, False, False))
            self.assertEqual(changed_paths("HEAD", None, cwd=repo), {new, "Cargo.lock"})

    def test_parallel_jobs(self) -> None:
        """Pay for only the runners needed by each diff, including mixed changes."""
        self.assertEqual(select({"python/docs/guide.md"}).lint_jobs(), set())
        self.assertEqual(select({"python/nominal/core/run.py"}).lint_jobs(), {"lint-python"})
        self.assertEqual(select({"rust/client/nominal-cli/src/main.rs"}).lint_jobs(), {"lint-rust"})
        self.assertEqual(select({".github/workflows/e2e-tests.yml"}).lint_jobs(), {"lint-config"})
        self.assertEqual(select({"streaming/nominal-streaming/src/lib.rs"}).lint_jobs(), ALL)
        mixed = select({"python/tests/test_write_stream.py", "rust/client/nominal/src/lib.rs"})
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
