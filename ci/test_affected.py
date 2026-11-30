import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from affected import ALL, affected, changed_paths, gate_errors


class SelectionTests(unittest.TestCase):
    def test_downstream_consumers(self) -> None:
        """Streaming core changes exercise both language SDKs through their direct consumers."""
        jobs = affected("rust/streaming/nominal-streaming/src/stream.rs")
        self.assertTrue({"client", "streaming", "wheel", "wheel-tests", "consumer"} <= jobs)
        self.assertFalse({"python", "e2e"} & jobs)
        self.assertFalse({"client", "streaming"} & affected("rust/streaming/py-nominal-streaming/src/lib.rs"))

    def test_docs_and_python_consumer(self) -> None:
        """Docs-only edits avoid builds while the Python wrapper consumes the candidate wheel."""
        self.assertEqual(affected("rust/client/docs/ref/cli.md"), {"client-docs"})
        self.assertEqual(affected("python/docs/conf.py"), {"python-docs"})
        self.assertTrue({"consumer", "python", "wheel"} <= affected("python/nominal/core/_stream/factory.py"))
        self.assertNotIn("wheel-tests", affected("python/nominal/core/_stream/factory.py"))
        self.assertEqual(affected("integration/test_streaming_close.py"), {"wheel", "consumer"})
        self.assertNotIn("wheel", affected("python/nominal/core/run.py"))

    def test_guidance_changes(self) -> None:
        """Guidance changes need only static validation outside the shadow period."""
        for path in ["AGENTS.md", ".agents/conventions/python.md", ".github/dependabot.yml"]:
            self.assertEqual(affected(path), {"workflow-lint"})

    def test_shared_and_unknown_files(self) -> None:
        """Shared CI and unclassified paths require the entire suite."""
        for path in ["justfile", "ci/affected.py", ".github/workflows/sdk-ci.yml", "new/sdk/manifest"]:
            with self.subTest(path=path):
                self.assertEqual(affected(path), ALL)

    def test_renames_deletions_and_untracked_files(self) -> None:
        """A local rename across components retains both owners and newly created paths."""
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            subprocess.run(["git", "init", "-q", tmp], check=True)
            (repo / "old").write_text("same")
            (repo / "deleted").write_text("gone")
            subprocess.run(["git", "add", "."], cwd=repo, check=True)
            subprocess.run(
                ["git", "-c", "user.name=T", "-c", "user.email=t@example.org", "commit", "-qm", "base"],
                cwd=repo,
                check=True,
            )
            subprocess.run(["git", "mv", "old", "new"], cwd=repo, check=True)
            (repo / "deleted").unlink()
            (repo / "work in progress").write_text("new")
            self.assertEqual(changed_paths("HEAD", None, cwd=repo), {"old", "new", "deleted", "work in progress"})

    def test_rename_combines_old_and_new_owners(self) -> None:
        """A PR compares committed changes and reports the selector separately from legacy shadow coverage."""
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            subprocess.run(["git", "init", "-q", tmp], check=True)
            old = repo / "python/docs/guide.md"
            new = repo / "rust/client/docs/guide.md"
            old.parent.mkdir(parents=True)
            new.parent.mkdir(parents=True)
            old.write_text("guide")
            subprocess.run(["git", "add", "."], cwd=repo, check=True)
            commit = ["git", "-c", "user.name=T", "-c", "user.email=t@example.org", "commit", "-qm"]
            subprocess.run([*commit, "base"], cwd=repo, check=True)
            subprocess.run(["git", "mv", str(old), str(new)], cwd=repo, check=True)
            subprocess.run([*commit, "rename"], cwd=repo, check=True)
            output = repo / "github-output"
            subprocess.run(
                [
                    sys.executable,
                    str(Path(__file__).with_name("affected.py")),
                    "--base",
                    "HEAD^",
                    "--head",
                    "HEAD",
                    "--shadow",
                ],
                cwd=repo,
                env={**os.environ, "GITHUB_OUTPUT": str(output)},
                capture_output=True,
                check=True,
            )
            values = dict(entry.split("=", 1) for entry in output.read_text().splitlines())
            self.assertEqual(json.loads(values["recommended"]), ["client-docs", "python-docs"])
            self.assertEqual(json.loads(values["jobs"]), ["client-docs", "python", "python-docs"])

    def test_required_check(self) -> None:
        """The gate accepts intentional skips only and rejects missing, failed or cancelled results."""
        selected = {"consumer"}
        results = {job: {"result": "skipped"} for job in ALL}
        results["select"] = {"result": "success"}
        results["consumer"] = {"result": "success"}
        self.assertEqual(gate_errors(selected, results), [])
        for job in ["consumer", "select"]:
            for result in ["failure", "cancelled", "skipped"]:
                with self.subTest(job=job, result=result):
                    self.assertTrue(gate_errors(selected, {**results, job: {"result": result}}))
        self.assertTrue(gate_errors(selected, {k: v for k, v in results.items() if k != "consumer"}))
        self.assertTrue(gate_errors(selected, {**results, "other": {"result": "failure"}}))
