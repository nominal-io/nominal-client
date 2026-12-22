import json
import subprocess
import tempfile
import unittest
from contextlib import chdir
from pathlib import Path

import tomlkit
from history import MANIFEST, boundary, commits_since
from plan import NATIVE, Release, expand, groups, render_batch, update_requirement


class ReleasePlanTests(unittest.TestCase):
    def setUp(self) -> None:
        self.packages = groups(json.loads(NATIVE.read_text()))
        self.graph = {name: group.requires for name, group in self.packages.items()}
        self.current = dict.fromkeys(self.graph, "1.0.0")

    def test_no_changes(self) -> None:
        """An empty batch never increments a version."""
        self.assertEqual(expand(self.graph, self.current, {}), {})

    def test_two_providers_bump_each_consumer_once(self) -> None:
        """Co-releasing both bindings must not double-bump either SDK or its consumers."""
        plan = expand(self.graph, self.current, {"streaming": Release("1.0.1", ""), "video": Release("1.0.1", "")})
        self.assertEqual(plan["nominal"], Release("1.0.1", "* Update streaming 1.0.1, video 1.0.1."))
        self.assertEqual(plan["rust"], Release("1.0.1", "* Update streaming 1.0.1."))
        for extension in ("nominal-ibis", "nominal-tdms"):
            self.assertEqual(plan[extension], Release("1.0.1", "* Update nominal 1.0.1."))

    def test_direct_feature_and_upstream_patch(self) -> None:
        """Keep a larger direct bump and append one short dependency note."""
        plan = expand(
            self.graph,
            self.current,
            {"nominal": Release("1.1.0", "## Heading\nFeature"), "video": Release("1.0.1", "")},
        )
        self.assertEqual(plan["nominal"], Release("1.1.0", "Feature\n\n* Update video 1.0.1."))
        self.assertNotIn("rust", plan)
        self.assertEqual(plan["nominal-tdms"].notes, "* Update nominal 1.1.0.")

    def test_extension_does_not_bump_its_provider(self) -> None:
        """An optional extra does not create a release cycle."""
        self.assertEqual(
            list(expand(self.graph, self.current, {"nominal-ibis": Release("1.0.1", "")})), ["nominal-ibis"]
        )

    def test_reject_unknown_or_stale_proposal(self) -> None:
        """Never silently discard a proposal or rewrite an existing version."""
        for name in ("unknown", "streaming"):
            with self.assertRaises(ValueError):
                expand(self.graph, self.current, {name: Release("1.0.0", "")})

    def test_update_marker_and_lookalike(self) -> None:
        """Only change the declared pin, even with quotes, aliases and unrelated matching text."""
        text = """[project]
dependencies = ['Nominal >= 1.0.0']
[project.optional-dependencies]
video = ['nominal_video == 0.2.3; sys_platform == "linux"'] # native
[tool.example]
pin = "nominal-video==0.2.3"
"""
        document = tomlkit.parse(text)
        update_requirement(document["project"], "nominal", "1.0.1")
        update_requirement(document["project"], "video", "0.2.4")
        saved = tomlkit.dumps(document)
        parsed = tomlkit.parse(saved)
        self.assertIn("# native", saved)
        self.assertEqual(parsed["tool"]["example"]["pin"], "nominal-video==0.2.3")
        self.assertEqual(parsed["project"]["dependencies"], ["Nominal >= 1.0.1"])
        self.assertEqual(
            parsed["project"]["optional-dependencies"]["video"], ['nominal_video == 0.2.4; sys_platform == "linux"']
        )

    def test_unsupported_requirements(self) -> None:
        """Fail before writing files if a dependency is missing, ambiguous or has changed policy."""
        for deps in ([], ["nominal>=1", "nominal>=2"], ["nominal>=1,<2"]):
            project = tomlkit.table()
            project["dependencies"] = deps
            with self.subTest(deps=deps), self.assertRaises(ValueError):
                update_requirement(project, "nominal", "1.1.0")

    def test_streaming_batch(self) -> None:
        """The proposed batch must update all consumer manifests before lock generation."""
        batch = expand(self.graph, self.current, {"streaming": Release("1.0.1", "## Heading\nFixed.")})
        rendered = render_batch(self.packages, batch, {})
        sdk = tomlkit.parse(rendered[Path("pyproject.toml")])["project"]
        self.assertTrue(any(dep.startswith("nominal-streaming==1.0.1;") for dep in sdk["dependencies"]))
        cargo = tomlkit.parse(rendered[Path("Cargo.toml")])["workspace"]["dependencies"]
        self.assertEqual(cargo["nominal-streaming"]["version"], "1.0.1")
        for name in ("nominal-ibis", "nominal-tdms"):
            project = tomlkit.parse(rendered[Path(f"python/packages/{name}/pyproject.toml")])["project"]
            self.assertIn("nominal>=1.0.1", project["dependencies"])
        self.assertIn("## [Unreleased]\n\n## [1.0.1]\n\nFixed.", rendered[Path("streaming/CHANGELOG.md")])
        self.assertEqual(json.loads(rendered[MANIFEST])["streaming"], "1.0.1")
        self.assertNotIn(Path("video/Cargo.toml"), rendered)


class HistoryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.enterContext(chdir(self.enterContext(tempfile.TemporaryDirectory())))
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.name", "Test")
        self.git("config", "user.email", "test@example.invalid")
        MANIFEST.write_text('{".": "1.0.0"}')
        self.base = self.commit("chore: release")

    def git(self, *args: str) -> str:
        return subprocess.check_output(["git", *args], text=True).strip()

    def commit(self, subject: str) -> str:
        self.git("add", ".")
        self.git("commit", "-qm", subject)
        return self.git("rev-parse", "HEAD")

    def test_manifest_reformat_does_not_hide_a_fix(self) -> None:
        """An untagged batch starts at the version change, even after the JSON is reformatted."""
        Path("sdk.py").touch()
        self.commit("fix: correct sdk")
        MANIFEST.write_text('{".":"1.0.0"}')
        self.commit("chore: format manifest")
        self.assertEqual(boundary(".", "1.0.0", "v1.0.0"), self.base)

    def test_tag_on_merged_main(self) -> None:
        """Include both branches since the release without replaying the merge or released code."""
        self.git("checkout", "-qb", "feature")
        feature = Path("feature.py")
        feature.touch()
        change = self.commit("fix: feature")
        self.git("checkout", "-q", "main")
        Path("released.py").touch()
        self.commit("feat: released")
        self.git("tag", "v1.1.0")
        Path("main.py").touch()
        later = self.commit("fix: subsequent fix")
        self.git("checkout", "-q", "feature")
        self.git("merge", "-q", "--no-edit", "main")
        commits = commits_since(boundary(".", "1.1.0", "v1.1.0"), ["."], [])
        self.assertCountEqual([c["sha"] for c in commits], [change, later])

    def test_workspace_dependency_change(self) -> None:
        """Workspace-only fixes reach inheriting crates. A shared lockfile is insufficient."""
        for name, dep in [("video", "gstreamer"), ("streaming", "tokio")]:
            Path(name).mkdir()
            Path(name, "Cargo.toml").write_text(f"[dependencies]\n{dep}.workspace = true")
        root = Path("Cargo.toml")
        root.write_text('[workspace.dependencies]\ngstreamer = "0.22"\ntokio = "1"')
        base = self.commit("chore: initial workspace")
        root.write_text(root.read_text().replace("0.22", "0.23"))
        change = self.commit("fix: upgrade GStreamer")
        Path("Cargo.lock").touch()
        self.commit("fix: lock only")
        video = commits_since(base, ["video", "Cargo.toml"], ["video"])
        self.assertEqual([c["sha"] for c in video], [change])
        self.assertFalse(commits_since(base, ["streaming", "Cargo.toml"], ["streaming"]))
