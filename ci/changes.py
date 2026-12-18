"""Diff inputs shared by local checks and GitHub Actions."""

import os
import subprocess
from pathlib import Path


def changed_paths(base: str, head: str | None, *, direct: bool = False, cwd: Path = Path(".")) -> set[str] | None:
    """Compare a PR to its merge base or a push to its previous tip. Include local edits without a head."""

    def git_paths(*args: str) -> set[str]:
        output = subprocess.check_output(["git", *args], cwd=cwd)
        return {os.fsdecode(path) for path in output.split(b"\x00") if path}

    try:
        if not direct:
            base = subprocess.check_output(["git", "merge-base", base, head or "HEAD"], cwd=cwd, text=True).strip()
        # Report both owners when a file moves between packages.
        diff = ("diff", "--no-renames", "--name-only", "-z")
        if head is not None:
            return git_paths(*diff, base, head, "--")
        return (
            git_paths(*diff, base, "HEAD", "--")
            | git_paths(*diff, "--cached", "HEAD", "--")
            | git_paths(*diff, "--")
            | git_paths("ls-files", "--others", "--exclude-standard", "-z")
        )
    except subprocess.CalledProcessError:
        print("Git comparison unavailable. Checking all packages.")
        return None
