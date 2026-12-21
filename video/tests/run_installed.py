"""Run binding and SDK checks with the caller's installed packages, outside the checkout."""

import os
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

if __name__ == "__main__":
    _, tag, wheel = sys.argv
    video = Path(__file__).resolve().parents[1]
    pytest = [sys.executable, "-I", "-m", "pytest"]
    adapter = video.parent / "python/tests/experimental/test_video_stream.py"
    with TemporaryDirectory() as cwd:
        subprocess.run([*pytest, "-c", video / "pyproject.toml", "-rs", video / "tests"], cwd=cwd, check=True)
        # Default pytest imports can put the SDK checkout ahead of site-packages.
        subprocess.run(
            [*pytest, "-s", "--no-cov", "--import-mode=importlib", adapter, video / "tests/check_wheel.py"],
            cwd=cwd,
            env={**os.environ, "PLATFORM_TAG": tag, "VIDEO_WHEEL": str(Path(wheel).resolve(strict=True))},
            check=True,
        )
