"""Exercise the installed Python SDK against one specific native streaming wheel."""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import tempfile
from pathlib import Path


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", nargs="?", type=Path, help="Reuse an existing candidate wheel")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    with tempfile.TemporaryDirectory(prefix="nominal-wheel-") as directory:
        output = Path(directory).resolve()
        wheel = args.wheel
        if wheel is None:
            subprocess.run(
                [
                    "uvx",
                    "--from",
                    "maturin==1.9.3",
                    "maturin",
                    "build",
                    "--locked",
                    "--manifest-path",
                    "rust/streaming/py-nominal-streaming/Cargo.toml",
                    "--interpreter",
                    sys.executable,
                    "--out",
                    str(output),
                ],
                cwd=root,
                check=True,
            )
            (wheel,) = output.glob("nominal_streaming-*.whl")
        wheel = wheel.resolve(strict=True)

        # The SDK pins its released binding. Only this disposable environment uses the candidate.
        venv = output / "venv"
        subprocess.run(
            [
                "uv",
                "sync",
                "--locked",
                "--no-editable",
                "--no-install-package",
                "nominal-streaming",
                "--python",
                sys.executable,
                "--package",
                "nominal",
            ],
            cwd=root,
            env={**os.environ, "UV_PROJECT_ENVIRONMENT": str(venv)},
            check=True,
        )
        python = venv / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
        subprocess.run(["uv", "pip", "install", "--python", str(python), "--no-deps", str(wheel)], check=True)
        subprocess.run(
            [str(python), "-I", str(root / "integration/test_streaming_close.py"), str(wheel)],
            cwd=output,
            check=True,
            timeout=90,
        )
        subprocess.run(
            [
                str(python),
                "-I",
                "-m",
                "pytest",
                "--no-cov",
                "--import-mode=importlib",
                str(root / "python/tests/test_write_stream.py"),
                str(root / "python/tests/core/test_write_stream_implementation.py"),
            ],
            cwd=output,
            check=True,
        )


if __name__ == "__main__":
    main()
