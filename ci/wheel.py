"""Build one candidate abi3 wheel, or test that installed artifact in a clean interpreter."""

import argparse
import os
import subprocess
import tomllib
from pathlib import Path
from tempfile import TemporaryDirectory

STREAMING = Path(__file__).resolve().parents[1] / "streaming"


def maturin_version() -> str:
    """Use the root workspace's locked build tool for candidate and release wheels."""
    lock = tomllib.loads((STREAMING.parent / "uv.lock").read_text())
    versions: list[str] = [package["version"] for package in lock["package"] if package["name"] == "maturin"]
    (version,) = versions
    return version


def build_candidate(artifacts: Path) -> Path:
    artifacts.mkdir(parents=True, exist_ok=True)
    subprocess.run(["uv", "python", "install", "3.11"], check=True)
    interpreter = subprocess.check_output(["uv", "python", "find", "3.11"], text=True).strip()
    subprocess.run(
        [
            "uvx",
            "--from",
            f"maturin=={maturin_version()}",
            "maturin",
            "build",
            "--release",
            "--locked",
            "--out",
            str(artifacts),
            "--manifest-path",
            "py-nominal-streaming/Cargo.toml",
            "-i",
            interpreter,
        ],
        cwd=STREAMING,
        check=True,
    )
    (wheel,) = artifacts.glob("*.whl")
    if "-cp311-abi3-" not in wheel.name:
        raise ValueError(f"Expected a cp311-abi3 wheel, built {wheel.name}")
    return wheel


def test_installed(artifacts: Path, version: str) -> None:
    (wheel,) = artifacts.glob("*.whl")
    with TemporaryDirectory() as tmp:
        env = Path(tmp) / "venv"
        python = str(env / ("Scripts/python.exe" if os.name == "nt" else "bin/python"))
        subprocess.run(["uv", "venv", str(env), "--python", version], check=True)
        subprocess.run(["uv", "pip", "install", "--python", python, str(wheel)], check=True)
        binding = STREAMING / "py-nominal-streaming"
        subprocess.run([python, "-I", "tests/check_wheel.py"], cwd=binding, check=True)
        subprocess.run(
            # Keep the installed candidate and its runtime dependencies while adding the locked test tools.
            [
                "uv",
                "sync",
                "--locked",
                "--inexact",
                "--only-group",
                "dev",
                "--only-group",
                "streaming",
                "--python",
                version,
            ],
            env={**os.environ, "UV_PROJECT_ENVIRONMENT": str(env)},
            cwd=STREAMING.parent,
            check=True,
        )
        subprocess.run([python, "-I", "-m", "unittest", "discover", "-s", "tests", "-v"], cwd=binding, check=True)
        subprocess.run([python, "-I", "-m", "mypy", "--python-version", version], cwd=binding, check=True)
        subprocess.run(
            [python, "-I", "-m", "mypy", "--strict", "tests/typing/batch_inputs.py"], cwd=binding, check=True
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("build", "test"))
    parser.add_argument("directory", type=Path)
    parser.add_argument("--python", default="3.11")
    args = parser.parse_args()
    if args.action == "build":
        build_candidate(args.directory.resolve())
    else:
        test_installed(args.directory.resolve(), args.python)
