"""Build one candidate abi3 wheel, or test that installed artifact in a clean interpreter."""

import argparse
import os
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

STREAMING = Path(__file__).resolve().parents[1] / "rust/streaming"


def build_candidate(artifacts: Path) -> Path:
    artifacts.mkdir(parents=True, exist_ok=True)
    subprocess.run(["uv", "python", "install", "3.11"], check=True)
    interpreter = subprocess.check_output(["uv", "python", "find", "3.11"], text=True).strip()
    subprocess.run(
        [
            "uvx",
            "--from",
            "maturin==1.9.3",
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


def export_requirements(artifacts: Path) -> None:
    subprocess.run(
        [
            "uv",
            "export",
            "--locked",
            "--only-group",
            "test",
            "--only-group",
            "typing",
            "--format",
            "requirements-txt",
            "--output-file",
            str(artifacts / "requirements.txt"),
        ],
        cwd=STREAMING,
        check=True,
    )


def test_installed(artifacts: Path, version: str) -> None:
    (wheel,) = artifacts.glob("*.whl")
    with TemporaryDirectory() as tmp:
        env = Path(tmp) / "venv"
        python = str(env / ("Scripts/python.exe" if os.name == "nt" else "bin/python"))
        subprocess.run(["uv", "venv", str(env), "--python", version], check=True)
        subprocess.run(["uv", "pip", "install", "--python", python, str(wheel)], check=True)
        tests = "py-nominal-streaming/tests"
        subprocess.run([python, "-I", f"{tests}/check_wheel.py"], cwd=STREAMING, check=True)
        subprocess.run(
            ["uv", "pip", "install", "--python", python, "-r", str(artifacts / "requirements.txt")], check=True
        )
        subprocess.run([python, "-I", "-m", "unittest", "discover", "-s", tests, "-v"], cwd=STREAMING, check=True)
        subprocess.run([python, "-I", "-m", "mypy", "--python-version", version], cwd=STREAMING, check=True)
        subprocess.run(
            [python, "-I", "-m", "mypy", "--strict", f"{tests}/typing/batch_inputs.py"], cwd=STREAMING, check=True
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("build", "test"))
    parser.add_argument("directory", type=Path)
    parser.add_argument("--python", default="3.11")
    args = parser.parse_args()
    if args.action == "build":
        build_candidate(args.directory.resolve())
        export_requirements(args.directory.resolve())
    else:
        test_installed(args.directory.resolve(), args.python)
