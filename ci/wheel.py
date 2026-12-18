"""Build the streaming ABI3 wheel used by SDK consumer tests."""

import subprocess
import tomllib
from pathlib import Path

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
