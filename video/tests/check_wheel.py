"""Verify a candidate video wheel and exercise it with the installed SDK."""

import argparse
import hashlib
import inspect
import os
import subprocess
import sys
import sysconfig
import tomllib
from contextlib import chdir
from importlib.metadata import distribution
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

import pytest

VIDEO = Path(__file__).resolve().parents[1]
SMOKE_TESTS = (
    "test_imports.py",
    "test_timestamps.py::test_appsrc_appsink_round_trip",
    "test_timestamps.py::test_file_sink_finalized",
    "test_multisink.py::test_multisink_with_overlay",
)


def install_candidate() -> Path:
    wheels = list((VIDEO / "dist").glob("*.whl"))
    if len(wheels) != 1:
        raise SystemExit("Expected exactly one candidate wheel in video/dist")
    wheel = wheels[0]
    # The locked SDK was installed without its video extra so we can test ahead of its pin.
    subprocess.run(["uv", "pip", "install", "--python", sys.executable, "--no-deps", wheel], check=True)
    subprocess.run(["uv", "pip", "check", "--python", sys.executable], check=True)
    return wheel


def verify_wheel(wheel: Path, platform_tag: str) -> None:
    """Import only after installation, in the process that runs the SDK tests."""
    from nominal.experimental.video import VideoStream
    from nominal.video import _video

    adapter = Path(inspect.getfile(VideoStream)).resolve()
    extension = Path(_video.__file__).resolve()
    assert adapter.is_relative_to(Path(sysconfig.get_path("purelib")).resolve()), adapter
    assert extension.is_relative_to(Path(sysconfig.get_path("platlib")).resolve()), extension
    print(f"SDK adapter: {adapter}")
    print(f"Native extension: {extension}")

    version = tomllib.loads((VIDEO / "Cargo.toml").read_text())["package"]["version"]
    tag = f"cp311-abi3-{platform_tag}"
    assert wheel.name == f"nominal_video-{version}-{tag}.whl", wheel.name

    installed = distribution("nominal-video")
    assert installed.version == version
    assert installed.metadata["License-Expression"] == "Apache-2.0"
    assert installed.metadata["Requires-Python"] == ">=3.11"
    digest = hashlib.sha256(wheel.read_bytes()).hexdigest()

    with ZipFile(wheel) as archive:
        assert archive.read(f"nominal/video/{extension.name}") == extension.read_bytes()
        metadata = f"nominal_video-{version}.dist-info"
        assert f"Tag: {tag}" in archive.read(f"{metadata}/WHEEL").decode().splitlines()
        for name in ("LICENSE", "NOTICE"):
            assert archive.read(f"{metadata}/licenses/{name}") == (VIDEO / name).read_bytes()
        source = VIDEO / "python"
        for path in source.rglob("*"):
            if path.suffix in {".py", ".pyi"} or path.name == "py.typed":
                relative = path.relative_to(source)
                candidate = archive.read(relative.as_posix())
                assert candidate == path.read_bytes(), path
                wrapper = installed.locate_file(relative)
                assert candidate == wrapper.read_bytes(), wrapper

    print(f"{wheel.name} sha256={digest}", flush=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tag")
    parser.add_argument("--installed", type=Path, metavar="WHEEL", help="Use the existing installation")
    parser.add_argument("--suite", choices=("full", "smoke"), default="full")
    args = parser.parse_args()
    wheel = args.installed.resolve(strict=True) if args.installed else install_candidate()

    # The chosen suite and mandatory wheel checks must survive local pytest filters.
    os.environ.pop("PYTEST_ADDOPTS", None)
    tests = VIDEO / "tests"
    bindings = [tests / name for name in SMOKE_TESTS] if args.suite == "smoke" else [tests]
    adapter = VIDEO.parent / "python/tests/experimental/test_video_stream.py"
    with TemporaryDirectory() as cwd, chdir(cwd):
        verify_wheel(wheel, args.tag)
        # Binding tests have their own pytest config. Keep the adapter in this verified interpreter.
        pytest_cmd = [sys.executable, "-I", "-m", "pytest"]
        subprocess.run([*pytest_cmd, "-c", VIDEO / "pyproject.toml", "-rs", *bindings], check=True)
        return pytest.main(["--no-cov", "--import-mode=importlib", str(adapter)])


if __name__ == "__main__":
    raise SystemExit(main())
