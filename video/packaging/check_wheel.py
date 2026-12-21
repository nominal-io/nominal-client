"""Verify the installed candidate outside the checkout before running the video suites."""

import hashlib
import sys
import tomllib
from importlib.metadata import distribution
from pathlib import Path
from zipfile import ZipFile

from nominal.video import _video


def check_wheel(platform_tag: str) -> None:
    video = Path(__file__).resolve().parents[1]
    version = tomllib.loads((video / "Cargo.toml").read_text())["package"]["version"]
    tag = f"cp311-abi3-{platform_tag}"
    (wheel,) = (video / "dist").glob("*.whl")
    assert wheel.name == f"nominal_video-{version}-{tag}.whl", wheel.name

    installed = distribution("nominal-video")
    assert installed.version == version
    assert installed.metadata["License-Expression"] == "Apache-2.0"
    assert installed.metadata["Requires-Python"] == ">=3.11"
    digest = hashlib.sha256(wheel.read_bytes()).hexdigest()
    extension = Path(_video.__file__).resolve()
    assert extension.is_relative_to(Path(sys.prefix).resolve())

    with ZipFile(wheel) as archive:
        assert archive.read(f"nominal/video/{extension.name}") == extension.read_bytes()
        metadata = f"nominal_video-{version}.dist-info"
        assert f"Tag: {tag}" in archive.read(f"{metadata}/WHEEL").decode().splitlines()
        for name in ("LICENSE", "NOTICE"):
            assert archive.read(f"{metadata}/licenses/{name}") == (video / name).read_bytes()
        source = video / "python"
        for path in source.rglob("*"):
            if path.suffix in {".py", ".pyi"} or path.name == "py.typed":
                assert archive.read(path.relative_to(source).as_posix()) == path.read_bytes(), path

    print(f"{wheel.name} sha256={digest} loaded from {_video.__file__}")


if __name__ == "__main__":
    check_wheel(sys.argv[1])
