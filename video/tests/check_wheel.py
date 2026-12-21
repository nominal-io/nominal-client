"""Run in the same pytest process as the SDK adapter tests."""

import hashlib
import inspect
import os
import sysconfig
import tomllib
from importlib.metadata import distribution
from pathlib import Path
from zipfile import ZipFile

from nominal.experimental.video import VideoStream
from nominal.video import _video


def test_installed_wheel() -> None:
    """The SDK and native module must load from the install and match the candidate."""
    adapter = Path(inspect.getfile(VideoStream)).resolve()
    extension = Path(_video.__file__).resolve()
    assert adapter.is_relative_to(Path(sysconfig.get_path("purelib")).resolve()), adapter
    assert extension.is_relative_to(Path(sysconfig.get_path("platlib")).resolve()), extension
    print(f"SDK adapter: {adapter}")
    print(f"Native extension: {extension}")

    video = Path(__file__).resolve().parents[1]
    version = tomllib.loads((video / "Cargo.toml").read_text())["package"]["version"]
    tag = f"cp311-abi3-{os.environ['PLATFORM_TAG']}"
    wheel = Path(os.environ["VIDEO_WHEEL"])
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
            assert archive.read(f"{metadata}/licenses/{name}") == (video / name).read_bytes()
        source = video / "python"
        for path in source.rglob("*"):
            if path.suffix in {".py", ".pyi"} or path.name == "py.typed":
                relative = path.relative_to(source)
                candidate = archive.read(relative.as_posix())
                assert candidate == path.read_bytes(), path
                wrapper = installed.locate_file(relative)
                assert candidate == wrapper.read_bytes(), wrapper

    print(f"{wheel.name} sha256={digest}")
