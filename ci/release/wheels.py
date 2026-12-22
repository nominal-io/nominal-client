"""Validate wheel contents against the selected release inventory."""

from email import message_from_bytes
from pathlib import Path
from zipfile import ZipFile


def check_wheel(path: Path) -> None:
    """Check the distribution identity and tag independently of the artifact filename."""
    # Callers already require the exact expected names for the selected packages.
    name, version, interpreter, abi, platforms = path.stem.split("-")
    metadata = f"{name}-{version}.dist-info"
    expected = sorted(f"{interpreter}-{abi}-{platform}" for platform in platforms.split("."))
    with ZipFile(path) as wheel:
        identity = sorted(
            name for name in wheel.namelist() if name.endswith((".dist-info/METADATA", ".dist-info/WHEEL"))
        )
        if identity != [f"{metadata}/METADATA", f"{metadata}/WHEEL"]:
            raise ValueError(f"Ambiguous or missing wheel metadata in {path}")
        project = message_from_bytes(wheel.read(f"{metadata}/METADATA"))
        tags = message_from_bytes(wheel.read(f"{metadata}/WHEEL")).get_all("Tag", [])
    # Maturin can emit the two equivalent manylinux platform tags separately.
    actual: list[str] = []
    for tag in tags:
        prefix, platform_tags = tag.rsplit("-", 1)
        actual.extend(f"{prefix}-{platform}" for platform in platform_tags.split("."))
    if (
        project.get_all("Name") != [name.replace("_", "-")]
        or project.get_all("Version") != [version]
        or sorted(actual) != expected
    ):
        raise ValueError(f"Unexpected wheel metadata in {path}")
