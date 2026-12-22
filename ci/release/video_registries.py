"""Read-only comparison of a verified video bundle with the two production registries."""

import json
import sys
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen


def lookup(url: str) -> bytes | None:
    request = Request(
        url, headers={"User-Agent": "nominal-client release rehearsal (github.com/nominal-io/nominal-client)"}
    )
    try:
        with urlopen(request, timeout=20) as response:
            data: bytes = response.read()
            return data
    except HTTPError as error:
        if error.code == 404:
            return None
        raise


def compare(manifest: Path) -> dict[str, bool]:
    """A missing file needs a later recheck. A conflicting or yanked release must halt promotion."""
    bundle = json.loads(manifest.read_bytes())
    version = bundle["version"]
    expected = {item["name"]: item["sha256"] for item in bundle["files"]}
    found = {}
    cargo = lookup(f"https://crates.io/api/v1/crates/nominal_video/{version}")
    if cargo is not None:
        crate = json.loads(cargo)["version"]
        if crate["crate"] != "nominal_video" or crate["num"] != version or crate["yanked"]:
            raise ValueError("Unexpected or yanked crates.io release")
        found[f"nominal_video-{version}.crate"] = crate["checksum"]
    python = lookup(f"https://pypi.org/pypi/nominal-video/{version}/json")
    if python is not None:
        release = json.loads(python)
        if release["info"]["name"] != "nominal-video" or release["info"]["version"] != version:
            raise ValueError("Unexpected PyPI release")
        for wheel in release["urls"]:
            name = wheel["filename"]
            if name in found or name not in expected or not name.endswith(".whl") or wheel["yanked"]:
                raise ValueError("Unexpected, duplicate or yanked PyPI file")
            found[name] = wheel["digests"]["sha256"]

    for name, digest in found.items():
        if expected[name] != digest:
            raise ValueError(f"Published bytes differ for {name}. Stop and review the version.")
    return {name: name in found for name in expected}


if __name__ == "__main__":
    for filename, identical in compare(Path(sys.argv[1])).items():
        print(f"- `{filename}` — {'identical' if identical else 'not visible, recheck before promotion'}")
