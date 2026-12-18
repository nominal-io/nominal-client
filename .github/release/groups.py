"""Limit release-plz to package groups whose publishers have moved here."""

import os
import tomllib
from pathlib import Path


def release_config(template: str, enabled: set[str]) -> str:
    """Opt packages into release-plz by their existing version group."""
    # Leave the checked-in configuration usable for a full, read-only rehearsal.
    config = template.replace("[workspace]", "[workspace]\nrelease = false")
    for group in enabled:
        key = f'version_group = "{group}"'
        config = config.replace(key, key + "\nrelease = true")
    parsed = tomllib.loads(config)
    if parsed["workspace"]["release"] or any(
        package.get("release", False) != (package.get("version_group") in enabled) for package in parsed["package"]
    ):
        raise ValueError("Release configuration disagrees with the enabled groups")
    return config


if __name__ == "__main__":
    groups = {name for name in ("client", "streaming") if os.environ[name.upper()] == "true"}
    print(release_config(Path("release-plz.toml").read_text(), groups))
