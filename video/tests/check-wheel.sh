#!/usr/bin/env bash
# Called by just video::test-wheel inside a fresh uv environment.
set -euo pipefail
export PLATFORM_TAG="$1"
repo=$(cd .. && pwd)
uv pip install --python "$VIRTUAL_ENV" --no-deps dist/*.whl
uv pip check --python "$VIRTUAL_ENV"

scratch=$(mktemp -d)
trap 'cd "$repo" && rmdir "$scratch"' EXIT
cd "$scratch"
python -I -m pytest -c "$repo/video/pyproject.toml" -rs "$repo/video/tests"
# Pytest's default import mode would put the SDK checkout ahead of site-packages.
python -I -m pytest -s --no-cov --import-mode=importlib \
    "$repo/python/tests/experimental/test_video_stream.py" "$repo/video/tests/check_wheel.py"
