#!/usr/bin/env bash
# Called by just video::test-wheel inside a fresh uv environment.
set -euo pipefail
wheels=(dist/*.whl)
if [[ ${#wheels[@]} != 1 || ! -f "${wheels[0]}" ]]; then
    echo "Expected exactly one candidate wheel in video/dist" >&2
    exit 1
fi
# Workspace sources may provide only metadata. Install released SDK dependencies
# without the video extra so the adapter can exercise an unreleased candidate.
uv pip install --python "$VIRTUAL_ENV" --no-sources --only-binary :all: -r ../pyproject.toml
uv pip install --python "$VIRTUAL_ENV" --no-deps "${wheels[0]}"
uv pip check --python "$VIRTUAL_ENV"
python -I tests/run_installed.py "$1" "${wheels[0]}"
